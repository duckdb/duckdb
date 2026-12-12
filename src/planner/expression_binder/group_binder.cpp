#include "duckdb/planner/expression_binder/group_binder.hpp"

#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/select_bind_state.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

GroupBinder::GroupBinder(Binder &binder, ClientContext &context, BoundSelectNode &node, SelectBindState &bind_state)
    : ExpressionBinder(binder, context), node(node), bind_state(bind_state) {
}

BindResult GroupBinder::BindExpression(unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::DEFAULT:
		return BindUnsupportedExpression(expr, depth, "GROUP BY clause cannot contain DEFAULT clause");
	case ExpressionClass::WINDOW:
		return BindUnsupportedExpression(expr, depth, "GROUP BY clause cannot contain window functions!");
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth, root_expression);
	}
}

string GroupBinder::UnsupportedAggregateMessage() {
	return "GROUP BY clause cannot contain aggregates!";
}

void GroupBinder::ThrowIfUnnestInLambda(const ColumnBinding &column_binding) {
	for (auto &node_pair : node.unnests.GroupBy()) {
		auto &unnest_node = node_pair.second;
		if (unnest_node.index == column_binding.table_index &&
		    column_binding.column_index < unnest_node.expressions.size()) {
			throw BinderException("UNNEST in lambda expressions is not supported");
		}
	}
}

ProjectionIndex GroupBinder::ReplaceSelectRef(SelectNode &node, SelectBindState &bind_state,
                                              ProjectionIndex group_index, unique_ptr<ParsedExpression> &expr_ptr) {
	auto &expr = *expr_ptr;
	idx_t select_list_idx;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		// root is a column - check if it refers to an alias in the select list
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (!IsPotentialAlias(colref)) {
			return ProjectionIndex();
		}
		auto &alias_name = colref.GetColumnName();
		auto entry = bind_state.alias_map.find(alias_name);
		if (entry == bind_state.alias_map.end()) {
			// no matching alias found
			return ProjectionIndex();
		}
		select_list_idx = entry->second;
		bind_state.group_alias_map[alias_name] = group_index;
		break;
	}
	case ExpressionClass::CONSTANT: {
		// root is a constant
		auto &constant = expr.Cast<ConstantExpression>();
		int64_t index;
		if (!constant.GetLiteral().TryGetInt64(index)) {
			// non-integral expression, we just leave the constant here.
			return ProjectionIndex();
		}
		// INTEGER constant: we use the integer as an index into the select list (e.g. GROUP BY 1)
		select_list_idx = (idx_t)index - 1;
		break;
	}
	case ExpressionClass::PARAMETER:
		throw ParameterNotAllowedException("Parameter not supported in GROUP BY clause");
	default:
		return ProjectionIndex();
	}
	// this group entry directly refers to a select list expression
	// we need to switch them around - the select list expression needs to become a group
	// it will then instead refer to the group entry

	// check if we already have a reference to this group
	auto &used_aliases = bind_state.used_group_aliases;
	auto used_entry = used_aliases.find(select_list_idx);
	if (used_entry != used_aliases.end()) {
		// the select list entry has already been bound to before!
		// this happens if we group on the same entry twice, e.g. GROUP BY k, 1 or GROUP BY 1, k
		// the second grouping has no effect, and the caller folds it into the group that took over the entry
		return used_entry->second;
	}
	if (select_list_idx >= node.select_list.size()) {
		throw BinderException("GROUP BY term out of range - should be between 1 and %d", (int)node.select_list.size());
	}
	// move the expression that this refers to into the group expression
	expr_ptr = std::move(node.select_list[select_list_idx]);
	// now replace the original expression in the select list with a reference to this group
	// the reference is resolved by the position of the select list entry (BaseSelectBinder::BindGroupReference),
	// never by the name of this placeholder, which could collide with an alias or a column of the query
	node.select_list[select_list_idx] = make_uniq<ColumnRefExpression>(Identifier(to_string(select_list_idx)));
	// remember which group took over the select list entry
	used_aliases[select_list_idx] = group_index;
	return ProjectionIndex();
}

static bool HoldsSelectListEntry(SelectBindState &bind_state, ProjectionIndex group_index) {
	for (auto &entry : bind_state.used_group_aliases) {
		if (entry.second == group_index) {
			return true;
		}
	}
	return false;
}

ProjectionIndex GroupBinder::FindDuplicateGroup(SelectBindState &bind_state, ProjectionIndex group_index,
                                                ParsedExpression &expr) {
	auto entry = bind_state.group_map.find(expr);
	if (entry == bind_state.group_map.end()) {
		return ProjectionIndex();
	}
	auto earlier = entry->second;
	if (HoldsSelectListEntry(bind_state, group_index) && HoldsSelectListEntry(bind_state, earlier)) {
		// two select list entries are two columns of the result, also when they have the same expression
		return ProjectionIndex();
	}
	return earlier;
}

void GroupBinder::FoldDuplicateGroup(GroupByNode &groups, SelectBindState &bind_state, ProjectionIndex group_index,
                                     ProjectionIndex earlier) {
	groups.group_expressions.erase_at(group_index.GetIndex());
	for (auto &grouping_set : groups.grouping_sets) {
		GroupingSet new_set;
		for (auto &entry : grouping_set) {
			if (entry < group_index) {
				new_set.insert(entry);
			} else if (entry == group_index) {
				new_set.insert(earlier);
			} else {
				new_set.insert(ProjectionIndex(entry.GetIndex() - 1));
			}
		}
		grouping_set = std::move(new_set);
	}
	// an alias or a select list entry that refers to the removed group refers to the earlier group
	for (auto &entry : bind_state.group_alias_map) {
		if (entry.second == group_index) {
			entry.second = earlier;
		}
	}
	for (auto &entry : bind_state.used_group_aliases) {
		if (entry.second == group_index) {
			entry.second = earlier;
		}
	}
}

bool GroupBinder::TryResolveAliasReference(ColumnRefExpression &colref, idx_t depth, bool root_expression,
                                           BindResult &result, unique_ptr<ParsedExpression> &expr_ptr) {
	// try to resolve alias references in GROUP
	// failed to bind the column and the node is the root expression with depth = 0
	// check if refers to an alias in the select clause

	auto &alias_name = colref.GetColumnName();
	auto entry = bind_state.alias_map.find(alias_name);
	if (entry == bind_state.alias_map.end()) {
		// no matching alias found
		return false;
	}
	result = BindResult(BinderException(
	    colref, "Alias with name %s exists, but aliases cannot be used as part of an expression in the GROUP BY",
	    alias_name));
	return true;
}

} // namespace duckdb
