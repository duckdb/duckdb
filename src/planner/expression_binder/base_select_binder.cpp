#include "duckdb/planner/expression_binder/base_select_binder.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression_nullability.hpp"
#include "duckdb/planner/generated_column_plan.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/planner/expression_binder/select_bind_state.hpp"

#include <algorithm>

namespace duckdb {

BaseSelectBinder::BaseSelectBinder(Binder &binder, ClientContext &context, BoundSelectNode &node)
    : ExpressionBinder(binder, context), node(node) {
}

static bool IsRepeatableGroup(const BoundSelectNode &node, ProjectionIndex index) {
	auto &groups = node.groups.group_expressions;
	return index.IsValid() && index.GetIndex() < groups.size() && !groups[index]->HasSubquery() &&
	       !groups[index]->IsVolatile();
}

unique_ptr<Expression> BaseSelectBinder::TryBindCasePredicate(const ParsedExpression &predicate, idx_t depth) {
	auto index = TryBindGroup(predicate);
	if (!IsRepeatableGroup(node, index)) {
		return nullptr;
	}
	return BindGroup(predicate, depth, index).expression;
}

unique_ptr<Expression> BaseSelectBinder::BindGroupReference(const ParsedExpression &expr, ProjectionIndex group_index,
                                                            optional_ptr<LogicalType> result_type) {
	root_group = group_index;
	auto result = Bind(expr, result_type, true);
	root_group = ProjectionIndex();
	return result;
}

BindResult BaseSelectBinder::BindExpression(const ParsedExpression &expr, idx_t depth, bool root_expression) {
	// check if the expression binds to one of the groups
	auto group_index = root_expression && root_group.IsValid() ? root_group : TryBindGroup(expr);
	if (group_index.IsValid()) {
		return BindGroup(expr, depth, group_index);
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
		if (inside_aggregate) {
			return ExpressionBinder::BindExpression(expr, depth, root_expression);
		}
		if (auto generated = TryBindGeneratedGroup(expr.Cast<ColumnRefExpression>(), depth)) {
			return BindResult(std::move(generated));
		}
		return BindColumnRef(expr, depth, root_expression);
	case ExpressionClass::DEFAULT:
		return BindResult(BinderException::Unsupported(expr, "SELECT clause cannot contain DEFAULT clause"));
	case ExpressionClass::WINDOW:
		return BindWindowExpression(expr.Cast<WindowExpression>(), depth);
	default:
		return ExpressionBinder::BindExpression(expr, depth, root_expression);
	}
}

struct GroupKeyMatch {
	ProjectionIndex index;
	bool can_bind;
};

static GroupKeyMatch FindGroupKey(const BoundSelectNode &node, const Expression &part, bool whole_definition) {
	auto &groups = node.groups.group_expressions;
	auto &sets = node.groups.grouping_sets;
	GroupKeyMatch match {ProjectionIndex(), false};
	for (idx_t i = 0; i < groups.size(); i++) {
		auto index = ProjectionIndex(i);
		// A collated group returns a representative value distinct from its internal comparison key.
		if (node.bind_state.collated_groups.count(index) ||
		    !part.GetReturnType().EqualsIncludingCollation(groups[i]->GetReturnType()) || !part.Equals(*groups[i])) {
			continue;
		}
		// Different parsed keys can bind to the same expression but occur in different grouping sets.
		if (std::all_of(sets.begin(), sets.end(), [&](const GroupingSet &set) { return set.count(index) != 0; })) {
			return {index, true};
		}
		// Only a whole definition can inherit subtotal NULLs, and they must be unambiguous.
		if (!match.index.IsValid()) {
			match = {index, whole_definition};
		} else if (match.can_bind) {
			match.can_bind = std::all_of(sets.begin(), sets.end(), [&](const GroupingSet &set) {
				return set.count(index) == set.count(match.index);
			});
		}
	}
	return match;
}

unique_ptr<Expression> BaseSelectBinder::TryBindGeneratedGroup(const ColumnRefExpression &colref, idx_t depth) {
	if (node.groups.group_expressions.empty() || !colref.IsQualified()) {
		return nullptr;
	}
	ErrorData error;
	auto binding = binder.bind_context.GetBinding(colref, error);
	if (!binding || binding->GetBindingType() != BindingType::TABLE) {
		return nullptr;
	}
	auto &source = binding->Cast<TableBinding>();
	if (!source.provides_generated_columns) {
		return nullptr;
	}
	auto id = source.GetBindingIndex(colref.GetColumnName());
	if (!source.GetGeneratedColumn(id)) {
		return nullptr;
	}
	auto &table = source.GetStandardEntry()->Cast<TableCatalogEntry>();
	GeneratedColumnPlan plan(context, table, {id}, binder);
	auto bindings = plan.GetSourceBindings(source);
	bool nullable = source.GetNullExtendedInput() != nullptr;
	auto &sets = node.groups.grouping_sets;
	const bool has_grand_total =
	    std::any_of(sets.begin(), sets.end(), [](const GroupingSet &set) { return set.empty(); });
	column_binding_map_t<column_t> determined;
	for (auto column : plan.order) {
		// An empty grand total has no source row from which first() could carry an intermediate value.
		if (column != id && has_grand_total) {
			continue;
		}
		auto expr = plan.TakeDefinition(column, [&](column_t input) { return bindings[input]; });
		if (expr->IsVolatile() ||
		    (nullable && !ExpressionBecomesNull(*expr, [](const BoundColumnRefExpression &) { return true; }))) {
			continue;
		}
		// Consume complete keys before their children. Unmatched inputs must be determined by earlier definitions.
		bool covered = true;
		auto &definition = *expr;
		auto match_key = [&](const Expression &part) -> unique_ptr<Expression> {
			const bool whole_definition = column == id && RefersToSameObject(part, definition);
			auto match = FindGroupKey(node, part, whole_definition);
			if (match.can_bind) {
				return BindGroup(colref, depth, match.index).expression;
			}
			if (match.index.IsValid()) {
				// Rebuilding an omitted key from its inputs could undo the subtotal's NULL.
				covered = false;
			} else if (part.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				covered &= determined.count(part.Cast<BoundColumnRefExpression>().Binding()) != 0;
			}
			return nullptr;
		};
		expr = ExpressionIterator::PreorderReplace(std::move(expr), match_key);
		if (!covered) {
			continue;
		}
		if (column != id) {
			determined.emplace(bindings[column], column);
			continue;
		}
		if (nullable && expr->CanThrow()) {
			// A missing row must never evaluate a fallible expression.
			return BindDependentColumn(source, id, depth);
		}
		// Carry intermediate values and compute the final expression once per group.
		if (!determined.empty()) {
			expr = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
			    std::move(expr), [&](const BoundColumnRefExpression &ref) -> unique_ptr<Expression> {
				    auto entry = determined.find(ref.Binding());
				    return entry == determined.end() ? nullptr : BindDependentColumn(source, entry->second, depth);
			    });
		}
		expr->SetAlias(colref.GetName());
		return expr;
	}
	return nullptr;
}

bool BaseSelectBinder::ClaimsAlias(const ColumnRefExpression &colref) {
	if (!ExpressionBinder::IsPotentialAlias(colref)) {
		return false;
	}
	auto &alias_map = node.bind_state.alias_map;
	return alias_map.find(colref.ColumnNames().back()) != alias_map.end();
}

bool BaseSelectBinder::HasCompoundGroups() {
	return node.bind_state.has_compound_groups;
}

ProjectionIndex BaseSelectBinder::FindGroup(const ParsedExpression &expr) {
	if (node.bind_state.group_map.empty() && node.bind_state.group_alias_map.empty()) {
		return ProjectionIndex();
	}
	// the groups are keyed by the qualified form, so qualify against this scope before matching
	auto qualified = expr.Copy();
	ExpressionBinder::QualifyColumnNames(binder, qualified);
	return TryBindGroup(*qualified);
}

bool BaseSelectBinder::MatchesGroup(const ParsedExpression &expr) {
	return FindGroup(expr).IsValid();
}

bool BaseSelectBinder::MatchesGroupWithoutSubquery(const ParsedExpression &expr) {
	auto group_index = FindGroup(expr);
	auto &groups = node.groups.group_expressions;
	if (!group_index.IsValid() || group_index.GetIndex() >= groups.size()) {
		return false;
	}
	return !groups[group_index]->HasSubquery();
}

ProjectionIndex BaseSelectBinder::TryBindGroup(const ParsedExpression &expr) {
	if (inside_aggregate) {
		return ProjectionIndex();
	}
	// first check the group alias map, if expr is a ColumnRefExpression
	auto &alias_map = node.bind_state.group_alias_map;
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (!colref.IsQualified()) {
			auto alias_entry = alias_map.find(colref.ColumnNames()[0]);
			if (alias_entry != alias_map.end()) {
				// found entry!
				return alias_entry->second;
			}
		}
	}
	// no alias reference found
	// check the list of group columns for a match
	auto &group_map = node.bind_state.group_map;
	auto entry = group_map.find(expr);
	if (entry != group_map.end()) {
		return entry->second;
	}
#ifdef DEBUG
	for (auto map_entry : group_map) {
		D_ASSERT(!map_entry.first.get().Equals(expr));
		D_ASSERT(!expr.Equals(map_entry.first.get()));
	}
#endif
	auto &case_groups = node.bind_state.searched_case_groups;
	if (!case_groups.empty()) {
		auto key = SelectBindState::SearchedCaseGroupKey(expr);
		if (key) {
			auto exact = group_map.find(*key);
			if (exact != group_map.end() && IsRepeatableGroup(node, exact->second)) {
				return exact->second;
			}
			auto alternate = case_groups.find(*key);
			if (alternate != case_groups.end()) {
				return alternate->second;
			}
		}
	}
	return ProjectionIndex();
}

BindResult BaseSelectBinder::BindColumnRef(const ParsedExpression &expr, idx_t depth, bool root_expression) {
	return ExpressionBinder::BindExpression(expr, depth);
}

BindResult BaseSelectBinder::BindGroupingFunction(const OperatorExpression &op, idx_t depth) {
	if (node.groups.group_expressions.empty()) {
		return BindResult(BinderException(op, "GROUPING statement cannot be used without groups"));
	}
	auto group_count = op.GetChildren().empty() ? node.groups.group_expressions.size() : op.GetChildren().size();
	auto group_indexes = vector<ProjectionIndex>::WithCapacity(group_count);
	if (op.GetChildren().empty()) {
		// No arguments provided - use all group columns
		for (idx_t i = 0; i < node.groups.group_expressions.size(); i++) {
			group_indexes.push_back(ProjectionIndex(i));
		}
	} else {
		for (auto &child : op.GetChildren()) {
			// the groups are keyed by the qualified form, so qualify against this scope before matching
			auto qualified = child->Copy();
			ExpressionBinder::QualifyColumnNames(binder, qualified);
			auto idx = TryBindGroup(*qualified);
			if (!idx.IsValid()) {
				return BindResult(
				    BinderException(op, "GROUPING child %s must be a grouping column", qualified->GetName()));
			}
			group_indexes.push_back(idx);
		}
	}
	if (group_indexes.size() >= 64) {
		return BindResult(BinderException(op, "GROUPING statement cannot have more than 64 groups"));
	}
	ProjectionIndex col_idx(node.grouping_functions.size());
	node.grouping_functions.push_back(std::move(group_indexes));
	return BindResult(make_uniq<BoundColumnRefExpression>(Identifier(op.GetName()), LogicalType::BIGINT,
	                                                      ColumnBinding(node.groupings_index, col_idx), depth));
}

BindResult BaseSelectBinder::BindGroup(const ParsedExpression &expr, idx_t depth, ProjectionIndex group_index) {
	auto &collated_groups = node.bind_state.collated_groups;
	auto it = collated_groups.find(group_index);
	if (it != collated_groups.end()) {
		// This is an implicitly collated group, so we need to refer to the first() aggregate
		const auto &aggr_index = it->second;
		const auto return_type = node.aggregates[aggr_index]->GetReturnType();
		auto uncollated_first_expression = make_uniq<BoundColumnRefExpression>(
		    Identifier(expr.GetName()), return_type, ColumnBinding(node.aggregate_index, aggr_index), depth);

		if (node.groups.grouping_sets.size() <= 1) {
			// if there are no more than two grouping sets, you can return the uncollated first expression.
			// "first" meaning the aggregate function.
			return BindResult(std::move(uncollated_first_expression));
		}

		// otherwise we insert a case statement to return NULL when the collated group expression is NULL
		// otherwise you can return the "first" of the uncollated expression.
		auto &group = node.groups.group_expressions[group_index];
		auto collated_group_expression = make_uniq<BoundColumnRefExpression>(
		    Identifier(expr.GetName()), group->GetReturnType(), ColumnBinding(node.group_index, group_index), depth);

		auto when_expr = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN,
		                                                    std::move(collated_group_expression));
		auto then_expr = make_uniq<BoundConstantExpression>(Value(return_type));
		auto else_expr = std::move(uncollated_first_expression);
		auto case_expr =
		    make_uniq<BoundCaseExpression>(std::move(when_expr), std::move(then_expr), std::move(else_expr));
		return BindResult(std::move(case_expr));
	} else {
		auto &group = node.groups.group_expressions[group_index];
		return BindResult(make_uniq<BoundColumnRefExpression>(Identifier(expr.GetName()), group->GetReturnType(),
		                                                      ColumnBinding(node.group_index, group_index), depth));
	}
}

} // namespace duckdb
