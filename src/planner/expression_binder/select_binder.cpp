#include "duckdb/planner/expression_binder/select_binder.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"

namespace duckdb {

SelectBinder::SelectBinder(Binder &binder, ClientContext &context, BoundSelectNode &node)
    : BaseSelectBinder(binder, context, node) {
}

bool SelectBinder::TryResolveAliasReference(const ColumnRefExpression &colref, idx_t depth, bool root_expression,
                                            BindResult &result) {
	// must be a qualified alias.<name>
	if (!ExpressionBinder::IsPotentialAlias(colref)) {
		return false;
	}

	const auto &alias_name = colref.ColumnNames().back();
	auto entry = node.bind_state.alias_map.find(alias_name);
	if (entry == node.bind_state.alias_map.end()) {
		return false;
	}

	auto alias_index = entry->second;
	// Simple way to prevent circular aliasing (`SELECT alias.y as x, alias.x as y;`)
	if (alias_index >= node.bound_column_count) {
		throw BinderException("Column %s referenced that exists in the SELECT clause - but this column "
		                      "cannot be referenced before it is defined",
		                      colref.ColumnNames().back());
	}

	if (node.bind_state.AliasHasSubquery(alias_index)) {
		throw BinderException(colref,
		                      "Alias %s referenced in a SELECT clause - but the expression has a subquery. This is "
		                      "not yet supported.",
		                      alias_name);
	}
	auto copied_unbound = node.bind_state.BindAlias(alias_index);
	result = BindExpression(*copied_unbound, depth, false);
	return true;
}

bool SelectBinder::TryResolveSpeculativeAlias(const ColumnRefExpression &colref, idx_t depth, optional_idx &alias_index,
                                              optional_ptr<const ParsedExpression> &alias_expr,
                                              optional_ptr<const Expression> &bound_expr) const {
	if (!ExpressionBinder::IsPotentialAlias(colref)) {
		return false;
	}
	const auto &alias_name = colref.ColumnNames().back();
	auto entry = node.bind_state.alias_map.find(alias_name);
	if (entry == node.bind_state.alias_map.end()) {
		return false;
	}
	auto idx = entry->second;
	if (idx >= node.bound_column_count || node.bind_state.AliasHasSubquery(idx)) {
		return false;
	}
	alias_index = idx;
	if (idx < node.bind_state.original_expressions.size()) {
		alias_expr = node.bind_state.original_expressions[idx].get();
	}
	bound_expr = TryGetBoundAliasExpression(idx);
	return true;
}

} // namespace duckdb
