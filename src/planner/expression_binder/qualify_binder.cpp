#include "duckdb/planner/expression_binder/qualify_binder.hpp"

#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/query_node/bound_select_node.hpp"
#include "duckdb/parser/expression/window_expression.hpp"

namespace duckdb {

QualifyBinder::QualifyBinder(Binder &binder, ClientContext &context, BoundSelectNode &node)
    : BaseSelectBinder(binder, context, node), column_alias_binder(node.bind_state) {
	target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult QualifyBinder::BindColumnRef(const ParsedExpression &expr, idx_t depth, bool root_expression) {
	auto result = duckdb::BaseSelectBinder::BindColumnRef(expr, depth, root_expression);
	if (!result.HasError()) {
		return result;
	}

	// Keep the original column reference's string to return a meaningful error message.
	auto &col_ref = expr.Cast<ColumnRefExpression>();
	auto expr_string = col_ref.ToString();

	// Try to bind as an alias.
	BindResult alias_result;
	auto found_alias = column_alias_binder.BindAlias(*this, col_ref, depth, root_expression, alias_result);
	if (found_alias) {
		return alias_result;
	}

	return BindResult(BinderException(
	    expr, "Referenced column %s not found in FROM clause and can't find in alias map.", expr_string));
}

bool QualifyBinder::ClaimsAlias(const ColumnRefExpression &colref) {
	return column_alias_binder.DoesColumnAliasExist(colref);
}

bool QualifyBinder::TryResolveSpeculativeAlias(const ColumnRefExpression &colref, idx_t depth,
                                               optional_idx &alias_index,
                                               optional_ptr<const ParsedExpression> &alias_expr,
                                               optional_ptr<const Expression> &bound_expr) const {
	auto idx = column_alias_binder.GetAliasIndex(colref);
	if (!idx.IsValid()) {
		return false;
	}
	alias_index = idx;
	if (idx.GetIndex() < node.bind_state.original_expressions.size()) {
		alias_expr = node.bind_state.original_expressions[idx.GetIndex()].get();
	}
	bound_expr = TryGetBoundAliasExpression(idx.GetIndex());
	return true;
}

} // namespace duckdb
