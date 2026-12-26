#include "duckdb/planner/expression_binder/where_binder.hpp"
#include "duckdb/planner/expression_binder/column_alias_binder.hpp"
#include "duckdb/planner/expression_binder/select_bind_state.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"

namespace duckdb {

WhereBinder::WhereBinder(Binder &binder, ClientContext &context, optional_ptr<ColumnAliasBinder> column_alias_binder)
    : ExpressionBinder(binder, context), column_alias_binder(column_alias_binder) {
	target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult WhereBinder::BindExpression(const ParsedExpression &expr, idx_t depth, bool root_expression) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::DEFAULT:
		return BindUnsupportedExpression(expr, depth, "WHERE clause cannot contain DEFAULT clause");
	case ExpressionClass::WINDOW:
		return BindUnsupportedExpression(expr, depth, "WHERE clause cannot contain window functions!");
	default:
		return ExpressionBinder::BindExpression(expr, depth);
	}
}

string WhereBinder::UnsupportedAggregateMessage() {
	return "WHERE clause cannot contain aggregates!";
}

bool WhereBinder::TryResolveAliasReference(const ColumnRefExpression &colref, idx_t depth, bool root_expression,
                                           BindResult &result) {
	if (!column_alias_binder) {
		return false;
	}
	return column_alias_binder->BindAlias(*this, colref, depth, root_expression, result);
}

bool WhereBinder::ClaimsAlias(const ColumnRefExpression &colref) {
	return column_alias_binder && column_alias_binder->DoesColumnAliasExist(colref);
}

bool WhereBinder::TryResolveSpeculativeAlias(const ColumnRefExpression &colref, idx_t depth, optional_idx &alias_index,
                                             optional_ptr<const ParsedExpression> &alias_expr,
                                             optional_ptr<const Expression> &bound_expr) const {
	if (!column_alias_binder) {
		return false;
	}
	auto idx = column_alias_binder->GetAliasIndex(colref);
	if (!idx.IsValid()) {
		return false;
	}
	alias_index = idx;
	auto &bind_state = column_alias_binder->GetBindState();
	if (idx.GetIndex() < bind_state.original_expressions.size()) {
		alias_expr = bind_state.original_expressions[idx.GetIndex()].get();
	}
	auto cache_entry = speculative_alias_cache.find(idx.GetIndex());
	if (cache_entry != speculative_alias_cache.end()) {
		bound_expr = cache_entry->second.get();
	}
	return true;
}

void WhereBinder::CacheSpeculativeAlias(idx_t alias_index, unique_ptr<Expression> expr) const {
	speculative_alias_cache[alias_index] = std::move(expr);
}

} // namespace duckdb
