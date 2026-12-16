//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/resolve_common_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {

template <class GET_BOUND, class GET_PARSED>
LogicalType ExpressionBinder::ResolveCommonType(const ParsedExpression &expr, ExpressionType op, idx_t count,
                                                GET_BOUND get_bound, GET_PARSED get_parsed) {
	const bool comparison = op == ExpressionType::COMPARE_IN || op == ExpressionType::COMPARE_NOT_IN;
	const auto limit = binder.GetDecimalWidthLimit();
	auto type = GetExpressionReturnType(*get_bound(0));
	for (idx_t i = 1; i < count; i++) {
		auto child = GetExpressionReturnType(*get_bound(i));
		if (comparison ? BoundComparisonExpression::TryBindComparison(context, type, child, type, op, limit)
		               : LogicalType::TryGetMaxLogicalType(context, type, child, type, limit)) {
			continue;
		}
		// Keep inferred types for overload selection. On conflict retry with only the known inputs.
		bool changed = false;
		for (idx_t j = 0; j < count; j++) {
			changed |= binder.bind_context.DeferProvisionalType(get_parsed(j), get_bound(j));
		}
		if (changed) {
			return ResolveCommonType(expr, op, count, get_bound, get_parsed);
		}
		const auto description =
		    comparison ? (op == ExpressionType::COMPARE_IN ? "IN clause" : "NOT IN clause")
		               : (op == ExpressionType::OPERATOR_COALESCE ? "COALESCE operator" : "CASE expression");
		throw BinderException(expr, "Cannot mix values of type %s and %s in %s - an explicit cast is required",
		                      type.ToString(), child.ToString(), description);
	}
	return type;
}

} // namespace duckdb
