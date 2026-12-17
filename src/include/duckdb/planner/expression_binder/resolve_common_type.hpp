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

//! A result is provisional only if no known, typed alternative constrains it.
template <class GET_BOUND>
bool HasProvisionalResult(idx_t count, GET_BOUND get_bound) {
	bool provisional = false;
	for (idx_t i = 0; i < count; i++) {
		auto &child = get_bound(i);
		if (child.HasProvisionalType()) {
			provisional = true;
		} else if (child.GetReturnType().id() != LogicalTypeId::SQLNULL) {
			return false;
		}
	}
	return provisional;
}

template <class GET_BOUND>
LogicalType ExpressionBinder::ResolveCommonType(const ParsedExpression &expr, ExpressionType op, idx_t count,
                                                GET_BOUND get_bound) {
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
			changed |= BindContext::DeferProvisionalType(get_bound(j));
		}
		if (changed) {
			return ResolveCommonType(expr, op, count, get_bound);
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
