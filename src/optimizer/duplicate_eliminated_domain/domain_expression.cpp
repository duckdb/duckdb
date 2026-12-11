#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

optional_ptr<const BoundColumnRefExpression> DomainExpression::DirectColumn(const Expression &expression) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &column = expression.Cast<BoundColumnRefExpression>();
	return column.Depth() == 0 ? &column : nullptr;
}

bool DomainExpression::IsSafe(const Expression &expression, DomainExpressionScope scope) {
	if (expression.CanThrow() || expression.IsVolatile() || ExpressionBarrier::Contains(expression)) {
		return false;
	}
	vector<reference<const Expression>> pending {expression};
	while (!pending.empty()) {
		auto &current = pending.back().get();
		pending.pop_back();
		if (scope == DomainExpressionScope::NAMED_COLUMNS_ONLY &&
		    (current.GetExpressionClass() == ExpressionClass::BOUND_REF ||
		     current.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY ||
		     (current.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		      current.Cast<BoundColumnRefExpression>().Depth() != 0))) {
			return false;
		}
		if (current.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA ||
		    current.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
			// Lambda bodies have a separate binding scope and are not enumerated here.
			return false;
		}
		if (current.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &function = current.Cast<BoundFunctionExpression>().Function();
			if (function.RequiresOrderedExecution() || function.HasBindLambdaCallback()) {
				return false;
			}
		}
		ExpressionIterator::EnumerateChildren(current, [&](const Expression &child) { pending.push_back(child); });
	}
	return true;
}

bool DomainExpression::IsWorkReference(const Expression &expression) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF:
		return expression.Cast<BoundColumnRefExpression>().Depth() == 0;
	case ExpressionClass::BOUND_CONSTANT:
	case ExpressionClass::BOUND_PARAMETER:
		return true;
	default:
		return false;
	}
}

} // namespace duckdb
