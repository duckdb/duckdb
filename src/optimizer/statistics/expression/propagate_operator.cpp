#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

//! Casting a variable-size value to VARIANT throws if the encoded row exceeds the maximum size, even for TRY_CAST
static bool ContainsThrowingVariantCast(const Expression &expr) {
	if (BoundCastExpression::IsCast(expr)) {
		auto &cast = expr.Cast<BoundFunctionExpression>();
		auto source_type = BoundCastExpression::SourceType(cast);
		if (BoundCastExpression::TargetType(cast).id() == LogicalTypeId::VARIANT &&
		    source_type.id() != LogicalTypeId::VARIANT && !TypeIsConstantSize(source_type.InternalType())) {
			return true;
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		// the body of a lambda is not a child of its function
		auto &function = expr.Cast<BoundFunctionExpression>();
		if (function.Function().HasBindLambdaCallback() && function.BindInfo()) {
			auto body = function.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
			if (body && ContainsThrowingVariantCast(*body)) {
				return true;
			}
		}
	}
	bool result = false;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { result = result || ContainsThrowingVariantCast(child); });
	return result;
}

//! Whether a child can be dropped from the plan based on its NULL statistics
static bool CanDropChild(const Expression &child) {
	return !child.IsVolatile() && !ContainsThrowingVariantCast(child);
}

//! Folding a NULL check removes its child from the plan
static bool CanFoldNullCheck(const BoundOperatorExpression &expr) {
	return CanDropChild(*expr.GetChildren()[0]);
}

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundOperatorExpression &expr,
                                                                     unique_ptr<Expression> &expr_ptr) {
	bool all_have_stats = true;
	vector<unique_ptr<BaseStatistics>> child_stats;
	vector<uint8_t> child_can_throw;
	child_stats.reserve(expr.GetChildren().size());
	child_can_throw.reserve(expr.GetChildren().size());
	bool any_child_can_throw = false;
	for (auto &child : expr.GetChildrenMutable()) {
		auto stats = PropagateExpression(child);
		child_can_throw.push_back(expr_can_throw ? 1 : 0);
		any_child_can_throw |= expr_can_throw;
		if (!stats) {
			all_have_stats = false;
		}
		child_stats.push_back(std::move(stats));
	}
	if ((expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
	     expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN) &&
	    !child_stats.empty() && HasNoValidValue(child_stats[0].get())) {
		bool removable = true;
		for (auto &child : expr.GetChildren()) {
			removable = removable && IsRemovable(*child);
		}
		if (removable) {
			// x [NOT] IN (...) is NULL for every row when x holds only NULLs
			expr_ptr = make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
			removed_expressions = true;
			return PropagateExpression(expr_ptr);
		}
	}
	if (!all_have_stats) {
		expr_can_throw = any_child_can_throw;
		return nullptr;
	}
	switch (expr.GetExpressionType()) {
	case ExpressionType::OPERATOR_COALESCE:
		// COALESCE, merge stats of all children
		for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
			D_ASSERT(child_stats[i]);
			if (!child_stats[i]->CanHaveNoNull()) {
				// this child is always NULL, we can remove it from the coalesce
				// UNLESS there is only one node remaining, or evaluating it has side effects or can throw
				if (expr.GetChildren().size() > 1 && CanDropChild(*expr.GetChildren()[i])) {
					expr.GetChildrenMutable().erase_at(i);
					child_stats.erase_at(i);
					child_can_throw.erase_at(i);
					i--;
					removed_expressions = true;
				}
			} else if (!child_stats[i]->CanHaveNull()) {
				// coalesce child cannot have NULL entries
				// this is the last coalesce node that influences the result
				// we can erase any children after this node
				if (i + 1 < expr.GetChildren().size()) {
					expr.GetChildrenMutable().erase(expr.GetChildrenMutable().begin() + NumericCast<int64_t>(i + 1),
					                                expr.GetChildren().end());
					child_stats.erase(child_stats.begin() + NumericCast<int64_t>(i + 1), child_stats.end());
					child_can_throw.erase(child_can_throw.begin() + NumericCast<int64_t>(i + 1), child_can_throw.end());
					removed_expressions = true;
				}
				break;
			}
		}
		D_ASSERT(!expr.GetChildren().empty());
		D_ASSERT(expr.GetChildren().size() == child_stats.size());
		if (expr.GetChildren().size() == 1) {
			// coalesce of one entry: simply return that entry
			expr_ptr = Expression::PreserveReturnType(expr.GetReturnType(), std::move(expr.GetChildrenMutable()[0]));
			expr_can_throw = child_can_throw[0] != 0;
		} else {
			// coalesce of multiple entries
			// merge the stats
			bool remaining_can_throw = child_can_throw[0] != 0;
			for (idx_t i = 1; i < expr.GetChildren().size(); i++) {
				child_stats[0]->Merge(*child_stats[i]);
				remaining_can_throw |= child_can_throw[i] != 0;
			}
			expr_can_throw = remaining_can_throw;
		}
		return std::move(child_stats[0]);
	case ExpressionType::OPERATOR_IS_NULL:
		if (!CanFoldNullCheck(expr)) {
			expr_can_throw = any_child_can_throw;
			return nullptr;
		}
		if (!child_stats[0]->CanHaveNull()) {
			// child has no null values: x IS NULL will always be false
			expr_ptr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
			return PropagateExpression(expr_ptr);
		}
		if (!child_stats[0]->CanHaveNoNull()) {
			// child has no valid values: x IS NULL will always be true
			expr_ptr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			return PropagateExpression(expr_ptr);
		}
		expr_can_throw = any_child_can_throw;
		return nullptr;
	case ExpressionType::OPERATOR_IS_NOT_NULL:
		if (!CanFoldNullCheck(expr)) {
			expr_can_throw = any_child_can_throw;
			return nullptr;
		}
		if (!child_stats[0]->CanHaveNull()) {
			// child has no null values: x IS NOT NULL will always be true
			expr_ptr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			return PropagateExpression(expr_ptr);
		}
		if (!child_stats[0]->CanHaveNoNull()) {
			// child has no valid values: x IS NOT NULL will always be false
			expr_ptr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
			return PropagateExpression(expr_ptr);
		}
		expr_can_throw = any_child_can_throw;
		return nullptr;
	default:
		expr_can_throw = any_child_can_throw;
		return nullptr;
	}
}

} // namespace duckdb
