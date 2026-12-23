#include "duckdb/optimizer/expression_rewriter.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateBetween(BoundFunctionExpression &between,
                                                                  unique_ptr<Expression> &expr_ptr) {
	// propagate in all the children
	auto &input = BoundBetweenExpression::InputMutable(between);
	auto &lower_bound = BoundBetweenExpression::LowerBoundMutable(between);
	auto &upper_bound = BoundBetweenExpression::UpperBoundMutable(between);
	auto input_stats = PropagateExpression(input);
	auto lower_stats = PropagateExpression(lower_bound);
	auto upper_stats = PropagateExpression(upper_bound);
	auto operands_removable = [&]() {
		return IsRemovable(*input) && IsRemovable(*lower_bound) && IsRemovable(*upper_bound);
	};
	if (HasNoValidValue(input_stats.get()) && operands_removable()) {
		// an input that holds only NULLs: the BETWEEN is NULL for every row
		// (a bound that holds only NULLs leaves FALSE or NULL, which is not a constant)
		expr_ptr = make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
		removed_expressions = true;
		return PropagateExpression(expr_ptr);
	}
	if (!input_stats) {
		return nullptr;
	}
	if (input->IsVolatile() || lower_bound->IsVolatile() || upper_bound->IsVolatile()) {
		// the rewrites below would remove the side effects of an operand
		return nullptr;
	}
	auto lower_comparison = BoundBetweenExpression::LowerComparisonType(between);
	auto upper_comparison = BoundBetweenExpression::UpperComparisonType(between);
	// propagate the comparisons
	auto lower_prune = FilterPropagateResult::NO_PRUNING_POSSIBLE;
	auto upper_prune = FilterPropagateResult::NO_PRUNING_POSSIBLE;
	if (lower_stats) {
		lower_prune = PropagateComparison(*input_stats, *lower_stats, lower_comparison);
	}
	if (upper_stats) {
		upper_prune = PropagateComparison(*input_stats, *upper_stats, upper_comparison);
	}
	const bool always_true = lower_prune == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
	                         upper_prune == FilterPropagateResult::FILTER_ALWAYS_TRUE;
	const bool always_false = lower_prune == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
	                          upper_prune == FilterPropagateResult::FILTER_ALWAYS_FALSE;
	if (always_true || always_false) {
		if (operands_removable()) {
			expr_ptr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(always_true));
		}
	} else if (lower_prune == FilterPropagateResult::FILTER_FALSE_OR_NULL ||
	           upper_prune == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
		// The false-or-NULL comparison determines the result when the other comparison cannot be false.
		const bool lower_false_or_null = lower_prune == FilterPropagateResult::FILTER_FALSE_OR_NULL;
		auto &false_bound = lower_false_or_null ? lower_bound : upper_bound;
		auto other_prune = lower_false_or_null ? upper_prune : lower_prune;
		// A filter can discard the entire false-or-NULL expression.
		if ((other_prune == FilterPropagateResult::FILTER_ALWAYS_TRUE ||
		     other_prune == FilterPropagateResult::FILTER_TRUE_OR_NULL) &&
		    operands_removable()) {
			vector<unique_ptr<Expression>> children;
			children.push_back(std::move(input));
			children.push_back(std::move(false_bound));
			expr_ptr = ExpressionRewriter::ConstantOrNull(context, std::move(children), Value::BOOLEAN(false));
		}
	} else if (lower_prune == FilterPropagateResult::FILTER_TRUE_OR_NULL &&
	           upper_prune == FilterPropagateResult::FILTER_TRUE_OR_NULL) {
		// both filters are true or null: replace with a true or null
		vector<unique_ptr<Expression>> children;
		children.push_back(std::move(input));
		children.push_back(std::move(lower_bound));
		children.push_back(std::move(upper_bound));
		expr_ptr = ExpressionRewriter::ConstantOrNull(context, std::move(children), Value::BOOLEAN(true));
	} else if (lower_prune == FilterPropagateResult::FILTER_ALWAYS_TRUE && IsRemovable(*lower_bound)) {
		// lower filter is always true: replace with upper comparison
		expr_ptr = BoundComparisonExpression::Create(upper_comparison, std::move(input), std::move(upper_bound));
	} else if (upper_prune == FilterPropagateResult::FILTER_ALWAYS_TRUE && IsRemovable(*upper_bound)) {
		// upper filter is always true: replace with lower comparison
		expr_ptr = BoundComparisonExpression::Create(lower_comparison, std::move(input), std::move(lower_bound));
	}
	return nullptr;
}

} // namespace duckdb
