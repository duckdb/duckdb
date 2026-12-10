#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar/generic_common.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

namespace duckdb {

static bool IsCompareDistinct(ExpressionType type) {
	return type == ExpressionType::COMPARE_DISTINCT_FROM || type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
}

bool StatisticsPropagator::HasNumericMinMax(const BaseStatistics &stats) {
	if (stats.GetStatsType() == StatisticsType::BIGNUM_STATS) {
		return BignumStats::HasMinMax(stats);
	}
	return NumericStats::HasMinMax(stats);
}

Value StatisticsPropagator::NumericMin(const BaseStatistics &stats) {
	return stats.GetStatsType() == StatisticsType::BIGNUM_STATS ? BignumStats::Min(stats) : NumericStats::Min(stats);
}

Value StatisticsPropagator::NumericMax(const BaseStatistics &stats) {
	return stats.GetStatsType() == StatisticsType::BIGNUM_STATS ? BignumStats::Max(stats) : NumericStats::Max(stats);
}

void StatisticsPropagator::SetNumericMin(BaseStatistics &stats, const Value &val) {
	if (stats.GetStatsType() == StatisticsType::BIGNUM_STATS) {
		BignumStats::SetMin(stats, val);
	} else {
		NumericStats::SetMin(stats, val);
	}
}

void StatisticsPropagator::SetNumericMax(BaseStatistics &stats, const Value &val) {
	if (stats.GetStatsType() == StatisticsType::BIGNUM_STATS) {
		BignumStats::SetMax(stats, val);
	} else {
		NumericStats::SetMax(stats, val);
	}
}

bool StatisticsPropagator::ExpressionIsConstant(Expression &expr, const Value &val) {
	Value expr_value;
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		expr_value = expr.Cast<BoundConstantExpression>().GetValue();
	} else if (expr.IsFoldable()) {
		if (!ExpressionExecutor::TryEvaluateScalar(context, expr, expr_value)) {
			return false;
		}
	} else {
		return false;
	}
	D_ASSERT(expr_value.type() == val.type());
	return Value::NotDistinctFrom(expr_value, val);
}

bool StatisticsPropagator::ExpressionIsConstantOrNull(Expression &expr, const Value &val) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &bound_function = expr.Cast<BoundFunctionExpression>();
	return ConstantOrNull::IsConstantOrNull(bound_function, val);
}

void StatisticsPropagator::SetStatisticsNotNull(ColumnBinding binding) {
	auto entry = statistics_map.find(binding);
	if (entry == statistics_map.end()) {
		return;
	}
	entry->second->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
}

void StatisticsPropagator::UpdateFilterStatistics(BaseStatistics &stats, ExpressionType comparison_type,
                                                  const Value &constant) {
	// regular comparisons removes all null values
	if (!IsCompareDistinct(comparison_type)) {
		stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
	}
	if (!stats.GetType().IsNumeric()) {
		// don't handle non-numeric columns here (yet)
		return;
	}
	if (!HasNumericMinMax(stats)) {
		// no stats available: skip this
		return;
	}
	switch (comparison_type) {
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		// X < constant OR X <= constant
		// max becomes the constant
		SetNumericMax(stats, constant);
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		// X > constant OR X >= constant
		// min becomes the constant
		SetNumericMin(stats, constant);
		break;
	case ExpressionType::COMPARE_EQUAL:
		// X = constant
		// both min and max become the constant
		SetNumericMin(stats, constant);
		SetNumericMax(stats, constant);
		break;
	default:
		break;
	}
}

void StatisticsPropagator::UpdateFilterStatistics(BaseStatistics &lstats, BaseStatistics &rstats,
                                                  ExpressionType comparison_type) {
	// regular comparisons removes all null values
	if (!IsCompareDistinct(comparison_type)) {
		lstats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
		rstats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
	}
	D_ASSERT(lstats.GetType() == rstats.GetType());
	if (!lstats.GetType().IsNumeric()) {
		// don't handle non-numeric columns here (yet)
		return;
	}
	if (!HasNumericMinMax(lstats) || !HasNumericMinMax(rstats)) {
		// no stats available: skip this
		return;
	}
	switch (comparison_type) {
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		// LEFT < RIGHT OR LEFT <= RIGHT
		// we know that every value of left is smaller (or equal to) every value in right
		// i.e. if we have left = [-50, 250] and right = [-100, 100]

		// we know that left.max is AT MOST equal to right.max
		// because any value in left that is BIGGER than right.max will not pass the filter
		if (NumericMax(lstats) > NumericMax(rstats)) {
			SetNumericMax(lstats, NumericMax(rstats));
		}

		// we also know that right.min is AT MOST equal to left.min
		// because any value in right that is SMALLER than left.min will not pass the filter
		if (NumericMin(rstats) < NumericMin(lstats)) {
			SetNumericMin(rstats, NumericMin(lstats));
		}
		// so in our example, the bounds get updated as follows:
		// left: [-50, 100], right: [-50, 100]
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		// LEFT > RIGHT OR LEFT >= RIGHT
		// we know that every value of left is bigger (or equal to) every value in right
		// this is essentially the inverse of the less than (or equal to) scenario
		if (NumericMax(rstats) > NumericMax(lstats)) {
			SetNumericMax(rstats, NumericMax(lstats));
		}
		if (NumericMin(lstats) < NumericMin(rstats)) {
			SetNumericMin(lstats, NumericMin(rstats));
		}
		break;
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		// LEFT = RIGHT
		// only the tightest bounds pass
		// so if we have e.g. left = [-50, 250] and right = [-100, 100]
		// the tighest bounds are [-50, 100]
		// select the highest min
		if (NumericMin(lstats) > NumericMin(rstats)) {
			SetNumericMin(rstats, NumericMin(lstats));
		} else {
			SetNumericMin(lstats, NumericMin(rstats));
		}
		// select the lowest max
		if (NumericMax(lstats) < NumericMax(rstats)) {
			SetNumericMax(rstats, NumericMax(lstats));
		} else {
			SetNumericMax(lstats, NumericMax(rstats));
		}
		break;
	default:
		break;
	}
}

void StatisticsPropagator::UpdateFilterStatistics(const Expression &left, const Expression &right,
                                                  ExpressionType comparison_type) {
	// first check if either side is a bound column ref
	// any column ref involved in a comparison will not be null after the comparison
	bool compare_distinct = IsCompareDistinct(comparison_type);
	if (!compare_distinct && left.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		SetStatisticsNotNull((left.Cast<BoundColumnRefExpression>()).Binding());
	}
	if (!compare_distinct && right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		SetStatisticsNotNull((right.Cast<BoundColumnRefExpression>()).Binding());
	}
	// check if this is a comparison between a constant and a column ref
	optional_ptr<const BoundConstantExpression> constant;
	optional_ptr<const BoundColumnRefExpression> columnref;
	if (left.GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
	    right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		constant = &left.Cast<BoundConstantExpression>();
		columnref = &right.Cast<BoundColumnRefExpression>();
		comparison_type = FlipComparisonExpression(comparison_type);
	} else if (left.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
	           right.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
		columnref = &left.Cast<BoundColumnRefExpression>();
		constant = &right.Cast<BoundConstantExpression>();
	} else if (left.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
	           right.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		// comparison between two column refs
		auto &left_column_ref = left.Cast<BoundColumnRefExpression>();
		auto &right_column_ref = right.Cast<BoundColumnRefExpression>();
		auto lentry = statistics_map.find(left_column_ref.Binding());
		auto rentry = statistics_map.find(right_column_ref.Binding());
		if (lentry == statistics_map.end() || rentry == statistics_map.end()) {
			return;
		}
		UpdateFilterStatistics(*lentry->second, *rentry->second, comparison_type);
	} else {
		// unsupported filter
		return;
	}
	if (constant && columnref) {
		// comparison between columnref
		auto entry = statistics_map.find(columnref->Binding());
		if (entry == statistics_map.end()) {
			return;
		}
		UpdateFilterStatistics(*entry->second, comparison_type, constant->GetValue());
	}
}

void StatisticsPropagator::UpdateFilterStatistics(const Expression &condition) {
	// in filters, we check for constant comparisons with bound columns
	// if we find a comparison in the form of e.g. "i=3", we can update our statistics for that column
	if (condition.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
		auto &between = condition.Cast<BoundFunctionExpression>();
		auto &input = BoundBetweenExpression::Input(between);
		auto &lower_bound = BoundBetweenExpression::LowerBound(between);
		auto &upper_bound = BoundBetweenExpression::UpperBound(between);
		auto lower_comparison = BoundBetweenExpression::LowerComparisonType(between);
		auto upper_comparison = BoundBetweenExpression::UpperComparisonType(between);
		UpdateFilterStatistics(input, lower_bound, lower_comparison);
		UpdateFilterStatistics(input, upper_bound, upper_comparison);
	}
	if (BoundComparisonExpression::IsComparison(condition)) {
		auto &comparison = condition.Cast<BoundFunctionExpression>();
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		UpdateFilterStatistics(left, right, comparison.GetExpressionType());
	}
}

FilterPropagateResult StatisticsPropagator::ClassifyFilter(Expression &condition) {
	if (ExpressionIsConstant(condition, Value::BOOLEAN(true))) {
		return FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}

	if (ExpressionIsConstantOrNull(condition, Value::BOOLEAN(true))) {
		return FilterPropagateResult::FILTER_TRUE_OR_NULL;
	}

	if (ExpressionIsConstant(condition, Value::BOOLEAN(false))) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	} else if (ExpressionIsConstantOrNull(condition, Value::BOOLEAN(false)) ||
	           ExpressionIsConstant(condition, Value(LogicalType::BOOLEAN))) {
		// a condition that is always NULL rejects every row too
		return FilterPropagateResult::FILTER_FALSE_OR_NULL;
	}

	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

void StatisticsPropagator::SimplifyFallibleComparison(unique_ptr<Expression> &condition) {
	const bool is_between = condition->GetExpressionType() == ExpressionType::COMPARE_BETWEEN;
	if ((!is_between && !BoundComparisonExpression::IsComparison(*condition)) || !condition->CanThrow() ||
	    condition->IsVolatile() || ExpressionBarrier::Contains(*condition)) {
		return;
	}
	// Statistics callbacks can replace a checked function with an unchecked one. Such a replacement
	// is valid here, but a surviving operand can still move to an input with different bounds.
	auto get_stats = [&](const Expression &operand) -> unique_ptr<BaseStatistics> {
		auto copy = operand.Copy();
		auto stats = PropagateFallibilityProbe(copy);
		if (!IsRemovable(*copy)) {
			return nullptr;
		}
		return stats;
	};
	auto is_false_or_null = [](FilterPropagateResult result) {
		return result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		       result == FilterPropagateResult::FILTER_FALSE_OR_NULL;
	};
	auto &comparison = condition->Cast<BoundFunctionExpression>();
	auto result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
	if (is_between) {
		auto input = get_stats(BoundBetweenExpression::Input(comparison));
		auto lower = get_stats(BoundBetweenExpression::LowerBound(comparison));
		auto upper = get_stats(BoundBetweenExpression::UpperBound(comparison));
		if (!input || !lower || !upper) {
			return;
		}
		auto lower_result =
		    PropagateComparison(*input, *lower, BoundBetweenExpression::LowerComparisonType(comparison));
		auto upper_result =
		    PropagateComparison(*input, *upper, BoundBetweenExpression::UpperComparisonType(comparison));
		if (is_false_or_null(lower_result) || is_false_or_null(upper_result)) {
			result = FilterPropagateResult::FILTER_FALSE_OR_NULL;
		} else if (lower_result == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
		           upper_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			result = FilterPropagateResult::FILTER_ALWAYS_TRUE;
		}
	} else {
		auto left = get_stats(BoundComparisonExpression::Left(comparison));
		auto right = get_stats(BoundComparisonExpression::Right(comparison));
		if (!left || !right) {
			return;
		}
		result = PropagateComparison(*left, *right, comparison.GetExpressionType());
	}
	if (result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
		condition = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
	} else if (is_false_or_null(result)) {
		// FALSE and NULL both reject a row in filter context.
		condition = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
	}
}

void StatisticsPropagator::SimplifyFilter(unique_ptr<Expression> &condition) {
	if (condition->GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
		SimplifyFallibleComparison(condition);
		return;
	}
	auto &conjunction = condition->Cast<BoundConjunctionExpression>();
	auto &children = conjunction.GetChildrenMutable();
	const auto is_and = conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND;

	for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
		auto &child = children[child_idx];
		SimplifyFilter(child);
		if (!IsRemovable(*child)) {
			// Later constants must not erase this effect.
			break;
		}

		const auto is_true = ExpressionIsConstant(*child, Value::BOOLEAN(true));
		const auto is_false = ExpressionIsConstant(*child, Value::BOOLEAN(false));
		const auto is_false_or_null = ExpressionIsConstantOrNull(*child, Value::BOOLEAN(false));
		if ((is_and && (is_false || is_false_or_null)) || (!is_and && is_true)) {
			condition = make_uniq<BoundConstantExpression>(Value::BOOLEAN(!is_and));
			return;
		}
		if ((is_and && is_true) || (!is_and && (is_false || is_false_or_null))) {
			children.erase_at(child_idx);
			child_idx--;
		}
	}
	if (children.empty()) {
		condition = make_uniq<BoundConstantExpression>(Value::BOOLEAN(is_and));
		return;
	}
	if (children.size() == 1) {
		condition = std::move(children[0]);
	}
}

FilterPropagateResult StatisticsPropagator::HandleFilter(unique_ptr<Expression> &condition) {
	PropagateExpression(condition);
	if (mode == StatisticsPropagationMode::FILTER_SIMPLIFICATION) {
		SimplifyFilter(condition);
	}
	auto prune_result = ClassifyFilter(*condition);
	if (prune_result == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
		// cannot prune this filter: propagate statistics from the filter
		UpdateFilterStatistics(*condition);
	}
	return prune_result;
}

unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(LogicalFilter &filter,
                                                                     unique_ptr<LogicalOperator> &node_ptr) {
	// first propagate to the child
	node_stats = PropagateStatistics(filter.children[0]);
	if (filter.children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
		ReplaceWithEmptyResult(node_ptr);
		return make_uniq<NodeStatistics>(0U, 0U);
	}

	// the filter evaluates its conjuncts in an adaptive order over the input rows, so their verification statistics
	// are derived from the input statistics before any conjunct narrows them
	const bool verify_stats = Settings::Get<DebugVerifyStatsSetting>(context);
	column_binding_map_t<unique_ptr<BaseStatistics>> input_statistics;
	if (verify_stats) {
		for (auto &entry : statistics_map) {
			// compressed materialization registers bindings without statistics
			if (entry.second) {
				input_statistics[entry.first] = entry.second->ToUnique();
			}
		}
	}
	// the conjuncts are propagated against statistics narrowed by the earlier conjuncts: these hold for the filter
	// output and the pruning of the later conjuncts, but not for the vectors they are evaluated on
	VerificationStatsGuard narrowing_guard(attach_verification_stats);
	bool rewrote_filter = false;
	unordered_set<const Expression *> rewritten_null_checks;
	for (idx_t i = 0; i < filter.expressions.size(); i++) {
		auto &condition = filter.expressions[i];
		const bool was_and = condition->GetExpressionType() == ExpressionType::CONJUNCTION_AND;
		unique_ptr<Expression> original;
		if (mode == StatisticsPropagationMode::FILTER_SIMPLIFICATION && !rewrote_filter) {
			original = condition->Copy();
		}
		auto prune_result = HandleFilter(condition);
		if (prune_result == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			// filter is always true; it is useless to execute it
			// erase this condition
			filter.expressions.erase_at(i);
			removed_expressions = true;
			i--;
			if (filter.expressions.empty()) {
				// if there is a projection map, we should keep the filter
				// the physical planner will eventually skip the filter, but will keep
				// the correct columns.
				if (filter.projection_map.empty()) {
					node_ptr = std::move(filter.children[0]);
				}
				return std::move(node_stats);
			}
			continue;
		}
		if (prune_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		    prune_result == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
			// filter is always false or null; this entire filter should be replaced by an empty result block
			ReplaceWithEmptyResult(node_ptr);
			return make_uniq<NodeStatistics>(0U, 0U);
		}
		if (!was_and && condition->GetExpressionType() == ExpressionType::CONJUNCTION_AND && !IsRemovable(*condition)) {
			// Keep the conjuncts together and evaluate them with filter short-circuiting.
			auto predicate = make_uniq<BoundCaseExpression>(std::move(condition),
			                                                make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			                                                make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
			condition = ExpressionBarrier::Wrap(std::move(predicate));
		} else if (original && !original->Equals(*condition)) {
			if (prune_result == FilterPropagateResult::FILTER_TRUE_OR_NULL) {
				// A later conjunct can make this NULL check redundant.
				rewritten_null_checks.insert(condition.get());
			} else {
				rewrote_filter = true;
			}
		}
		if (!IsRemovable(*condition)) {
			// Later predicates must not erase this effect. The pending NULL checks survive too.
			if (rewrote_filter || !rewritten_null_checks.empty()) {
				rewritten_filters.insert(CastPointerToValue(node_ptr.get()));
			}
			return std::move(node_stats);
		}
	}
	SimplifyConstantOrNull(filter.expressions);
	if (!rewrote_filter && !rewritten_null_checks.empty()) {
		for (auto &condition : filter.expressions) {
			if (rewritten_null_checks.count(condition.get())) {
				rewrote_filter = true;
				break;
			}
		}
	}
	if (rewrote_filter) {
		rewritten_filters.insert(CastPointerToValue(node_ptr.get()));
	}
	if (verify_stats) {
		// the remaining conjuncts are final: attach the verification statistics derived from the input statistics
		narrowing_guard.Release();
		std::swap(statistics_map, input_statistics);
		for (auto &condition : filter.expressions) {
			PropagateExpression(condition);
		}
		std::swap(statistics_map, input_statistics);
	}
	// the max cardinality of a filter is the cardinality of the input (i.e. no tuples get filtered)
	return std::move(node_stats);
}

} // namespace duckdb
