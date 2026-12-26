#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/arg_properties.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"

namespace duckdb {

namespace {
bool TryEvaluateAtConstants(ClientContext &context, const BoundFunctionExpression &func,
                            const vector<Value> &arg_values, Value &result) {
	vector<unique_ptr<Expression>> children;
	children.reserve(arg_values.size());
	for (auto &v : arg_values) {
		children.push_back(make_uniq<BoundConstantExpression>(v));
	}
	// Functions such as alias() inspect expression metadata during execution.
	auto clone = func.Copy();
	clone->Cast<BoundFunctionExpression>().GetChildrenMutable() = std::move(children);
	return ExpressionExecutor::TryEvaluateScalar(context, *clone, result);
}

// Equal bounds need not imply identical inputs for certain types, so we skip this optimization for those values.
// Floating-point bounds lose information for the sign of zero and for the sign of NaN.
bool CanInferConstantFromNumericBounds(const Value &value) {
	switch (value.type().InternalType()) {
	case PhysicalType::FLOAT: {
		auto float_value = value.GetValue<float>();
		return float_value != 0.0F && !Value::IsNan(float_value);
	}
	case PhysicalType::DOUBLE: {
		auto double_value = value.GetValue<double>();
		return double_value != 0.0 && !Value::IsNan(double_value);
	}
	case PhysicalType::INTERVAL:
		return false;
	default:
		return true;
	}
}

bool TryInferConstantBounds(const BaseStatistics &stats, Value &constant) {
	if (stats.CanHaveNull() && !stats.CanHaveNoNull()) {
		constant = Value(stats.GetType());
		return true;
	}
	// bounds of empty stats do not describe any actual value
	if (stats.CanHaveNull() || !stats.CanHaveNoNull()) {
		return false;
	}
	if (stats.GetStatsType() == StatisticsType::NUMERIC_STATS && NumericStats::HasMinMax(stats)) {
		auto min = NumericStats::Min(stats);
		auto max = NumericStats::Max(stats);
		if (min != max || !CanInferConstantFromNumericBounds(min)) {
			return false;
		}
		constant = std::move(min);
		return true;
	}
	if ((stats.GetType().id() == LogicalTypeId::VARCHAR || stats.GetType().id() == LogicalTypeId::BLOB) &&
	    StringStats::HasMinMax(stats) && StringStats::GetMinType(stats) == StringStatsType::EXACT_STATS &&
	    StringStats::GetMaxType(stats) == StringStatsType::EXACT_STATS &&
	    StringStats::Min(stats) == StringStats::Max(stats)) {
		constant = Value::BLOB_RAW(StringStats::Min(stats)).WithType(stats.GetType());
		return true;
	}
	return false;
}
} // namespace

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateConstantInputs(ClientContext &context,
                                                                         const BoundFunctionExpression &func,
                                                                         const vector<BaseStatistics> &child_stats) {
	if (func.Function().GetStability() == FunctionStability::VOLATILE || func.GetChildren().empty()) {
		return nullptr;
	}
	// Lambda arguments are not SQL values that can be evaluated independently.
	if (func.Function().HasBindLambdaCallback()) {
		return nullptr;
	}
	vector<Value> values;
	values.reserve(func.GetChildren().size());
	for (idx_t idx = 0; idx < func.GetChildren().size(); ++idx) {
		auto &child = *func.GetChildren()[idx];
		auto &stats = child_stats[idx];
		Value value;
		if (child.IsFoldable()) {
			if (!ExpressionExecutor::TryEvaluateScalar(context, child, value)) {
				return nullptr;
			}
		} else if (!TryInferConstantBounds(stats, value)) {
			return nullptr;
		}
		values.emplace_back(std::move(value));
	}
	Value result;
	if (!TryEvaluateAtConstants(context, func, values, result)) {
		return nullptr;
	}
	return BaseStatistics::FromConstant(result).ToUnique();
}

//! Evaluate `func` at the lo/hi corner of each child's value range to derive output min/max.
//! Decreasing args are swapped so f(lo_args) and f(hi_args) bracket the output range.
unique_ptr<BaseStatistics> StatisticsPropagator::PropagateMonotoneBounds(ClientContext &context,
                                                                         const BoundFunctionExpression &func,
                                                                         const vector<BaseStatistics> &child_stats) {
	if (!func.Function().HasArgProperties() || func.GetChildren().empty()) {
		return nullptr;
	}
	if (func.Function().GetStability() == FunctionStability::VOLATILE) {
		return nullptr;
	}
	const auto result_stats_type = BaseStatistics::GetStatsType(func.GetReturnType());
	if ((result_stats_type != StatisticsType::NUMERIC_STATS && result_stats_type != StatisticsType::BIGNUM_STATS) ||
	    func.GetReturnType().InternalType() == PhysicalType::BOOL) {
		return nullptr;
	}

	vector<Value> lo_args(func.GetChildren().size());
	vector<Value> hi_args(func.GetChildren().size());
	// SPECIAL_HANDLING means the function may produce nulls on non-null inputs (e.g. try_cast).
	bool output_can_have_null = (func.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING);

	for (idx_t i = 0; i < func.GetChildren().size(); i++) {
		auto &child = *func.GetChildren()[i];
		auto &cs = child_stats[i];
		auto &props = func.Function().GetArgProperties(i);

		if (child.IsFoldable()) {
			Value v;
			if (!ExpressionExecutor::TryEvaluateScalar(context, child, v) || v.IsNull()) {
				return nullptr;
			}
			lo_args[i] = v;
			hi_args[i] = std::move(v);
			continue;
		}

		auto m = props.monotonicity;
		if (cs.CanHaveNull()) {
			output_can_have_null = true;
		}
		if ((cs.GetStatsType() != StatisticsType::NUMERIC_STATS && cs.GetStatsType() != StatisticsType::BIGNUM_STATS) ||
		    !HasNumericMinMax(cs)) {
			return nullptr;
		}
		Value lo = NumericMin(cs);
		Value hi = NumericMax(cs);

		if (!IsKnownMonotonic(m)) {
			return nullptr;
		}

		if (m == Monotonicity::CONSTANT) {
			lo_args[i] = lo;
			hi_args[i] = std::move(lo);
			continue;
		}
		if (IsMonotonicIncreasing(m)) {
			lo_args[i] = std::move(lo);
			hi_args[i] = std::move(hi);
		} else {
			D_ASSERT(IsMonotonicDecreasing(m));
			lo_args[i] = std::move(hi);
			hi_args[i] = std::move(lo);
		}
	}

	Value out_lo, out_hi;
	if (!TryEvaluateAtConstants(context, func, lo_args, out_lo) ||
	    !TryEvaluateAtConstants(context, func, hi_args, out_hi)) {
		return nullptr;
	}
	// NaN/NULL at a corner means the input was NaN/NULL (column contains NaN, or year(±infinity)).
	// NaN is excluded even though DuckDB orders it above all other values: negate(NaN) = NaN, which
	// would violate NON_INCREASING if NaN were treated as a valid corner. Bail instead.
	const auto is_unusable = [](const Value &v) {
		if (v.IsNull()) {
			return true;
		}
		switch (v.type().id()) {
		case LogicalTypeId::DOUBLE:
			return Value::IsNan(v.GetValue<double>());
		case LogicalTypeId::FLOAT:
			return Value::IsNan(v.GetValue<float>());
		default:
			return false;
		}
	};
	if (is_unusable(out_lo) || is_unusable(out_hi)) {
		return nullptr;
	}
	if (out_hi < out_lo) {
		throw InternalException("Monotonic arg annotation violated for %s: output min exceeds output max",
		                        func.Function().GetName());
	}

	auto result = BaseStatistics::CreateEmpty(func.GetReturnType());
	SetNumericMin(result, out_lo);
	SetNumericMax(result, out_hi);

	result.Set(StatsInfo::CAN_HAVE_VALID_VALUES);
	if (output_can_have_null) {
		result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
	}
	return result.ToUnique();
}

bool StatisticsPropagator::IsFiniteValue(const Value &value) {
	switch (value.type().id()) {
	case LogicalTypeId::FLOAT:
		return Value::IsFinite(value.GetValue<float>());
	case LogicalTypeId::DOUBLE:
		return Value::IsFinite(value.GetValue<double>());
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return value != Value::Infinity(value.type()) && value != Value::NegativeInfinity(value.type());
	default:
		return true;
	}
}

bool StatisticsPropagator::RangeContainsNegativeInfinity(const Value &lo, const Value &hi) {
	switch (lo.type().id()) {
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS: {
		auto ninfinity = Value::NegativeInfinity(lo.type());
		return lo < hi && lo <= ninfinity && ninfinity <= hi;
	}
	default:
		return false;
	}
}

bool StatisticsPropagator::MonotoneInputsAreFiniteAndConvex(const BoundFunctionExpression &func,
                                                            const vector<BaseStatistics> &child_stats) {
	if (func.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING) {
		return false;
	}
	for (idx_t i = 0; i < func.GetChildren().size(); i++) {
		if (func.GetChildren()[i]->IsFoldable()) {
			continue;
		}
		auto &cs = child_stats[i];
		if (cs.GetStatsType() == StatisticsType::BIGNUM_STATS) {
			if (!BignumStats::HasMinMax(cs)) {
				return false;
			}
			continue;
		}
		if (cs.GetStatsType() != StatisticsType::NUMERIC_STATS || !NumericStats::HasMinMax(cs)) {
			return false;
		}
		auto lo = NumericStats::Min(cs);
		auto hi = NumericStats::Max(cs);
		if (!IsFiniteValue(lo) || !IsFiniteValue(hi) || RangeContainsNegativeInfinity(lo, hi)) {
			return false;
		}
	}
	return true;
}

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateFiniteMonotoneBounds(ClientContext &context,
                                                                               FunctionStatisticsInput &input) {
	// -infinity gives NULL, and it can lie between the bounds of an argument
	for (auto &stats : input.child_stats) {
		if (stats.GetStatsType() == StatisticsType::NUMERIC_STATS && NumericStats::HasMinMax(stats) &&
		    RangeContainsNegativeInfinity(NumericStats::Min(stats), NumericStats::Max(stats))) {
			return nullptr;
		}
	}
	auto result = PropagateMonotoneBounds(context, input.expr, input.child_stats);
	if (result && MonotoneInputsAreFiniteAndConvex(input.expr, input.child_stats)) {
		input.proven_non_throwing = true;
	}
	return result;
}

static bool FunctionLambdaCanThrow(const BoundFunctionExpression &func) {
	if (!func.Function().HasBindLambdaCallback() || !func.BindInfo()) {
		return false;
	}
	auto lambda_expr = func.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
	return lambda_expr && lambda_expr->CanThrow();
}

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundFunctionExpression &func,
                                                                     unique_ptr<Expression> &expr_ptr) {
	if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
		return PropagateBetween(func, expr_ptr);
	}
	if (BoundComparisonExpression::IsComparison(func)) {
		return PropagateComparison(func, expr_ptr);
	}
	vector<BaseStatistics> stats;
	stats.reserve(func.GetChildren().size());
	bool has_unresolved_input = false;
	bool has_all_null_argument = false;
	bool any_child_can_throw = false;
	for (auto &child : func.GetChildrenMutable()) {
		auto stat = PropagateExpression(child);
		any_child_can_throw |= expr_can_throw;
		has_all_null_argument = has_all_null_argument || HasNoValidValue(stat.get());
		// an input whose type depends on an unresolved parameter has no statistics
		if (!child->GetReturnType().IsComplete()) {
			has_unresolved_input = true;
		}
		if (!stat) {
			stats.push_back(BaseStatistics::CreateUnknown(child->GetReturnType()));
		} else {
			stats.push_back(stat->Copy());
		}
	}
	const bool lambda_can_throw = FunctionLambdaCanThrow(func);
	if (has_unresolved_input) {
		expr_can_throw = any_child_can_throw || lambda_can_throw ||
		                 func.Function().GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR;
		return nullptr;
	}
	if (has_all_null_argument && func.GetReturnType().id() == LogicalTypeId::BOOLEAN &&
	    !BoundCastExpression::IsCast(func) &&
	    func.Function().GetNullHandling() == FunctionNullHandling::DEFAULT_NULL_HANDLING &&
	    !func.Function().HasBindLambdaCallback() && IsRemovable(func)) {
		// a predicate with default NULL handling (LIKE, contains, ...) is NULL for every row when an argument holds
		// only NULLs
		expr_ptr = make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
		removed_expressions = true;
		return PropagateExpression(expr_ptr);
	}
	auto constant_stats = PropagateConstantInputs(context, func, stats);
	if (constant_stats) {
		expr_can_throw = any_child_can_throw;
		return constant_stats;
	}
	if (func.Function().HasStatisticsCallback()) {
		FunctionStatisticsInput input(func, func.BindInfoMutable(), stats, &expr_ptr, this);
		auto result = func.Function().GetStatisticsCallback()(context, input);
		if (expr_ptr.get() != &func) {
			expr_can_throw =
			    expr_ptr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ? false : any_child_can_throw;
		} else {
			const bool self_can_throw =
			    !input.proven_non_throwing &&
			    (func.Function().GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR || lambda_can_throw);
			expr_can_throw = any_child_can_throw || self_can_throw;
		}
		return result;
	}
	auto monotone_stats = PropagateMonotoneBounds(context, func, stats);
	const bool self_can_throw =
	    !(monotone_stats && MonotoneInputsAreFiniteAndConvex(func, stats)) &&
	    (func.Function().GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR || lambda_can_throw);
	expr_can_throw = any_child_can_throw || self_can_throw;
	return monotone_stats;
}

} // namespace duckdb
