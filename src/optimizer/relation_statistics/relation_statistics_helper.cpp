#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/function/scalar_function_input.hpp"

#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/list.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/list.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

#include <functional>
#include <math.h>

namespace duckdb {

RelationStats RelationStatisticsHelper::RecursiveReferenceStats(const RelationStats &input, CardinalityValue rows) {
	RelationStats result;
	result.cardinality = rows;
	result.stats_initialized = input.stats_initialized;
	result.table_name = input.table_name;
	for (auto &column : input.columns) {
		result.columns.emplace_back(column.binding, DistinctCount(rows, DistinctCountSource::CARDINALITY), column.name);
	}
	return result;
}

optional<DistinctCount> RelationStatisticsHelper::SelectTotalDomain(const vector<DistinctCount> &domains) {
	optional<DistinctCount> reliable;
	optional<DistinctCount> min_max;
	optional<DistinctCount> fallback;
	for (auto &domain : domains) {
		switch (domain.source) {
		case DistinctCountSource::HLL:
		case DistinctCountSource::EXACT:
			if (!reliable || domain.distinct_count > reliable->distinct_count) {
				reliable = domain;
			}
			break;
		case DistinctCountSource::MIN_MAX:
			if (!min_max || domain.distinct_count > min_max->distinct_count) {
				min_max = domain;
			}
			break;
		case DistinctCountSource::CARDINALITY:
		case DistinctCountSource::COMBINED:
			if (!fallback || domain.distinct_count < fallback->distinct_count) {
				fallback = domain;
			}
			break;
		}
	}
	if (reliable) {
		return reliable;
	}
	if (min_max) {
		return min_max;
	}
	return fallback;
}

idx_t RelationStatisticsHelper::CardinalityFromDouble(double cardinality) {
	if (!(cardinality > 0)) {
		return 0;
	}
	if (cardinality >= static_cast<double>(NumericLimits<idx_t>::Maximum())) {
		return NumericLimits<idx_t>::Maximum();
	}
	return LossyNumericCast<idx_t>(cardinality);
}

template <class T>
static optional_idx SignedRangeCount(const BaseStatistics &stats) {
	auto min_value = NumericStats::Min(stats).GetValueUnsafe<T>();
	auto max_value = NumericStats::Max(stats).GetValueUnsafe<T>();
	if (max_value < min_value) {
		return optional_idx();
	}
	// a full int64 range does not fit in int64_t
	auto span = hugeint_t(static_cast<int64_t>(max_value)) - hugeint_t(static_cast<int64_t>(min_value));
	idx_t count;
	if (!Hugeint::TryCast(span + hugeint_t(1), count)) {
		return optional_idx();
	}
	return optional_idx(count);
}

template <class T>
static optional_idx UnsignedRangeCount(const BaseStatistics &stats) {
	auto min_value = NumericStats::Min(stats).GetValueUnsafe<T>();
	auto max_value = NumericStats::Max(stats).GetValueUnsafe<T>();
	if (max_value < min_value) {
		return optional_idx();
	}
	idx_t span = static_cast<uint64_t>(max_value) - static_cast<uint64_t>(min_value);
	if (span == NumericLimits<idx_t>::Maximum()) {
		return optional_idx();
	}
	return optional_idx(span + 1);
}

static bool SupportsNumericStatsDistinctCount(PhysicalType type) {
	return type == PhysicalType::BOOL || (TypeIsIntegral(type) && GetTypeIdSize(type) <= sizeof(uint64_t));
}

optional_idx RelationStatisticsHelper::NumericStatsDistinctCount(const BaseStatistics &stats) {
	if (stats.GetStatsType() != StatisticsType::NUMERIC_STATS || !NumericStats::HasMinMax(stats)) {
		return optional_idx();
	}
	auto physical_type = stats.GetType().InternalType();
	if (!SupportsNumericStatsDistinctCount(physical_type)) {
		return optional_idx();
	}
	switch (physical_type) {
	case PhysicalType::BOOL:
		return optional_idx(
		    NumericStats::Min(stats).GetValueUnsafe<bool>() == NumericStats::Max(stats).GetValueUnsafe<bool>() ? 1 : 2);
	case PhysicalType::INT8:
		return SignedRangeCount<int8_t>(stats);
	case PhysicalType::INT16:
		return SignedRangeCount<int16_t>(stats);
	case PhysicalType::INT32:
		return SignedRangeCount<int32_t>(stats);
	case PhysicalType::INT64:
		return SignedRangeCount<int64_t>(stats);
	case PhysicalType::UINT8:
		return UnsignedRangeCount<uint8_t>(stats);
	case PhysicalType::UINT16:
		return UnsignedRangeCount<uint16_t>(stats);
	case PhysicalType::UINT32:
		return UnsignedRangeCount<uint32_t>(stats);
	case PhysicalType::UINT64:
		return UnsignedRangeCount<uint64_t>(stats);
	default:
		return optional_idx();
	}
}

static bool MatchesTargetColumn(const Expression &expression, optional<ColumnBinding> target_binding) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return !target_binding || expression.Cast<BoundColumnRefExpression>().Binding() == *target_binding;
	}
	return !target_binding && expression.GetExpressionClass() == ExpressionClass::BOUND_REF;
}

optional_idx RelationStatisticsHelper::EstimateDirectFilterDomain(const Expression &expression,
                                                                  optional<ColumnBinding> target_binding,
                                                                  idx_t maximum_domain) {
	if (BoundComparisonExpression::IsComparison(expression)) {
		auto &comparison = expression.Cast<BoundFunctionExpression>();
		if (comparison.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			return {};
		}
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		optional_ptr<const Expression> constant;
		if (MatchesTargetColumn(left, target_binding)) {
			constant = right;
		} else if (MatchesTargetColumn(right, target_binding)) {
			constant = left;
		}
		if (constant && constant->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		    !constant->Cast<BoundConstantExpression>().GetValue().IsNull()) {
			return optional_idx(MinValue<idx_t>(maximum_domain, 1));
		}
		return {};
	}

	if (expression.GetExpressionType() == ExpressionType::COMPARE_IN &&
	    expression.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
		auto &children = expression.Cast<BoundOperatorExpression>().GetChildren();
		if (children.empty() || !MatchesTargetColumn(*children[0], target_binding)) {
			return {};
		}
		value_set_t constants;
		for (idx_t child_idx = 1; child_idx < children.size(); child_idx++) {
			if (children[child_idx]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return {};
			}
			auto &value = children[child_idx]->Cast<BoundConstantExpression>().GetValue();
			if (!value.IsNull()) {
				constants.insert(value);
			}
		}
		return optional_idx(MinValue<idx_t>(maximum_domain, constants.size()));
	}

	if (expression.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
		return {};
	}
	auto &conjunction = expression.Cast<BoundConjunctionExpression>();
	if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		optional_idx result;
		for (auto &child : conjunction.GetChildren()) {
			auto child_bound = EstimateDirectFilterDomain(*child, target_binding, maximum_domain);
			if (!child_bound.IsValid()) {
				continue;
			}
			result = result.IsValid() ? MinValue(result.GetIndex(), child_bound.GetIndex()) : child_bound;
		}
		return result;
	}
	if (expression.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
		return {};
	}
	idx_t result = 0;
	for (auto &child : conjunction.GetChildren()) {
		auto child_bound = EstimateDirectFilterDomain(*child, target_binding, maximum_domain);
		if (!child_bound.IsValid()) {
			return {};
		}
		if (child_bound.GetIndex() >= maximum_domain - result) {
			return optional_idx(maximum_domain);
		}
		result += child_bound.GetIndex();
	}
	return optional_idx(result);
}

struct ExpressionBinding {
	bool FoundExpression() const {
		return expression;
	}

	bool FoundColumnRef() const {
		return FoundExpression() && expression->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
	}

	optional_ptr<Expression> expression;
	ColumnBinding child_binding;
	bool expression_is_constant = false;
};

static ExpressionBinding GetChildColumnBinding(Expression &expr) {
	ExpressionBinding result;
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		result.expression = expr;
		result.child_binding = expr.Cast<BoundColumnRefExpression>().Binding();
		return result;
	}
	if (expr.IsFoldable()) {
		result.expression = expr;
		result.expression_is_constant = true;
		return result;
	}
	if (expr.IsVolatile()) {
		return result;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](unique_ptr<Expression> &child) {
		if (result.FoundColumnRef()) {
			return;
		}
		auto child_result = GetChildColumnBinding(*child);
		if (child_result.FoundColumnRef()) {
			result = child_result;
		}
	});
	return result;
}

static bool IsMultiColumnExpression(const Expression &expression) {
	column_binding_set_t bindings;
	std::function<void(const Expression &)> collect = [&](const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			bindings.insert(expr.Cast<BoundColumnRefExpression>().Binding());
			return;
		}
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { collect(child); });
	};
	collect(expression);
	return bindings.size() > 1;
}

//! Statistics of a numeric key computed from base columns, like year(ts), derived from the columns' statistics
static unique_ptr<BaseStatistics> DeriveExpressionStats(const Expression &expression,
                                                        const RelationColumnStatsLookup &child_columns,
                                                        ClientContext &context) {
	if (!SupportsNumericStatsDistinctCount(expression.GetReturnType().InternalType())) {
		return nullptr;
	}
	if (expression.IsVolatile()) {
		return nullptr;
	}
	auto expr_copy = expression.Copy();
	vector<BaseStatistics> input_stats;
	column_binding_map_t<idx_t> indexes;
	bool usable = true;
	// column refs become positional refs into input_stats, so the expression's statistics callbacks can run
	std::function<void(unique_ptr<Expression> &)> rewrite = [&](unique_ptr<Expression> &child) {
		if (!usable) {
			return;
		}
		if (child->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &ref = child->Cast<BoundColumnRefExpression>();
			auto entry = indexes.find(ref.Binding());
			if (entry == indexes.end()) {
				auto column = child_columns.Find(ref.Binding());
				if (!column || !column->base_stats) {
					usable = false;
					return;
				}
				auto index = input_stats.size();
				indexes.emplace(ref.Binding(), index);
				input_stats.push_back(column->base_stats->Copy());
				child = make_uniq<BoundReferenceExpression>(ref.GetReturnType(), index);
			} else {
				child = make_uniq<BoundReferenceExpression>(ref.GetReturnType(), entry->second);
			}
			return;
		}
		ExpressionIterator::EnumerateChildren(*child, rewrite);
	};
	ExpressionIterator::EnumerateChildren(*expr_copy, rewrite);
	if (!usable || input_stats.empty()) {
		return nullptr;
	}
	return ExpressionFilter::TryGetExpressionStatistics(
	    context, *expr_copy, array_ptr<const BaseStatistics>(input_stats.data(), input_stats.size()));
}

//! Number of values a key computed from base columns can take, from its derived range
static optional_idx DeriveExpressionDomain(const Expression &expression, const RelationColumnStatsLookup &child_columns,
                                           ClientContext &context) {
	auto derived = DeriveExpressionStats(expression, child_columns, context);
	if (!derived) {
		return optional_idx();
	}
	return RelationStatisticsHelper::NumericStatsDistinctCount(*derived);
}

static bool TypeIsResolved(const LogicalType &type) {
	return !TypeVisitor::Contains(type, [](const LogicalType &entry) {
		return entry.id() == LogicalTypeId::UNKNOWN || entry.id() == LogicalTypeId::ANY;
	});
}

bool RelationStatisticsHelper::ExpressionTypesResolved(const Expression &expr) {
	if (!TypeIsResolved(expr.GetReturnType())) {
		return false;
	}
	bool resolved = true;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!TypeIsResolved(child.GetReturnType())) {
			resolved = false;
		}
	});
	return resolved;
}

shared_ptr<BaseStatistics> RelationStatisticsHelper::DeriveListStats(Expression &expr,
                                                                     const RelationColumnStatsLookup &columns,
                                                                     ClientContext &context) {
	// Keep cardinality-based plan changes away from list expressions with observable evaluation.
	if (expr.IsVolatile()) {
		return nullptr;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto column = columns.Find(expr.Cast<BoundColumnRefExpression>().Binding());
		return column ? column->list_stats : nullptr;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	    expr.GetReturnType().id() == LogicalTypeId::LIST) {
		auto &value = expr.Cast<BoundConstantExpression>().GetValue();
		auto stats = ListStats::CreateUnknown(expr.GetReturnType());
		if (value.IsNull()) {
			stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
		} else {
			const auto width = ListValue::GetChildren(value).size();
			ListStats::SetLengthBounds(stats, width, width);
			stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
		}
		return make_shared_ptr<BaseStatistics>(std::move(stats));
	}
	if (expr.GetReturnType().id() == LogicalTypeId::LIST && BoundCastExpression::IsCast(expr)) {
		auto &child = BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
		if (child.GetReturnType().id() == LogicalTypeId::ARRAY) {
			optional_ptr<const BaseStatistics> source_stats;
			if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				auto column = columns.Find(child.Cast<BoundColumnRefExpression>().Binding());
				if (column) {
					source_stats = column->base_stats.get();
				}
			}
			return shared_ptr<BaseStatistics>(DeriveArrayToListStats(expr, source_stats, context).release());
		}
	}
	// callbacks run outside the statistics propagator (expr_ptr is null): keep to LIST-returning functions,
	// e.g. list_sort forwards its input statistics unchanged
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    expr.GetReturnType().id() != LogicalTypeId::LIST) {
		return nullptr;
	}
	auto &bound_function = expr.Cast<BoundFunctionExpression>();
	if (!bound_function.Function().HasStatisticsCallback() || !ExpressionTypesResolved(expr)) {
		return nullptr;
	}
	vector<BaseStatistics> callback_child_stats;
	for (auto &function_child : bound_function.GetChildren()) {
		if (function_child->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
			// the statistics of a lambda are those of its captures
			auto &lambda = function_child->Cast<BoundLambdaExpression>();
			vector<unique_ptr<BaseStatistics>> capture_stats;
			for (auto &capture : lambda.CapturesMutable()) {
				auto capture_stat = DeriveListStats(*capture, columns, context);
				capture_stats.push_back(capture_stat ? capture_stat->ToUnique() : nullptr);
			}
			auto lambda_stats = LambdaFunctions::CreateCaptureStats(lambda, std::move(capture_stats));
			callback_child_stats.push_back(lambda_stats ? lambda_stats->Copy()
			                                            : BaseStatistics::CreateUnknown(lambda.GetReturnType()));
			continue;
		}
		auto child_stats = DeriveListStats(*function_child, columns, context);
		callback_child_stats.push_back(child_stats ? child_stats->Copy()
		                                           : BaseStatistics::CreateUnknown(function_child->GetReturnType()));
	}
	// a shared copy: a callback that writes its bind data detaches it instead of mutating the plan
	auto callback_bind_data = bound_function.BindInfo();
	FunctionStatisticsInput callback_input(bound_function, callback_bind_data, callback_child_stats, nullptr);
	auto callback_stats = bound_function.Function().GetStatisticsCallback()(context, callback_input);
	if (!callback_stats || callback_stats->GetStatsType() != StatisticsType::LIST_STATS) {
		return nullptr;
	}
	return shared_ptr<BaseStatistics>(callback_stats.release());
}

//! Caps a key's domains by its derived range, keeping HLL/EXACT sources, which SelectTotalDomain ranks above MIN_MAX
static void CapDomainsByRange(DistinctCount &total_domain, DistinctCount &current_domain, idx_t range) {
	auto range_count = CardinalityValue(range);
	if (range_count < total_domain.distinct_count) {
		auto source = total_domain.source == DistinctCountSource::CARDINALITY ? DistinctCountSource::MIN_MAX
		                                                                      : total_domain.source;
		total_domain = DistinctCount(range_count, source);
	}
	current_domain.distinct_count = MinValue(current_domain.distinct_count, range_count);
}

//! Distinct counts of INTERVAL, FLOAT and DOUBLE values fold values that differ (month and day fields, NaN payloads),
//! and a VARIANT can hold such a value
static bool CountsFoldedValues(const LogicalType &type) {
	return !BoundComparisonExpression::EqualityPreservesValueRepresentation(type);
}

//! Whether the key is a chain of functions monotone in each argument, so equal inputs give equal keys
static bool ReadsColumnsThroughMonotoneFunctions(const Expression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF || expression.IsFoldable()) {
		return true;
	}
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expression.Cast<BoundFunctionExpression>();
	auto &children = function.GetChildren();
	for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
		if (children[child_idx]->IsFoldable()) {
			continue;
		}
		if (!IsKnownMonotonic(function.Function().GetArgProperties(child_idx).monotonicity) ||
		    !ReadsColumnsThroughMonotoneFunctions(*children[child_idx])) {
			return false;
		}
	}
	return true;
}

//! Whether a key maps distinct input values to distinct values, through strictly monotone functions and casts that
//! keep equality
static bool KeepsInputValuesApart(const Expression &expression, ClientContext &context) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF || expression.IsFoldable()) {
		return true;
	}
	if (BoundCastExpression::IsCast(expression)) {
		auto &cast = expression.Cast<BoundFunctionExpression>();
		return RelationProperties::CastKeepsValuesApart(cast, context) &&
		       KeepsInputValuesApart(BoundCastExpression::Child(cast), context);
	}
	// strictness holds the other arguments constant, and only integer arithmetic is exact
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    !expression.GetReturnType().IsIntegral()) {
		return false;
	}
	auto &function = expression.Cast<BoundFunctionExpression>();
	// monotonicity says nothing about the inputs a function with special NULL handling maps to NULL
	if (function.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING) {
		return false;
	}
	auto &children = function.GetChildren();
	optional_idx varying_child;
	for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
		if (children[child_idx]->IsFoldable()) {
			continue;
		}
		if (varying_child.IsValid()) {
			return false;
		}
		varying_child = child_idx;
	}
	if (!varying_child.IsValid()) {
		return true;
	}
	auto child_idx = varying_child.GetIndex();
	return IsStrict(function.Function().GetArgProperties(child_idx).monotonicity) &&
	       KeepsInputValuesApart(*children[child_idx], context);
}

optional<ExpressionDomain>
RelationStatisticsHelper::ExtractGroupKeyDomain(Expression &expression, const RelationColumnStatsLookup &child_columns,
                                                CardinalityValue cardinality, ClientContext &context) {
	auto expression_binding = GetChildColumnBinding(expression);
	DistinctCount distinct_count(cardinality, DistinctCountSource::CARDINALITY);
	auto current_domain = distinct_count;
	SemiAntiJoinDomainEvidence semi_anti_join_domain_evidence;
	optional_ptr<const RelationColumnStats> input_column;
	bool has_known_domain = false;
	bool keeps_input_values = true;
	optional_ptr<const RelationColumnStats> child_column;
	if (expression_binding.FoundColumnRef()) {
		child_column = child_columns.Find(expression_binding.child_binding);
	}
	auto is_column = expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
	if (is_column && !child_column) {
		return {};
	}
	// a computed key over a column without statistics has no domain
	if (child_column) {
		// a computed key can turn a NULL input into a group the input's count leaves out
		auto input_can_be_null = !child_column->base_stats || child_column->base_stats->CanHaveNull();
		// a counted value can stand for several values that year(v) or a cast to BIT tell apart
		auto splits_input_values = CountsFoldedValues(expression_binding.expression->GetReturnType()) &&
		                           !ReadsColumnsThroughMonotoneFunctions(expression);
		// a count that is only the input's row count, or a range at least as wide, says nothing about the key's values
		auto &input_domain = child_column->total_domain;
		auto has_input_count = input_domain.IsObserved() ||
		                       (input_domain.CanEstimateCoverage() && input_domain.distinct_count < cardinality);
		auto reads_key_values = !input_can_be_null && !splits_input_values && !IsMultiColumnExpression(expression);
		if (is_column) {
			input_column = child_column;
			has_known_domain = true;
			distinct_count = child_column->total_domain;
			current_domain = child_column->current_domain;
			semi_anti_join_domain_evidence = child_column->semi_anti_join_domain_evidence;
		} else if (reads_key_values) {
			// a range counts non-NULL values, so it caps only a key that cannot be NULL
			auto key_stats = DeriveExpressionStats(expression, child_columns, context);
			auto bound =
			    key_stats && !key_stats->CanHaveNull() ? NumericStatsDistinctCount(*key_stats) : optional_idx();
			// without the input's count, a range narrower than the rows still counts the key's values
			auto has_key_range = bound.IsValid() && CardinalityValue(bound.GetIndex()) < cardinality;
			if (has_input_count || has_key_range) {
				input_column = child_column;
				has_known_domain = true;
				distinct_count = child_column->total_domain;
				current_domain = child_column->current_domain;
				keeps_input_values = KeepsInputValuesApart(expression, context);
				if (bound.IsValid()) {
					CapDomainsByRange(distinct_count, current_domain, bound.GetIndex());
				}
			}
		}
	}
	auto group_count = current_domain;
	if (expression_binding.expression_is_constant) {
		// a constant key forms one group, but a single value is no join domain for the keys it is compared with
		has_known_domain = true;
		group_count = DistinctCount(MinValue(cardinality, CardinalityValue(1)), DistinctCountSource::EXACT);
	}
	return ExpressionDomain {distinct_count,    current_domain, semi_anti_join_domain_evidence,
	                         group_count,       input_column,   has_known_domain,
	                         keeps_input_values};
}

optional<RelationStats> RelationStatisticsHelper::ExtractProjectionStats(LogicalProjection &projection,
                                                                         const RelationStats &child_stats,
                                                                         ClientContext &context) {
	RelationStats result;
	result.cardinality = child_stats.cardinality;
	result.max_cardinality = child_stats.max_cardinality;
	result.row_retention = child_stats.row_retention;
	result.table_name = Identifier(projection.GetName());
	result.stats_initialized = true;
	auto bindings = projection.GetColumnBindings();
	D_ASSERT(bindings.size() == projection.expressions.size());
	RelationColumnStatsLookup child_columns(child_stats);
	for (idx_t expression_idx = 0; expression_idx < projection.expressions.size(); expression_idx++) {
		auto &expression = *projection.expressions[expression_idx];
		auto expression_binding = GetChildColumnBinding(expression);
		DistinctCount distinct_count(result.cardinality, DistinctCountSource::CARDINALITY);
		SemiAntiJoinDomainEvidence semi_anti_join_domain_evidence;
		optional_ptr<const RelationColumnStats> child_column;
		if (expression_binding.expression_is_constant) {
			distinct_count =
			    DistinctCount(MinValue(result.cardinality, CardinalityValue(1)), DistinctCountSource::EXACT);
		} else if (expression_binding.FoundColumnRef()) {
			child_column = child_columns.Find(expression_binding.child_binding);
			if (!child_column) {
				return {};
			}
			distinct_count = child_column->total_domain;
		}
		auto current_domain = distinct_count;
		if (child_column) {
			current_domain = child_column->current_domain;
			if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				semi_anti_join_domain_evidence = child_column->semi_anti_join_domain_evidence;
			} else {
				// cap a derived key (cast or function) by the range of the expression
				auto bound = DeriveExpressionDomain(expression, child_columns, context);
				if (bound.IsValid()) {
					CapDomainsByRange(distinct_count, current_domain, bound.GetIndex());
				} else if (IsMultiColumnExpression(expression)) {
					// no expression-derived bound and multiple input columns (e.g. COALESCE after
					// a LEFT join drops base_stats): the single-column estimate is unreliable,
					// fall back to the projection cardinality
					distinct_count = DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY);
					current_domain = distinct_count;
				}
			}
		}
		// a name would render the expression as SQL, which can cost more than running the query
		result.columns.emplace_back(bindings[expression_idx], distinct_count, current_domain, Identifier(),
		                            semi_anti_join_domain_evidence);
		if (child_column && expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			// keep base stats for a projection on top of this one
			result.columns.back().base_stats = child_column->base_stats;
		}
		result.columns.back().list_stats = DeriveListStats(expression, child_columns, context);
		if (child_column && expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		    expression.Cast<BoundColumnRefExpression>().Depth() == 0) {
			result.columns.back().value_bounds = child_column->value_bounds;
		}
	}
	result.Verify(bindings);
	return result;
}

//! Scale the total list lengths of every list level by the row-duplication factor.
//! Duplicating rows leaves the per-list length bounds unchanged.
static bool ScaleListTotals(BaseStatistics &stats, CardinalityValue factor) {
	bool scaled_any = false;
	if (stats.GetStatsType() == StatisticsType::LIST_STATS) {
		auto element_count = ListStats::TotalListLength(stats);
		if (element_count.IsValid()) {
			auto length_data = ListStats::GetLengthData(stats);
			length_data.has_total_list_length = true;
			length_data.total_list_length = (CardinalityValue(element_count.GetIndex()) * factor).GetIndex();
			ListStats::SetLengthData(stats, length_data);
			scaled_any = true;
		}
		scaled_any = ScaleListTotals(ListStats::GetChildStats(stats), factor) || scaled_any;
	}
	return scaled_any;
}

shared_ptr<BaseStatistics> RelationStatisticsHelper::ScaleListStats(const shared_ptr<BaseStatistics> &list_stats,
                                                                    CardinalityValue source_cardinality,
                                                                    CardinalityValue result_cardinality) {
	if (!list_stats || result_cardinality <= source_cardinality || source_cardinality.IsZero()) {
		// keep the source totals when rows are removed: the overestimate protects against degenerate seeds
		return list_stats;
	}
	// the rows holding the lists are duplicated: scale the element totals of every nesting level along
	auto rescaled = list_stats->ToUnique();
	if (!ScaleListTotals(*rescaled, result_cardinality / source_cardinality)) {
		return list_stats;
	}
	return shared_ptr<BaseStatistics>(rescaled.release());
}

CardinalityValue RelationStatisticsHelper::EstimateDistinctCardinality(const vector<DistinctCount> &distinct_counts,
                                                                       CardinalityValue input_cardinality) {
	if (distinct_counts.empty()) {
		return input_cardinality / 2;
	}
	if (distinct_counts.size() == 1) {
		return MinValue(distinct_counts[0].distinct_count, input_cardinality);
	}
	CardinalityValue product(1);
	CardinalityValue largest_domain(0);
	idx_t varying_groups = 0;
	for (auto &distinct_count : distinct_counts) {
		auto domain = distinct_count.distinct_count.IsZero() ? CardinalityValue(1) : distinct_count.distinct_count;
		product *= domain;
		largest_domain = MaxValue(largest_domain, distinct_count.distinct_count);
		if (domain != 1 && varying_groups++ > 0) {
			product *= CardinalityValue(0.95);
		}
	}
	if (varying_groups <= 1) {
		return MinValue(largest_domain, input_cardinality);
	}
	const auto load = (input_cardinality / product).GetDouble();
	const auto multiplier = -expm1(-load);
	// The small-load limit retains input rows even below double's exponent range.
	const auto estimate = multiplier == 0 ? input_cardinality : product * CardinalityValue(multiplier);
	return MinValue(MaxValue(estimate, largest_domain), input_cardinality);
}

DistinctCount RelationStatisticsHelper::EstimateCurrentDomain(const DistinctCount &current_domain,
                                                              CardinalityValue input_cardinality,
                                                              CardinalityValue output_cardinality) {
	auto count = MinValue(current_domain.distinct_count, input_cardinality);
	if (count == 0 || output_cardinality == 0 || input_cardinality == 0) {
		return DistinctCount(0, DistinctCountSource::CARDINALITY);
	}
	if (output_cardinality >= input_cardinality) {
		return DistinctCount(count, current_domain.source);
	}
	if (count == input_cardinality) {
		// The uniform model has multiplicity one, so its retained-domain point equals the retained rows.
		// Avoid a logarithm/exponential round trip; this estimate does not establish uniqueness.
		return DistinctCount(output_cardinality, DistinctCountSource::CARDINALITY);
	}

	const auto row_survival = (output_cardinality / input_cardinality).GetDouble();
	// Rearrange multiplicity * -log1p(-survival) to avoid infinity * zero.
	const auto correction = row_survival == 0 ? 1.0 : -log1p(-row_survival) / row_survival;
	CardinalityValue estimate;
	if (!std::isfinite(correction)) {
		estimate = count;
	} else {
		auto load = (output_cardinality / count * CardinalityValue(correction)).GetDouble();
		auto fraction = -expm1(-load);
		estimate = fraction == 0 ? output_cardinality : count * CardinalityValue(fraction);
	}
	return DistinctCount(MinValue(MinValue(estimate, output_cardinality), count), DistinctCountSource::CARDINALITY);
}

void RelationStatisticsHelper::ApplyCardinality(RelationStats &stats, CardinalityValue output_cardinality) {
	if (stats.max_cardinality.IsValid()) {
		output_cardinality = MinValue(output_cardinality, CardinalityValue(stats.max_cardinality.GetIndex()));
	}
	const auto input_cardinality = stats.cardinality;
	for (auto &column : stats.columns) {
		column.current_domain = EstimateCurrentDomain(column.current_domain, input_cardinality, output_cardinality);
		column.current_domain.distinct_count =
		    MinValue(column.current_domain.distinct_count, column.total_domain.distinct_count);
	}
	if (input_cardinality > 0 && output_cardinality < input_cardinality) {
		stats.row_retention *= output_cardinality / input_cardinality;
	}
	stats.cardinality = output_cardinality;
}

optional_idx RelationStatisticsHelper::AddCardinalityBounds(optional_idx left, optional_idx right) {
	idx_t result;
	if (!left.IsValid() || !right.IsValid() || !TryAddOperator::Operation(left.GetIndex(), right.GetIndex(), result)) {
		return {};
	}
	return optional_idx(result);
}

unique_ptr<BaseStatistics>
RelationStatisticsHelper::DeriveArrayToListStats(Expression &expr, optional_ptr<const BaseStatistics> source_stats,
                                                 ClientContext &context) {
	if (expr.GetReturnType().id() != LogicalTypeId::LIST || !BoundCastExpression::IsCast(expr)) {
		return nullptr;
	}
	auto &child = BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
	auto &type = child.GetReturnType();
	if (type.id() != LogicalTypeId::ARRAY || ArrayType::IsAnySize(type)) {
		return nullptr;
	}
	auto input = source_stats ? source_stats->Copy() : BaseStatistics::CreateUnknown(type);
	if (!source_stats && child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		auto &value = child.Cast<BoundConstantExpression>().GetValue();
		input.Set(value.IsNull() ? StatsInfo::CANNOT_HAVE_VALID_VALUES : StatsInfo::CANNOT_HAVE_NULL_VALUES);
	}
	// A statistics callback may update bind data, so run it on a scratch expression.
	auto scratch = expr.Copy();
	return BoundCastExpression::PropagateStatistics(scratch->Cast<BoundFunctionExpression>(), input, context);
}

UnnestWidth RelationStatisticsHelper::GetUnnestWidth(const LogicalType &type,
                                                     optional_ptr<const BaseStatistics> stats) {
	if (type.id() == LogicalTypeId::SQLNULL || (stats && !stats->CanHaveNoNull())) {
		return {0, optional_idx(0)};
	}
	const bool non_null = stats && !stats->CanHaveNull();
	if (type.id() == LogicalTypeId::ARRAY && !ArrayType::IsAnySize(type)) {
		const auto length = ArrayType::GetSize(type);
		return {non_null ? length : 0, optional_idx(length)};
	}
	if (stats && stats->GetStatsType() == StatisticsType::LIST_STATS) {
		const auto minimum = ListStats::MinListLength(*stats);
		return {non_null && minimum.IsValid() ? minimum.GetIndex() : 0, ListStats::MaxListLength(*stats)};
	}
	return {0, {}};
}

optional_idx UnnestWidth::Exact() const {
	return maximum == optional_idx(minimum) ? maximum : optional_idx();
}

void UnnestWidth::ZipWith(const UnnestWidth &other) {
	minimum = MaxValue(minimum, other.minimum);
	maximum = maximum.IsValid() && other.maximum.IsValid()
	              ? optional_idx(MaxValue(maximum.GetIndex(), other.maximum.GetIndex()))
	              : optional_idx();
}

optional_idx RelationStatisticsHelper::MultiplyCardinalityBounds(optional_idx left, optional_idx right) {
	if ((left.IsValid() && left.GetIndex() == 0) || (right.IsValid() && right.GetIndex() == 0)) {
		return optional_idx(0);
	}
	idx_t result;
	if (!left.IsValid() || !right.IsValid() ||
	    !TryMultiplyOperator::Operation(left.GetIndex(), right.GetIndex(), result)) {
		return {};
	}
	return optional_idx(result);
}

optional_idx RelationStatisticsHelper::JoinCardinalityBound(JoinType type, optional_idx left, optional_idx right) {
	switch (type) {
	case JoinType::RIGHT:
		return JoinCardinalityBound(JoinType::LEFT, right, left);
	case JoinType::RIGHT_SEMI:
		return JoinCardinalityBound(JoinType::SEMI, right, left);
	case JoinType::RIGHT_ANTI:
		return right;
	case JoinType::SEMI:
		return right.IsValid() && right.GetIndex() == 0 ? optional_idx(0) : left;
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		return left;
	case JoinType::INNER:
		return MultiplyCardinalityBounds(left, right);
	case JoinType::LEFT:
		if (right.IsValid() && right.GetIndex() == 0) {
			return left;
		}
		return AddCardinalityBounds(MultiplyCardinalityBounds(left, right), left);
	case JoinType::OUTER:
		if (left.IsValid() && left.GetIndex() == 0) {
			return right;
		}
		if (right.IsValid() && right.GetIndex() == 0) {
			return left;
		}
		return AddCardinalityBounds(AddCardinalityBounds(MultiplyCardinalityBounds(left, right), left), right);
	default:
		return {};
	}
}

SemiAntiJoinCardinalityEstimate
RelationStatisticsHelper::EstimateSemiAntiJoinFallback(CardinalityValue preserved_cardinality,
                                                       CardinalityValue rhs_cardinality, JoinType join_type) {
	return {EstimateSemiAntiJoinFallbackCardinality(preserved_cardinality, rhs_cardinality, join_type), false};
}

static constexpr double MAX_BASE_CARDINALITY_TO_DOMAIN_RATIO = 8;

SemiAntiJoinCardinalityEstimate RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(
    CardinalityValue preserved_cardinality, CardinalityValue rhs_cardinality, CardinalityValue rhs_row_retention,
    JoinType join_type, const vector<SemiAntiJoinDomain> &domains, bool has_residual) {
	auto fallback = EstimateSemiAntiJoinFallback(preserved_cardinality, rhs_cardinality, join_type);
	if (preserved_cardinality <= 0 || rhs_cardinality == 0 || has_residual || domains.empty()) {
		return fallback;
	}

	CardinalityValue match_fraction(1);
	CardinalityValue strongest_fraction(1);
	CardinalityValue strongest_total_domain(0);
	CardinalityValue maximum_total_domain(0);
	column_binding_set_t preserved_bindings;
	column_binding_set_t rhs_bindings;
	for (auto &domain : domains) {
		if (domain.total_domain == 0) {
			return fallback;
		}
		auto fraction = MinValue(CardinalityValue(1), domain.rhs_current_domain / domain.total_domain);
		match_fraction *= fraction;
		if (fraction < strongest_fraction) {
			strongest_fraction = fraction;
			strongest_total_domain = domain.total_domain;
		}
		maximum_total_domain = MaxValue(maximum_total_domain, domain.total_domain);
		preserved_bindings.insert(domain.preserved_binding);
		rhs_bindings.insert(domain.rhs_binding);
	}
	if (domains.size() >= 2 && preserved_bindings.size() >= 2 && rhs_bindings.size() >= 2 && maximum_total_domain > 0) {
		auto retention = MinValue(rhs_row_retention, CardinalityValue(1));
		auto rhs_base_cardinality = retention > 0 ? rhs_cardinality / retention : rhs_cardinality;
		if (rhs_base_cardinality <= maximum_total_domain * CardinalityValue(MAX_BASE_CARDINALITY_TO_DOMAIN_RATIO) &&
		    (strongest_total_domain == 0 || strongest_total_domain <= rhs_base_cardinality)) {
			match_fraction = MaxValue(match_fraction, MinValue(strongest_fraction, retention));
		}
	}
	match_fraction = MinValue(match_fraction, CardinalityValue(1));
	auto is_anti = join_type == JoinType::ANTI || join_type == JoinType::RIGHT_ANTI;
	auto selectivity = is_anti ? CardinalityValue(1) - match_fraction : match_fraction;
	return {preserved_cardinality * selectivity, true};
}

optional<RelationStats> RelationStatisticsHelper::ExtractWindowStats(LogicalWindow &window,
                                                                     const RelationStats &child_stats) {
	RelationStats result;
	result.cardinality = child_stats.cardinality;
	result.max_cardinality = child_stats.max_cardinality;
	result.row_retention = child_stats.row_retention;
	result.table_name = Identifier(window.GetName());
	result.stats_initialized = true;
	RelationColumnStatsLookup child_columns(child_stats);
	for (auto &binding : window.GetColumnBindings()) {
		auto child_column = child_columns.Find(binding);
		if (child_column) {
			result.columns.emplace_back(binding, child_column->total_domain, child_column->current_domain,
			                            child_column->name, child_column->semi_anti_join_domain_evidence);
			if (child_column->base_stats && child_column->base_stats->GetStatsType() == StatisticsType::LIST_STATS) {
				result.columns.back().base_stats = child_column->base_stats;
			}
			result.columns.back().list_stats = child_column->list_stats;
		} else if (binding.table_index == window.window_index) {
			result.columns.emplace_back(binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
			                            Identifier("window"));
		} else {
			return {};
		}
	}
	result.Verify(window.GetColumnBindings());
	return result;
}

optional<RelationStats> RelationStatisticsHelper::ExtractLimitStats(LogicalLimit &limit,
                                                                    const RelationStats &child_stats) {
	auto result = ProjectOutputStats(child_stats, limit);
	if (!result) {
		return {};
	}
	auto available_cardinality = child_stats.cardinality;
	if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		auto offset = limit.offset_val.GetConstantValue();
		available_cardinality = available_cardinality - CardinalityValue(offset);
		if (result->max_cardinality.IsValid()) {
			auto maximum = result->max_cardinality.GetIndex();
			result->max_cardinality = optional_idx(offset >= maximum ? 0 : maximum - offset);
		}
	}
	auto cardinality = available_cardinality;
	switch (limit.limit_val.Type()) {
	case LimitNodeType::CONSTANT_VALUE:
		cardinality = MinValue(cardinality, CardinalityValue(limit.limit_val.GetConstantValue()));
		result->max_cardinality =
		    optional_idx(result->max_cardinality.IsValid()
		                     ? MinValue(result->max_cardinality.GetIndex(), limit.limit_val.GetConstantValue())
		                     : limit.limit_val.GetConstantValue());
		break;
	case LimitNodeType::CONSTANT_PERCENTAGE: {
		auto percentage = limit.limit_val.GetConstantPercentage();
		auto percentage_cardinality = child_stats.cardinality;
		if (percentage < 100) {
			percentage_cardinality = child_stats.cardinality * CardinalityValue(percentage / 100.0);
			if (percentage == 0) {
				result->max_cardinality = optional_idx(0);
			}
		}
		cardinality = MinValue(cardinality, percentage_cardinality);
		break;
	}
	default:
		break;
	}
	// LIMIT also bounds existing membership support; it does not establish coverage for other columns.
	if (result->max_cardinality.IsValid()) {
		for (auto &column : result->columns) {
			if (column.semi_anti_join_domain_evidence.GetDomainBound().IsValid()) {
				column.semi_anti_join_domain_evidence.TightenDomainBound(result->max_cardinality.GetIndex());
			}
		}
	}
	ApplyCardinality(*result, cardinality);
	return result;
}

RelationStats RelationStatisticsHelper::ExtractEmptyResultStats(LogicalEmptyResult &empty) {
	RelationStats result;
	result.cardinality = 0;
	result.max_cardinality = optional_idx(0);
	result.table_name = Identifier(empty.GetName());
	result.stats_initialized = true;
	for (auto &binding : empty.GetColumnBindings()) {
		result.columns.emplace_back(binding, DistinctCount(0, DistinctCountSource::CARDINALITY),
		                            Identifier("empty_result_column"));
	}
	result.Verify(empty.GetColumnBindings());
	return result;
}

optional<RelationStats> RelationStatisticsHelper::ProjectOutputStats(const RelationStats &stats, LogicalOperator &op) {
	if (!stats.stats_initialized) {
		return {};
	}
	return ProjectOutputStats(stats, op.GetColumnBindings());
}

optional<RelationStats> RelationStatisticsHelper::ProjectOutputStats(const RelationStats &stats,
                                                                     const vector<ColumnBinding> &bindings) {
	if (!stats.stats_initialized) {
		return {};
	}
	RelationStats result;
	result.cardinality = stats.cardinality;
	result.max_cardinality = stats.max_cardinality;
	result.row_retention = stats.row_retention;
	result.stats_initialized = true;
	result.table_name = stats.table_name;
	RelationColumnStatsLookup lookup(stats);
	for (auto &binding : bindings) {
		auto column = lookup.Find(binding);
		if (!column) {
			return {};
		}
		result.columns.push_back(*column);
	}
	result.Verify(bindings);
	return result;
}

optional<RelationStats> RelationStatisticsHelper::RebindOutputStats(const RelationStats &stats, LogicalOperator &op) {
	auto bindings = op.GetColumnBindings();
	if (!stats.stats_initialized || bindings.size() != stats.columns.size()) {
		return {};
	}
	auto result = stats;
	for (idx_t column_idx = 0; column_idx < bindings.size(); column_idx++) {
		result.columns[column_idx].binding = bindings[column_idx];
	}
	result.Verify(bindings);
	return result;
}

} // namespace duckdb
