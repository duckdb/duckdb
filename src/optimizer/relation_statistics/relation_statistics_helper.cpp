#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

#include "duckdb/common/types/value_map.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/optimizer/distinctness.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/list.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/operator/list.hpp"

#include <math.h>

namespace duckdb {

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

optional<RelationStats> RelationStatisticsHelper::ExtractProjectionStats(LogicalProjection &projection,
                                                                         const RelationStats &child_stats) {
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
			}
		}
		// a name would render the expression as SQL, which can cost more than running the query
		result.columns.emplace_back(bindings[expression_idx], distinct_count, current_domain, Identifier(),
		                            semi_anti_join_domain_evidence);
	}
	result.Verify(bindings);
	return result;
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

optional<TupleDomainRestrictionEstimate>
RelationStatisticsHelper::EstimateTupleDomainRestriction(LogicalComparisonJoin &restriction, const RelationStats &input,
                                                         const RelationStats &keys, RelationStatsExtractor &extractor) {
	D_ASSERT(restriction.join_type == JoinType::SEMI && restriction.conditions.size() > 1);
	if (input.cardinality == 0 || keys.cardinality == 0) {
		return TupleDomainRestrictionEstimate {0, 0};
	}
	if (!(input.row_retention > 0 && input.row_retention <= 1 && keys.row_retention > 0 && keys.row_retention <= 1)) {
		return {};
	}
	vector<idx_t> input_columns;
	vector<idx_t> key_columns;
	vector<DistinctCount> total_domains;
	CardinalityValue marginal_fraction(1);
	for (auto &condition : restriction.conditions) {
		D_ASSERT(condition.IsComparison());
		auto input_index = input.FindColumn(condition.GetLHS().Cast<BoundColumnRefExpression>().Binding());
		auto key_index = keys.FindColumn(condition.GetRHS().Cast<BoundColumnRefExpression>().Binding());
		if (!input_index.IsValid() || !key_index.IsValid()) {
			return {};
		}
		auto &input_column = input.columns[input_index.GetIndex()];
		auto &key_column = keys.columns[key_index.GetIndex()];
		auto total = SelectTotalDomain({input_column.total_domain, key_column.total_domain});
		if (!total || !total->CanEstimateCoverage() || total->distinct_count == 0) {
			return {};
		}
		auto supported = key_column.GetSupportedSemiAntiDomainSize();
		if (supported) {
			marginal_fraction = MinValue(marginal_fraction, *supported / total->distinct_count);
		}
		input_columns.push_back(input_index.GetIndex());
		key_columns.push_back(key_index.GetIndex());
		total_domains.push_back(*total);
	}
	auto input_groups = EstimateGroupCardinality(*restriction.children[0], input, std::move(input_columns), extractor);
	auto key_groups = EstimateGroupCardinality(*restriction.children[1], keys, std::move(key_columns), extractor);
	// The total tuple domain predates filters; only current tuple counts are capped by current rows.
	auto source_rows = MaxValue(input.cardinality / input.row_retention, keys.cardinality / keys.row_retention);
	auto total_groups = EstimateDistinctCardinality(total_domains, source_rows);
	if (total_groups == 0) {
		return {};
	}
	auto fraction = MinValue(marginal_fraction, key_groups / total_groups);
	auto rows = input.cardinality * fraction;
	// Full marginal domains need not cover every tuple, e.g. a diagonal against a Cartesian input.
	auto groups = MinValue(rows, MinValue(input_groups, key_groups));
	return TupleDomainRestrictionEstimate {rows.GetDouble(), groups.GetDouble()};
}

static bool TryMapProjectionGroups(LogicalOperator &op, vector<idx_t> &groups) {
	auto child_bindings = op.children[0]->GetColumnBindings();
	column_binding_map_t<idx_t> child_indexes;
	child_indexes.reserve(child_bindings.size());
	for (idx_t i = 0; i < child_bindings.size(); i++) {
		child_indexes.emplace(child_bindings[i], i);
	}
	vector<idx_t> mapped;
	mapped.reserve(groups.size());
	for (auto index : groups) {
		if (index >= op.expressions.size()) {
			return false;
		}
		auto &expr = *op.expressions[index];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
		auto &column = expr.Cast<BoundColumnRefExpression>();
		auto match = child_indexes.find(column.Binding());
		if (column.Depth() != 0 || match == child_indexes.end()) {
			return false;
		}
		mapped.push_back(match->second);
	}
	groups = std::move(mapped);
	return true;
}

static optional<CardinalityValue> EstimateUnionGroups(LogicalOperator &input, vector<idx_t> groups,
                                                      CardinalityValue maximum, RelationStatsExtractor &extractor) {
	static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
	vector<pair<reference<LogicalOperator>, vector<idx_t>>> pending;
	pending.emplace_back(input, std::move(groups));
	idx_t visited = 0;
	CardinalityValue result(0);
	bool found_union = false;
	while (!pending.empty()) {
		if (visited++ == MAX_VISITED_OPERATORS) {
			// Abandon the whole refinement when shared CTE expansion exceeds the work budget.
			return {};
		}
		auto entry = std::move(pending.back());
		pending.pop_back();
		auto &op = entry.first.get();
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1 &&
		    TryMapProjectionGroups(op, entry.second)) {
			pending.emplace_back(*op.children[0], std::move(entry.second));
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto definition = extractor.GetCTEDefinition(ref);
			if (!definition || definition->GetColumnBindings().size() != ref.chunk_types.size()) {
				return {};
			}
			pending.emplace_back(*definition, std::move(entry.second));
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			if (op.children.size() != 2) {
				return {};
			}
			pending.emplace_back(*op.children[1], std::move(entry.second));
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_UNION) {
			found_union = true;
			for (auto &child : op.children) {
				if (child->GetColumnBindings().size() != op.Cast<LogicalSetOperation>().column_count) {
					return {};
				}
				pending.emplace_back(*child, entry.second);
			}
			continue;
		}
		if (!found_union) {
			return {};
		}
		auto stats = extractor.Extract(op);
		if (!stats) {
			return {};
		}
		auto cardinality = stats->cardinality;
		auto estimate = MinValue(cardinality, CardinalityValue(1));
		for (auto index : entry.second) {
			if (index >= stats->columns.size()) {
				return {};
			}
			auto domain = stats->columns[index].current_domain.distinct_count;
			if (domain.IsZero()) {
				domain = CardinalityValue(1);
			}
			if (estimate > cardinality / domain) {
				estimate = cardinality;
				break;
			}
			estimate *= domain;
		}
		result += MinValue(estimate, maximum - result);
	}
	return result;
}

CardinalityValue RelationStatisticsHelper::EstimateGroupCardinality(LogicalOperator &input,
                                                                    const RelationStats &input_stats,
                                                                    vector<idx_t> groups,
                                                                    RelationStatsExtractor &extractor) {
	vector<DistinctCount> counts;
	for (auto index : groups) {
		auto count = input_stats.columns[index].current_domain;
		if (count.distinct_count.IsZero()) {
			count.distinct_count = CardinalityValue(1);
		}
		counts.push_back(count);
	}
	auto estimate = EstimateDistinctCardinality(counts, input_stats.cardinality);
	auto union_groups = EstimateUnionGroups(input, std::move(groups), input_stats.cardinality, extractor);
	if (union_groups) {
		// Per-arm domain products avoid inventing cross-arm combinations of grouping keys.
		estimate = MinValue(estimate, *union_groups);
	}
	return estimate;
}

static void DeduplicateGroupingAliases(LogicalOperator &input, const RelationStats &input_stats, vector<idx_t> &groups,
                                       RelationStatsExtractor &extractor) {
	if (groups.size() < 2) {
		return;
	}
	// Follow all grouping columns together, retaining their domains from the filtered input.
	auto mapped = groups;
	optional_ptr<LogicalOperator> current = input;
	unordered_map<TableIndex, reference<LogicalOperator>> local_definitions;
	static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
	for (idx_t visited = 0; visited < MAX_VISITED_OPERATORS; visited++) {
		auto &op = *current;
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1 &&
		    TryMapProjectionGroups(op, mapped)) {
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto local = local_definitions.find(ref.cte_index);
			auto definition = local == local_definitions.end() ? extractor.GetCTEDefinition(ref) : local->second.get();
			if (definition && definition->GetColumnBindings().size() == ref.chunk_types.size()) {
				current = definition;
				continue;
			}
		}
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
			local_definitions.emplace(op.Cast<LogicalMaterializedCTE>().table_index, *op.children[0]);
			current = *op.children[1];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_FILTER && op.children.size() == 1) {
			auto &filter = op.Cast<LogicalFilter>();
			if (!filter.projection_map.empty()) {
				for (auto &index : mapped) {
					index = filter.projection_map[index];
				}
			}
			current = *op.children[0];
			continue;
		}
		break;
	}
	vector<idx_t> distinct_groups;
	distinct_groups.reserve(groups.size());
	unordered_map<idx_t, idx_t> factors;
	factors.reserve(groups.size());
	auto domain = [&](idx_t index) {
		auto count = input_stats.columns[index].current_domain.distinct_count;
		return count.IsZero() ? CardinalityValue(1) : count;
	};
	for (idx_t i = 0; i < mapped.size(); i++) {
		auto entry = factors.emplace(mapped[i], distinct_groups.size());
		if (entry.second) {
			distinct_groups.push_back(groups[i]);
		} else {
			auto &existing = distinct_groups[entry.first->second];
			if (domain(existing) > domain(groups[i])) {
				existing = groups[i];
			}
		}
	}
	groups = std::move(distinct_groups);
}

static optional_ptr<const RelationColumnStats> GetSelectedValueStats(const Expression &expression,
                                                                     const RelationColumnStatsLookup &child_columns) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
		return nullptr;
	}
	const auto &aggregate = expression.Cast<BoundAggregateExpression>();
	if (aggregate.StateExportMode() != AggregateStateExportMode::NONE || aggregate.GetChildren().size() != 1 ||
	    !IsFirstLastOrAnyValue(aggregate.Function())) {
		return nullptr;
	}
	// The selected value has a known domain only for a direct, type-preserving column reference.
	const auto &argument = *aggregate.GetChildren()[0];
	if (argument.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    !argument.GetReturnType().EqualsIncludingCollation(aggregate.GetReturnType())) {
		return nullptr;
	}
	return child_columns.Find(argument.Cast<BoundColumnRefExpression>().Binding());
}

static optional<RelationStats> ExtractAggregationStatsInternal(LogicalAggregate &aggregate,
                                                               const RelationStats &child_stats,
                                                               RelationStatsExtractor &extractor) {
	RelationColumnStatsLookup child_columns(child_stats);
	vector<DistinctCount> cardinality_counts;
	auto add_group = [&](const Expression &group, vector<DistinctCount> &counts) {
		if (group.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return true;
		}
		auto column = child_columns.Find(group.Cast<BoundColumnRefExpression>().Binding());
		if (!column) {
			return false;
		}
		auto count = column->current_domain;
		if (count.distinct_count.IsZero()) {
			count.distinct_count = CardinalityValue(1);
		}
		counts.push_back(count);
		return true;
	};
	// An absent grouping-set list denotes the single set containing all groups.
	if (aggregate.grouping_sets.empty()) {
		for (auto &group : aggregate.groups) {
			if (!add_group(*group, cardinality_counts)) {
				return {};
			}
		}
	}
	for (auto &grouping_set : aggregate.grouping_sets) {
		vector<DistinctCount> set_counts;
		for (auto group_idx : grouping_set) {
			if (!add_group(aggregate.GetGroupExpression(group_idx), set_counts)) {
				return {};
			}
		}
		if (set_counts.size() > cardinality_counts.size()) {
			cardinality_counts = std::move(set_counts);
		}
	}

	RelationStats result;
	result.table_name = Identifier(aggregate.GetName());
	result.stats_initialized = true;
	if (aggregate.grouping_sets.empty()) {
		result.max_cardinality = aggregate.groups.empty() ? optional_idx(1) : child_stats.max_cardinality;
	} else {
		result.max_cardinality = optional_idx(0);
		for (auto &grouping_set : aggregate.grouping_sets) {
			result.max_cardinality = RelationStatisticsHelper::AddCardinalityBounds(
			    result.max_cardinality, grouping_set.empty() ? optional_idx(1) : child_stats.max_cardinality);
		}
	}
	auto bindings = aggregate.GetColumnBindings();
	auto preserves_group_evidence =
	    aggregate.grouping_sets.empty() ||
	    (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].size() == aggregate.groups.size());
	if (preserves_group_evidence && !aggregate.groups.empty() && aggregate.children.size() == 1 &&
	    cardinality_counts.size() == aggregate.groups.size()) {
		vector<idx_t> groups;
		for (auto &group : aggregate.groups) {
			groups.push_back(child_stats.FindColumn(group->Cast<BoundColumnRefExpression>().Binding()).GetIndex());
		}
		DeduplicateGroupingAliases(*aggregate.children[0], child_stats, groups, extractor);
		result.cardinality = RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], child_stats,
		                                                                        std::move(groups), extractor);
	} else {
		result.cardinality =
		    aggregate.groups.empty()
		        ? 1
		        : RelationStatisticsHelper::EstimateDistinctCardinality(cardinality_counts, child_stats.cardinality);
	}
	bool has_unique_groups = false;
	if (preserves_group_evidence && !aggregate.groups.empty() && aggregate.children.size() == 1) {
		Distinctness distinctness(DistinctnessPropagation::UNARY_OPERATORS, extractor.GetContext());
		has_unique_groups = distinctness.IsDistinctOn(*aggregate.children[0], aggregate.groups);
		if (has_unique_groups) {
			result.cardinality = child_stats.cardinality;
		}
	}
	for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
		auto &group = *aggregate.groups[group_idx];
		DistinctCount distinct_count(result.cardinality, DistinctCountSource::CARDINALITY);
		SemiAntiJoinDomainEvidence semi_anti_join_domain_evidence;
		if (group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto child_column = child_columns.Find(group.Cast<BoundColumnRefExpression>().Binding());
			if (!child_column) {
				return {};
			}
			distinct_count = child_column->total_domain;
			if (preserves_group_evidence) {
				semi_anti_join_domain_evidence = child_column->semi_anti_join_domain_evidence;
			}
		}
		auto current_domain = distinct_count;
		if (group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			current_domain =
			    child_stats.GetColumnStats(group.Cast<BoundColumnRefExpression>().Binding())->current_domain;
		}
		if (aggregate.groups.size() == 1 && preserves_group_evidence) {
			semi_anti_join_domain_evidence.MarkUnique();
		}
		// a name would render the group as SQL, which can cost more than running the query
		result.columns.emplace_back(bindings[result.columns.size()], distinct_count, current_domain, Identifier(),
		                            semi_anti_join_domain_evidence);
	}
	for (auto &expression : aggregate.expressions) {
		DistinctCount total_domain(result.cardinality, DistinctCountSource::CARDINALITY);
		DistinctCount current_domain = total_domain;
		if (has_unique_groups && expression->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
			auto &bound_aggregate = expression->Cast<BoundAggregateExpression>();
			auto &agg_children = bound_aggregate.GetChildren();
			if (bound_aggregate.CanForwardSingletonInputDomain() && !bound_aggregate.GetFilter() &&
			    !agg_children.empty() && expression->GetReturnType() == agg_children[0]->GetReturnType() &&
			    agg_children[0]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				auto binding = agg_children[0]->Cast<BoundColumnRefExpression>().Binding();
				auto child_column = child_columns.Find(binding);
				if (child_column) {
					result.columns.emplace_back(bindings[result.columns.size()], child_column->total_domain,
					                            child_column->current_domain, Identifier());
					continue;
				}
			}
		}
		// A selector can bias which values survive. Only the total domain keeps the
		// source confidence; the common cardinality cap below bounds the current domain.
		if (auto source = GetSelectedValueStats(*expression, child_columns)) {
			total_domain = source->total_domain;
			current_domain.distinct_count =
			    MinValue(source->current_domain.distinct_count, total_domain.distinct_count);
		}
		result.columns.emplace_back(bindings[result.columns.size()], total_domain, current_domain, Identifier());
	}
	for (idx_t grouping_idx = 0; grouping_idx < aggregate.grouping_functions.size(); grouping_idx++) {
		auto grouping_count =
		    MinValue(result.cardinality, CardinalityValue(MaxValue<idx_t>(aggregate.grouping_sets.size(), 1)));
		result.columns.emplace_back(bindings[result.columns.size()],
		                            DistinctCount(grouping_count, DistinctCountSource::CARDINALITY),
		                            Identifier("grouping"));
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(bindings);
	return result;
}

optional<RelationStats> RelationStatisticsHelper::ExtractAggregationStats(LogicalAggregate &aggregate,
                                                                          const RelationStats &child_stats,
                                                                          ClientContext &context) {
	RelationStatsExtractor extractor(context);
	return ExtractAggregationStatsInternal(aggregate, child_stats, extractor);
}

optional<RelationStats> RelationStatisticsHelper::ExtractAggregationStats(LogicalAggregate &aggregate,
                                                                          const RelationStats &child_stats,
                                                                          RelationStatsExtractor &extractor) {
	return ExtractAggregationStatsInternal(aggregate, child_stats, extractor);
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
	RelationStats result;
	result.cardinality = stats.cardinality;
	result.max_cardinality = stats.max_cardinality;
	result.row_retention = stats.row_retention;
	result.stats_initialized = true;
	result.table_name = stats.table_name;
	RelationColumnStatsLookup lookup(stats);
	auto bindings = op.GetColumnBindings();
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
