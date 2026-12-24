#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"

#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/optimizer/column_origin.hpp"
#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/operator/list.hpp"
#include "duckdb/storage/statistics/bignum_stats.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

#include <algorithm>

namespace duckdb {

static optional<RelationStats> ProjectChildStats(LogicalOperator &op,
                                                 const vector<reference<const RelationStats>> &children,
                                                 const vector<ColumnBinding> &bindings, CardinalityValue cardinality,
                                                 optional_idx maximum = {},
                                                 const vector<bool> &null_extended_children = {}) {
	RelationStats result;
	result.cardinality = cardinality;
	result.max_cardinality = maximum;
	result.stats_initialized = true;
	result.table_name = Identifier(op.GetName());
	vector<RelationColumnStatsLookup> child_columns;
	child_columns.reserve(children.size());
	for (auto &child : children) {
		child_columns.emplace_back(child.get());
	}
	for (auto &binding : bindings) {
		optional_ptr<const RelationColumnStats> source;
		CardinalityValue source_cardinality = 0;
		bool null_extended = false;
		for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
			source = child_columns[child_idx].Find(binding);
			if (source) {
				source_cardinality = children[child_idx].get().cardinality;
				null_extended = child_idx < null_extended_children.size() && null_extended_children[child_idx];
				break;
			}
		}
		if (!source) {
			return {};
		}
		result.columns.emplace_back(binding, source->total_domain, source->current_domain, source->name);
		auto &column = result.columns.back();
		if (null_extended) {
			// NULL-extended rows add no list elements.
			column.list_stats = source->list_stats;
			column.MarkNullExtended();
		} else {
			column.base_stats = source->base_stats;
			if (source->list_stats) {
				column.list_stats =
				    RelationStatisticsHelper::ScaleListStats(source->list_stats, source_cardinality, cardinality);
			}
		}
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(bindings);
	return result;
}

static optional_ptr<const RelationColumnStats> GetJoinColumn(const Expression &expression, const RelationStats &stats) {
	auto binding = JoinOrderUtil::GetEquivalenceBinding(expression);
	return binding.table_index.IsValid() ? stats.GetColumnStats(binding) : nullptr;
}

static CardinalityValue EstimateFullJoinCardinality(LogicalComparisonJoin &join, const RelationStats &left,
                                                    const RelationStats &right) {
	auto left_rows = left.GetCardinality();
	auto right_rows = right.GetCardinality();
	auto fallback = MaxValue(left_rows, right_rows);
	if (join.conditions.size() != 1 || !join.conditions[0].IsComparison()) {
		return fallback;
	}
	auto &condition = join.conditions[0];
	if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
	    condition.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    condition.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return fallback;
	}
	auto lhs = GetJoinColumn(condition.GetLHS(), left);
	auto rhs = GetJoinColumn(condition.GetRHS(), right);
	if ((lhs && lhs->base_stats && !lhs->base_stats->CanHaveNoNull()) ||
	    (rhs && rhs->base_stats && !rhs->base_stats->CanHaveNoNull())) {
		return left_rows + right_rows;
	}
	if (!lhs || !rhs || !lhs->base_stats || !rhs->base_stats) {
		return fallback;
	}
	auto &lstats = *lhs->base_stats;
	auto &rstats = *rhs->base_stats;
	if (!lstats.GetType().IsIntegral() || lstats.GetType() != rstats.GetType()) {
		return fallback;
	}
	auto left_width = RelationStatisticsHelper::NumericStatsDistinctCount(lstats);
	auto right_width = RelationStatisticsHelper::NumericStatsDistinctCount(rstats);
	if (!left_width.IsValid() || !right_width.IsValid()) {
		return fallback;
	}
	// Both widths fit in 64 bits. Widen the endpoints before subtracting.
	auto lower =
	    MaxValue(NumericStats::Min(lstats).GetValue<hugeint_t>(), NumericStats::Min(rstats).GetValue<hugeint_t>());
	auto upper =
	    MinValue(NumericStats::Max(lstats).GetValue<hugeint_t>(), NumericStats::Max(rstats).GetValue<hugeint_t>());
	if (lower > upper) {
		return left_rows + right_rows;
	}
	// A filtered input can retain its source bounds even after it loses the keys in the overlap.
	if (lstats.CanHaveNull() || rstats.CanHaveNull() || !lhs->current_domain.IsObserved() ||
	    !rhs->current_domain.IsObserved()) {
		return fallback;
	}
	auto left_origin = ColumnOriginHelper::GetTableColumnOrigin(*join.children[0], condition.GetLHS());
	if (!left_origin) {
		return fallback;
	}
	auto right_origin = ColumnOriginHelper::GetTableColumnOrigin(*join.children[1], condition.GetRHS());
	if (!right_origin) {
		return fallback;
	}
	auto left_domain = MinValue(lhs->current_domain.distinct_count, CardinalityValue(left_width.GetIndex()));
	auto right_domain = MinValue(rhs->current_domain.distinct_count, CardinalityValue(right_width.GetIndex()));
	if (left_domain.IsZero() || right_domain.IsZero()) {
		return fallback;
	}
	auto left_frequency = left_rows / left_domain;
	auto right_frequency = right_rows / right_domain;
	auto overlap_width = CardinalityValue(Hugeint::Cast<double>(upper - lower + 1));
	// A shared key replaces its unmatched rows on both sides with their matching pairs.
	auto pair_frequency = left_frequency * right_frequency;
	auto shared = MinValue(overlap_width, MinValue(left_domain, right_domain));
	// Choose the conservative end of the possible overlap under uniform key frequencies.
	if (pair_frequency > left_frequency + right_frequency &&
	    !ColumnOriginHelper::SameOrigin(*left_origin, *right_origin)) {
		// Different columns can have gaps on opposite sides. Two complete scans of one column share every key.
		shared = overlap_width - (CardinalityValue(left_width.GetIndex()) - left_domain) -
		         (CardinalityValue(right_width.GetIndex()) - right_domain);
	}
	return MaxValue(fallback, shared * pair_frequency + (left_domain - shared) * left_frequency +
	                              (right_domain - shared) * right_frequency);
}

static CardinalityValue JoinCardinality(LogicalComparisonJoin &join, const RelationStats &left,
                                        const RelationStats &right) {
	switch (join.join_type) {
	case JoinType::OUTER:
		return EstimateFullJoinCardinality(join, left, right);
	case JoinType::RIGHT_ANTI:
	case JoinType::RIGHT_SEMI:
		return right.GetCardinality();
	case JoinType::ANTI:
	case JoinType::SEMI:
	case JoinType::SINGLE:
	case JoinType::MARK:
		return left.GetCardinality();
	default:
		return MaxValue(left.GetCardinality(), right.GetCardinality());
	}
}

static vector<SemiAntiJoinDomain> ExtractSemiAntiJoinDomains(LogicalComparisonJoin &join,
                                                             const RelationStats &preserved, const RelationStats &rhs,
                                                             bool &has_residual) {
	vector<SemiAntiJoinDomain> domains;
	has_residual = false;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		                                  condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
			has_residual = true;
			continue;
		}
		auto lhs_preserved = GetJoinColumn(condition.GetLHS(), preserved);
		auto rhs_column = GetJoinColumn(condition.GetRHS(), rhs);
		if (!lhs_preserved || !rhs_column) {
			lhs_preserved = GetJoinColumn(condition.GetRHS(), preserved);
			rhs_column = GetJoinColumn(condition.GetLHS(), rhs);
		}
		if (!lhs_preserved || !rhs_column) {
			has_residual = true;
			continue;
		}
		bool seen_domain = false;
		for (auto &domain : domains) {
			if (domain.preserved_binding == lhs_preserved->binding && domain.rhs_binding == rhs_column->binding) {
				seen_domain = true;
				break;
			}
		}
		if (seen_domain) {
			continue;
		}
		auto rhs_current_domain = rhs_column->GetSupportedSemiAntiDomainSize();
		if (!rhs_current_domain) {
			has_residual = true;
			continue;
		}
		auto total_domain =
		    RelationStatisticsHelper::SelectTotalDomain({lhs_preserved->total_domain, rhs_column->total_domain});
		if (!total_domain || total_domain->distinct_count == 0) {
			has_residual = true;
			continue;
		}
		// Domain bounds alone do not estimate membership coverage.
		if (!total_domain->CanEstimateCoverage()) {
			has_residual = true;
		}
		domains.push_back(
		    {total_domain->distinct_count, *rhs_current_domain, lhs_preserved->binding, rhs_column->binding});
	}
	return domains;
}

static SemiAntiJoinCardinalityEstimate EstimateSemiAntiJoin(LogicalComparisonJoin &join, const RelationStats &preserved,
                                                            const RelationStats &rhs,
                                                            const vector<SemiAntiJoinDomain> &domains,
                                                            bool has_residual) {
	auto estimate = RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(
	    preserved.GetCardinality(), rhs.GetCardinality(), rhs.row_retention, join.join_type, domains, has_residual);
	auto is_semi = join.join_type == JoinType::SEMI || join.join_type == JoinType::RIGHT_SEMI;
	if (!is_semi || join.children.size() != 2) {
		return estimate;
	}
	auto rhs_index = join.join_type == JoinType::RIGHT_SEMI ? 0 : 1;
	optional_ptr<const LogicalOperator> rhs_op = join.children[rhs_index].get();
	while (rhs_op->type == LogicalOperatorType::LOGICAL_PROJECTION && rhs_op->children.size() == 1) {
		rhs_op = rhs_op->children[0].get();
	}
	if (rhs_op->type == LogicalOperatorType::LOGICAL_CHUNK_GET) {
		// Constant-list domains do not describe the frequency of matching values.
		auto fallback = RelationStatisticsHelper::EstimateSemiAntiJoinFallback(preserved.GetCardinality(),
		                                                                       rhs.GetCardinality(), join.join_type);
		if (estimate.cardinality < fallback.cardinality) {
			return fallback;
		}
	}
	return estimate;
}

SemiAntiJoinCardinalityEstimate RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(LogicalComparisonJoin &join,
                                                                                          const RelationStats &left,
                                                                                          const RelationStats &right) {
	auto preserve_right = join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI;
	auto &preserved = preserve_right ? right : left;
	auto &rhs = preserve_right ? left : right;
	bool has_residual;
	auto domains = ExtractSemiAntiJoinDomains(join, preserved, rhs, has_residual);
	return EstimateSemiAntiJoin(join, preserved, rhs, domains, has_residual);
}

void RelationStatisticsHelper::ApplySemiAntiJoinStats(LogicalComparisonJoin &join, const RelationStats &left,
                                                      const RelationStats &right, RelationStats &result) {
	auto preserve_right = join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI;
	auto &preserved = preserve_right ? right : left;
	auto &rhs = preserve_right ? left : right;
	D_ASSERT(join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI ||
	         join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI);
	bool has_residual;
	auto domains = ExtractSemiAntiJoinDomains(join, preserved, rhs, has_residual);
	auto estimate = EstimateSemiAntiJoin(join, preserved, rhs, domains, has_residual);
	result.row_retention = preserved.row_retention;
	result.cardinality = preserved.GetCardinality();
	result.max_cardinality = JoinCardinalityBound(join.join_type, left.max_cardinality, right.max_cardinality);
	for (auto &column : result.columns) {
		auto source = preserved.GetColumnStats(column.binding);
		if (source) {
			column.semi_anti_join_domain_evidence = source->semi_anti_join_domain_evidence;
		}
	}
	ApplyCardinality(result, estimate.cardinality);
	if (join.join_type == JoinType::SEMI || join.join_type == JoinType::RIGHT_SEMI) {
		for (auto &domain : domains) {
			auto column_index = result.FindColumn(domain.preserved_binding);
			if (!column_index.IsValid()) {
				continue;
			}
			auto &column = result.columns[column_index.GetIndex()];
			column.current_domain =
			    DistinctCount(MinValue(column.current_domain.distinct_count, domain.rhs_current_domain),
			                  DistinctCountSource::CARDINALITY);
		}
	}
}

static optional<RelationStats> ExtractGetWithChildStats(LogicalGet &get, ClientContext &context,
                                                        const RelationStats &child_stats) {
	auto result = RelationStatisticsHelper::ExtractGetStats(get, context);
	result.cardinality = child_stats.cardinality;
	// A table-in/table-out function can expand its input.
	result.max_cardinality = optional_idx();
	RelationColumnStatsLookup child_columns(child_stats);
	if (ExpressionBinder::IsUnnestFunction(get.function.GetName()) && get.function.in_out_function &&
	    !get.children[0]->types.empty()) {
		// The bound table-in/out call consumes the child's first column as the list argument.
		auto input = child_columns.Find(get.children[0]->GetColumnBindings()[0]);
		auto list = input ? input->list_stats.get() : nullptr;
		auto stats = list ? list : input ? input->base_stats.get() : nullptr;
		const auto width = RelationStatisticsHelper::GetUnnestWidth(get.children[0]->types[0], stats);
		result.max_cardinality =
		    RelationStatisticsHelper::MultiplyCardinalityBounds(child_stats.max_cardinality, width.maximum);
		const auto exact_width = width.Exact();
		if (exact_width.IsValid()) {
			result.cardinality = child_stats.cardinality * exact_width.GetIndex();
		} else if (list) {
			auto total = ListStats::TotalListLength(*list);
			if (total.IsValid()) {
				result.cardinality = CardinalityValue(total.GetIndex());
			}
		}
		if (width.minimum > 0) {
			result.cardinality = MaxValue(result.cardinality, child_stats.cardinality * width.minimum);
		}
	}
	for (auto &binding : get.GetColumnBindings()) {
		if (binding.table_index == get.table_index) {
			continue;
		}
		auto child_column = child_columns.Find(binding);
		if (!child_column) {
			return {};
		}
		result.columns.emplace_back(binding, child_column->total_domain, child_column->current_domain,
		                            child_column->name);
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(get.GetColumnBindings());
	return result;
}

static optional<RelationStats> ExtractUnnestStats(LogicalOperator &op, const RelationStats &child_stats,
                                                  ClientContext &context) {
	auto &unnest = op.Cast<LogicalUnnest>();
	RelationColumnStatsLookup child_columns(child_stats);
	UnnestWidth width {0, optional_idx(0)};
	CardinalityValue element_cardinality = 0;
	// distinct element counts of the unnested lists, zero when unknown
	vector<idx_t> element_domains(op.expressions.size(), 0);
	for (idx_t expr_idx = 0; expr_idx < op.expressions.size(); expr_idx++) {
		auto &expr = op.expressions[expr_idx];
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_UNNEST) {
			continue;
		}
		auto &unnest_child = *expr->Cast<BoundUnnestExpression>().Child();
		auto list_stats = RelationStatisticsHelper::DeriveListStats(unnest_child, child_columns, context);
		optional_ptr<const BaseStatistics> width_stats = list_stats.get();
		if (!width_stats && unnest_child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			// Base statistics can cover rows outside the current input, so only use their per-row width.
			auto column = child_columns.Find(unnest_child.Cast<BoundColumnRefExpression>().Binding());
			width_stats = column ? column->base_stats.get() : nullptr;
		}
		const auto input_width = RelationStatisticsHelper::GetUnnestWidth(unnest_child.GetReturnType(), width_stats);
		width.ZipWith(input_width);
		if (input_width.minimum > 0) {
			element_cardinality = MaxValue(element_cardinality, child_stats.cardinality * input_width.minimum);
		}
		if (!list_stats) {
			continue;
		}
		auto element_count = ListStats::TotalListLength(*list_stats);
		if (element_count.IsValid()) {
			element_cardinality = MaxValue(element_cardinality, CardinalityValue(element_count.GetIndex()));
		}
		auto element_stats = ListStats::GetChildStats(*list_stats).Copy();
		element_domains[expr_idx] = element_stats.GetDistinctCount();
	}
	RelationStats result;
	result.max_cardinality =
	    RelationStatisticsHelper::MultiplyCardinalityBounds(child_stats.max_cardinality, width.maximum);
	// Totals can describe different long rows in each list and are only a cost estimate.
	const auto exact_width = width.Exact();
	result.cardinality = exact_width.IsValid() ? child_stats.cardinality * exact_width.GetIndex()
	                                           : MaxValue(child_stats.cardinality, element_cardinality);
	result.cardinality = result.GetCardinality();
	result.stats_initialized = true;
	result.table_name = Identifier(op.GetName());
	for (auto &binding : op.GetColumnBindings()) {
		auto child_column = child_columns.Find(binding);
		if (child_column) {
			result.columns.emplace_back(binding, child_column->total_domain, child_column->current_domain,
			                            child_column->name);
			result.columns.back().list_stats = RelationStatisticsHelper::ScaleListStats(
			    child_column->list_stats, child_stats.cardinality, result.cardinality);
		} else if (binding.table_index == unnest.unnest_index) {
			auto element_domain = element_domains[binding.column_index.GetIndex()];
			if (element_domain > 0) {
				DistinctCount domain(MinValue(CardinalityValue(element_domain), result.cardinality),
				                     DistinctCountSource::HLL);
				result.columns.emplace_back(binding, domain, Identifier("unnest"));
			} else {
				result.columns.emplace_back(
				    binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY), Identifier("unnest"));
			}
		} else {
			return {};
		}
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(op.GetColumnBindings());
	return result;
}

static optional<RelationStats> ExtractComparisonJoinStats(LogicalComparisonJoin &join,
                                                          const vector<reference<const RelationStats>> &child_stats,
                                                          const vector<ColumnBinding> &bindings) {
	if (join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI ||
	    join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI) {
		auto preserve_right = join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI;
		auto &preserved = child_stats[preserve_right ? 1 : 0].get();
		auto result = ProjectChildStats(join, child_stats, bindings, preserved.cardinality);
		if (!result) {
			return {};
		}
		RelationStatisticsHelper::ApplySemiAntiJoinStats(join, child_stats[0], child_stats[1], *result);
		result->Verify(bindings);
		return result;
	}
	auto cardinality = JoinCardinality(join, child_stats[0], child_stats[1]);
	auto maximum = RelationStatisticsHelper::JoinCardinalityBound(join.join_type, child_stats[0].get().max_cardinality,
	                                                              child_stats[1].get().max_cardinality);
	if (join.join_type != JoinType::MARK) {
		// join sides that can be null-extended must not scale their list element counts
		vector<bool> null_extended_children(2, false);
		switch (join.join_type) {
		case JoinType::LEFT:
		case JoinType::SINGLE:
			null_extended_children[1] = true;
			break;
		case JoinType::RIGHT:
			null_extended_children[0] = true;
			break;
		case JoinType::OUTER:
			null_extended_children[0] = true;
			null_extended_children[1] = true;
			break;
		default:
			break;
		}
		return ProjectChildStats(join, child_stats, bindings, cardinality, maximum, null_extended_children);
	}

	RelationStats mark_result;
	mark_result.cardinality = cardinality;
	mark_result.max_cardinality = maximum;
	mark_result.row_retention = child_stats[0].get().row_retention;
	mark_result.stats_initialized = true;
	mark_result.table_name = Identifier(join.GetName());
	RelationColumnStatsLookup left_columns(child_stats[0].get());
	for (auto &binding : bindings) {
		auto column = left_columns.Find(binding);
		if (column) {
			mark_result.columns.push_back(*column);
			mark_result.columns.back().list_stats = RelationStatisticsHelper::ScaleListStats(
			    column->list_stats, child_stats[0].get().cardinality, cardinality);
		} else if (binding.table_index == join.mark_index) {
			mark_result.columns.emplace_back(binding, DistinctCount(3, DistinctCountSource::CARDINALITY),
			                                 Identifier("mark"));
		} else {
			return {};
		}
	}
	mark_result.CapCurrentDomainsToCardinality();
	mark_result.Verify(bindings);
	return mark_result;
}

static optional<RelationStats> ExtractCrossProductStats(LogicalOperator &op,
                                                        const vector<reference<const RelationStats>> &child_stats,
                                                        const vector<ColumnBinding> &bindings) {
	auto &left = child_stats[0].get();
	auto &right = child_stats[1].get();
	auto cardinality = left.GetCardinality() * right.GetCardinality();
	auto maximum = RelationStatisticsHelper::MultiplyCardinalityBounds(left.max_cardinality, right.max_cardinality);
	return ProjectChildStats(op, child_stats, bindings, cardinality, maximum);
}

static optional<RelationStats> ExtractNearestJoinStats(LogicalNearestJoin &join,
                                                       const vector<reference<const RelationStats>> &child_stats,
                                                       const vector<ColumnBinding> &bindings) {
	auto &left = child_stats[0].get();
	auto &right = child_stats[1].get();
	auto cardinality = join.GetCardinality(left.cardinality.GetIndex(), right.cardinality.GetIndex());
	// every left row has at most nearest_count matches
	auto maximum =
	    RelationStatisticsHelper::MultiplyCardinalityBounds(left.max_cardinality, optional_idx(join.nearest_count));
	// the ranking output is not a column of the children
	vector<ColumnBinding> child_bindings;
	optional_idx ranking_position;
	for (idx_t i = 0; i < bindings.size(); i++) {
		if (join.OutputsRanking() && bindings[i] == join.GetRankingBinding()) {
			ranking_position = i;
		} else {
			child_bindings.push_back(bindings[i]);
		}
	}
	auto result = ProjectChildStats(join, child_stats, child_bindings, cardinality, maximum,
	                                {false, join.join_type == JoinType::LEFT});
	if (!result || !ranking_position.IsValid()) {
		return result;
	}
	// every match can have its own ranking
	RelationColumnStats ranking_stats(bindings[ranking_position.GetIndex()],
	                                  DistinctCount(result->cardinality, DistinctCountSource::CARDINALITY),
	                                  Identifier("ranking"));
	result->columns.insert(result->columns.begin() + NumericCast<int64_t>(ranking_position.GetIndex()),
	                       std::move(ranking_stats));
	result->Verify(bindings);
	return result;
}

struct UnionColumnRange {
	Value min;
	Value max;
	CardinalityValue total;
	CardinalityValue current;
};

static optional<UnionColumnRange> GetUnionColumnRange(const RelationColumnStats &column) {
	auto &bounds = column.value_bounds;
	if (!bounds || !bounds->CanHaveNoNull()) {
		return {};
	}
	auto &type = bounds->GetType();
	if (!type.IsIntegral() && type.id() != LogicalTypeId::DATE && !LogicalType::TypeIsTimestamp(type) &&
	    type.id() != LogicalTypeId::TIMESTAMP_TZ_NS && type.id() != LogicalTypeId::DECIMAL) {
		return {};
	}
	if (bounds->GetStatsType() == StatisticsType::BIGNUM_STATS) {
		// Wide DECIMAL bounds may be rounded outwards, which still suffices to prove disjointness.
		if (BignumStats::HasMinMax(*bounds)) {
			return UnionColumnRange {BignumStats::Min(*bounds), BignumStats::Max(*bounds),
			                         column.total_domain.distinct_count, column.current_domain.distinct_count};
		}
	} else if (NumericStats::HasMinMax(*bounds)) {
		return UnionColumnRange {NumericStats::Min(*bounds), NumericStats::Max(*bounds),
		                         column.total_domain.distinct_count, column.current_domain.distinct_count};
	}
	return {};
}

static void CombineDisjointUnionRanges(vector<UnionColumnRange> &ranges, DistinctCount &total, DistinctCount &current) {
	if (ranges.size() < 2) {
		return;
	}
	auto by_max = [](const UnionColumnRange &a, const UnionColumnRange &b) {
		return a.max < b.max;
	};
	if (!std::is_sorted(ranges.begin(), ranges.end(), by_max)) {
		std::sort(ranges.begin(), ranges.end(), by_max);
	}
	// Each prefix stores the largest sum supported by pairwise disjoint ranges. Either skip the next
	// range, or add its domain to the best prefix ending strictly before its minimum.
	for (auto it = ranges.begin() + 1; it != ranges.end(); ++it) {
		auto compatible_end =
		    std::lower_bound(ranges.begin(), it, it->min,
		                     [](const UnionColumnRange &prior, const Value &min) { return prior.max < min; });
		if (compatible_end != ranges.begin()) {
			auto &prefix = *(compatible_end - 1);
			it->total += prefix.total;
			it->current += prefix.current;
		}
		auto &previous = *(it - 1);
		it->total = MaxValue(it->total, previous.total);
		it->current = MaxValue(it->current, previous.current);
	}
	total.distinct_count = MaxValue(total.distinct_count, ranges.back().total);
	current.distinct_count = MaxValue(current.distinct_count, ranges.back().current);
}

static optional<RelationColumnStats>
EstimateUnionColumn(const vector<reference<const RelationStats>> &children,
                    const vector<vector<optional<TableColumnOrigin>>> &child_origins, idx_t column_index,
                    ColumnBinding binding) {
	DistinctCount total(0, DistinctCountSource::COMBINED);
	DistinctCount current(0, DistinctCountSource::CARDINALITY);
	vector<UnionColumnRange> ranges;
	for (idx_t child_index = 0; child_index < children.size(); child_index++) {
		auto &column = children[child_index].get().columns[column_index];
		if (!column.total_domain.IsObserved()) {
			return {};
		}
		if (column_index >= child_origins[child_index].size()) {
			return {};
		}
		auto &origin = child_origins[child_index][column_index];
		// Filtered inputs do not describe complete populations, even when their NDV came from a native scan.
		if (!origin || !origin->table.get().TryGetDuckTableEntry() || !origin->column.HasPrimaryIndex() ||
		    origin->column.HasChildren() || origin->column.IsPushdownExtract()) {
			return {};
		}
		total.distinct_count = MaxValue(total.distinct_count, column.total_domain.distinct_count);
		current.distinct_count = MaxValue(current.distinct_count, column.current_domain.distinct_count);
		auto range = GetUnionColumnRange(column);
		if (range) {
			if (ranges.empty()) {
				ranges.reserve(children.size());
			} else {
				// A direct UNION input already has the common output type. A cast has no native column origin.
				D_ASSERT(range->min.type() == ranges.front().min.type());
			}
			ranges.push_back(std::move(*range));
		}
	}
	CombineDisjointUnionRanges(ranges, total, current);
	return RelationColumnStats(binding, total, current, children[0].get().columns[column_index].name);
}

static optional<RelationStats> ExtractSetOperationStats(LogicalSetOperation &setop,
                                                        const vector<reference<const RelationStats>> &child_stats) {
	if (child_stats.empty()) {
		return {};
	}

	RelationStats result;
	result.stats_initialized = true;
	result.table_name = Identifier(setop.GetName());
	switch (setop.type) {
	case LogicalOperatorType::LOGICAL_UNION:
		result.cardinality = 0;
		result.max_cardinality = optional_idx(0);
		for (auto &child : child_stats) {
			result.cardinality += child.get().cardinality;
			result.max_cardinality =
			    RelationStatisticsHelper::AddCardinalityBounds(result.max_cardinality, child.get().max_cardinality);
		}
		break;
	case LogicalOperatorType::LOGICAL_INTERSECT:
		result.cardinality = child_stats[0].get().cardinality;
		for (auto &child : child_stats) {
			result.cardinality = MinValue(result.cardinality, child.get().cardinality);
			auto maximum = child.get().max_cardinality;
			if (maximum.IsValid()) {
				result.max_cardinality = optional_idx(
				    result.max_cardinality.IsValid() ? MinValue(result.max_cardinality.GetIndex(), maximum.GetIndex())
				                                     : maximum.GetIndex());
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_EXCEPT:
		result.cardinality = child_stats[0].get().cardinality;
		result.max_cardinality = child_stats[0].get().max_cardinality;
		break;
	default:
		return {};
	}

	vector<vector<optional<TableColumnOrigin>>> child_origins;
	if (setop.type == LogicalOperatorType::LOGICAL_UNION && child_stats.size() > 1) {
		child_origins.reserve(child_stats.size());
		for (idx_t child_index = 0; child_index < child_stats.size(); child_index++) {
			child_origins.push_back(ColumnOriginHelper::GetTableColumnOrigins(*setop.children[child_index]));
		}
	}

	auto bindings = setop.GetColumnBindings();
	for (idx_t column_idx = 0; column_idx < bindings.size(); column_idx++) {
		for (auto &child : child_stats) {
			if (column_idx >= child.get().columns.size()) {
				return {};
			}
		}
		if (setop.type == LogicalOperatorType::LOGICAL_UNION && child_stats.size() > 1) {
			auto column = EstimateUnionColumn(child_stats, child_origins, column_idx, bindings[column_idx]);
			if (column) {
				result.columns.push_back(std::move(*column));
				continue;
			}
		}
		auto &first_column = child_stats[0].get().columns[column_idx];
		auto total_domain = first_column.total_domain;
		auto current_domain = first_column.current_domain;
		for (idx_t child_idx = 1; child_idx < child_stats.size(); child_idx++) {
			auto &child_column = child_stats[child_idx].get().columns[column_idx];
			switch (setop.type) {
			case LogicalOperatorType::LOGICAL_UNION:
				total_domain.distinct_count += child_column.total_domain.distinct_count;
				current_domain.distinct_count += child_column.current_domain.distinct_count;
				total_domain.source = DistinctCountSource::CARDINALITY;
				current_domain.source = DistinctCountSource::CARDINALITY;
				break;
			case LogicalOperatorType::LOGICAL_INTERSECT:
				total_domain.distinct_count =
				    MinValue(total_domain.distinct_count, child_column.total_domain.distinct_count);
				current_domain.distinct_count =
				    MinValue(current_domain.distinct_count, child_column.current_domain.distinct_count);
				total_domain.source = DistinctCountSource::CARDINALITY;
				current_domain.source = DistinctCountSource::CARDINALITY;
				break;
			case LogicalOperatorType::LOGICAL_EXCEPT:
				break;
			default:
				return {};
			}
		}
		total_domain.distinct_count = MaxValue(total_domain.distinct_count, current_domain.distinct_count);
		result.columns.emplace_back(bindings[column_idx], total_domain, current_domain, first_column.name);
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(bindings);
	return result;
}

RelationStats
RelationStatisticsHelper::ExtractExtensionOperatorStats(LogicalExtensionOperator &op, ClientContext &context,
                                                        const vector<reference<const RelationStats>> &child_stats) {
	RelationStats result;
	// The operator can add or remove rows, so there is no upper bound.
	result.cardinality = op.EstimateCardinality(context);
	result.stats_initialized = true;
	result.table_name = Identifier(op.GetName());
	RelationColumnStatsLookup child_columns;
	for (auto &child : child_stats) {
		child_columns.AddRelation(child.get());
	}
	auto bindings = op.GetColumnBindings();
	for (auto &binding : bindings) {
		auto child_column = child_columns.Find(binding);
		if (child_column) {
			result.columns.emplace_back(binding, child_column->total_domain, child_column->current_domain,
			                            child_column->name);
		} else {
			result.columns.emplace_back(binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
			                            Identifier("extension"));
		}
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(bindings);
	return result;
}

RelationStats RelationStatisticsHelper::ExtractExplainStats(LogicalOperator &op) {
	RelationStats result;
	result.cardinality = 3;
	result.max_cardinality = optional_idx(3);
	result.stats_initialized = true;
	result.table_name = Identifier(op.GetName());
	for (auto &binding : op.GetColumnBindings()) {
		result.columns.emplace_back(binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
		                            Identifier("explain"));
	}
	result.Verify(op.GetColumnBindings());
	return result;
}

optional<RelationStats>
RelationStatisticsHelper::ExtractOperatorStats(LogicalOperator &op, ClientContext &context,
                                               const vector<reference<const RelationStats>> &child_stats) {
	if (child_stats.size() != op.children.size()) {
		return {};
	}
	for (idx_t child_idx = 0; child_idx < child_stats.size(); child_idx++) {
		auto &stats = child_stats[child_idx].get();
		if (!stats.stats_initialized || !stats.MatchesBindings(op.children[child_idx]->GetColumnBindings())) {
			return {};
		}
	}
	return ExtractValidatedOperatorStats(op, context, child_stats, [&] { return op.GetColumnBindings(); });
}

optional<RelationStats>
RelationStatisticsHelper::ExtractOperatorStats(LogicalOperator &op, ClientContext &context,
                                               const vector<reference<const RelationStats>> &child_stats,
                                               const vector<ColumnBinding> &bindings) {
	if (child_stats.size() != op.children.size()) {
		return {};
	}
	return ExtractValidatedOperatorStats(op, context, child_stats,
	                                     [&]() -> const vector<ColumnBinding> & { return bindings; });
}

template <class GET_BINDINGS>
optional<RelationStats>
RelationStatisticsHelper::ExtractValidatedOperatorStats(LogicalOperator &op, ClientContext &context,
                                                        const vector<reference<const RelationStats>> &child_stats,
                                                        GET_BINDINGS get_bindings) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		if (child_stats.empty()) {
			return ExtractGetStats(op.Cast<LogicalGet>(), context);
		}
		return child_stats.size() == 1 ? ExtractGetWithChildStats(op.Cast<LogicalGet>(), context, child_stats[0].get())
		                               : optional<RelationStats>();
	case LogicalOperatorType::LOGICAL_DELIM_GET:
		return ExtractDelimGetStats(op.Cast<LogicalDelimGet>(), context);
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		return ExtractDummyScanStats(op.Cast<LogicalDummyScan>(), context);
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		return ExtractExpressionGetStats(op.Cast<LogicalExpressionGet>(), context);
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
		return ExtractColumnDataGetStats(op.Cast<LogicalColumnDataGet>(), context);
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return ExtractProjectionStats(op.Cast<LogicalProjection>(), child_stats[0].get(), context);
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return ExtractAggregationStats(op.Cast<LogicalAggregate>(), child_stats[0].get(), context);
	case LogicalOperatorType::LOGICAL_WINDOW:
		return ExtractWindowStats(op.Cast<LogicalWindow>(), child_stats[0].get());
	case LogicalOperatorType::LOGICAL_FILTER: {
		if (child_stats.size() != 1) {
			return {};
		}
		vector<ColumnBinding> child_bindings;
		child_bindings.reserve(child_stats[0].get().columns.size());
		for (auto &column : child_stats[0].get().columns) {
			child_bindings.push_back(column.binding);
		}
		return ExtractFilterStats(child_stats[0], op.expressions, child_bindings, get_bindings());
	}
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return child_stats.size() == 1 ? ProjectOutputStats(child_stats[0].get(), get_bindings())
		                               : optional<RelationStats>();
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return child_stats.size() == 2 ? ProjectOutputStats(child_stats[1].get(), get_bindings())
		                               : optional<RelationStats>();
	case LogicalOperatorType::LOGICAL_UNNEST:
		return ExtractUnnestStats(op, child_stats[0].get(), context);
	case LogicalOperatorType::LOGICAL_LIMIT: {
		if (child_stats.size() != 1) {
			return {};
		}
		return ExtractLimitStats(op.Cast<LogicalLimit>(), child_stats[0].get());
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if (child_stats.size() != 2) {
			return {};
		}
		return ExtractComparisonJoinStats(op.Cast<LogicalComparisonJoin>(), child_stats, get_bindings());
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		if (child_stats.size() != 2) {
			return {};
		}
		return ExtractCrossProductStats(op, child_stats, get_bindings());
	case LogicalOperatorType::LOGICAL_NEAREST_JOIN:
		if (child_stats.size() != 2) {
			return {};
		}
		return ExtractNearestJoinStats(op.Cast<LogicalNearestJoin>(), child_stats, get_bindings());
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
		return ExtractSetOperationStats(op.Cast<LogicalSetOperation>(), child_stats);
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		return ExtractEmptyResultStats(op.Cast<LogicalEmptyResult>());
	case LogicalOperatorType::LOGICAL_EXPLAIN:
		return ExtractExplainStats(op);
	case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR:
		return ExtractExtensionOperatorStats(op.Cast<LogicalExtensionOperator>(), context, child_stats);
	default:
		return {};
	}
}

} // namespace duckdb
