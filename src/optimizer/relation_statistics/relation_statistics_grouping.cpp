#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"

namespace duckdb {

static void DeduplicateGroupingDomains(vector<idx_t> &groups, vector<DistinctCount> &domains,
                                       const vector<ColumnAlias> &aliases) {
	D_ASSERT(groups.size() == domains.size());
	if (aliases.empty()) {
		return;
	}
	vector<bool> redundant(groups.size(), false);
	for (auto &alias : aliases) {
		if (domains[alias.representative].distinct_count > domains[alias.alias].distinct_count) {
			domains[alias.representative] = domains[alias.alias];
			groups[alias.representative] = groups[alias.alias];
		}
		redundant[alias.alias] = true;
	}
	idx_t count = 0;
	for (idx_t i = 0; i < groups.size(); i++) {
		if (!redundant[i]) {
			groups[count] = groups[i];
			domains[count++] = domains[i];
		}
	}
	groups.resize(count);
	domains.erase(domains.begin() + NumericCast<vector<DistinctCount>::difference_type>(count), domains.end());
}

static vector<idx_t> AliasRepresentatives(idx_t count, const vector<ColumnAlias> &aliases) {
	vector<idx_t> representatives;
	representatives.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		representatives.push_back(i);
	}
	// Later merges can absorb earlier representatives. Resolve them first.
	for (idx_t i = aliases.size(); i-- > 0;) {
		representatives[aliases[i].alias] = representatives[aliases[i].representative];
	}
	return representatives;
}

static vector<ColumnAlias> CommonGroupingAliases(idx_t count, const vector<ColumnAlias> &input_aliases,
                                                 const vector<ColumnAlias> &key_aliases) {
	if (input_aliases.empty() || key_aliases.empty()) {
		return {};
	}
	auto input_representatives = AliasRepresentatives(count, input_aliases);
	auto key_representatives = AliasRepresentatives(count, key_aliases);
	map<pair<idx_t, idx_t>, idx_t> representatives;
	vector<ColumnAlias> common;
	for (idx_t i = 0; i < count; i++) {
		// A comparison dimension is redundant only in both row streams.
		auto entry = representatives.emplace(make_pair(input_representatives[i], key_representatives[i]), i);
		if (!entry.second) {
			common.push_back({entry.first->second, i});
		}
	}
	return common;
}

static vector<DistinctCount> CurrentGroupDomains(const RelationStats &input_stats, const vector<idx_t> &groups) {
	vector<DistinctCount> domains;
	domains.reserve(groups.size());
	for (auto index : groups) {
		domains.push_back(input_stats.columns[index].current_domain);
	}
	return domains;
}

static CardinalityValue EstimateGroupsWithAliases(LogicalOperator &input, const RelationStats &input_stats,
                                                  vector<idx_t> groups, vector<DistinctCount> counts,
                                                  const vector<ColumnAlias> &aliases,
                                                  RelationStatsExtractor &extractor) {
	D_ASSERT(groups.size() == counts.size());
	for (auto &count : counts) {
		if (count.distinct_count.IsZero()) {
			count.distinct_count = CardinalityValue(1);
		}
	}
	DeduplicateGroupingDomains(groups, counts, aliases);
	auto estimate = RelationStatisticsHelper::EstimateDistinctCardinality(counts, input_stats.cardinality);
	auto union_groups = extractor.EstimateUnionGroups(input, groups);
	if (union_groups) {
		// Per-arm domain products avoid inventing cross-arm combinations of grouping keys.
		return MinValue(estimate, *union_groups);
	}
	// A source-input walk stops at UNION, so the two bounds have disjoint routes.
	auto source_rows = extractor.EstimateGroupingSourceRows(input, std::move(groups));
	if (source_rows) {
		estimate = MinValue(estimate, *source_rows);
	}
	return estimate;
}

CardinalityValue RelationStatisticsHelper::EstimateGroupCardinality(LogicalOperator &input,
                                                                    const RelationStats &input_stats,
                                                                    vector<idx_t> groups,
                                                                    RelationStatsExtractor &extractor) {
	auto domains = CurrentGroupDomains(input_stats, groups);
	return EstimateGroupCardinality(input, input_stats, std::move(groups), std::move(domains), extractor);
}

CardinalityValue RelationStatisticsHelper::EstimateGroupCardinality(LogicalOperator &input,
                                                                    const RelationStats &input_stats,
                                                                    vector<idx_t> groups, vector<DistinctCount> domains,
                                                                    RelationStatsExtractor &extractor) {
	vector<ColumnAlias> aliases;
	if (groups.size() > 1) {
		RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, extractor.GetContext(),
		                              &extractor.GetCTEScope());
		aliases = properties.GetColumnAliases(input, groups);
	}
	return EstimateGroupsWithAliases(input, input_stats, std::move(groups), std::move(domains), aliases, extractor);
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
	RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, extractor.GetContext(),
	                              &extractor.GetCTEScope());
	auto input_aliases = properties.GetColumnAliases(*restriction.children[0], input_columns);
	auto key_aliases = properties.GetColumnAliases(*restriction.children[1], key_columns);
	auto input_groups = EstimateGroupsWithAliases(*restriction.children[0], input, input_columns,
	                                              CurrentGroupDomains(input, input_columns), input_aliases, extractor);
	auto key_groups = EstimateGroupsWithAliases(*restriction.children[1], keys, key_columns,
	                                            CurrentGroupDomains(keys, key_columns), key_aliases, extractor);
	// The total tuple domain predates filters; only current tuple counts are capped by current rows.
	auto source_rows = MaxValue(input.cardinality / input.row_retention, keys.cardinality / keys.row_retention);
	// Remove a total comparison dimension only when both inputs prove it redundant. A diagonal
	// on just one side still restricts the other side's Cartesian tuple space.
	auto common = CommonGroupingAliases(input_columns.size(), input_aliases, key_aliases);
	DeduplicateGroupingDomains(input_columns, total_domains, common);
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

} // namespace duckdb
