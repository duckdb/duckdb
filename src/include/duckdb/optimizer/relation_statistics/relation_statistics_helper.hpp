//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class ClientContext;
class Expression;
class LogicalAggregate;
class LogicalColumnDataGet;
class LogicalComparisonJoin;
class LogicalDelimGet;
class LogicalDummyScan;
class LogicalEmptyResult;
class LogicalExpressionGet;
class LogicalFilter;
class LogicalGet;
class LogicalLimit;
class LogicalProjection;
class LogicalWindow;
class RelationStatsExtractor;
class NodeStatistics;
struct LogicalExtensionOperator;

struct SemiAntiJoinDomain {
	CardinalityValue total_domain;
	CardinalityValue rhs_current_domain;
	ColumnBinding preserved_binding;
	ColumnBinding rhs_binding;
};

struct SemiAntiJoinCardinalityEstimate {
	CardinalityValue cardinality;
	bool used_domain_evidence;
};

struct TupleDomainRestrictionEstimate {
	double rows;
	double groups;
};

struct ExpressionDomain {
	//! The key's values, which joins compare
	DistinctCount total_domain;
	DistinctCount current_domain;
	SemiAntiJoinDomainEvidence semi_anti_join_domain_evidence;
	//! The key's groups, one for a constant, whose single value is no join domain
	DistinctCount group_count;
	optional_ptr<const RelationColumnStats> input_column;
	//! Whether group_count is evidence for the estimate, from the input column or a constant
	bool has_known_domain;
	//! Whether the key maps distinct input values to distinct values, so its count is more than an upper bound
	bool keeps_input_values;
};

//! Row-local evidence for zip-and-pad UNNEST. Total input elements are used only for costing.
struct UnnestWidth {
	idx_t minimum;
	optional_idx maximum;

	optional_idx Exact() const;
	void ZipWith(const UnnestWidth &other);
};

class RelationStatisticsHelper {
public:
	static constexpr double DEFAULT_SELECTIVITY = 0.2;

public:
	static RelationStats ExtractGetStats(LogicalGet &get, ClientContext &context);
	static RelationStats ExtractGetStats(LogicalGet &get, ClientContext &context, idx_t source_cardinality);
	static RelationStats ExtractGetStats(LogicalGet &get, ClientContext &context, const NodeStatistics &source_stats);
	static RelationStats ExtractDelimGetStats(LogicalDelimGet &delim_get, ClientContext &context);
	static RelationStats ExtractDummyScanStats(LogicalDummyScan &dummy_scan, ClientContext &context);
	static RelationStats ExtractExpressionGetStats(LogicalExpressionGet &expression_get, ClientContext &context);
	static RelationStats ExtractColumnDataGetStats(LogicalColumnDataGet &column_data_get, ClientContext &context);
	static RelationStats ExtractExplainStats(LogicalOperator &op);
	//! Default statistics: domains of child columns pass through, new columns can be distinct in every row.
	static RelationStats ExtractExtensionOperatorStats(LogicalExtensionOperator &op, ClientContext &context,
	                                                   const vector<reference<const RelationStats>> &child_stats);
	static optional<RelationStats> ExtractOperatorStats(LogicalOperator &op, ClientContext &context,
	                                                    const vector<reference<const RelationStats>> &child_stats);
	//! The caller has already validated the child snapshots and resolved the output layout.
	static optional<RelationStats> ExtractOperatorStats(LogicalOperator &op, ClientContext &context,
	                                                    const vector<reference<const RelationStats>> &child_stats,
	                                                    const vector<ColumnBinding> &bindings);
	static optional<RelationStats> ExtractProjectionStats(LogicalProjection &projection,
	                                                      const RelationStats &child_stats, ClientContext &context);
	//! Value domain and group count of a GROUP BY key over the child columns, empty when its column is unknown
	static optional<ExpressionDomain> ExtractGroupKeyDomain(Expression &expression,
	                                                        const RelationColumnStatsLookup &child_columns,
	                                                        CardinalityValue cardinality, ClientContext &context);
	static optional<RelationStats> ExtractAggregationStats(LogicalAggregate &aggregate,
	                                                       const RelationStats &child_stats, ClientContext &context);
	//! Reuse the caller snapshot for aggregate input refinements.
	static optional<RelationStats> ExtractAggregationStats(LogicalAggregate &aggregate,
	                                                       const RelationStats &child_stats,
	                                                       RelationStatsExtractor &extractor);
	static optional<RelationStats> ExtractWindowStats(LogicalWindow &window, const RelationStats &child_stats);
	static optional<RelationStats> ExtractFilterStats(LogicalFilter &filter, const RelationStats &child_stats);
	static optional<RelationStats> ExtractFilterStats(LogicalFilter &filter, const RelationStats &child_stats,
	                                                  const vector<unique_ptr<Expression>> &expressions);
	//! Resolve positional predicates against the input and project the conditioned columns to the output.
	static optional<RelationStats> ExtractFilterStats(const RelationStats &child_stats,
	                                                  const vector<unique_ptr<Expression>> &expressions,
	                                                  const vector<ColumnBinding> &input_bindings,
	                                                  const vector<ColumnBinding> &output_bindings);
	//! Condition an input snapshot without requiring an attached logical operator or changing its layout.
	static RelationStats ConditionFilterStats(const RelationStats &input,
	                                          const vector<unique_ptr<Expression>> &expressions,
	                                          const vector<ColumnBinding> &bindings);
	static RelationStats ConditionFilterStats(const RelationStats &input,
	                                          const vector<reference<const Expression>> &expressions,
	                                          const vector<ColumnBinding> &bindings);
	static optional<RelationStats> ExtractLimitStats(LogicalLimit &limit, const RelationStats &child_stats);
	static RelationStats ExtractEmptyResultStats(LogicalEmptyResult &empty);
	static optional<RelationStats> ProjectOutputStats(const RelationStats &stats, LogicalOperator &op);
	static optional<RelationStats> ProjectOutputStats(const RelationStats &stats,
	                                                  const vector<ColumnBinding> &bindings);
	static optional<RelationStats> RebindOutputStats(const RelationStats &stats, LogicalOperator &op);
	//! A frontier row estimate carries no value-domain, uniqueness or cardinality-bound evidence from its seed.
	static RelationStats RecursiveReferenceStats(const RelationStats &input, CardinalityValue rows);
	static optional<DistinctCount> SelectTotalDomain(const vector<DistinctCount> &domains);
	static void ApplySemiAntiJoinStats(LogicalComparisonJoin &join, const RelationStats &left,
	                                   const RelationStats &right, RelationStats &result);
	static idx_t CardinalityFromDouble(double cardinality);
	static CardinalityValue EstimateDistinctCardinality(const vector<DistinctCount> &distinct_counts,
	                                                    CardinalityValue input_cardinality);
	//! Group direct input columns using structural aliases and available source/UNION bounds.
	//! The snapshot and group indices use the input operator's output binding order.
	static CardinalityValue EstimateGroupCardinality(LogicalOperator &input, const RelationStats &input_stats,
	                                                 vector<idx_t> groups, RelationStatsExtractor &extractor);
	//! Whether the expression and its children have fully resolved types. Unresolved prepared parameters can leave
	//! UNKNOWN types in a plan, which the statistics callbacks' input contract does not cover. Such plans are
	//! re-optimized once the parameters are bound.
	static bool ExpressionTypesResolved(const Expression &expr);
	//! Rescale carried list statistics' element count when the rows holding the lists are duplicated.
	//! Derive the list statistics of an expression from the carried column statistics. Statistics callbacks of
	//! LIST-returning functions run on the recursively derived child statistics. Null when unknown.
	static shared_ptr<BaseStatistics> DeriveListStats(Expression &expr, const RelationColumnStatsLookup &columns,
	                                                  ClientContext &context);
	static shared_ptr<BaseStatistics> ScaleListStats(const shared_ptr<BaseStatistics> &list_stats,
	                                                 CardinalityValue source_cardinality,
	                                                 CardinalityValue result_cardinality);
	static DistinctCount EstimateCurrentDomain(const DistinctCount &current_domain, CardinalityValue input_cardinality,
	                                           CardinalityValue output_cardinality);
	static void ApplyCardinality(RelationStats &stats, CardinalityValue output_cardinality);
	static optional_idx AddCardinalityBounds(optional_idx left, optional_idx right);
	static optional_idx MultiplyCardinalityBounds(optional_idx left, optional_idx right);
	static UnnestWidth GetUnnestWidth(const LogicalType &type, optional_ptr<const BaseStatistics> stats);
	//! Use the bound cast's own statistics rules for an array cast to a list.
	static unique_ptr<BaseStatistics>
	DeriveArrayToListStats(Expression &expr, optional_ptr<const BaseStatistics> source_stats, ClientContext &context);
	static optional_idx JoinCardinalityBound(JoinType type, optional_idx left, optional_idx right);
	//! Share fallback policy between ordinary statistics and scaled join cardinalities.
	static CardinalityValue EstimateSemiAntiJoinFallbackCardinality(CardinalityValue preserved_cardinality,
	                                                                CardinalityValue rhs_cardinality,
	                                                                JoinType join_type) {
		auto is_anti = join_type == JoinType::ANTI || join_type == JoinType::RIGHT_ANTI;
		if (rhs_cardinality.IsZero()) {
			return is_anti ? preserved_cardinality : CardinalityValue(0);
		}
		return preserved_cardinality * CardinalityValue(DEFAULT_SELECTIVITY);
	}
	static SemiAntiJoinCardinalityEstimate EstimateSemiAntiJoinFallback(CardinalityValue preserved_cardinality,
	                                                                    CardinalityValue rhs_cardinality,
	                                                                    JoinType join_type);
	static SemiAntiJoinCardinalityEstimate
	EstimateSemiAntiJoinCardinality(CardinalityValue preserved_cardinality, CardinalityValue rhs_cardinality,
	                                CardinalityValue rhs_row_retention, JoinType join_type,
	                                const vector<SemiAntiJoinDomain> &domains, bool has_residual);
	static SemiAntiJoinCardinalityEstimate
	EstimateSemiAntiJoinCardinality(LogicalComparisonJoin &join, const RelationStats &left, const RelationStats &right);
	//! Estimate rows and groups for a matched tuple restriction with column-reference conditions.
	static optional<TupleDomainRestrictionEstimate> EstimateTupleDomainRestriction(LogicalComparisonJoin &restriction,
	                                                                               const RelationStats &input,
	                                                                               const RelationStats &keys,
	                                                                               RelationStatsExtractor &extractor);
	static optional_idx EstimateDirectFilterDomain(const Expression &expression, optional<ColumnBinding> target_binding,
	                                               idx_t maximum_domain);
	//! max - min + 1 of an integer or temporal min/max range, invalid if unknown or overflowing
	static optional_idx NumericStatsDistinctCount(const BaseStatistics &stats);

private:
	template <class GET_BINDINGS>
	static optional<RelationStats>
	ExtractValidatedOperatorStats(LogicalOperator &op, ClientContext &context,
	                              const vector<reference<const RelationStats>> &child_stats, GET_BINDINGS get_bindings);
	static unique_ptr<BaseStatistics> GetColumnStatistics(LogicalGet &get, ClientContext &context,
	                                                      const ColumnIndex &column_id);
};

} // namespace duckdb
