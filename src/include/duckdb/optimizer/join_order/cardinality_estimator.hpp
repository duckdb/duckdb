//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/cardinality_estimator.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/relation_statistics/cardinality_value.hpp"
#include "duckdb/optimizer/join_order/join_order_operator.hpp"
#include "duckdb/optimizer/join_order/join_relation_set.hpp"
#include "duckdb/optimizer/join_order/join_order_source_stats.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"

namespace duckdb {

class FilterInfo;
class JoinPredicateModel;
class CardinalityEstimation;

class CardinalityEstimator {
public:
	CardinalityEstimator(JoinRelationSetManager &set_manager, const JoinPredicateModel &predicate_model);
	~CardinalityEstimator();

public:
	//! Initialize immutable logical statistics before estimating any relation set.
	void Initialize(vector<RelationStats> relations, const vector<unique_ptr<JoinOrderOperator>> &operators = {},
	                const join_column_sources_t &sources = {});
	//! All equivalent plans in a memo group share this estimate.
	CardinalityValue EstimateCardinality(JoinRelationSet &set);
	//! Cost adaptation never changes the memoized raw point.
	CardinalityValue EstimateCardinalityForCost(JoinRelationSet &set);
	//! Project immutable region statistics, independently of the selected physical split.
	optional<RelationStats> ProjectStats(JoinRelationSet &set, const vector<ColumnBinding> &bindings);
	//! Estimate one selected stage from original inputs, before the listed filters execute.
	//! Expressions and original operator conditions must remain alive for this call.
	optional<RelationStats> ProjectStatsBeforeFilters(JoinRelationSet &set, const vector<ColumnBinding> &bindings,
	                                                  const unordered_set<idx_t> &deferred,
	                                                  const vector<RelationStats> &relations,
	                                                  const vector<unique_ptr<JoinOrderOperator>> &operators,
	                                                  const join_column_sources_t &sources);

private:
	//! The canonical, fully conditioned evaluation used by enumeration and statistics projection.
	unique_ptr<CardinalityEstimation> estimation;
};

} // namespace duckdb
