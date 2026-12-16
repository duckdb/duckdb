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
class QueryGraphManager;

//! The selected plan owns predicate placement; an evaluation owns the resulting numerical evidence.
struct CardinalityStage {
public:
	bool Empty() const {
		return deferred_filters.empty() && predicate_scopes.empty();
	}

public:
	//! Predicates evaluated above the operator being annotated.
	unordered_set<idx_t> deferred_filters;
	//! Retained plans can evaluate unscoped predicates and barriers below the canonical region root.
	unordered_map<idx_t, vector<reference<JoinRelationSet>>> predicate_scopes;
};

class CardinalityEstimator {
public:
	explicit CardinalityEstimator(QueryGraphManager &graph);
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

	//! Estimate one selected stage from original inputs and its predicate placement.
	//! Expressions and original operator conditions must remain alive for this call.
	optional<RelationStats> ProjectStageStats(JoinRelationSet &set, const vector<ColumnBinding> &bindings,
	                                          const CardinalityStage &stage, const vector<RelationStats> &relations,
	                                          const vector<unique_ptr<JoinOrderOperator>> &operators,
	                                          const join_column_sources_t &sources);

	bool IsFilterApplicable(const FilterInfo &filter, JoinRelationSet &set) const;

private:
	//! The canonical, fully conditioned evaluation used by enumeration and statistics projection.
	unique_ptr<CardinalityEstimation> estimation;
};

} // namespace duckdb
