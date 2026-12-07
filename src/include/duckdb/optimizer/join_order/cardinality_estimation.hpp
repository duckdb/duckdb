//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/cardinality_estimation.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/optimizer/join_order/cardinality_estimator.hpp"

namespace duckdb {

class JoinEqualityClosure;
struct RelationsSetToStats;
struct FilterInfoWithTotalDomains;
struct LogicalJoinStats;
struct ResidualFilterStats;

struct RegionEstimate {
public:
	CardinalityValue cardinality;
	optional_idx maximum;
	CardinalityValue row_retention;
};

enum class JoinSelectivityModel {
	//! Estimate relation subgraphs, retaining composite-key heuristics and unknown-domain fallbacks.
	RELATION_GRAPH,
	//! Count distinct equality connections using reliable column domains.
	INDEPENDENT_EQUALITIES
};

struct JoinSelectivityPolicy {
	JoinSelectivityModel model = JoinSelectivityModel::RELATION_GRAPH;
	//! Scalar blocks outside composite cycles, identified once for all subsets and stages.
	unordered_set<idx_t> independent_predicates;
};

//! Numerical evidence and memoized results for one fixed predicate evaluation.
//! The predicate model and relation-set identities remain owned by the join region.
class CardinalityEstimation {
public:
	CardinalityEstimation(JoinRelationSetManager &set_manager, const JoinPredicateModel &predicate_model,
	                      CardinalityStage stage = {});
	~CardinalityEstimation();

public:
	//! Prepare once, then answer requests from this evaluation's evidence and caches.
	void Initialize(vector<RelationStats> relations, const vector<unique_ptr<JoinOrderOperator>> &operators,
	                const join_column_sources_t &sources,
	                optional_ptr<const JoinSelectivityPolicy> inherited_policy = {});
	CardinalityValue EstimateCardinality(JoinRelationSet &set);
	CardinalityValue EstimateCardinalityForCost(JoinRelationSet &set);
	optional<RelationStats> ProjectStats(JoinRelationSet &set, const vector<ColumnBinding> &bindings);

	//! Temporary stage evaluation inherits the canonical numerical model.
	optional<RelationStats> ProjectStageStats(JoinRelationSet &set, const vector<ColumnBinding> &bindings,
	                                          const CardinalityStage &stage, const vector<RelationStats> &relations,
	                                          const vector<unique_ptr<JoinOrderOperator>> &operators,
	                                          const join_column_sources_t &sources);

	bool IsFilterApplicable(const FilterInfo &filter, JoinRelationSet &set) const;

private:
	class ColumnProjection;
	class CompositeJoinPairCaps;
	struct SelectivityState;
	enum class EqualityConnection { CONSERVATIVE, NEW, REDUNDANT };

	//! Prepare numerical evidence for the fixed predicate stage.
	void PrepareStageEqualities(const vector<unique_ptr<JoinOrderOperator>> &operators);
	void ConditionLeafFilters();
	const JoinEqualityClosure &GetEqualities() const;
	void InitEquivalentRelations();
	void UpdateTotalDomains(RelationIndex relation, const RelationStats &stats, const join_column_sources_t &sources);
	void RestrictFilterDomains(const vector<RelationStats> &relation_stats);
	void AddRelationStats(const FilterInfo &filter_info);
	bool SingleColumnFilter(const FilterInfo &filter_info);
	bool EmptyFilter(const FilterInfo &filter_info);
	void InitializeEdgeIndex();
	bool TryGetCandidateEdges(const JoinRelationSet &set, vector<idx_t> &candidates) const;
	JoinSelectivityPolicy ChooseSelectivityPolicy();

	//! Estimate the rows and columns of a requested relation set.
	optional_ptr<const LogicalJoinStats> FindBoundary(JoinRelationSet &set, optional_ptr<JoinRelationSet> &region);
	optional<RelationColumnStats> ProjectColumn(JoinRelationSet &set, ColumnBinding binding);
	//! Rows holding values of this binding, excluding NULL-extended rows.
	CardinalityValue EstimateValueRows(JoinRelationSet &set, ColumnBinding binding);
	SemiAntiJoinCardinalityEstimate EstimateMembership(const LogicalJoinStats &boundary, JoinRelationSet &left,
	                                                   JoinRelationSet &right, JoinType join_type,
	                                                   vector<SemiAntiJoinDomain> &domains);
	RegionEstimate EstimateLeftJoinCardinality(const LogicalJoinStats &boundary, JoinRelationSet &left,
	                                           JoinRelationSet &right);
	bool HasScopedSingletonResidual(JoinRelationSet &set) const;
	CardinalityValue GetNumerator(JoinRelationSet &set);

	//! Apply ordered predicate selectivities and composite-key caps.
	CardinalityValue GetInnerSelectivity(JoinRelationSet &set);
	CardinalityValue GetJoinSelectivity(JoinRelationSet &set, JoinRelationSet &left, JoinRelationSet &right);
	CardinalityValue GetSelectivity(JoinRelationSet &set);
	CardinalityValue CalculateInnerJoinSelectivity(CardinalityValue base_selectivity,
	                                               FilterInfoWithTotalDomains &filter);
	CardinalityValue GetLeftJoinSelectivity(const JoinOrderOperator &join_operator);
	CardinalityValue GetJoinPairCap(JoinRelationSet &join_pair);
	//! Key combinations when equalities cover an input unique key, or zero without such coverage.
	CardinalityValue GetUniqueJoinPairDomain(JoinRelationSet &join_pair);
	void ProcessSelectivityEdge(FilterInfoWithTotalDomains &edge, JoinRelationSet &requested_set,
	                            SelectivityState &state);
	void CreateSelectivitySubgraph(FilterInfoWithTotalDomains &edge, JoinRelationSet &edge_left_set,
	                               JoinRelationSet &edge_right_set, SelectivityState &state);
	void ExtendSelectivitySubgraph(idx_t subgraph_index, FilterInfoWithTotalDomains &edge,
	                               JoinRelationSet &edge_left_set, JoinRelationSet &edge_right_set,
	                               bool can_increment_existing_join, EqualityConnection connection,
	                               SelectivityState &state);
	void MergeSelectivitySubgraphs(const vector<idx_t> &subgraph_connections, FilterInfoWithTotalDomains &edge,
	                               SelectivityState &state);
	void MergeDisconnectedSelectivitySubgraphs(SelectivityState &state);

private:
	//! Region-owned predicate identities and fixed placement for this evaluation.
	JoinRelationSetManager &set_manager;
	const JoinPredicateModel &predicate_model;
	const CardinalityStage stage;

	//! Conditioned input statistics and ordered evidence used by enumeration and projection.
	unique_ptr<JoinEqualityClosure> active_equalities;
	//! Edges borrow their domain estimates; keep this storage before edges.
	vector<RelationsSetToStats> relation_set_stats;
	vector<FilterInfoWithTotalDomains> edges;
	//! Each edge is indexed by one of the relations required by its filter.
	vector<vector<idx_t>> edges_by_relation;
	vector<idx_t> unscoped_edges;
	vector<RelationStats> leaves;
	vector<reference<const JoinOrderOperator>> operators;
	vector<LogicalJoinStats> boundaries;
	vector<ResidualFilterStats> residual_filters;
	unordered_set<idx_t> leaf_filters;
	//! Select once so every memoized subset uses the same model.
	JoinSelectivityPolicy selectivity_policy;

	//! Memoized results for this stage only.
	reference_map_t<JoinRelationSet, CardinalityValue> inner_selectivities;
	reference_map_t<JoinRelationSet, RegionEstimate> cardinalities;
	//! Only requested columns at semantic boundaries; inner subsets do not acquire full column vectors.
	reference_map_t<JoinRelationSet, column_binding_map_t<RelationColumnStats>> projected_columns;
};

} // namespace duckdb
