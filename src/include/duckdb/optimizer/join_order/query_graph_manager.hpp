//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/query_graph_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/optimizer/join_order/join_node.hpp"
#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/optimizer/join_order/join_relation_set.hpp"
#include "duckdb/optimizer/join_order/query_graph.hpp"
#include "duckdb/optimizer/join_order/relation_manager.hpp"
#include "duckdb/optimizer/join_order/join_order_operator.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {

class QueryGraphEdges;
class CardinalityEstimator;
struct CardinalityStage;

struct GenerateJoinRelation {
public:
	GenerateJoinRelation(optional_ptr<JoinRelationSet> set, unique_ptr<LogicalOperator> op_p, RelationStats stats_p);

public:
	optional_ptr<JoinRelationSet> set;
	unique_ptr<LogicalOperator> op;
	RelationStats stats;
};

enum class PlanEstimateUpdate { KEEP, UPDATE };

//! The QueryGraphManager manages the process of extracting the reorderable and nonreorderable operations
//! from the logical plan and creating the intermediate structures needed by the plan enumerator.
//! When the plan enumerator finishes, the Query Graph Manger can then recreate the logical plan.
class QueryGraphManager {
public:
	explicit QueryGraphManager(ClientContext &context);

public:
	//! Region extraction and canonical statistics projection.
	//! Optimize non-reorderable inputs while extracting the join relations.
	bool Build(JoinOrderOptimizer &optimizer, LogicalOperator &op);
	//! Prepare an inner-join region without mutating or enumerating its plan.
	bool BuildForEstimation(RelationStatsExtractor &extractor, LogicalOperator &op);
	optional<RelationStats> ProjectStats(CardinalityEstimator &estimator, JoinRelationSet &set,
	                                     const vector<ColumnBinding> &bindings) const;
	//! Project a complete region through its original unary ancestors without reconstructing the join order.
	optional<RelationStats> ProjectRetainedStats(CardinalityEstimator &estimator, JoinRelationSet &set,
	                                             LogicalOperator &plan,
	                                             PlanEstimateUpdate update_estimates = PlanEstimateUpdate::KEEP);

	//! Reconstruct the logical plan using the plan found by the plan enumerator
	GenerateJoinRelation Reconstruct(unique_ptr<LogicalOperator> plan, CardinalityEstimator &estimator);

	//! Connectivity and candidate legality.
	//! Plan enumerator may not find a full plan and therefore will need to create cross  products to create edges.
	void CreateQueryGraphCrossProduct(JoinRelationSet &left, JoinRelationSet &right);
	//! Admit original cross-product edges when the current hyperedges cannot complete enumeration.
	bool ActivateRequiredCrossProducts();
	//! Whether the predicate graph still has disconnected components.
	bool RequiresCrossProduct() const;
	bool IsConnectionApplicable(const NeighborInfo &connection, const JoinRelationSet &left,
	                            const JoinRelationSet &right) const;
	bool IsJoinOrderCandidate(optional_ptr<JoinOrderOperator> selected_operator, bool generated_cross_product,
	                          JoinRelationSet &left, JoinRelationSet &right);
	bool CanCreateCrossProduct(const JoinRelationSet &left, const JoinRelationSet &right) const;

	//! Get a reference to the QueryGraphEdges structure that stores edges between nodes and hypernodes.
	const QueryGraphEdges &GetQueryGraphEdges() const;
	const JoinPredicateModel &GetPredicateModel() const;
	const vector<unique_ptr<JoinOrderOperator>> &GetJoinOperators() const;

private:
	struct JoinReconstructionStep;
	struct RetainedPlan;
	struct ExactEqualityKey {
		idx_t group;
		unique_ptr<Expression> expression;
	};

	//! Normalize extracted predicates and prepare immutable region evidence.
	void PreparePredicateModel(LogicalOperator &op);
	void GetColumnBinding(const Expression &expression, ColumnBinding &binding);
	void GetEquivalenceBinding(const Expression &expression, ColumnBinding &binding);
	void BindFilterEndpoints();
	void CreateHyperGraphEdges();
	void BuildPredicateModel();
	void BuildLeftJoinPredicates();
	void BuildInnerCompanionSets();

	//! Track connected components while admitting graph edges.
	idx_t FindGraphComponent(RelationIndex relation);
	idx_t GetGraphComponent(RelationIndex relation) const;
	void ConnectGraphComponents(const JoinRelationSet &left, const JoinRelationSet &right);

	//! Translate published bindings and project through original unary ancestors.
	bool NormalizeStatsBindings(const vector<ColumnBinding> &bindings, vector<ColumnBinding> &normalized) const;
	static void RestoreStatsBindings(optional<RelationStats> &stats, const vector<ColumnBinding> &bindings);
	optional<RelationStats> ProjectStageStats(CardinalityEstimator &estimator, JoinRelationSet &set,
	                                          const vector<ColumnBinding> &bindings, const CardinalityStage &stage,
	                                          const vector<RelationStats> &original_inputs);
	RelationStats ApplyAncestorStats(const vector<reference<LogicalOperator>> &ancestors, RelationStats stats,
	                                 PlanEstimateUpdate update_estimates,
	                                 optional_ptr<LogicalOperator> through = nullptr);

	//! Recover original occurrence scopes before annotating a retained plan.
	RetainedPlan CollectRetainedPlan(LogicalOperator &plan);
	CardinalityStage GetRetainedStage(const RetainedPlan &retained, idx_t step_index, CardinalityEstimator &estimator);
	void UpdateRetainedEstimates(CardinalityEstimator &estimator, LogicalOperator &plan,
	                             const vector<reference<LogicalOperator>> &ancestors);

	//! Decide placement and estimate selected stages before moving any expressions.
	vector<JoinReconstructionStep> PlanReconstruction(JoinRelationSet &set, CardinalityEstimator &estimator);
	vector<JoinReconstructionStep> CollectReconstructionSteps(JoinRelationSet &set) const;
	vector<reference<FilterInfo>> GetPendingFilters(const vector<JoinReconstructionStep> &steps) const;
	void AssignPendingFilters(vector<JoinReconstructionStep> &steps);
	void EstimateReconstructionStages(vector<JoinReconstructionStep> &steps, CardinalityEstimator &estimator);

	//! Capture executable equalities before consuming the original predicates.
	void PrepareExactEqualityClasses();
	void AddImpliedJoinKeys(LogicalOperator &op);

	//! Consume the selected plan and expressions exactly once.
	void ClearExtractedExpressions();
	GenerateJoinRelation GenerateJoins(vector<unique_ptr<LogicalOperator>> &extracted_relations,
	                                   vector<JoinReconstructionStep> &steps, CardinalityEstimator &estimator);
	GenerateJoinRelation ReconstructJoinNode(JoinReconstructionStep &step,
	                                         vector<unique_ptr<LogicalOperator>> &extracted_relations,
	                                         vector<GenerateJoinRelation> &children, CardinalityEstimator &estimator);
	unique_ptr<LogicalOperator> ReconstructOperatorOccurrence(JoinOrderOperator &descriptor, GenerateJoinRelation &left,
	                                                          GenerateJoinRelation &right);
	unique_ptr<LogicalOperator> ReconstructPredicateJoin(DPJoinNode &node, GenerateJoinRelation &left,
	                                                     GenerateJoinRelation &right);

public:
	//! Region inputs and canonical relation-set identities.
	ClientContext &context;
	//! manage relations and the logical operators they represent
	RelationManager relation_manager;
	//! A structure holding all the created JoinRelationSet objects
	JoinRelationSetManager set_manager;

	//! A map to store the optimal join plan found for a specific JoinRelationSet
	optional_ptr<const reference_map_t<JoinRelationSet, unique_ptr<DPJoinNode>>> plans;

private:
	//! Original operators and normalized expressions, alive until reconstruction consumes them.
	vector<reference<LogicalOperator>> filter_operators;
	vector<unique_ptr<FilterInfo>> filters_and_bindings;
	reference_map_t<Expression, idx_t> extracted_filter_expressions;
	reference_map_t<LogicalOperator, vector<idx_t>> inner_predicate_occurrences;

	//! Semantic join occurrences and reconstruction bookkeeping.
	vector<unique_ptr<JoinOrderOperator>> join_operators;
	//! Only these operator occurrences can restrict a candidate join.
	vector<reference<const JoinOrderOperator>> candidate_constraints;
	unordered_set<idx_t> operator_costing_predicates;
	unordered_set<idx_t> reconstructed_operators;
	//! Executable keys in equality classes spanning at least three region inputs.
	column_binding_map_t<ExactEqualityKey> exact_equality_keys;

	//! Candidate connectivity and INNER companion restrictions.
	vector<idx_t> inner_companion_roots;
	vector<idx_t> graph_component_roots;
	bool required_cross_products_activated = false;

	//! Graph topology and immutable predicate evidence shared with enumeration.
	QueryGraphEdges query_graph;
	JoinPredicateModel predicate_model;
};

} // namespace duckdb
