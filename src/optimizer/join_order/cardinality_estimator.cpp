#include "duckdb/optimizer/join_order/cardinality_estimator.hpp"

#include "duckdb/optimizer/join_order/cardinality_estimation.hpp"
#include "duckdb/optimizer/join_order/query_graph_manager.hpp"

namespace duckdb {

CardinalityEstimator::CardinalityEstimator(QueryGraphManager &graph)
    : estimation(make_uniq<CardinalityEstimation>(graph.set_manager, graph.GetPredicateModel(),
                                                  graph.relation_manager.GetSharedGroupDomains())) {
}

CardinalityEstimator::CardinalityEstimator(JoinRelationSetManager &set_manager,
                                           const JoinPredicateModel &predicate_model)
    : estimation(make_uniq<CardinalityEstimation>(set_manager, predicate_model)) {
}

CardinalityEstimator::~CardinalityEstimator() {
}

void CardinalityEstimator::Initialize(vector<RelationStats> relations,
                                      const vector<unique_ptr<JoinOrderOperator>> &operators,
                                      const join_column_sources_t &sources) {
	estimation->Initialize(std::move(relations), operators, sources);
}

CardinalityValue CardinalityEstimator::EstimateCardinality(JoinRelationSet &set) {
	return estimation->EstimateCardinality(set);
}

CardinalityValue CardinalityEstimator::EstimateCardinalityForCost(JoinRelationSet &set) {
	return estimation->EstimateCardinalityForCost(set);
}

optional<RelationStats> CardinalityEstimator::ProjectStats(JoinRelationSet &set,
                                                           const vector<ColumnBinding> &bindings) {
	return estimation->ProjectStats(set, bindings);
}

optional<RelationStats> CardinalityEstimator::ProjectStageStats(JoinRelationSet &set,
                                                                const vector<ColumnBinding> &bindings,
                                                                const CardinalityStage &stage,
                                                                const vector<RelationStats> &relations,
                                                                const vector<unique_ptr<JoinOrderOperator>> &operators,
                                                                const join_column_sources_t &sources) {
	return estimation->ProjectStageStats(set, bindings, stage, relations, operators, sources);
}

bool CardinalityEstimator::IsFilterApplicable(const FilterInfo &filter, JoinRelationSet &set) const {
	return estimation->IsFilterApplicable(filter, set);
}

} // namespace duckdb
