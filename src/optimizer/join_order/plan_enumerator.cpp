#include "duckdb/optimizer/join_order/plan_enumerator.hpp"

#include "duckdb/main/settings/approximate_join_order_threshold.hpp"
#include "duckdb/main/settings/debug_force_no_cross_product.hpp"
#include "duckdb/optimizer/join_order/dphyp_enumerator.hpp"
#include "duckdb/optimizer/join_order/linearized_plan_enumerator.hpp"
#include "duckdb/optimizer/join_order/query_graph_manager.hpp"

#include <cmath>

namespace duckdb {

PlanEnumerator::PlanEnumerator(QueryGraphManager &graph, CostModel &cost_model, const QueryGraphEdges &edges)
    : query_graph_manager(graph), cost_model(cost_model), query_graph(edges),
      candidate_evaluator(graph, cost_model, edges) {
}

const JoinOrderPlanMap &PlanEnumerator::GetPlans() const {
	return plans;
}

void PlanEnumerator::InitLeafPlans() {
	candidate_evaluator.InitLeafPlans(plans, query_graph_manager.relation_manager.GetRelationStats());
}

bool PlanEnumerator::TrySolveScalarCrossProduct() {
	if (query_graph_manager.relation_manager.HasRecursiveRelations() ||
	    !query_graph_manager.GetPredicateModel().GetPredicates().empty()) {
		return false;
	}
	for (auto &op : query_graph_manager.GetJoinOperators()) {
		if (op->type != JoinOrderOperatorType::CROSS_PRODUCT || !op->conditions.empty() ||
		    !op->conflict_rules.empty() || !op->left_total_set.get().Empty() || !op->right_total_set.get().Empty()) {
			return false;
		}
	}
	vector<reference<DPJoinNode>> scalars;
	optional_ptr<DPJoinNode> non_scalar;
	for (idx_t i = 0; i < query_graph_manager.relation_manager.NumRelations(); i++) {
		auto &set = query_graph_manager.set_manager.GetJoinRelation(RelationIndex(i));
		auto &leaf = *plans.at(set);
		if (leaf.cardinality.HasSameRepresentation(CardinalityValue(1))) {
			scalars.push_back(leaf);
		} else {
			if (non_scalar || leaf.cardinality < CardinalityValue(1) || !std::isfinite(leaf.cardinality.GetDouble())) {
				return false;
			}
			non_scalar = leaf;
		}
	}
	if (scalars.empty()) {
		return false;
	}
	auto join = [&](DPJoinNode &left, DPJoinNode &right) {
		NeighborInfo connection(right.set, nullptr, true);
		return candidate_evaluator.EmitPair(plans, left.set, right.set, {connection});
	};
	// Joining unit inputs first costs one row per intermediate, then the final non-scalar cardinality.
	// Use a queue to balance groups instead of repeatedly copying growing relation-set prefixes.
	for (idx_t i = 0; i + 1 < scalars.size(); i += 2) {
		auto combined = join(scalars[i], scalars[i + 1]);
		if (!combined) {
			return false;
		}
		scalars.push_back(*combined);
	}
	return !non_scalar || join(scalars.back(), *non_scalar);
}

bool PlanEnumerator::SolveJoinOrderApproximately() {
	LinearizedPlanEnumerator linearized(query_graph_manager, cost_model, candidate_evaluator);
	return linearized.SolveApproximately(plans);
}

bool PlanEnumerator::HasCompletePlan(const JoinOrderPlanMap &memo) const {
	unordered_set<RelationIndex> bindings;
	for (idx_t relation_idx = 0; relation_idx < query_graph_manager.relation_manager.NumRelations(); relation_idx++) {
		bindings.emplace(relation_idx);
	}
	auto &total_relation = query_graph_manager.set_manager.GetJoinRelation(bindings);
	return memo.find(total_relation) != memo.end();
}

bool PlanEnumerator::PlanUsesCrossProduct(const JoinOrderPlanMap &memo, const DPJoinNode &node) const {
	if (node.is_leaf) {
		return false;
	}
	if (node.generated_cross_product ||
	    (node.join_operator && node.join_operator->type == JoinOrderOperatorType::CROSS_PRODUCT)) {
		return true;
	}
	auto left = memo.find(node.left_set);
	auto right = memo.find(node.right_set);
	D_ASSERT(left != memo.end() && right != memo.end());
	return PlanUsesCrossProduct(memo, *left->second) || PlanUsesCrossProduct(memo, *right->second);
}

bool PlanEnumerator::SolveJoinOrder() {
	bool force_no_cross_product = Settings::Get<DebugForceNoCrossProductSetting>(query_graph_manager.context);
	auto swap_to_approximate_threshold =
	    Settings::Get<ApproximateJoinOrderThresholdSetting>(query_graph_manager.context);

	// first try to solve the join order exactly
	bool solved = !force_no_cross_product && TrySolveScalarCrossProduct();
	if (!solved && query_graph_manager.relation_manager.NumRelations() >= swap_to_approximate_threshold) {
		solved = SolveJoinOrderApproximately();
	} else if (!solved) {
		bool completed_exactly;
		{
			DPHypEnumerator exact(query_graph_manager, query_graph, candidate_evaluator, std::move(plans));
			completed_exactly = exact.Solve();
			if (completed_exactly && !HasCompletePlan(exact.GetPlans()) &&
			    candidate_evaluator.ActivateRequiredCrossProducts()) {
				exact.ResetAfterGraphChange();
				completed_exactly = exact.Solve();
			}
			plans = exact.TakePlans();
		}
		if (!completed_exactly || !HasCompletePlan(plans)) {
			// Exact enumeration either reached its pair budget or could not connect the graph.
			solved = SolveJoinOrderApproximately();
		} else {
			solved = true;
		}
	}

	// now the optimal join path should have been found
	// get it from the node
	unordered_set<RelationIndex> bindings;
	for (idx_t i = 0; i < query_graph_manager.relation_manager.NumRelations(); i++) {
		bindings.emplace(i);
	}
	auto &total_relation = query_graph_manager.set_manager.GetJoinRelation(bindings);
	auto final_plan = plans.find(total_relation);
	if (!solved) {
		if (force_no_cross_product && query_graph_manager.RequiresCrossProduct()) {
			throw InvalidInputException(
			    "Query requires a cross-product, but 'force_no_cross_product' PRAGMA is enabled");
		}
		return false;
	}
	if (final_plan == plans.end()) {
		if (force_no_cross_product) {
			throw InvalidInputException(
			    "Query requires a cross-product, but 'force_no_cross_product' PRAGMA is enabled");
		}
		return false;
	}
	if (force_no_cross_product && PlanUsesCrossProduct(plans, *final_plan->second)) {
		throw InvalidInputException("Query requires a cross-product, but 'force_no_cross_product' PRAGMA is enabled");
	}
	return true;
}

} // namespace duckdb
