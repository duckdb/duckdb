#include "duckdb/optimizer/join_order/query_graph_manager.hpp"
#include "duckdb/optimizer/join_order/cardinality_estimator.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/operator/list.hpp"

namespace duckdb {

GenerateJoinRelation::GenerateJoinRelation(optional_ptr<JoinRelationSet> set, unique_ptr<LogicalOperator> op_p,
                                           RelationStats stats_p)
    : set(set), op(std::move(op_p)), stats(std::move(stats_p)) {
}

static unique_ptr<LogicalOperator> PushFilter(unique_ptr<LogicalOperator> node, unique_ptr<Expression> expr) {
	// push an expression into a filter
	// first check if we have any filter to push it into
	if (node->type != LogicalOperatorType::LOGICAL_FILTER) {
		// we don't, we need to create one
		auto filter = make_uniq<LogicalFilter>();
		filter->children.push_back(std::move(node));
		node = std::move(filter);
	}
	// push the filter into the LogicalFilter
	D_ASSERT(node->type == LogicalOperatorType::LOGICAL_FILTER);
	auto &filter = node->Cast<LogicalFilter>();
	filter.expressions.push_back(std::move(expr));
	return node;
}

enum class JoinFilterTarget { RESIDUAL_ON, RESIDUAL_FILTER, FILTER, CONDITION, INVERTED_CONDITION };

struct JoinFilterPlacement {
public:
	reference<FilterInfo> filter;
	JoinFilterTarget target;
};

struct QueryGraphManager::JoinReconstructionStep {
public:
	explicit JoinReconstructionStep(DPJoinNode &node) : node(node) {
	}

public:
	unique_ptr<LogicalOperator> ApplyFilters(ClientContext &context, unique_ptr<LogicalOperator> result_operator);

public:
	//! Selected node and its ordered, already-decided predicate placements.
	reference<DPJoinNode> node;
	vector<JoinFilterPlacement> filters;

	//! Present only when a separate FILTER needs the underlying operator's earlier estimate.
	optional_idx before_filters;
};

static unique_ptr<LogicalOperator> ExtractJoinRelation(unique_ptr<SingleJoinRelation> &rel) {
	auto &children = rel->parent->children;
	for (idx_t i = 0; i < children.size(); i++) {
		if (children[i].get() == &rel->op) {
			// found it! take ownership of it from the parent
			auto result = std::move(children[i]);
			children.erase_at(i);
			return result;
		}
	}
	throw InternalException("Could not find relation in parent node (?)");
}

void QueryGraphManager::ClearExtractedExpressions() {
	vector<unique_ptr<Expression>> retired_expressions;
	for (auto &operator_ref : filter_operators) {
		auto &op = operator_ref.get();
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		    op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
			op.Cast<LogicalComparisonJoin>().conditions.clear();
			continue;
		}
		vector<unique_ptr<Expression>> remaining_expressions;
		for (auto &expression : op.expressions) {
			if (!extracted_filter_expressions.count(*expression)) {
				remaining_expressions.push_back(std::move(expression));
			} else {
				// Set entries borrow the originals until every operator has been inspected.
				retired_expressions.push_back(std::move(expression));
			}
		}
		op.expressions = std::move(remaining_expressions);
	}
	// Clear borrowed references before destroying the retired originals. Reconstruction owns their normalized copies.
	extracted_filter_expressions.clear();
	inner_predicate_occurrences.clear();
}

vector<reference<FilterInfo>> QueryGraphManager::GetPendingFilters(const vector<JoinReconstructionStep> &steps) const {
	vector<bool> assigned(filters_and_bindings.size(), false);
	for (auto &step : steps) {
		for (auto &predicate : step.node.get().predicates) {
			assigned[predicate.get().GetIndex()] = true;
		}
	}
	vector<reference<FilterInfo>> result;
	for (auto &filter : filters_and_bindings) {
		// Selected join conditions are consumed by their assigned node, not by filter pushdown.
		if (!assigned[filter->filter_index] && !operator_costing_predicates.count(filter->filter_index)) {
			result.push_back(*filter);
		}
	}
	return result;
}

static LogicalOperator &FindJoinRoot(LogicalOperator &plan, vector<reference<LogicalOperator>> &ancestors) {
	optional_ptr<LogicalOperator> root = plan;
	while (root->children.size() == 1) {
		ancestors.push_back(*root);
		root = *root->children[0];
	}
	D_ASSERT(root->children.size() == 2);
	return *root;
}

RelationStats QueryGraphManager::ApplyAncestorStats(const vector<reference<LogicalOperator>> &ancestors,
                                                    RelationStats stats, PlanEstimateUpdate update_estimates,
                                                    optional_ptr<LogicalOperator> through) {
	for (auto ancestor = ancestors.rbegin(); ancestor != ancestors.rend(); ++ancestor) {
		auto &op = ancestor->get();
		optional<RelationStats> output_stats;
		if (!extracted_filter_expressions.empty() && op.type == LogicalOperatorType::LOGICAL_FILTER) {
			// Only expressions outside this extracted region remain owned by the ancestor FILTER.
			vector<unique_ptr<Expression>> remaining;
			for (auto &expression : op.expressions) {
				if (!extracted_filter_expressions.count(*expression)) {
					remaining.push_back(expression->Copy());
				}
			}
			output_stats = RelationStatisticsHelper::ExtractFilterStats(op.Cast<LogicalFilter>(), stats, remaining);
		} else {
			vector<reference<const RelationStats>> input {stats};
			output_stats = RelationStatisticsHelper::ExtractOperatorStats(op, context, input);
		}
		if (!output_stats) {
			return RelationStats();
		}
		stats = std::move(*output_stats);
		if (update_estimates == PlanEstimateUpdate::UPDATE) {
			op.SetEstimatedCardinality(stats.GetCardinalityForPlan());
		}
		if (&op == through.get()) {
			break;
		}
	}
	return stats;
}

struct QueryGraphManager::RetainedPlan {
public:
	struct Step {
		reference<LogicalOperator> op;
		reference<JoinRelationSet> set;
		//! This subtree occupies [subtree_begin, this step] in postorder.
		idx_t subtree_begin;
	};

	struct PredicateOwner {
		idx_t predicate;
		idx_t step;
	};

public:
	//! Postorder steps and the original occurrences of normalized predicates.
	vector<Step> steps;
	vector<PredicateOwner> owners;
};

QueryGraphManager::RetainedPlan QueryGraphManager::CollectRetainedPlan(LogicalOperator &plan) {
	struct Traversal {
		reference<LogicalOperator> op;
		optional_idx subtree_begin;
	};
	reference_map_t<LogicalOperator, reference<JoinRelationSet>> inputs;
	for (idx_t i = 0; i < relation_manager.NumRelations(); i++) {
		auto relation = RelationIndex(i);
		inputs.emplace(relation_manager.GetRelation(relation).op, set_manager.GetJoinRelation(relation));
	}
	RetainedPlan result;
	auto &steps = result.steps;
	auto &owners = result.owners;
	vector<Traversal> pending {{plan, {}}};
	vector<reference<JoinRelationSet>> child_sets;
	while (!pending.empty()) {
		auto &frame = pending.back();
		auto &op = frame.op.get();
		auto input = inputs.find(op);
		if (!frame.subtree_begin.IsValid()) {
			frame.subtree_begin = optional_idx(steps.size());
			if (input == inputs.end()) {
				for (auto child = op.children.rbegin(); child != op.children.rend(); ++child) {
					pending.push_back({**child, {}});
				}
				continue;
			}
		}
		auto begin = frame.subtree_begin.GetIndex();
		pending.pop_back();
		optional_ptr<JoinRelationSet> set;
		if (input != inputs.end()) {
			set = input->second.get();
		} else {
			D_ASSERT(!op.children.empty());
			set = child_sets.back().get();
			child_sets.pop_back();
			for (idx_t child = 1; child < op.children.size(); child++) {
				set = set_manager.Union(*set, child_sets.back());
				child_sets.pop_back();
			}
		}
		child_sets.push_back(*set);
		auto own_predicate = [&](idx_t index) {
			owners.push_back({index, steps.size()});
		};
		if (input == inputs.end()) {
			auto inner = inner_predicate_occurrences.find(op);
			if (inner != inner_predicate_occurrences.end()) {
				for (auto index : inner->second) {
					own_predicate(index);
				}
			}
			for (auto &expression : op.expressions) {
				auto entry = extracted_filter_expressions.find(*expression);
				if (entry != extracted_filter_expressions.end()) {
					own_predicate(entry->second);
				}
			}
		}
		steps.push_back({op, *set, begin});
	}
	D_ASSERT(child_sets.size() == 1);
	return result;
}

CardinalityStage QueryGraphManager::GetRetainedStage(const RetainedPlan &retained, idx_t step_index,
                                                     CardinalityEstimator &estimator) {
	auto &steps = retained.steps;
	auto &owners = retained.owners;
	auto &step = steps[step_index];
	CardinalityStage stage;
	unordered_set<idx_t> applied;
	for (auto &owner : owners) {
		auto &filter = *filters_and_bindings[owner.predicate];
		if (owner.step >= step.subtree_begin && owner.step <= step_index) {
			applied.insert(owner.predicate);
			if ((filter.must_remain_at_root || filter.set.get().Empty()) &&
			    steps[owner.step].set.get().count < relation_manager.NumRelations()) {
				stage.predicate_scopes[owner.predicate].push_back(steps[owner.step].set);
			}
			continue;
		}
		// An ancestor ON condition can reference only a subset of that join's inputs.
		// Defer it where it would otherwise apply; unrelated future join predicates
		// retain the canonical region's domain policy.
		if (owner.step > step_index && steps[owner.step].subtree_begin <= step_index &&
		    !operator_costing_predicates.count(owner.predicate) &&
		    (steps[owner.step].op.get().type == LogicalOperatorType::LOGICAL_FILTER ||
		     estimator.IsFilterApplicable(filter, step.set))) {
			stage.deferred_filters.insert(owner.predicate);
		}
	}
	// An outer duplicate cannot defer an occurrence already evaluated in this subtree.
	for (auto index : applied) {
		stage.deferred_filters.erase(index);
	}
	return stage;
}

void QueryGraphManager::UpdateRetainedEstimates(CardinalityEstimator &estimator, LogicalOperator &plan,
                                                const vector<reference<LogicalOperator>> &ancestors) {
	auto retained = CollectRetainedPlan(plan);
	auto &steps = retained.steps;
	optional<vector<RelationStats>> original_inputs;
	optional_ptr<RetainedPlan::Step> join_root;
	reference_set_t<LogicalOperator> ancestor_set;
	for (auto &op : ancestors) {
		ancestor_set.insert(op);
	}
	for (idx_t step_index = 0; step_index < steps.size(); step_index++) {
		auto &step = steps[step_index];
		auto &op = step.op.get();
		auto stage = GetRetainedStage(retained, step_index, estimator);
		bool ancestor = ancestor_set.count(op) != 0;
		if (!ancestor) {
			join_root = step;
		}
		D_ASSERT(join_root);
		auto bindings = ancestor ? join_root->op.get().GetColumnBindings() : vector<ColumnBinding>();
		optional<RelationStats> stats;
		if (stage.Empty()) {
			stats = ProjectStats(estimator, step.set, bindings);
		} else {
			if (!original_inputs) {
				original_inputs = relation_manager.GetRelationStats();
			}
			stats = ProjectStageStats(estimator, step.set, bindings, stage, *original_inputs);
		}
		if (!stats) {
			continue;
		}
		if (ancestor) {
			auto output = ApplyAncestorStats(ancestors, std::move(*stats), PlanEstimateUpdate::KEEP, op);
			if (output.stats_initialized) {
				op.SetEstimatedCardinality(output.GetCardinalityForPlan());
			}
		} else {
			op.SetEstimatedCardinality(stats->GetCardinalityForPlan());
		}
	}
}

optional<RelationStats> QueryGraphManager::ProjectRetainedStats(CardinalityEstimator &estimator, JoinRelationSet &set,
                                                                LogicalOperator &plan,
                                                                PlanEstimateUpdate update_estimates) {
	vector<reference<LogicalOperator>> ancestors;
	auto &join = FindJoinRoot(plan, ancestors);
	auto stats = ProjectStats(estimator, set, join.GetColumnBindings());
	if (!stats) {
		return {};
	}
	if (update_estimates == PlanEstimateUpdate::UPDATE) {
		if (extracted_filter_expressions.empty()) {
			join.SetEstimatedCardinality(stats->GetCardinalityForPlan());
		} else {
			UpdateRetainedEstimates(estimator, plan, ancestors);
			update_estimates = PlanEstimateUpdate::KEEP;
		}
	}
	auto result = ApplyAncestorStats(ancestors, std::move(*stats), update_estimates);
	return result.stats_initialized ? optional<RelationStats>(std::move(result)) : optional<RelationStats>();
}

void QueryGraphManager::PrepareExactEqualityClasses() {
	struct ExactColumn {
		reference<const Expression> expression;
		RelationIndex relation;
	};
	JoinEqualityGroups groups;
	column_binding_map_t<ExactColumn> columns;
	auto &closure = predicate_model.GetEqualityClosure();
	for (auto predicate_ref : predicate_model.GetPredicates()) {
		auto &predicate = predicate_ref.get();
		if (!predicate.CanBuildEqualityClosure() || predicate.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		auto class_index = closure.GetClassIndex(predicate);
		if (!class_index.IsValid() || closure.GetClasses()[class_index.GetIndex()].relations.size() < 3) {
			continue;
		}
		auto &comparison = predicate.GetFilter().filter->Cast<BoundFunctionExpression>();
		auto &lhs = BoundComparisonExpression::Left(comparison);
		auto &rhs = BoundComparisonExpression::Right(comparison);
		// Executable equalities require exact keys, rather than cast-normalized statistics bindings.
		if (lhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    rhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF || lhs.GetReturnType() != rhs.GetReturnType()) {
			continue;
		}
		auto left = lhs.Cast<BoundColumnRefExpression>().Binding();
		auto right = rhs.Cast<BoundColumnRefExpression>().Binding();
		groups.AddEquality(left, right);
		columns.emplace(left, ExactColumn {lhs, JoinOrderUtil::GetBindingRelation(predicate.GetEqualityBinding(true))});
		columns.emplace(right,
		                ExactColumn {rhs, JoinOrderUtil::GetBindingRelation(predicate.GetEqualityBinding(false))});
	}
	unordered_map<idx_t, unordered_set<RelationIndex>> group_relations;
	for (auto &column : columns) {
		group_relations[groups.GetGroup(column.first)].insert(column.second.relation);
	}
	for (auto &column : columns) {
		auto group = groups.GetGroup(column.first);
		if (group_relations.at(group).size() >= 3) {
			exact_equality_keys.emplace(column.first, ExactEqualityKey {group, column.second.expression.get().Copy()});
		}
	}
}

void QueryGraphManager::AddImpliedJoinKeys(LogicalOperator &op) {
	if (exact_equality_keys.empty()) {
		return;
	}
	auto &root = op.type == LogicalOperatorType::LOGICAL_FILTER ? *op.children[0] : op;
	if (root.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = root.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER) {
		return;
	}
	auto left_bindings = join.children[0]->GetColumnBindings();
	auto right_bindings = join.children[1]->GetColumnBindings();
	struct Candidate {
		optional_ptr<const Expression> left, right;
		idx_t left_position = 0;
		bool has_key = false;
	};
	unordered_map<idx_t, Candidate> candidates;
	for (idx_t i = 0; i < left_bindings.size(); i++) {
		auto key = exact_equality_keys.find(left_bindings[i]);
		if (key == exact_equality_keys.end()) {
			continue;
		}
		auto &candidate = candidates[key->second.group];
		if (!candidate.left) {
			candidate.left = *key->second.expression;
			candidate.left_position = i;
		}
	}
	for (auto &binding : right_bindings) {
		auto key = exact_equality_keys.find(binding);
		if (key == exact_equality_keys.end()) {
			continue;
		}
		auto candidate = candidates.find(key->second.group);
		if (candidate != candidates.end() && !candidate->second.right) {
			candidate->second.right = *key->second.expression;
		}
	}
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    condition.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    condition.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		auto lhs = exact_equality_keys.find(condition.GetLHS().Cast<BoundColumnRefExpression>().Binding());
		auto rhs = exact_equality_keys.find(condition.GetRHS().Cast<BoundColumnRefExpression>().Binding());
		if (lhs != exact_equality_keys.end() && rhs != exact_equality_keys.end() &&
		    lhs->second.group == rhs->second.group) {
			auto candidate = candidates.find(lhs->second.group);
			if (candidate != candidates.end()) {
				candidate->second.has_key = true;
			}
		}
	}
	vector<Candidate> conditions;
	for (auto &entry : candidates) {
		auto &candidate = entry.second;
		if (candidate.right && !candidate.has_key) {
			conditions.push_back(candidate);
		}
	}
	// Equivalent subplans must emit keys in the same order, independently of their binding identifiers.
	std::sort(conditions.begin(), conditions.end(),
	          [](const Candidate &a, const Candidate &b) { return a.left_position < b.left_position; });
	for (auto &condition : conditions) {
		join.conditions.emplace_back(condition.left->Copy(), condition.right->Copy(), ExpressionType::COMPARE_EQUAL);
	}
}

GenerateJoinRelation QueryGraphManager::Reconstruct(unique_ptr<LogicalOperator> plan, CardinalityEstimator &estimator) {
	exact_equality_keys.clear();
	const auto only_inner_joins =
	    std::all_of(join_operators.begin(), join_operators.end(), [](const unique_ptr<JoinOrderOperator> &op) {
		    return op->type == JoinOrderOperatorType::INNER || op->type == JoinOrderOperatorType::CROSS_PRODUCT;
	    });
	if (only_inner_joins && relation_manager.NumRelations() > 2) {
		PrepareExactEqualityClasses();
	}
	vector<reference<LogicalOperator>> ancestors;
	FindJoinRoot(*plan, ancestors);
	optional_ptr<unique_ptr<LogicalOperator>> parent;
	if (!ancestors.empty()) {
		parent = &plan;
		for (idx_t i = 1; i < ancestors.size(); i++) {
			parent = &(*parent)->children[0];
		}
	}
	vector<ColumnBinding> old_child_bindings;
	if (parent) {
		old_child_bindings = (*parent)->children[0]->GetColumnBindings();
	}
	unordered_set<RelationIndex> bindings;
	for (idx_t i = 0; i < relation_manager.NumRelations(); i++) {
		bindings.emplace(i);
	}
	auto &total_relation = set_manager.GetJoinRelation(bindings);
	auto steps = PlanReconstruction(total_relation, estimator);
	ClearExtractedExpressions();

	// first we will extract all relations from the main plan
	vector<unique_ptr<LogicalOperator>> extracted_relations;
	extracted_relations.reserve(relation_manager.NumRelations());
	for (auto &relation : relation_manager.GetRelations()) {
		extracted_relations.push_back(ExtractJoinRelation(relation));
	}

	// now we generate the actual joins
	auto join_tree = GenerateJoins(extracted_relations, steps, estimator);
	exact_equality_keys.clear();
	for (auto &join_operator : join_operators) {
		if (JoinOrderConflictDetector::MustApplyAsOperator(*join_operator) &&
		    !reconstructed_operators.count(join_operator->index)) {
			throw InternalException("Join-order optimizer did not reconstruct operator occurrence %llu",
			                        join_operator->index);
		}
	}

	for (auto &filter : filters_and_bindings) {
		if (filter->filter) {
			throw InternalException("Predicate %llu escaped join reconstruction", filter->filter_index);
		}
	}

	// find the first join in the relation to know where to place this node
	if (!parent) {
		// first node is the join, return it immediately
		return join_tree;
	}
	// have to replace at this node
	(*parent)->children[0] = std::move(join_tree.op);
	// the new join tree can emit its columns in a different order: preserve the parent's output layout
	ColumnBindingRewrite::ApplyToChild(*parent, 0, std::move(old_child_bindings), BindingReplacementGraph());
	join_tree.stats = ApplyAncestorStats(ancestors, std::move(join_tree.stats), PlanEstimateUpdate::UPDATE);
	join_tree.op = std::move(plan);
	return join_tree;
}

static JoinCondition MaybeInvertConditions(unique_ptr<Expression> condition, bool invert) {
	auto &comparison = condition->Cast<BoundFunctionExpression>();
	auto &left_ref = BoundComparisonExpression::LeftMutable(comparison);
	auto &right_ref = BoundComparisonExpression::RightMutable(comparison);
	unique_ptr<Expression> left, right;
	if (!invert) {
		left = std::move(left_ref);
		right = std::move(right_ref);
	} else {
		left = std::move(right_ref);
		right = std::move(left_ref);
	}
	auto comp_type = condition->GetExpressionType();
	if (invert) {
		// reverse comparison expression if we reverse the order of the children
		comp_type = FlipComparisonExpression(comp_type);
	}
	return JoinCondition(std::move(left), std::move(right), comp_type);
}

static bool ShouldInvertJoinCondition(JoinRelationSetManager &set_manager, GenerateJoinRelation &left,
                                      GenerateJoinRelation &right, FilterInfo &filter, bool fallback_invert) {
	if (!filter.left_binding.table_index.IsValid()) {
		return fallback_invert;
	}
	auto &condition_left_set = set_manager.GetJoinRelation(RelationIndex(filter.left_binding.table_index.index));
	if (JoinRelationSet::IsSubset(*right.set, condition_left_set)) {
		return true;
	}
	if (JoinRelationSet::IsSubset(*left.set, condition_left_set)) {
		return false;
	}
	return fallback_invert;
}

static JoinType GetJoinType(JoinOrderOperatorType type) {
	switch (type) {
	case JoinOrderOperatorType::INNER:
		return JoinType::INNER;
	case JoinOrderOperatorType::LEFT:
		return JoinType::LEFT;
	case JoinOrderOperatorType::SEMI:
		return JoinType::SEMI;
	case JoinOrderOperatorType::ANTI:
		return JoinType::ANTI;
	case JoinOrderOperatorType::MARK:
		return JoinType::MARK;
	default:
		throw InternalException("Operator occurrence type %d has no comparison join type", static_cast<int>(type));
	}
}

static void OrientInnerConditions(RelationManager &relation_manager, JoinRelationSetManager &set_manager,
                                  vector<JoinCondition> &conditions, const JoinRelationSet &left,
                                  const JoinRelationSet &right) {
	for (auto &condition : conditions) {
		if (!condition.IsComparison()) {
			continue;
		}
		unordered_set<RelationIndex> left_bindings;
		unordered_set<RelationIndex> right_bindings;
		relation_manager.ExtractBindings(condition.GetLHS(), left_bindings);
		relation_manager.ExtractBindings(condition.GetRHS(), right_bindings);
		if (left_bindings.empty() || right_bindings.empty()) {
			continue;
		}
		auto &condition_left = set_manager.GetJoinRelation(left_bindings);
		auto &condition_right = set_manager.GetJoinRelation(right_bindings);
		if (JoinRelationSet::IsSubset(right, condition_left) && JoinRelationSet::IsSubset(left, condition_right)) {
			condition.Swap();
		}
	}
}

vector<QueryGraphManager::JoinReconstructionStep>
QueryGraphManager::PlanReconstruction(JoinRelationSet &set, CardinalityEstimator &estimator) {
	auto steps = CollectReconstructionSteps(set);
	AssignPendingFilters(steps);
	EstimateReconstructionStages(steps, estimator);
	return steps;
}

vector<QueryGraphManager::JoinReconstructionStep>
QueryGraphManager::CollectReconstructionSteps(JoinRelationSet &set) const {
	enum class TraversalStage { CHILDREN, NODE };
	struct JoinTraversal {
		reference<DPJoinNode> node;
		TraversalStage stage;
	};
	auto find_plan = [&](JoinRelationSet &relation) -> DPJoinNode & {
		auto entry = plans->find(relation);
		if (entry == plans->end()) {
			throw InternalException("Join Order Optimizer Error: No full plan was created");
		}
		return *entry->second;
	};
	vector<JoinTraversal> pending {{find_plan(set), TraversalStage::CHILDREN}};
	vector<JoinReconstructionStep> steps;
	while (!pending.empty()) {
		auto &frame = pending.back();
		auto &node = frame.node.get();
		if (!node.is_leaf && frame.stage == TraversalStage::CHILDREN) {
			frame.stage = TraversalStage::NODE;
			// Complete the left subtree before the right subtree: both consume pending filters.
			pending.push_back({find_plan(node.right_set), TraversalStage::CHILDREN});
			pending.push_back({find_plan(node.left_set), TraversalStage::CHILDREN});
			continue;
		}
		pending.pop_back();
		steps.emplace_back(node);
	}
	return steps;
}

void QueryGraphManager::AssignPendingFilters(vector<JoinReconstructionStep> &steps) {
	auto pending_filters = GetPendingFilters(steps);
	unordered_set<idx_t> placed;
	for (auto &step : steps) {
		auto &node = step.node.get();
		bool inner_join;
		bool cross_product;
		if (node.is_leaf) {
			auto &op = relation_manager.GetRelation(node.set.relations[0]).op;
			inner_join = op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
			             op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER;
			cross_product = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
		} else {
			inner_join = node.join_operator ? node.join_operator->type == JoinOrderOperatorType::INNER
			                                : !node.predicates.empty();
			cross_product = node.join_operator ? node.join_operator->type == JoinOrderOperatorType::CROSS_PRODUCT
			                                   : node.predicates.empty();
		}
		// Residuals are placed first. A later comparison can convert a CROSS to INNER,
		// but must not retroactively pull an earlier residual FILTER into its ON condition.
		for (auto &entry : pending_filters) {
			auto &filter = entry.get();
			if (filter.from_residual_predicate && !placed.count(filter.filter_index) && !filter.set.get().Empty() &&
			    JoinRelationSet::IsSubset(node.set, filter.set)) {
				step.filters.push_back(
				    {filter, inner_join ? JoinFilterTarget::RESIDUAL_ON : JoinFilterTarget::RESIDUAL_FILTER});
				placed.insert(filter.filter_index);
			}
		}
		for (auto &entry : pending_filters) {
			auto &filter = entry.get();
			if (placed.count(filter.filter_index) || filter.from_residual_predicate || filter.must_remain_at_root ||
			    filter.join_type == JoinType::LEFT || filter.set.get().Empty() ||
			    !JoinRelationSet::IsSubset(node.set, filter.set)) {
				continue;
			}
			auto target = JoinFilterTarget::FILTER;
			if (!node.is_leaf && filter.left_set && (inner_join || cross_product)) {
				if (JoinRelationSet::IsSubset(node.left_set, *filter.left_set) &&
				    JoinRelationSet::IsSubset(node.right_set, *filter.right_set)) {
					target = JoinFilterTarget::CONDITION;
				} else if (JoinRelationSet::IsSubset(node.right_set, *filter.left_set) &&
				           JoinRelationSet::IsSubset(node.left_set, *filter.right_set)) {
					target = JoinFilterTarget::INVERTED_CONDITION;
				}
			}
			step.filters.push_back({filter, target});
			placed.insert(filter.filter_index);
		}
	}
	// Remaining barriers and unscoped predicates belong to the final root FILTER.
	for (auto &entry : pending_filters) {
		auto &filter = entry.get();
		if (!placed.count(filter.filter_index)) {
			steps.back().filters.push_back({filter, JoinFilterTarget::FILTER});
		}
	}
}

void QueryGraphManager::EstimateReconstructionStages(vector<JoinReconstructionStep> &steps,
                                                     CardinalityEstimator &estimator) {
	optional<vector<RelationStats>> original_inputs;
	for (auto &step : steps) {
		CardinalityStage stage;
		for (auto &placement : step.filters) {
			if (placement.target == JoinFilterTarget::FILTER || placement.target == JoinFilterTarget::RESIDUAL_FILTER) {
				stage.deferred_filters.insert(placement.filter.get().filter_index);
			}
		}
		if (stage.Empty()) {
			continue;
		}
		if (!original_inputs) {
			original_inputs = relation_manager.GetRelationStats();
		}
		auto stats = estimator.ProjectStageStats(step.node.get().set, {}, stage, *original_inputs, join_operators,
		                                         relation_manager.GetColumnSources());
		if (!stats) {
			throw InternalException("Failed to estimate the cardinality before post-join filters");
		}
		step.before_filters = optional_idx(stats->GetCardinalityForPlan());
	}
}

GenerateJoinRelation QueryGraphManager::GenerateJoins(vector<unique_ptr<LogicalOperator>> &extracted_relations,
                                                      vector<JoinReconstructionStep> &steps,
                                                      CardinalityEstimator &estimator) {
	vector<GenerateJoinRelation> children;
	for (auto &step : steps) {
		auto result = ReconstructJoinNode(step, extracted_relations, children, estimator);
		children.push_back(std::move(result));
	}
	D_ASSERT(children.size() == 1);
	return std::move(children.back());
}

unique_ptr<LogicalOperator> QueryGraphManager::ReconstructOperatorOccurrence(JoinOrderOperator &descriptor,
                                                                             GenerateJoinRelation &left,
                                                                             GenerateJoinRelation &right) {
	D_ASSERT(descriptor.type == JoinOrderOperatorType::CROSS_PRODUCT ||
	         JoinOrderConflictDetector::MustApplyAsOperator(descriptor));
	bool direct;
	bool inverted;
	if (descriptor.type == JoinOrderOperatorType::CROSS_PRODUCT) {
		direct = JoinRelationSet::Intersects(*left.set, descriptor.left_relations) &&
		         JoinRelationSet::Intersects(*right.set, descriptor.right_relations);
		inverted = JoinRelationSet::Intersects(*left.set, descriptor.right_relations) &&
		           JoinRelationSet::Intersects(*right.set, descriptor.left_relations);
	} else {
		direct = JoinRelationSet::IsSubset(*left.set, descriptor.left_total_set) &&
		         JoinRelationSet::IsSubset(*right.set, descriptor.right_total_set);
		inverted = JoinOrderConflictDetector::IsCommutative(descriptor.type) &&
		           JoinRelationSet::IsSubset(*left.set, descriptor.right_total_set) &&
		           JoinRelationSet::IsSubset(*right.set, descriptor.left_total_set);
	}
	if (!direct && !inverted) {
		throw InternalException("Could not orient operator occurrence %llu in reconstructed join tree",
		                        descriptor.index);
	}
	if (descriptor.type != JoinOrderOperatorType::CROSS_PRODUCT &&
	    !reconstructed_operators.insert(descriptor.index).second) {
		throw InternalException("Operator occurrence %llu was reconstructed more than once", descriptor.index);
	}
	for (auto predicate_index : descriptor.costing_predicate_indices) {
		auto &filter = filters_and_bindings.at(predicate_index);
		if (!filter->filter) {
			throw InternalException("Cost predicate %llu was consumed before operator occurrence %llu", predicate_index,
			                        descriptor.index);
		}
		filter->filter.reset();
	}
	if (descriptor.type == JoinOrderOperatorType::CROSS_PRODUCT) {
		return LogicalCrossProduct::Create(std::move(left.op), std::move(right.op));
	} else {
		auto join = make_uniq<LogicalComparisonJoin>(GetJoinType(descriptor.type));
		join->mark_index = descriptor.mark_index;
		join->mark_types = std::move(descriptor.mark_types);
		join->children.push_back(std::move(left.op));
		join->children.push_back(std::move(right.op));
		join->conditions = std::move(descriptor.conditions);
		if (descriptor.type == JoinOrderOperatorType::INNER) {
			OrientInnerConditions(relation_manager, set_manager, join->conditions, *left.set, *right.set);
		}
		if (join->conditions.empty()) {
			throw InternalException("Operator occurrence %llu has no conditions", descriptor.index);
		}
		return std::move(join);
	}
}

unique_ptr<LogicalOperator> QueryGraphManager::ReconstructPredicateJoin(DPJoinNode &node, GenerateJoinRelation &left,
                                                                        GenerateJoinRelation &right) {
	// we have filters, create a join node
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	// Here we optimize build side probe side. Our build side is the right side
	// So the right plans should have lower cardinalities.
	join->children.push_back(std::move(left.op));
	join->children.push_back(std::move(right.op));

	// set the join conditions from the join node
	for (auto predicate_ref : node.predicates) {
		auto f = &predicate_ref.get().GetFilter();
		// extract the filter from the operator it originally belonged to
		auto &filter_and_binding = filters_and_bindings.at(f->filter_index);
		D_ASSERT(filter_and_binding->filter);
		// now create the actual join condition
		D_ASSERT((JoinRelationSet::IsSubset(*left.set, *f->left_set) &&
		          JoinRelationSet::IsSubset(*right.set, *f->right_set)) ||
		         (JoinRelationSet::IsSubset(*left.set, *f->right_set) &&
		          JoinRelationSet::IsSubset(*right.set, *f->left_set)));

		bool invert_children = !JoinRelationSet::IsSubset(*left.set, *f->left_set);

		// If the left and right set are inverted for LEFT/SEMI/ANTI joins then swap them back
		// and set invert = false. This is to preserve left/rightedness of relations
		if (invert_children &&
		    (f->join_type == JoinType::LEFT || f->join_type == JoinType::SEMI || f->join_type == JoinType::ANTI)) {
			std::swap(join->children[0], join->children[1]);
			std::swap(left, right);
			invert_children = false;
		}
		auto condition = std::move(filter_and_binding->filter);
		if (BoundComparisonExpression::IsComparison(*condition)) {
			auto invert = ShouldInvertJoinCondition(set_manager, left, right, *f, invert_children);
			auto cond = MaybeInvertConditions(std::move(condition), invert);
			join->conditions.push_back(std::move(cond));
		} else if (condition->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
			auto &conjunction = condition->Cast<BoundConjunctionExpression>();
			for (auto &child : conjunction.GetChildrenMutable()) {
				D_ASSERT(BoundComparisonExpression::IsComparison(*child));
				auto cond = MaybeInvertConditions(std::move(child), invert_children);
				join->conditions.push_back(std::move(cond));
			}
		}
	}
	D_ASSERT(!join->conditions.empty());
	return std::move(join);
}

unique_ptr<LogicalOperator>
QueryGraphManager::JoinReconstructionStep::ApplyFilters(ClientContext &context,
                                                        unique_ptr<LogicalOperator> result_operator) {
	if (before_filters.IsValid()) {
		result_operator->SetEstimatedCardinality(before_filters.GetIndex());
	}
	vector<unique_ptr<Expression>> residuals;
	optional<JoinFilterTarget> residual_target;
	idx_t placement_index = 0;
	while (placement_index < filters.size()) {
		auto &placement = filters[placement_index];
		if (placement.target != JoinFilterTarget::RESIDUAL_ON &&
		    placement.target != JoinFilterTarget::RESIDUAL_FILTER) {
			break;
		}
		D_ASSERT(!residual_target || *residual_target == placement.target);
		residual_target = placement.target;
		residuals.push_back(std::move(placement.filter.get().filter));
		placement_index++;
	}
	if (residual_target) {
		D_ASSERT(!residuals.empty());
		auto combined = std::move(residuals[0]);
		for (idx_t i = 1; i < residuals.size(); i++) {
			combined = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(combined),
			                                                 std::move(residuals[i]));
		}
		if (*residual_target == JoinFilterTarget::RESIDUAL_ON) {
			result_operator->Cast<LogicalComparisonJoin>().conditions.emplace_back(std::move(combined));
		} else {
			result_operator = PushFilter(std::move(result_operator), std::move(combined));
		}
	}
	for (; placement_index < filters.size(); placement_index++) {
		auto &placement = filters[placement_index];
		auto expression = std::move(placement.filter.get().filter);
		D_ASSERT(expression);
		if (placement.target == JoinFilterTarget::FILTER) {
			if (filters.size() == 1 && result_operator->type == LogicalOperatorType::LOGICAL_GET &&
			    FilterPushdown::TryPushdownScanFilter(context, result_operator->Cast<LogicalGet>(), expression)) {
				continue;
			}
			result_operator = PushFilter(std::move(result_operator), std::move(expression));
			continue;
		}
		D_ASSERT(placement.target == JoinFilterTarget::CONDITION ||
		         placement.target == JoinFilterTarget::INVERTED_CONDITION);
		auto condition =
		    MaybeInvertConditions(std::move(expression), placement.target == JoinFilterTarget::INVERTED_CONDITION);
		auto join_node = result_operator.get();
		if (join_node->type == LogicalOperatorType::LOGICAL_FILTER) {
			join_node = join_node->children[0].get();
		}
		if (join_node->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
			join->children.push_back(std::move(join_node->children[0]));
			join->children.push_back(std::move(join_node->children[1]));
			join->conditions.push_back(std::move(condition));
			if (before_filters.IsValid()) {
				join->SetEstimatedCardinality(before_filters.GetIndex());
			}
			if (join_node == result_operator.get()) {
				result_operator = std::move(join);
			} else {
				result_operator->children[0] = std::move(join);
			}
		} else {
			D_ASSERT(join_node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
			join_node->Cast<LogicalComparisonJoin>().conditions.push_back(std::move(condition));
		}
	}
	return result_operator;
}

GenerateJoinRelation QueryGraphManager::ReconstructJoinNode(JoinReconstructionStep &step,
                                                            vector<unique_ptr<LogicalOperator>> &extracted_relations,
                                                            vector<GenerateJoinRelation> &children,
                                                            CardinalityEstimator &estimator) {
	auto &node = step.node.get();
	optional_ptr<JoinRelationSet> result_relation;
	unique_ptr<LogicalOperator> result_operator;
	optional<RelationStats> result_stats;

	if (!node.is_leaf) {
		D_ASSERT(children.size() >= 2);
		auto right = std::move(children.back());
		children.pop_back();
		auto left = std::move(children.back());
		children.pop_back();
		auto descriptor = node.join_operator;
		if (descriptor) {
			result_operator = ReconstructOperatorOccurrence(*descriptor, left, right);
		} else if (node.predicates.empty()) {
			// no filters, create a cross product
			result_operator = LogicalCrossProduct::Create(std::move(left.op), std::move(right.op));
		} else {
			result_operator = ReconstructPredicateJoin(node, left, right);
		}
		result_relation = &set_manager.Union(*left.set, *right.set);
	} else {
		// base node, get the entry from the list of extracted relations
		D_ASSERT(node.set.count == 1);
		D_ASSERT(extracted_relations[node.set.relations[0].index]);
		result_relation = &node.set;
		result_operator = std::move(extracted_relations[result_relation->relations[0].index]);
	}

	result_operator = step.ApplyFilters(context, std::move(result_operator));
	if (!node.is_leaf) {
		AddImpliedJoinKeys(*result_operator);
	}
	result_stats = ProjectStats(estimator, node.set, result_operator->GetColumnBindings());
	RelationStats output_stats;
	if (result_stats) {
		output_stats = std::move(*result_stats);
		output_stats.Verify(result_operator->GetColumnBindings());
	} else {
		output_stats.cardinality = node.cardinality;
	}
	D_ASSERT(output_stats.GetCardinality() == node.cardinality);
	result_operator->SetEstimatedCardinality(output_stats.GetCardinalityForPlan());
	return GenerateJoinRelation(result_relation, std::move(result_operator), std::move(output_stats));
}

} // namespace duckdb
