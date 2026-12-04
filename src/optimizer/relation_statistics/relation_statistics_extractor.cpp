#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/optimizer/join_order/query_graph_manager.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/subquery/column_binding_layout.hpp"
#include "duckdb/common/types/hash.hpp"

namespace duckdb {

class GroupingCTEScope {
public:
	GroupingCTEScope(optional_ptr<const CTEDefinitionScope> &active_scope, const CTEDefinitionScope &outer)
	    : active_scope(active_scope), previous_scope(active_scope), outer(outer), scope([this](TableIndex index) {
		      auto entry = definitions.find(index);
		      return entry == definitions.end() ? this->outer.Find(index)
		                                        : optional_ptr<LogicalOperator>(entry->second);
	      }) {
		active_scope = scope;
	}
	~GroupingCTEScope() {
		active_scope = previous_scope;
	}

public:
	optional_ptr<LogicalOperator> Push(LogicalOperator &op) {
		if (op.type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE || op.children.size() != 2) {
			return nullptr;
		}
		auto index = op.Cast<LogicalMaterializedCTE>().table_index;
		auto entry = definitions.find(index);
		optional_ptr<LogicalOperator> previous = entry == definitions.end() ? nullptr : &entry->second.get();
		definitions.insert_or_assign(index, *op.children[0]);
		return previous;
	}
	void Pop(LogicalOperator &op, optional_ptr<LogicalOperator> previous) {
		if (op.type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE || op.children.size() != 2) {
			return;
		}
		auto index = op.Cast<LogicalMaterializedCTE>().table_index;
		if (previous) {
			definitions.insert_or_assign(index, *previous);
		} else {
			definitions.erase(index);
		}
	}

private:
	//! Restore the caller's scope after this grouping walk, including on failure.
	optional_ptr<const CTEDefinitionScope> &active_scope;
	optional_ptr<const CTEDefinitionScope> previous_scope;
	const CTEDefinitionScope &outer;
	CTEDefinitionScope scope;

	//! A flat map keeps local lookups independent of materialized CTE nesting depth.
	unordered_map<TableIndex, reference<LogicalOperator>> definitions;
};

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context) : context(context) {
}

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context, CTEDefinitionScope::lookup_t cte_lookup)
    : context(context), cte_scope(std::move(cte_lookup)) {
}

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context,
                                               shared_ptr<const JoinOrderSourceStats> source_stats,
                                               CTEDefinitionScope::lookup_t cte_lookup)
    : context(context), cte_scope(std::move(cte_lookup)), inherited_source_stats(std::move(source_stats)) {
}

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context, relation_stats_lookup_t lookup_p,
                                               CTEDefinitionScope::lookup_t cte_lookup,
                                               optional_ptr<Distinctness> distinctness_p)
    : context(context), cte_scope(std::move(cte_lookup)), lookup(std::move(lookup_p)), distinctness(distinctness_p) {
	D_ASSERT(lookup);
}

Distinctness &RelationStatsExtractor::GetDistinctness() {
	if (!distinctness) {
		owned_distinctness = make_uniq<Distinctness>(DistinctnessPropagation::UNARY_OPERATORS, context);
		distinctness = owned_distinctness.get();
	}
	return *distinctness;
}

void RelationStatsExtractor::Invalidate(LogicalOperator &op) {
	cache.erase(op);
	failed_operators.erase(op);
	group_estimates.erase(op);
	union_group_inputs.erase(op);
	group_input_layouts.erase(op);
	projection_groups.erase(op);
	if (distinctness) {
		distinctness->Invalidate(op);
	}
}

uint64_t RelationStatsExtractor::GroupHash::operator()(const vector<idx_t> &groups) const {
	hash_t result = 0;
	for (auto index : groups) {
		result = CombineHash(result, Hash<idx_t>(index));
	}
	return result;
}

bool RelationStatsExtractor::CanRefineUnionGroups(LogicalOperator &op) {
	GroupingCTEScope scope(local_cte_scope, GetCTEScope());
	vector<reference<LogicalOperator>> path;
	optional_ptr<LogicalOperator> current = op;
	bool result = false;
	while (current) {
		auto entry = union_group_inputs.emplace(*current, false);
		if (!entry.second) {
			result = entry.first->second;
			break;
		}
		path.push_back(*current);
		if (current->type == LogicalOperatorType::LOGICAL_UNION) {
			result = true;
			break;
		}
		if (current->type == LogicalOperatorType::LOGICAL_PROJECTION && current->children.size() == 1) {
			current = *current->children[0];
		} else if (current->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && current->children.size() == 2) {
			scope.Push(*current);
			current = *current->children[1];
		} else if (current->type == LogicalOperatorType::LOGICAL_CTE_REF) {
			current = GetCTEDefinition(current->Cast<LogicalCTERef>());
		} else {
			break;
		}
	}
	for (auto &node : path) {
		union_group_inputs.at(node) = result;
	}
	return result;
}

const ColumnBindingLayout &RelationStatsExtractor::GetGroupInputLayout(LogicalOperator &op) {
	vector<reference<LogicalOperator>> path;
	reference<LogicalOperator> current = op;
	shared_ptr<const ColumnBindingLayout> layout;
	while (true) {
		auto entry = group_input_layouts.find(current);
		if (entry != group_input_layouts.end()) {
			layout = entry->second;
			break;
		}
		auto &node = current.get();
		path.push_back(node);
		if (node.type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE || node.children.size() != 2) {
			layout = make_shared_ptr<ColumnBindingLayout>(node.GetColumnBindings());
			break;
		}
		current = *node.children[1];
	}
	for (auto &node : path) {
		group_input_layouts.emplace(node, layout);
	}
	return *layout;
}

bool RelationStatsExtractor::MapProjectionGroups(LogicalOperator &op, vector<idx_t> &groups) {
	auto entry = projection_groups.find(op);
	if (entry == projection_groups.end()) {
		vector<optional_idx> mapping(op.expressions.size());
		auto &columns = GetGroupInputLayout(*op.children[0]).positions;
		for (idx_t index = 0; index < op.expressions.size(); index++) {
			auto &expression = *op.expressions[index];
			if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				continue;
			}
			auto &column = expression.Cast<BoundColumnRefExpression>();
			auto match = columns.find(column.Binding());
			if (column.Depth() == 0 && match != columns.end()) {
				mapping[index] = match->second;
			}
		}
		entry = projection_groups.emplace(op, std::move(mapping)).first;
	}
	vector<idx_t> mapped;
	for (auto index : groups) {
		if (index >= entry->second.size() || !entry->second[index].IsValid()) {
			return false;
		}
		mapped.push_back(entry->second[index].GetIndex());
	}
	groups = std::move(mapped);
	return true;
}

static optional<CardinalityValue> EstimateLeafGroups(const RelationStats &stats, const vector<idx_t> &groups) {
	auto estimate = MinValue(stats.cardinality, CardinalityValue(1));
	for (auto index : groups) {
		if (index >= stats.columns.size()) {
			return {};
		}
		auto domain = stats.columns[index].current_domain.distinct_count;
		if (domain.IsZero()) {
			domain = CardinalityValue(1);
		}
		if (estimate > stats.cardinality / domain) {
			return stats.cardinality;
		}
		estimate *= domain;
	}
	return estimate;
}

vector<RelationStatsExtractor::group_input_t>
RelationStatsExtractor::PrepareGroupEstimate(LogicalOperator &op, vector<idx_t> groups, GroupEstimate &estimate) {
	vector<group_input_t> inputs;
	estimate.cardinality = CardinalityValue(0);
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1 &&
	    MapProjectionGroups(op, groups)) {
		inputs.emplace_back(*op.children[0], std::move(groups));
	} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = op.Cast<LogicalCTERef>();
		auto definition = GetCTEDefinition(ref);
		if (!definition || GetGroupInputLayout(*definition).bindings.size() != ref.chunk_types.size()) {
			estimate.cardinality = {};
		} else {
			inputs.emplace_back(*definition, std::move(groups));
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
		inputs.emplace_back(*op.children[1], std::move(groups));
	} else if (op.type == LogicalOperatorType::LOGICAL_UNION) {
		estimate.has_union = true;
		for (auto &child : op.children) {
			if (GetGroupInputLayout(*child).bindings.size() != op.Cast<LogicalSetOperation>().column_count) {
				estimate.cardinality = {};
				inputs.clear();
				break;
			}
			inputs.emplace_back(*child, groups);
		}
	} else {
		auto stats = Extract(op);
		estimate.cardinality = stats ? EstimateLeafGroups(*stats, groups) : optional<CardinalityValue>();
	}
	return inputs;
}

optional<CardinalityValue> RelationStatsExtractor::EstimateUnionGroups(LogicalOperator &input, vector<idx_t> groups) {
	if (!CanRefineUnionGroups(input)) {
		return {};
	}
	struct Frame {
	public:
		Frame(LogicalOperator &op_p, GroupEstimate &estimate_p, vector<group_input_t> inputs_p,
		      optional_ptr<LogicalOperator> previous_definition_p)
		    : op(op_p), estimate(estimate_p), inputs(std::move(inputs_p)), previous_definition(previous_definition_p) {
		}

	public:
		//! The cached estimate and the next input that contributes to it.
		reference<LogicalOperator> op;
		reference<GroupEstimate> estimate;
		vector<group_input_t> inputs;
		idx_t child = 0;

		//! Restore a shadowed local CTE definition when leaving this frame.
		optional_ptr<LogicalOperator> previous_definition;
	};
	auto find_estimate = [&](LogicalOperator &op, vector<idx_t> &keys) -> pair<optional_ptr<GroupEstimate>, bool> {
		std::sort(keys.begin(), keys.end());
		keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
		auto &estimates = group_estimates[op];
		auto entry = estimates.find(keys);
		if (entry != estimates.end()) {
			return {entry->second, false};
		}
		// Different projections through shared CTEs can generate exponentially many key sets.
		if (estimates.size() >= 64) {
			return {nullptr, false};
		}
		return {estimates.emplace(keys, GroupEstimate()).first->second, true};
	};
	auto root = find_estimate(input, groups);
	if (!root.first) {
		return {};
	}
	auto &root_estimate = *root.first;
	GroupingCTEScope scope(local_cte_scope, GetCTEScope());
	vector<Frame> stack;
	auto push_frame = [&](LogicalOperator &op, vector<idx_t> keys, GroupEstimate &estimate) {
		auto previous = scope.Push(op);
		auto inputs = PrepareGroupEstimate(op, std::move(keys), estimate);
		stack.emplace_back(op, estimate, std::move(inputs), previous);
	};
	if (root.second) {
		push_frame(input, std::move(groups), root_estimate);
	}
	while (!stack.empty()) {
		auto &frame = stack.back();
		auto &estimate = frame.estimate.get();
		if (!estimate.cardinality || frame.child == frame.inputs.size()) {
			estimate.state = GroupEstimateState::COMPLETE;
			scope.Pop(frame.op, frame.previous_definition);
			stack.pop_back();
			continue;
		}
		auto &child = frame.inputs[frame.child];
		auto entry = find_estimate(child.first, child.second);
		if (!entry.first) {
			estimate.cardinality = {};
			continue;
		}
		auto &child_estimate = *entry.first;
		if (entry.second) {
			push_frame(child.first, child.second, child_estimate);
			continue;
		}
		// Recursive definitions do not provide finite per-arm domain evidence.
		if (child_estimate.state == GroupEstimateState::ACTIVE || !child_estimate.cardinality) {
			estimate.cardinality = {};
		} else {
			estimate.cardinality = *estimate.cardinality + *child_estimate.cardinality;
			estimate.has_union |= child_estimate.has_union;
		}
		frame.child++;
	}
	if (root_estimate.state == GroupEstimateState::COMPLETE && root_estimate.has_union) {
		return root_estimate.cardinality;
	}
	return {};
}

optional_ptr<const RelationStats> RelationStatsExtractor::Extract(LogicalOperator &op) {
	if (lookup) {
		return lookup(op);
	}
	auto cache_entry = cache.find(op);
	if (cache_entry != cache.end()) {
		return cache_entry->second;
	}
	GetSourceStats(op);
	if (failed_operators.find(op) != failed_operators.end() || !active_operators.insert(op).second) {
		return nullptr;
	}

	extracted_operator_count++;
	auto result = ExtractInternal(op);
	active_operators.erase(op);
	if (!result || !result->stats_initialized || !result->MatchesBindings(op.GetColumnBindings())) {
		failed_operators.insert(op);
		return nullptr;
	}
	result->Verify(op.GetColumnBindings());
	auto inserted = cache.emplace(op, std::move(*result));
	return inserted.first->second;
}

shared_ptr<const JoinOrderSourceStats> RelationStatsExtractor::GetSourceStats(LogicalOperator &root) {
	if (lookup) {
		return nullptr;
	}
	if (inherited_source_stats) {
		return inherited_source_stats;
	}
	if (!source_stats) {
		source_stats = make_shared_ptr<JoinOrderSourceStats>(context, root);
	} else if (active_operators.empty()) {
		source_stats->AddPlan(context, root);
	}
	return source_stats;
}

idx_t RelationStatsExtractor::ExtractedOperatorCount() const {
	D_ASSERT(!lookup);
	return extracted_operator_count;
}

static bool IsJoinEstimationRegion(LogicalOperator &op) {
	optional_ptr<LogicalOperator> root = op;
	while (root->type == LogicalOperatorType::LOGICAL_FILTER) {
		root = *root->children[0];
	}
	if (root->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return true;
	}
	if (root->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto type = root->Cast<LogicalComparisonJoin>().join_type;
	return type == JoinType::INNER || type == JoinType::LEFT;
}

optional<RelationStats> RelationStatsExtractor::ExtractInternal(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET && op.children.empty()) {
		auto captured = GetSourceStats(op)->FindScanStats(op.Cast<LogicalGet>());
		D_ASSERT(captured);
		return *captured;
	}
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return ExtractCTERef(op.Cast<LogicalCTERef>());
	}
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		if (op.HasSideEffects()) {
			return {};
		}
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		// An extraction exception invalidates this extractor; restore the outer scope on normal return.
		auto outer = local_cte_scope;
		CTEDefinitionScope local(GetCTEScope(), cte.table_index, *cte.children[0]);
		local_cte_scope = local;
		optional<RelationStats> result;
		auto stats = Extract(*cte.children[1]);
		if (stats) {
			result = RelationStatisticsHelper::ProjectOutputStats(*stats, cte);
		}
		local_cte_scope = outer;
		return result;
	}
	if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN) {
		return RelationStatisticsHelper::ExtractExplainStats(op);
	}

	if (IsJoinEstimationRegion(op)) {
		auto stats = ExtractJoinStats(op);
		if (stats) {
			return stats;
		}
	}

	vector<reference<const RelationStats>> child_stats;
	child_stats.reserve(op.children.size());
	for (auto &child : op.children) {
		auto stats = Extract(*child);
		if (!stats) {
			return {};
		}
		child_stats.push_back(*stats);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && child_stats.size() == 1) {
		return RelationStatisticsHelper::ExtractAggregationStats(op.Cast<LogicalAggregate>(), child_stats[0], *this);
	}
	return RelationStatisticsHelper::ExtractOperatorStats(op, context, child_stats);
}

optional<RelationStats> RelationStatsExtractor::ExtractJoinStats(LogicalOperator &op) {
	QueryGraphManager graph(context);
	if (!graph.BuildForEstimation(*this, op)) {
		return {};
	}
	CardinalityEstimator estimator(graph.set_manager, graph.GetPredicateModel());
	estimator.Initialize(graph.relation_manager.GetRelationStats(), graph.GetJoinOperators(),
	                     graph.relation_manager.GetColumnSources());
	unordered_set<RelationIndex> relations;
	for (idx_t i = 0; i < graph.relation_manager.NumRelations(); i++) {
		relations.insert(RelationIndex(i));
	}
	auto &set = graph.set_manager.GetJoinRelation(relations);
	return graph.ProjectRetainedStats(estimator, set, op);
}

const CTEDefinitionScope &RelationStatsExtractor::GetCTEScope() const {
	return local_cte_scope ? *local_cte_scope : cte_scope;
}

optional_ptr<LogicalOperator> RelationStatsExtractor::GetCTEDefinition(const LogicalCTERef &cte_ref) const {
	return cte_ref.is_recurring ? nullptr : GetCTEScope().Find(cte_ref.cte_index);
}

optional<RelationStats> RelationStatsExtractor::ExtractCTERef(LogicalCTERef &cte_ref) {
	auto definition = GetCTEDefinition(cte_ref);
	if (!definition) {
		return {};
	}
	// Inherited snapshots already contain the entire plan and remain read-only.
	if (source_stats && cache.find(*definition) == cache.end()) {
		source_stats->AddPlan(context, *definition);
	}
	auto definition_stats = Extract(*definition);
	if (!definition_stats) {
		return {};
	}
	return RelationStatisticsHelper::RebindOutputStats(*definition_stats, cte_ref);
}

} // namespace duckdb
