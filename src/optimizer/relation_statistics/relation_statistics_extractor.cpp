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

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context) : context(context) {
}

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context, CTEDefinitionScope::lookup_t cte_lookup)
    : context(context), cte_scope(std::move(cte_lookup)) {
}

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context,
                                               shared_ptr<const JoinOrderSourceStats> source_stats,
                                               CTEDefinitionScope::lookup_t cte_lookup,
                                               cte_stats_lookup_t cte_stats_lookup)
    : context(context), cte_scope(std::move(cte_lookup)), cte_stats_lookup(std::move(cte_stats_lookup)),
      inherited_source_stats(std::move(source_stats)) {
}

RelationStatsExtractor::RelationStatsExtractor(ClientContext &context, relation_stats_lookup_t lookup_p,
                                               CTEDefinitionScope::lookup_t cte_lookup,
                                               optional_ptr<RelationProperties> properties_p,
                                               CTEDefinitionScope::reference_lookup_t reference_lookup)
    : context(context), cte_scope(std::move(cte_lookup), std::move(reference_lookup)), lookup(std::move(lookup_p)),
      properties(properties_p) {
	D_ASSERT(lookup);
}

void RelationStatsExtractor::Invalidate(LogicalOperator &op) {
	cache.erase(op);
	failed_operators.erase(op);
	group_estimates.erase(op);
	union_group_inputs.erase(op);
	group_input_layouts.Invalidate(op);
	projection_groups.erase(op);
	if (properties) {
		properties->Invalidate(op);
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
	ScopedCTEDefinitions scope(local_cte_scope, GetCTEScope());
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

bool RelationStatsExtractor::MapProjectionGroups(LogicalOperator &op, vector<idx_t> &groups) {
	auto entry = projection_groups.find(op);
	if (entry == projection_groups.end()) {
		vector<optional_idx> mapping(op.expressions.size());
		auto layout = group_input_layouts.Get(*op.children[0]);
		for (idx_t index = 0; index < op.expressions.size(); index++) {
			mapping[index] = layout->GetDirectColumnPosition(*op.expressions[index]);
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

optional_ptr<LogicalOperator> RelationStatsExtractor::GetGroupingCTEDefinition(const LogicalCTERef &ref) {
	auto definition = GetCTEDefinition(ref);
	if (!definition || group_input_layouts.GetColumnCount(*definition) != ref.chunk_types.size()) {
		return nullptr;
	}
	return definition;
}

optional_idx RelationStatsExtractor::MapJoinGroups(LogicalOperator &op, vector<idx_t> &groups) {
	D_ASSERT(!groups.empty());
	optional_ptr<LogicalComparisonJoin> join;
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		join = op.Cast<LogicalComparisonJoin>();
		if (join->join_type != JoinType::INNER && join->join_type != JoinType::LEFT &&
		    join->join_type != JoinType::RIGHT && join->join_type != JoinType::OUTER) {
			return {};
		}
	}
	auto left_count = join && !join->left_projection_map.empty() ? join->left_projection_map.size()
	                                                             : group_input_layouts.GetColumnCount(*op.children[0]);
	idx_t child_index = groups[0] < left_count ? 0 : 1;
	for (auto index : groups) {
		if ((index < left_count ? 0 : 1) != child_index) {
			return {};
		}
	}
	for (auto &index : groups) {
		index -= child_index == 0 ? 0 : left_count;
		if (join) {
			auto &projection = child_index == 0 ? join->left_projection_map : join->right_projection_map;
			if (!projection.empty()) {
				if (index >= projection.size()) {
					return {};
				}
				index = projection[index].GetIndex();
			}
		}
	}
	return optional_idx(child_index);
}

optional<CardinalityValue> RelationStatsExtractor::EstimateGroupingSourceRows(LogicalOperator &input,
                                                                              vector<idx_t> groups) {
	return EstimateGroupSource(input, std::move(groups), GroupSourceUse::GROUPING_BOUND);
}

optional<CardinalityValue> RelationStatsExtractor::EstimatePreservedGroupDomain(LogicalOperator &input,
                                                                                vector<idx_t> groups) {
	return EstimateGroupSource(input, std::move(groups), GroupSourceUse::COMPLETE_DOMAIN);
}

optional<CardinalityValue> RelationStatsExtractor::EstimateGroupSource(LogicalOperator &input, vector<idx_t> groups,
                                                                       GroupSourceUse use) {
	if (groups.size() < 2) {
		return {};
	}
	ScopedCTEDefinitions scope(local_cte_scope, GetCTEScope());
	optional_ptr<LogicalOperator> current = input;
	bool has_join = false;
	bool null_extended = false;
	static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
	for (idx_t visited = 0; current && visited < MAX_VISITED_OPERATORS; visited++) {
		if (current->type == LogicalOperatorType::LOGICAL_PROJECTION && current->children.size() == 1) {
			if (!MapProjectionGroups(*current, groups)) {
				return {};
			}
			current = *current->children[0];
		} else if (current->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && current->children.size() == 2) {
			scope.Push(*current);
			current = *current->children[1];
		} else if (current->type == LogicalOperatorType::LOGICAL_CTE_REF) {
			current = GetGroupingCTEDefinition(current->Cast<LogicalCTERef>());
		} else if (current->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		           current->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			auto child = MapJoinGroups(*current, groups);
			if (!child.IsValid()) {
				return {};
			}
			has_join = true;
			if (current->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
				auto type = current->Cast<LogicalComparisonJoin>().join_type;
				if (use == GroupSourceUse::COMPLETE_DOMAIN && !((type == JoinType::LEFT && child.GetIndex() == 0) ||
				                                                (type == JoinType::RIGHT && child.GetIndex() == 1))) {
					return {};
				}
				null_extended |= child.GetIndex() == 0 ? IsRightOuterJoin(type) : IsLeftOuterJoin(type);
			}
			current = *current->children[child.GetIndex()];
		} else {
			if (!has_join) {
				return {};
			}
			if (use == GroupSourceUse::COMPLETE_DOMAIN) {
				if (current->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
					return {};
				}
				auto &aggregate = current->Cast<LogicalAggregate>();
				if (groups.size() != aggregate.groups.size() || aggregate.grouping_sets.size() > 1 ||
				    (!aggregate.grouping_sets.empty() && aggregate.grouping_sets[0].size() != groups.size())) {
					return {};
				}
				std::sort(groups.begin(), groups.end());
				for (idx_t i = 0; i < groups.size(); i++) {
					if (groups[i] != i) {
						return {};
					}
				}
			}
			auto stats = Extract(*current);
			if (!stats) {
				return {};
			}
			for (auto index : groups) {
				if (index >= stats->columns.size()) {
					return {};
				}
			}
			// Multiple outer joins still introduce only the same all-NULL grouping tuple.
			auto rows = stats->GetCardinality();
			return null_extended ? rows + CardinalityValue(1) : rows;
		}
	}
	return {};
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
		auto definition = GetGroupingCTEDefinition(op.Cast<LogicalCTERef>());
		if (!definition) {
			estimate.cardinality = {};
		} else {
			inputs.emplace_back(*definition, std::move(groups));
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
		inputs.emplace_back(*op.children[1], std::move(groups));
	} else if (op.type == LogicalOperatorType::LOGICAL_UNION) {
		estimate.has_union = true;
		for (auto &child : op.children) {
			if (group_input_layouts.GetColumnCount(*child) != op.Cast<LogicalSetOperation>().column_count) {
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
	ScopedCTEDefinitions scope(local_cte_scope, GetCTEScope());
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
	auto graph = make_uniq<QueryGraphManager>(context);
	if (!graph->BuildForEstimation(*this, op)) {
		return {};
	}
	CardinalityEstimator estimator(*graph);
	estimator.Initialize(graph->relation_manager.GetRelationStats(), graph->GetJoinOperators(),
	                     graph->relation_manager.GetColumnSources());
	unordered_set<RelationIndex> relations;
	for (idx_t i = 0; i < graph->relation_manager.NumRelations(); i++) {
		relations.insert(RelationIndex(i));
	}
	auto &set = graph->set_manager.GetJoinRelation(relations);
	return graph->ProjectRetainedStats(estimator, set, op);
}

const CTEDefinitionScope &RelationStatsExtractor::GetCTEScope() const {
	return local_cte_scope ? *local_cte_scope : cte_scope;
}

optional_ptr<LogicalOperator> RelationStatsExtractor::GetCTEDefinition(const LogicalCTERef &cte_ref) const {
	if (cte_ref.is_recurring) {
		return nullptr;
	}
	return GetCTEScope().Find(cte_ref);
}

optional<RelationStats> RelationStatsExtractor::ExtractCTERef(LogicalCTERef &cte_ref) {
	auto definition = GetCTEDefinition(cte_ref);
	if (!definition) {
		return {};
	}
	if (cte_stats_lookup) {
		// Reuse estimates for CTEs the caller has already visited.
		auto stats = cte_stats_lookup(cte_ref.cte_index, *definition);
		if (stats) {
			return RelationStatisticsHelper::RebindOutputStats(*stats, cte_ref);
		}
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
