#include "duckdb/parallel/pipeline_schedule.hpp"

#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/storage/storage_info.hpp"

namespace duckdb {

static optional_ptr<PhysicalComparisonJoin> RuntimeFilterProducer(Pipeline &pipeline) {
	auto sink = pipeline.GetSink();
	if (!sink) {
		return nullptr;
	}
	switch (sink->type) {
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN: {
		auto &join = sink->Cast<PhysicalComparisonJoin>();
		return join.filter_pushdown && !join.filter_pushdown->probe_info.empty() ? &join : nullptr;
	}
	default:
		return nullptr;
	}
}

static bool IsSmallBuild(const PhysicalOperator &op) {
	// Membership joins do not expand the probe side.
	bool membership_join = false;
	if (op.type == PhysicalOperatorType::HASH_JOIN) {
		const auto join_type = op.Cast<PhysicalComparisonJoin>().join_type;
		membership_join = join_type == JoinType::MARK || join_type == JoinType::SEMI || join_type == JoinType::ANTI;
	}
	if (op.estimated_cardinality > DEFAULT_ROW_GROUP_SIZE || (op.IsSink() && !membership_join)) {
		return false;
	}
	for (auto &child : op.children) {
		if (!IsSmallBuild(child.get())) {
			return false;
		}
	}
	return true;
}

static bool HasJoinSink(Pipeline &pipeline) {
	auto sink = pipeline.GetSink();
	if (!sink) {
		return false;
	}
	switch (sink->type) {
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::CROSS_PRODUCT:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::LEFT_DELIM_JOIN:
	case PhysicalOperatorType::RIGHT_DELIM_JOIN:
	case PhysicalOperatorType::POSITIONAL_JOIN:
	case PhysicalOperatorType::ASOF_JOIN:
	case PhysicalOperatorType::RECURSIVE_KEY_JOIN:
		return true;
	default:
		return false;
	}
}

static vector<bool> CollectJoinBuildStages(const PipelineSchedule &schedule) {
	vector<bool> build_stages(schedule.stages.size(), false);
	vector<idx_t> pending;
	for (idx_t stage_idx = 0; stage_idx < schedule.stages.size(); stage_idx++) {
		auto &stage = schedule.stages[stage_idx];
		if (stage.type == PipelineScheduleStageType::COMPLETE && HasJoinSink(*stage.pipeline)) {
			pending.push_back(stage_idx);
		}
	}
	while (!pending.empty()) {
		auto stage_idx = pending.back();
		pending.pop_back();
		if (build_stages[stage_idx]) {
			continue;
		}
		build_stages[stage_idx] = true;
		for (auto dependency : schedule.stages[stage_idx].dependencies) {
			pending.push_back(dependency);
		}
	}
	return build_stages;
}

static PipelineSchedule RuntimeFilterDependencyCheck(const PipelineSchedule &schedule) {
	PipelineSchedule result;
	result.stages = schedule.stages;
	reference_map_t<Pipeline, idx_t> completions;
	for (idx_t i = 0; i < result.stages.size(); i++) {
		auto &stage = result.stages[i];
		if (stage.type == PipelineScheduleStageType::COMPLETE) {
			completions.emplace(*stage.pipeline, i);
		}
	}
	for (auto &stage : result.stages) {
		if (stage.type != PipelineScheduleStageType::EXECUTE) {
			continue;
		}
		// Streaming consumers can wait for producer rows despite depending only on initialization.
		for (auto &dependency : stage.pipeline->GetDataflowDependencies()) {
			auto producer = dependency.lock();
			D_ASSERT(producer);
			auto completion = completions.find(*producer);
			if (completion != completions.end()) {
				stage.dependencies.push_back(completion->second);
			}
		}
	}
	return result;
}

// The dependency check above refuses edges that would cycle through streaming EOF waits. Edges that pass it can
// still gate a buffered exchange consumer through producer backpressure, which is not a cycle in the augmented
// graph; the exchange liveness analysis in ResolveExternalInputs handles those. Both edge-adding call paths go
// through this one function, so the analysis always sees the edge set the executor runs.
static void ScheduleRuntimeFiltersInternal(PipelineSchedule &schedule, bool clear_filters, bool add_edges) {
	reference_map_t<PhysicalComparisonJoin, vector<idx_t>> publications;
	vector<reference<PhysicalComparisonJoin>> producers;
	for (idx_t stage_idx = 0; stage_idx < schedule.stages.size(); stage_idx++) {
		auto &stage = schedule.stages[stage_idx];
		if (stage.type != PipelineScheduleStageType::COMPLETE) {
			continue;
		}
		auto producer = RuntimeFilterProducer(*stage.pipeline);
		if (producer) {
			auto &stages = publications[*producer];
			if (stages.empty()) {
				producers.push_back(*producer);
			}
			stages.push_back(stage_idx);
		}
	}
	if (publications.empty()) {
		return;
	}

	// The clear-only path never adds edges, so the admission state is not needed there.
	PipelineSchedule dependency_check;
	vector<bool> join_build_stages;
	if (add_edges) {
		dependency_check = RuntimeFilterDependencyCheck(schedule);
		join_build_stages = CollectJoinBuildStages(schedule);
	}
	struct FilterSource {
		idx_t stage_idx;
		bool small_build_only;
	};
	reference_map_t<DynamicTableFilterSet, vector<FilterSource>> sources;
	for (idx_t stage_idx = 0; add_edges && stage_idx < schedule.stages.size(); stage_idx++) {
		auto &stage = schedule.stages[stage_idx];
		auto &pipeline = *stage.pipeline;
		auto source = pipeline.GetSource();
		if (stage.type != PipelineScheduleStageType::EXECUTE || !source ||
		    source->type != PhysicalOperatorType::TABLE_SCAN || pipeline.HasSourceState() ||
		    pipeline.IsExternalInput()) {
			continue;
		}
		auto &scan = source->Cast<PhysicalTableScan>();
		if (!scan.dynamic_filters ||
		    scan.function.global_initialization == TableFunctionInitialization::INITIALIZE_ON_SCHEDULE) {
			continue;
		}
		const auto small_build_only =
		    join_build_stages[stage_idx] || (scan.table_filters && scan.table_filters->HasFilters());
		sources[*scan.dynamic_filters].push_back({stage_idx, small_build_only});
		for (auto &filters : scan.dynamic_filters->GetDisjunctionFilters()) {
			sources[filters.get()].push_back({stage_idx, false});
		}
	}

	for (auto &producer_ref : producers) {
		auto &producer = producer_ref.get();
		auto &publication = publications[producer];
		auto build_estimate = producer.children[1].get().estimated_cardinality;
		auto probe_estimate = producer.children[0].get().estimated_cardinality;
		const auto small_build = add_edges && IsSmallBuild(producer.children[1].get());
		for (auto &target : producer.filter_pushdown->probe_info) {
			if (clear_filters) {
				// Clear previous executions before any scan can take its filter snapshot.
				target.dynamic_filters->ClearFilters(producer);
			}
			if (!add_edges) {
				continue;
			}
			auto source = sources.find(*target.dynamic_filters);
			if (publication.size() != 1 || source == sources.end() ||
			    build_estimate >= MaxValue(probe_estimate, target.estimated_scan_cardinality)) {
				continue;
			}
			for (auto &filter_source : source->second) {
				// A small aggregate or join result can still require expensive inputs.
				if (filter_source.small_build_only && !small_build) {
					continue;
				}
				auto execution = filter_source.stage_idx;
				if (dependency_check.TryAddDependency(execution, publication[0])) {
					schedule.TryAddDependency(execution, publication[0]);
				}
			}
		}
	}
}

// Orders the stages so every edge in 'graph' points backwards, following the optional edges too while they don't
// cycle. Stages a cycle leaves unordered get DConstants::INVALID_INDEX. Checking each optional edge on its own is
// quadratic, and a 1000 branch UNION ALL has hundreds of thousands of them.
static vector<idx_t> OrderWithOptionalDependencies(const PipelineSchedule &graph,
                                                   const vector<pair<idx_t, idx_t>> &optional) {
	const auto count = graph.stages.size();
	vector<idx_t> waiting(count, 0);
	vector<idx_t> optional_waiting(count, 0);
	vector<vector<idx_t>> dependents(count);
	vector<vector<idx_t>> optional_dependents(count);
	for (idx_t stage_idx = 0; stage_idx < count; stage_idx++) {
		for (auto dependency : graph.stages[stage_idx].dependencies) {
			waiting[stage_idx]++;
			dependents[dependency].push_back(stage_idx);
		}
	}
	for (auto &edge : optional) {
		optional_waiting[edge.first]++;
		optional_dependents[edge.second].push_back(edge.first);
	}
	vector<idx_t> position(count, DConstants::INVALID_INDEX);
	vector<idx_t> ready;
	for (idx_t stage_idx = 0; stage_idx < count; stage_idx++) {
		if (waiting[stage_idx] == 0 && optional_waiting[stage_idx] == 0) {
			ready.push_back(stage_idx);
		}
	}
	idx_t placed = 0;
	idx_t first_unplaced = 0;
	while (placed < count) {
		if (ready.empty()) {
			// Only optional edges are in the way, so the lowest stage they hold back goes first and drops them.
			while (first_unplaced < count && position[first_unplaced] != DConstants::INVALID_INDEX) {
				first_unplaced++;
			}
			for (idx_t stage_idx = first_unplaced; stage_idx < count; stage_idx++) {
				if (position[stage_idx] == DConstants::INVALID_INDEX && waiting[stage_idx] == 0) {
					ready.push_back(stage_idx);
					break;
				}
			}
			if (ready.empty()) {
				// the other edges cycle on their own
				break;
			}
		}
		auto stage = ready.back();
		ready.pop_back();
		if (position[stage] != DConstants::INVALID_INDEX) {
			continue;
		}
		position[stage] = placed++;
		for (auto dependent : dependents[stage]) {
			if (--waiting[dependent] == 0 && optional_waiting[dependent] == 0) {
				ready.push_back(dependent);
			}
		}
		for (auto dependent : optional_dependents[stage]) {
			if (--optional_waiting[dependent] == 0 && waiting[dependent] == 0) {
				ready.push_back(dependent);
			}
		}
	}
	return position;
}

void AddOptionalScheduleDependencies(PipelineSchedule &schedule) {
	if (schedule.optional_dependencies.empty()) {
		return;
	}
	// An optional ordering only keeps a source that fills every thread from competing with the next build. A
	// runtime filter or a streaming dataflow wait is worth more, so an ordering that would cycle with one is dropped.
	auto dependency_check = RuntimeFilterDependencyCheck(schedule);
	auto position = OrderWithOptionalDependencies(dependency_check, schedule.optional_dependencies);
	for (auto &edge : schedule.optional_dependencies) {
		auto dependent = position[edge.first];
		auto dependency = position[edge.second];
		bool add;
		if (dependency == DConstants::INVALID_INDEX) {
			// Only a cycle among the other edges leaves stages unordered. Ordered stages never wait on these.
			add = dependent == DConstants::INVALID_INDEX && dependency_check.TryAddDependency(edge.first, edge.second);
		} else {
			// Following the order can't close a cycle. An unordered stage can wait on an ordered one.
			add = dependent == DConstants::INVALID_INDEX || dependency < dependent;
		}
		if (add) {
			schedule.stages[edge.first].dependencies.push_back(edge.second);
		}
	}
	schedule.optional_dependencies.clear();
}

void ScheduleRuntimeFilters(PipelineSchedule &schedule) {
	// Executor entry point when no resolved schedule was handed over: adds the ordering edges and clears stale
	// filters before any scan snapshot (clearing is idempotent and sink initialization clears again).
	ScheduleRuntimeFiltersInternal(schedule, true, true);
	AddOptionalScheduleDependencies(schedule);
}

void ClearRuntimeFilters(PipelineSchedule &schedule) {
	// Executor entry point for a schedule reused from ResolveExternalInputs: the ordering edges are already in
	// the graph the analysis validated, so only the stale filters need clearing.
	ScheduleRuntimeFiltersInternal(schedule, true, false);
}

void AddRuntimeFilterScheduleDependencies(PipelineSchedule &schedule) {
	// Pure edge addition for the schedules ResolveExternalInputs analyzes: no filter clearing, which belongs to
	// the executor pass on the final schedule.
	ScheduleRuntimeFiltersInternal(schedule, false, true);
	AddOptionalScheduleDependencies(schedule);
}

} // namespace duckdb
