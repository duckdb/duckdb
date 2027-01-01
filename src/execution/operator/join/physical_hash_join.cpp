#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/parallel/parallel_destroy_task.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/logging/log_manager.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/once_flag.hpp"
#include "duckdb/common/projection_index.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/uhugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/join_hashtable.hpp"
#include "duckdb/execution/operator/join/physical_delim_join.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include <thread>
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

PhysicalHashJoin::PhysicalHashJoin(PhysicalPlan &physical_plan, LogicalOperator &op, PhysicalOperator &left,
                                   PhysicalOperator &right, vector<JoinCondition> conds, JoinType join_type,
                                   const vector<ProjectionIndex> &left_projection_map,
                                   const vector<ProjectionIndex> &right_projection_map, vector<LogicalType> delim_types,
                                   idx_t estimated_cardinality, unique_ptr<JoinFilterPushdownInfo> pushdown_info_p)
    : PhysicalComparisonJoin(physical_plan, op, PhysicalOperatorType::HASH_JOIN, std::move(conds), join_type,
                             estimated_cardinality),
      delim_types(std::move(delim_types)) {
	D_ASSERT(join_type != JoinType::MARK || !predicate);
	filter_pushdown = std::move(pushdown_info_p);

	children.push_back(left);
	children.push_back(right);

	auto &lhs_input_types = children[0].get().GetTypes();
	auto &rhs_input_types = children[1].get().GetTypes();

	for (auto &condition : conditions) {
		D_ASSERT(condition.IsComparison());
		condition_types.push_back(condition.GetLHS().GetReturnType());
	}

	vector<idx_t> probe_cols;
	vector<idx_t> build_cols;

	if (predicate) {
		ExtractResidualPredicateColumns(predicate, lhs_input_types.size(), probe_cols, build_cols);
		residual_info = make_uniq<ResidualPredicateInfo>();
	}

	// build lhs_output_columns
	lhs_output_columns.col_idxs = FillProjectionMap(left, left_projection_map);
	for (auto &lhs_col : lhs_output_columns.col_idxs) {
		lhs_output_columns.col_types.push_back(lhs_input_types[lhs_col]);
	}

	// initialize residual predicate structures if present
	if (residual_info) {
		InitializeResidualPredicate(lhs_input_types, probe_cols);
	} else {
		// lhs_probe_columns = lhs_output_columns
		lhs_probe_columns = lhs_output_columns;
		lhs_output_in_probe.reserve(lhs_output_columns.col_idxs.size());
		for (idx_t i = 0; i < lhs_output_columns.col_idxs.size(); i++) {
			lhs_output_in_probe.push_back(i);
		}
	}

	// store probe types
	if (residual_info) {
		residual_info->probe_types = lhs_probe_columns.col_types;
	}

	// handle build side (RHS)
	InitializeBuildSide(lhs_input_types, rhs_input_types, right_projection_map, build_cols);
}

PhysicalHashJoin::PhysicalHashJoin(PhysicalPlan &physical_plan, LogicalOperator &op, PhysicalOperator &left,
                                   PhysicalOperator &right, vector<JoinCondition> cond, JoinType join_type,
                                   idx_t estimated_cardinality)
    : PhysicalHashJoin(physical_plan, op, left, right, std::move(cond), join_type, {}, {}, {}, estimated_cardinality,
                       nullptr) {
}

void PhysicalHashJoin::ExtractResidualPredicateColumns(unique_ptr<Expression> &predicate, idx_t probe_column_count,
                                                       vector<idx_t> &probe_column_ids,
                                                       vector<idx_t> &build_column_ids) {
	unordered_set<idx_t> probe_cols;
	unordered_set<idx_t> build_cols;

	ExpressionIterator::EnumerateExpression(predicate, [&](unique_ptr<Expression> &expr) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			auto &ref = expr->Cast<BoundReferenceExpression>();
			idx_t col_idx = ref.Index();

			if (col_idx < probe_column_count) {
				// Probe (LHS) column
				probe_cols.insert(col_idx);
			} else {
				// Build (RHS) column
				build_cols.insert(col_idx);
			}
		}
	});

	probe_column_ids.assign(probe_cols.begin(), probe_cols.end());
	build_column_ids.assign(build_cols.begin(), build_cols.end());
}

void PhysicalHashJoin::InitializeResidualPredicate(const vector<LogicalType> &lhs_input_types,
                                                   const vector<idx_t> &probe_cols) {
	D_ASSERT(residual_info);
	// build lhs_probe_columns (output + predicate columns)
	unordered_set<idx_t> required_probe_cols;
	for (auto col : lhs_output_columns.col_idxs) {
		required_probe_cols.insert(col);
	}
	for (auto col : probe_cols) {
		required_probe_cols.insert(col);
	}

	lhs_probe_columns.col_idxs.assign(required_probe_cols.begin(), required_probe_cols.end());
	std::sort(lhs_probe_columns.col_idxs.begin(), lhs_probe_columns.col_idxs.end());

	for (auto col_idx : lhs_probe_columns.col_idxs) {
		lhs_probe_columns.col_types.push_back(lhs_input_types[col_idx]);
	}

	// build mapping for predicate probe columns
	for (auto predicate_col_idx : probe_cols) {
		for (idx_t i = 0; i < lhs_probe_columns.col_idxs.size(); i++) {
			if (lhs_probe_columns.col_idxs[i] == predicate_col_idx) {
				residual_info->probe_input_to_probe_map[predicate_col_idx] = i;
				break;
			}
		}
	}

	// build lhs_output_in_probe mapping
	lhs_output_in_probe.reserve(lhs_output_columns.col_idxs.size());
	for (auto output_col_idx : lhs_output_columns.col_idxs) {
		for (idx_t i = 0; i < lhs_probe_columns.col_idxs.size(); i++) {
			if (lhs_probe_columns.col_idxs[i] == output_col_idx) {
				lhs_output_in_probe.push_back(i);
				break;
			}
		}
	}
}

void PhysicalHashJoin::InitializeBuildSide(const vector<LogicalType> &lhs_input_types,
                                           const vector<LogicalType> &rhs_input_types,
                                           const vector<ProjectionIndex> &right_projection_map,
                                           const vector<idx_t> &build_cols) {
	unordered_map<idx_t, idx_t> build_columns_in_conditions;
	unordered_map<idx_t, idx_t> build_input_to_layout;

	// Only consider comparison conditions for the hash join conditions
	idx_t cond_idx = 0;
	for (auto &condition : conditions) {
		if (condition.GetRHS().GetExpressionClass() == ExpressionClass::BOUND_REF) {
			auto build_input_idx = condition.GetRHS().Cast<BoundReferenceExpression>().Index();
			build_columns_in_conditions.emplace(build_input_idx, cond_idx);
		}
		cond_idx++;
	}

	// handle SEMI/ANTI/MARK joins
	if (join_type == JoinType::ANTI || join_type == JoinType::SEMI || join_type == JoinType::MARK) {
		MapResidualBuildColumns(lhs_input_types, rhs_input_types, build_cols, build_columns_in_conditions,
		                        build_input_to_layout);

		if (residual_info) {
			residual_info->build_input_to_layout_map = std::move(build_input_to_layout);
		}
		return;
	}

	// for other join types
	auto right_projection_map_copy = FillProjectionMap(children[1].get(), right_projection_map);

	// map ALL predicate columns (both in conditions and not)
	MapResidualBuildColumns(lhs_input_types, rhs_input_types, build_cols, build_columns_in_conditions,
	                        build_input_to_layout);

	// build rhs_output_columns
	for (auto &rhs_col : right_projection_map_copy) {
		auto &rhs_col_type = rhs_input_types[rhs_col];
		idx_t rhs_col_with_offset = lhs_input_types.size() + rhs_col;

		auto it = build_columns_in_conditions.find(rhs_col);
		if (it != build_columns_in_conditions.end()) {
			// it's in join conditions
			rhs_output_columns.col_idxs.push_back(it->second);
		} else {
			// check if already in payload (from predicate)
			auto layout_it = build_input_to_layout.find(rhs_col_with_offset);
			if (layout_it != build_input_to_layout.end()) {
				rhs_output_columns.col_idxs.push_back(layout_it->second);
			} else {
				// new column - add to payload
				idx_t layout_pos = condition_types.size() + payload_columns.col_idxs.size();
				payload_columns.col_idxs.push_back(rhs_col);
				payload_columns.col_types.push_back(rhs_col_type);
				rhs_output_columns.col_idxs.push_back(layout_pos);
			}
		}
		rhs_output_columns.col_types.push_back(rhs_col_type);
	}

	if (residual_info) {
		residual_info->build_input_to_layout_map = std::move(build_input_to_layout);
	}
}

void PhysicalHashJoin::MapResidualBuildColumns(const vector<LogicalType> &lhs_input_types,
                                               const vector<LogicalType> &rhs_input_types,
                                               const vector<idx_t> &build_cols,
                                               const unordered_map<idx_t, idx_t> &build_columns_in_conditions,
                                               unordered_map<idx_t, idx_t> &build_input_to_layout) {
	if (!residual_info) {
		return;
	}

	for (auto rhs_idx_with_offset : build_cols) {
		idx_t rhs_idx = rhs_idx_with_offset - lhs_input_types.size();
		auto it = build_columns_in_conditions.find(rhs_idx);

		if (it != build_columns_in_conditions.end()) {
			// column IS in conditions
			build_input_to_layout[rhs_idx_with_offset] = it->second;
		} else {
			// column NOT in conditions - add to payload
			idx_t layout_pos = condition_types.size() + payload_columns.col_idxs.size();
			build_input_to_layout[rhs_idx_with_offset] = layout_pos;
			payload_columns.col_idxs.push_back(rhs_idx);
			payload_columns.col_types.push_back(rhs_input_types[rhs_idx]);
		}
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
//! Check for producers that can change a build column's dictionary between chunks.
static bool BuildSideHasMultipleSources(const PhysicalOperator &op) {
	switch (op.type) {
	case PhysicalOperatorType::UNION:
	case PhysicalOperatorType::RECURSIVE_CTE:
	case PhysicalOperatorType::RECURSIVE_KEY_CTE:
		return true;
	case PhysicalOperatorType::CTE_SCAN:
	case PhysicalOperatorType::RECURSIVE_CTE_SCAN:
	case PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN:
		// CTE producers are not children of their scans and may forward different dictionaries.
		return true;
	case PhysicalOperatorType::LEFT_DELIM_JOIN:
	case PhysicalOperatorType::RIGHT_DELIM_JOIN:
		// The output flows out of the wrapped join, which is not among the children.
		return BuildSideHasMultipleSources(op.Cast<PhysicalDelimJoin>().join);
	default:
		break;
	}
	if (op.IsSink() && op.children.size() == 1) {
		// Single-input sinks materialize their input and become the source of a new pipeline.
		return false;
	}
	for (const auto &child : op.children) {
		if (BuildSideHasMultipleSources(child.get())) {
			return true;
		}
	}
	return false;
}

//! Whether a column of the build side may arrive as a dictionary for some chunks only, e.g. when a projection computes
//! it (CASE) or when it is a probe column of a hash join below. Its row-store slot can then not be narrowed
static bool BuildColumnIsComputed(const PhysicalOperator &op, idx_t column_idx) {
	switch (op.type) {
	case PhysicalOperatorType::PROJECTION: {
		auto &select_list = op.Cast<PhysicalProjection>().select_list;
		if (column_idx >= select_list.size()) {
			return true;
		}
		auto &expr = *select_list[column_idx];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return true;
		}
		return BuildColumnIsComputed(op.children[0].get(), expr.Cast<BoundReferenceExpression>().Index());
	}
	case PhysicalOperatorType::FILTER:
		return BuildColumnIsComputed(op.children[0].get(), column_idx);
	case PhysicalOperatorType::HASH_JOIN:
		// a probe column is forwarded as it arrives, but read back from the row store when the probe side spills
		return column_idx < op.Cast<PhysicalHashJoin>().lhs_output_columns.col_idxs.size();
	case PhysicalOperatorType::UNNEST:
	case PhysicalOperatorType::CROSS_PRODUCT:
	case PhysicalOperatorType::INOUT_FUNCTION:
		// input columns are forwarded either sliced (keeping the dictionary) or as a constant of a single row
		return true;
	default:
		return false;
	}
}

//! Synchronisation state for the first-chunk publication of the TupleDataLayout: the canonical layout
//! shared by all per-thread JHTs, plus the per-column decision on whether to narrow the row-store slot.
struct LayoutGate {
	//! Recreated by Reset(): the flag must be re-armed for the next recursive CTE iteration
	unique_ptr<OnceFlag> publish_once = make_uniq<OnceFlag>();
	shared_ptr<TupleDataLayout> layout_ptr;
	//! Per narrowed build column: slot width, owned dictionary (+ NULL slot) and upstream dictionary id; shared by all
	//! threads, nullptr when no column is narrowed
	shared_ptr<const DictSurvivingInfo> dict_info;

	void Reset() {
		publish_once = make_uniq<OnceFlag>();
		layout_ptr.reset();
		dict_info.reset();
	}
};

static idx_t GetBuildSpaceRequirement(ClientContext &context, const JoinHashTable &ht, idx_t num_threads);

class HashJoinGlobalSinkState : public GlobalSinkState {
public:
	HashJoinGlobalSinkState(const PhysicalHashJoin &op_p, ClientContext &context_p)
	    : context(context_p), op(op_p), num_threads(TaskScheduler::GetScheduler(context).NumberOfThreads()),
	      temporary_memory_state(TemporaryMemoryManager::Get(context.GetContext()).Register(context.GetContext())),
	      initial_radix_bits(4), finalized(false), active_local_states(0), total_size(0), max_partition_size(0),
	      max_partition_count(0), probe_side_requirement(0), scanned_data(false) {
		hash_table = op.InitializeHashTable(context, initial_radix_bits);
		// Reserve the initial partition buffers before upstream hash tables are finalized.
		auto minimum_reservation = MinValue(temporary_memory_state->GetMinimumReservation(),
		                                    GetBuildSpaceRequirement(context, *hash_table, num_threads));
		temporary_memory_state->SetMinimumReservation(minimum_reservation);
		temporary_memory_state->SetRemainingSize(minimum_reservation);
		temporary_memory_state->UpdateReservation(context.GetContext());

		// Multiple build producers can change dictionaries after the layout has been published.
		build_side_multi_source = BuildSideHasMultipleSources(op.children[1].get());
		for (auto &column_idx : op.payload_columns.col_idxs) {
			computed_build_columns.push_back(BuildColumnIsComputed(op.children[1].get(), column_idx));
		}
		// Set probe types
		probe_types = op.children[0].get().GetTypes();
		probe_types.emplace_back(LogicalType::HASH);

		InitializePerExecutionState(context);
	}

	//! Establishes the per-execution decisions, both at construction and at a recursive iteration reset:
	//! filter-pushdown participation and the sink bloom filter.
	void InitializePerExecutionState(ClientContext &context, shared_ptr<BloomFilter> recycled_filter = nullptr) {
		external = Settings::Get<DebugForceExternalSetting>(context);
		global_filter_state.reset();
		if (op.filter_pushdown) {
			global_filter_state = op.filter_pushdown->GetGlobalState(context, op);
		}
		JoinFilterPushdownInfo::InitializeBloomFilters(context, op, *hash_table, std::move(recycled_filter));
	}

	~HashJoinGlobalSinkState() override {
		DUCKDB_LOG(context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "GetData",
		           {{"total_probe_matches", to_string(hash_table->GetTotalProbeMatches())}});
	}

	void ScheduleFinalize(Pipeline &pipeline, Event &event);
	void InitializeProbeSpill();
	//! First-chunk election: build the canonical layout (with per-column slot narrowing) and publish it.
	//! Idempotent and safe to call concurrently; only the first thread runs the slow path.
	void PublishLayoutIfFirst(class HashJoinLocalSinkState &lstate, DataChunk &payload_chunk);

	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ClientContext &context) override {
		// Keep the previous iteration's bloom filter so its allocation can be reused.
		auto recycled_bloom_filter = hash_table->HasSingleEqualityKey() ? hash_table->GetBloomFilter(0) : nullptr;
		// Use single-partition mode on subsequent iterations to avoid 16-partition overhead for small joins.
		hash_table->ResetForNewIterationSinglePartition();
		finalized = false;
		active_local_states = 0;
		total_size = 0;
		max_partition_size = 0;
		max_partition_count = 0;
		probe_side_requirement = 0;
		local_hash_tables.clear();
		owned_local_hash_tables.clear();
		probe_spill.reset();
		scanned_data = false;
		preserve_build_for_reuse = false;
		temporary_memory_state->SetZero();
		keep_local_hash_tables = true;
		InitializePerExecutionState(context, std::move(recycled_bloom_filter));
		// The next iteration's first chunk publishes the layout afresh: the rerun build may deliver a different
		// dictionary (or none), so neither a narrowed slot nor the dictionary it indexes into can be carried over.
		// ResetForNewIterationSinglePartition returned the global JHT to the unpublished state accordingly.
		layout_gate.Reset();
		GlobalSinkState::Reset(context);
	}

public:
	ClientContext &context;
	const PhysicalHashJoin &op;

	const idx_t num_threads;
	//! Temporary memory state for managing this operator's memory usage
	unique_ptr<TemporaryMemoryState> temporary_memory_state;

	//! Initial radix bits
	const idx_t initial_radix_bits;
	//! Global HT used by the join
	unique_ptr<JoinHashTable> hash_table;
	//! Whether or not the hash table has been finalized
	bool finalized;
	//! The number of active local states
	atomic<idx_t> active_local_states;

	void UpdateInMemoryBuildSize(idx_t size) {
		total_size = size;
		temporary_memory_state->SetMinimumReservation(size);
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), size);
		DUCKDB_LOG(
		    context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "BuildReservation",
		    {{"build_size", to_string(size)}, {"reservation", to_string(temporary_memory_state->GetReservation())}});
	}

	//! The memory available to the hash table: the reservation minus what partitioning the probe side requires
	idx_t GetMaxExternalHTSize() const {
		const auto reservation = temporary_memory_state->GetReservation();
		const auto retained_size = probe_side_requirement + hash_table->GetRetainedDictionarySize();
		return reservation > retained_size ? reservation - retained_size : 0;
	}

	idx_t GetMaxInMemoryHTSize() const {
		// The external minimum reservation can exceed the memory limit.
		return MinValue(temporary_memory_state->GetReservation(),
		                BufferManager::GetBufferManager(context).GetMaxMemory());
	}

	//! Whether we are doing an external + some sizes
	bool external;
	idx_t total_size;
	idx_t max_partition_size;
	idx_t max_partition_count;
	idx_t probe_side_requirement;

	//! Hash tables built by each thread (owned by the corresponding local sink states)
	vector<reference<JoinHashTable>> local_hash_tables;
	//! Local hash tables whose ownership has been transferred during the normal one-shot finalize path
	vector<unique_ptr<JoinHashTable>> owned_local_hash_tables;

	//! Excess probe data gathered during Sink
	vector<LogicalType> probe_types;
	unique_ptr<JoinHashTable::ProbeSpill> probe_spill;

	//! Whether or not we have started scanning data using GetData
	atomic<bool> scanned_data;
	//! Preserve the finalized build-side state across recursive CTE iterations
	bool preserve_build_for_reuse = false;

	unique_ptr<JoinFilterGlobalState> global_filter_state;
	bool keep_local_hash_tables = false;

	//! Coordinates first-chunk publication of the TupleDataLayout across parallel sinks.
	LayoutGate layout_gate;
	//! True iff the build subtree funnels multiple producer pipelines into this sink (UNION ALL /
	//! recursive CTE); disables dict-surviving because the first-chunk layout election is unsound there.
	bool build_side_multi_source = false;
	//! Per payload column: whether a projection on the build side computes it (see BuildColumnIsComputed)
	vector<bool> computed_build_columns;
};

class HashJoinLocalSinkState : public LocalSinkState {
public:
	HashJoinLocalSinkState(const PhysicalHashJoin &op, ClientContext &context, HashJoinGlobalSinkState &gstate)
	    : op(op), join_key_executor(context) {
		auto &allocator = BufferAllocator::Get(context);

		for (auto &cond : op.conditions) {
			join_key_executor.AddExpression(cond.GetRHS());
		}
		join_keys.Initialize(allocator, op.condition_types);

		if (!op.payload_columns.col_types.empty()) {
			payload_chunk.InitializeEmpty(op.payload_columns.col_types);
		}

		hash_table = op.InitializeHashTable(context, gstate.hash_table->GetRadixBits());
		// All threads share these filters; insertion uses atomic updates.
		hash_table->ShareBuildBloomFilters(*gstate.hash_table);
		// sink_collection exists only after the layout is published on the first build chunk, so
		// InitializeAppendState runs lazily inside Sink.
		keep_hash_table = gstate.keep_local_hash_tables;

		gstate.active_local_states++;

		if (gstate.global_filter_state) {
			local_filter_state = op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
		}
	}

public:
	const PhysicalHashJoin &op;
	PartitionedTupleDataAppendState append_state;
	//! True once InitializeAppendState has been called against the published sink_collection
	bool append_state_initialised = false;

	ExpressionExecutor join_key_executor;
	DataChunk join_keys;

	DataChunk payload_chunk;

	//! Thread-local HT
	unique_ptr<JoinHashTable> hash_table;
	bool keep_hash_table = false;

	unique_ptr<JoinFilterLocalState> local_filter_state;

	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ExecutionContext &context, GlobalSinkState &gstate_p) override {
		auto &gstate = gstate_p.Cast<HashJoinGlobalSinkState>();
		join_keys.Reset();
		payload_chunk.Reset();
		if (hash_table) {
			// Drop the row data and the layout: the next iteration's first chunk republishes it, and Sink then
			// reruns the lazy per-thread setup (FinishInitWithLayout + InitializeAppendState) against it.
			hash_table->ResetForNewIterationSinglePartition();
		} else {
			// HT was moved into gstate during a Combine that did not keep local hash tables. Rebuild against the
			// global radix_bits so partition counts stay consistent in PrepareFinalize.
			hash_table = op.InitializeHashTable(context.client, gstate.hash_table->GetRadixBits());
		}
		append_state_initialised = false;
		// The global state resets before any local one, so these filters belong to the new iteration.
		hash_table->ShareBuildBloomFilters(*gstate.hash_table);
		keep_hash_table = gstate.keep_local_hash_tables;
		gstate.active_local_states++;
		if (gstate.global_filter_state) {
			local_filter_state = op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
		} else {
			local_filter_state.reset();
		}
	}
};

//! Build the row layout [conditions, build payload, (found flag), hash], narrowing a payload column to its
//! dict-index slot when dict_info narrows it. Shared by publisher and empty-input fallback to avoid drift.
static shared_ptr<TupleDataLayout> BuildJoinLayout(const vector<LogicalType> &cond_types,
                                                   const vector<LogicalType> &build_types, JoinType join_type,
                                                   optional_ptr<const DictSurvivingInfo> dict_info) {
	vector<LogicalType> layout_types(cond_types);
	for (idx_t col = 0; col < build_types.size(); col++) {
		auto dict_column = dict_info ? dict_info->Get(col) : nullptr;
		if (dict_column) {
			layout_types.emplace_back(DictSurvivingInfo::IndexType(dict_column->index_width));
		} else {
			layout_types.emplace_back(build_types[col]);
		}
	}
	if (PropagatesBuildSide(join_type)) {
		layout_types.emplace_back(LogicalType::BOOLEAN);
	}
	layout_types.emplace_back(LogicalType::HASH);

	auto layout = make_shared_ptr<TupleDataLayout>();
	layout->Initialize(layout_types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	return layout;
}

//! Join-level eligibility for preserving build-side dictionary slots.
static bool CanUseDictSurvivingJoin(const PhysicalHashJoin &op, bool build_side_multi_source) {
	// external is safe here: the dictionary is an in-memory self-owned copy and the index is a plain row-store
	// column, so a spill/repartition preserves both (unlike the pointer-embedding dict-emission/compressed-probe paths)
	// a multi-source build (UNION ALL, CTE) can deliver a later chunk flat or as a different dictionary under the
	// already-narrowed slot, so disqualify the whole join (see BuildSideHasMultipleSources). A FULL/RIGHT join in
	// the build subtree is fine: its second phase only ever delivers NULL-only probe columns, which the reserved
	// NULL index of the owned dictionary encodes.
	if (build_side_multi_source) {
		return false;
	}
	// A RIGHT delim join sinks the build side itself and leaves a dummy scan here, so its producers are unknown.
	if (op.children[1].get().type == PhysicalOperatorType::DUMMY_SCAN) {
		return false;
	}
	if (op.rhs_output_columns.col_types.empty()) {
		return false;
	}
	return true;
}

void HashJoinGlobalSinkState::PublishLayoutIfFirst(HashJoinLocalSinkState &lstate, DataChunk &payload_chunk) {
	CallOnce(*layout_gate.publish_once, [&] {
		const auto &cond_types = lstate.hash_table->condition_types;
		const auto &build_types = lstate.hash_table->build_types;

		shared_ptr<const DictSurvivingInfo> dict_info;
		if (CanUseDictSurvivingJoin(op, build_side_multi_source)) {
			// Per-column width decision lives on the JHT (GetDictSurvivingIndexWidth); feed it each arriving vector.
			// The dictionary a narrowed slot indexes into is created here, once, and handed to every thread with the
			// layout: a later chunk may carry no dictionary at all (NULL-only), so no thread can pin it lazily.
			DictSurvivingInfo info;
			info.columns.resize(build_types.size());
			for (idx_t col = 0; col < MinValue<idx_t>(build_types.size(), payload_chunk.ColumnCount()); col++) {
				if (col < computed_build_columns.size() && computed_build_columns[col]) {
					continue;
				}
				auto &incoming = payload_chunk.data[col];
				const auto index_width = lstate.hash_table->GetDictSurvivingIndexWidth(col, incoming);
				if (index_width != 0) {
					info.columns[col] = JoinHashTable::CreateDictSurvivingColumn(incoming, index_width);
				}
			}
			if (info.Any()) {
				dict_info = make_shared_ptr<DictSurvivingInfo>(std::move(info));
			}
		}

		auto layout = BuildJoinLayout(cond_types, build_types, lstate.hash_table->join_type, dict_info.get());
		// global HT receives the same layout so Merge/Combine and finalize-time scans operate against it
		if (hash_table && !hash_table->IsLayoutFinalized()) {
			hash_table->FinishInitWithLayout(layout, dict_info);
		}
		layout_gate.layout_ptr = std::move(layout);
		layout_gate.dict_info = std::move(dict_info);
	});
}

unique_ptr<JoinHashTable> PhysicalHashJoin::InitializeHashTable(ClientContext &context,
                                                                const idx_t initial_radix_bits) const {
	auto result =
	    make_uniq<JoinHashTable>(context, *this, conditions, payload_columns.col_types, join_type, initial_radix_bits,
	                             rhs_output_columns.col_idxs, residual_info ? residual_info->Copy() : nullptr,
	                             predicate ? predicate.get() : nullptr, lhs_output_in_probe);

	if (!delim_types.empty() && join_type == JoinType::MARK) {
		// correlated MARK join
		if (delim_types.size() + 1 == conditions.size()) {
			// the correlated MARK join has one more condition than the amount of correlated columns
			// this is the case in a correlated ANY() expression
			// in this case we need to keep track of additional entries, namely:
			// - (1) the total amount of elements per group
			// - (2) the amount of non-null elements per group
			// we need these to correctly deal with the cases of either:
			// - (1) the group being empty [in which case the result is always false, even if the comparison is NULL]
			// - (2) the group containing a NULL value [in which case FALSE becomes NULL]
			auto &info = result->mark_join_info;

			vector<LogicalType> delim_payload_types;
			vector<AggregateObject> correlated_aggregates;
			unique_ptr<BoundAggregateExpression> aggr;

			// jury-rigging the GroupedAggregateHashTable
			// we need a count_star and a count to get counts with and without NULLs

			FunctionBinder function_binder(context);
			aggr = function_binder.BindAggregateFunction(GetBuiltinAggregateFunction(context, CountStarFun::Name, {}),
			                                             {}, nullptr, AggregateType::NON_DISTINCT);
			correlated_aggregates.emplace_back(*aggr);
			delim_payload_types.push_back(aggr->GetReturnType());
			info.correlated_aggregates.push_back(std::move(aggr));

			auto count_fun = GetBuiltinAggregateFunction(context, CountFun::Name, {LogicalType::BIGINT});
			vector<unique_ptr<Expression>> children;
			// this is a dummy but we need it to make the hash table understand whats going on
			children.push_back(make_uniq_base<Expression, BoundReferenceExpression>(count_fun->GetReturnType(), 0U));
			aggr = function_binder.BindAggregateFunction(count_fun, std::move(children), nullptr,
			                                             AggregateType::NON_DISTINCT);
			correlated_aggregates.emplace_back(*aggr);
			delim_payload_types.push_back(aggr->GetReturnType());
			info.correlated_aggregates.push_back(std::move(aggr));

			auto &allocator = BufferAllocator::Get(context);
			info.correlated_counts = make_uniq<GroupedAggregateHashTable>(
			    context, allocator, delim_types, delim_payload_types, std::move(correlated_aggregates));
			info.correlated_types = delim_types;
			info.group_chunk.InitializeEmpty(delim_types);
			info.result_chunk.Initialize(allocator, delim_payload_types);
		}
	}
	const bool has_row_equality =
	    conditions.size() > 1 ||
	    (conditions.size() == 1 && (conditions[0].GetLHS().GetReturnType().id() == LogicalTypeId::TUPLE ||
	                                conditions[0].GetLHS().GetReturnType().id() == LogicalTypeId::UNION));
	if (delim_types.empty() && join_type == JoinType::MARK && has_row_equality) {
		bool all_equal = true;
		for (auto &condition : conditions) {
			all_equal = all_equal && condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL;
		}
		if (all_equal) {
			result->InitializeUncorrelatedMarkJoin();
		}
	}
	return result;
}

unique_ptr<GlobalSinkState> PhysicalHashJoin::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<HashJoinGlobalSinkState>(*this, context);
}

unique_ptr<LocalSinkState> PhysicalHashJoin::GetLocalSinkState(ExecutionContext &context) const {
	auto &gstate = sink_state->Cast<HashJoinGlobalSinkState>();
	return make_uniq<HashJoinLocalSinkState>(*this, context.client, gstate);
}

void PhysicalHashJoin::SetPreserveBuildForRecursiveReuse(bool preserve) const {
	if (!sink_state) {
		return;
	}
	auto &state = sink_state->Cast<HashJoinGlobalSinkState>();
	state.preserve_build_for_reuse = preserve;
	if (preserve) {
		state.scanned_data = false;
	}
}

bool PhysicalHashJoin::CanPreserveBuildForRecursiveReuse() const {
	if (!sink_state) {
		return false;
	}
	auto &state = sink_state->Cast<HashJoinGlobalSinkState>();
	return state.preserve_build_for_reuse && !state.external;
}

SinkResultType PhysicalHashJoin::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSinkState>();

	// resolve the join keys for the right chunk
	lstate.join_keys.Reset();
	lstate.join_key_executor.Execute(chunk, lstate.join_keys);

	if (lstate.local_filter_state) {
		filter_pushdown->Sink(lstate.join_keys, *lstate.local_filter_state);
	}

	if (payload_columns.col_types.empty()) { // there are only keys: place an empty chunk in the payload
		lstate.payload_chunk.SetChildCardinality(chunk.size());
	} else { // there are payload columns
		lstate.payload_chunk.ReferenceColumns(chunk, payload_columns.col_idxs);
	}

	// first-chunk: publish the canonical layout against the actually-arriving vector types
	gstate.PublishLayoutIfFirst(lstate, lstate.payload_chunk);

	// lazy per-thread setup against the published layout
	if (!lstate.append_state_initialised) {
		lstate.hash_table->FinishInitWithLayout(gstate.layout_gate.layout_ptr, gstate.layout_gate.dict_info);
		lstate.hash_table->GetSinkCollection().InitializeAppendState(lstate.append_state);
		lstate.append_state_initialised = true;
	}

	// build the HT
	lstate.hash_table->Build(lstate.append_state, lstate.join_keys, lstate.payload_chunk);

	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalHashJoin::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSinkState>();

	// Under deferred layout, a thread that never received a Sink chunk has no sink_collection to flush
	const bool has_layout = lstate.append_state_initialised;
	if (has_layout) {
		lstate.hash_table->GetSinkCollection().FlushAppendState(lstate.append_state);
	}
	annotated_lock_guard<annotated_mutex> guard(gstate.lock);
	if (!has_layout) {
		// nothing to merge — drop the empty thread-local hash table
		gstate.active_local_states--;
	} else if (lstate.keep_hash_table) {
		gstate.local_hash_tables.push_back(*lstate.hash_table);
	} else {
		gstate.owned_local_hash_tables.push_back(std::move(lstate.hash_table));
		gstate.local_hash_tables.push_back(*gstate.owned_local_hash_tables.back());
	}
	if (gstate.local_hash_tables.size() == gstate.active_local_states) {
		// Set to 0 until PrepareFinalize
		gstate.temporary_memory_state->SetZero();
	}

	auto &client_profiler = QueryProfiler::Get(context.client);
	context.thread.profiler.Flush(*this);
	client_profiler.Flush(context.thread.profiler);
	if (lstate.local_filter_state) {
		filter_pushdown->Combine(*gstate.global_filter_state, *lstate.local_filter_state);
	}

	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//

struct HashJoinBuildConfig {
	static constexpr idx_t PARALLEL_CONSTRUCT_THRESHOLD = 1048576;
	static constexpr idx_t SMALL_PARALLEL_CONSTRUCT_THRESHOLD = 65536;
	static constexpr idx_t SMALL_PARALLEL_MIN_THREADS = 4;
	static constexpr double SKEW_SINGLE_THREADED_THRESHOLD = 0.33;
	static constexpr double SMALL_BUILD_SKEW_THRESHOLD = 0.20;
};

//! If the data is very skewed (many of the exact same key), our finalize will become slow,
//! due to completely slamming the same atomic using compare-and-swaps.
//! We can detect this because we partition the data, and go for a single-threaded finalize instead.
static bool KeysAreSkewed(const HashJoinGlobalSinkState &sink,
                          double threshold = HashJoinBuildConfig::SKEW_SINGLE_THREADED_THRESHOLD) {
	const auto max_partition_ht_size =
	    sink.max_partition_size + sink.hash_table->PointerTableSize(sink.max_partition_count);
	const auto skew = static_cast<double>(max_partition_ht_size) / static_cast<double>(sink.total_size);
	return skew > threshold;
}

//! If we have only one thread, always finalize single-threaded. Otherwise, we finalize in parallel if we
//! have at least 1M rows, an unskewed medium input with enough threads, or want to verify parallelism.
static bool FinalizeSingleThreaded(const HashJoinGlobalSinkState &sink) {
	// if only one thread, finalize single-threaded
	const auto num_threads = NumericCast<idx_t>(sink.num_threads);
	if (num_threads == 1) {
		return true;
	}

	// if we want to verify parallelism, finalize parallel
	if (ClientConfig::GetConfig(sink.context).verify_parallelism) {
		return false;
	}

	const auto &ht = *sink.hash_table;
	if (ht.Count() >= HashJoinBuildConfig::PARALLEL_CONSTRUCT_THRESHOLD) {
		return false;
	}
	if (num_threads < HashJoinBuildConfig::SMALL_PARALLEL_MIN_THREADS ||
	    ht.Count() < HashJoinBuildConfig::SMALL_PARALLEL_CONSTRUCT_THRESHOLD) {
		return true;
	}
	return KeysAreSkewed(sink, HashJoinBuildConfig::SMALL_BUILD_SKEW_THRESHOLD);
}

static idx_t GetTupleWidth(const vector<LogicalType> &types, bool &all_constant) {
	TupleDataLayout layout;
	layout.Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	all_constant = layout.AllConstant();
	return layout.GetRowWidth();
}

static idx_t GetPartitioningSpaceRequirement(ClientContext &context, const vector<LogicalType> &types,
                                             const idx_t radix_bits, const idx_t num_threads) {
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	bool all_constant;
	idx_t tuple_width = GetTupleWidth(types, all_constant);

	if (tuple_width == 0) {
		throw InternalException("GetPartitioningSpaceRequirement: tuple width should not be 0");
	}

	auto tuples_per_block = MaxValue<idx_t>(buffer_manager.GetBlockSize() / tuple_width, 1);
	auto blocks_per_chunk = (STANDARD_VECTOR_SIZE + tuples_per_block) / tuples_per_block + 1;
	if (!all_constant) {
		blocks_per_chunk += 2;
	}
	auto size_per_partition = blocks_per_chunk * buffer_manager.GetBlockAllocSize();
	auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);

	return num_threads * num_partitions * size_per_partition;
}

static idx_t GetBuildSpaceRequirement(ClientContext &context, const JoinHashTable &ht, idx_t num_threads) {
	auto layout = BuildJoinLayout(ht.condition_types, ht.build_types, ht.join_type, {});
	return GetPartitioningSpaceRequirement(context, layout->GetTypes(), ht.GetRadixBits(), num_threads);
}

void PhysicalHashJoin::PrepareFinalize(ClientContext &context, GlobalSinkState &global_state) const {
	auto &gstate = global_state.Cast<HashJoinGlobalSinkState>();
	// If no Sink chunk ever arrived, the layout was never published. Fall back to a default layout
	// (all columns at their native width) so finalize-time scans can dereference data_collection.
	CallOnce(*gstate.layout_gate.publish_once, [&] {
		const auto &cond_types = gstate.hash_table->condition_types;
		const auto &build_types = gstate.hash_table->build_types;
		// no dict_info => BuildJoinLayout keeps every build column at its native width
		gstate.layout_gate.dict_info.reset();
		auto layout = BuildJoinLayout(cond_types, build_types, gstate.hash_table->join_type, nullptr);
		if (!gstate.hash_table->IsLayoutFinalized()) {
			gstate.hash_table->FinishInitWithLayout(layout);
		}
		gstate.layout_gate.layout_ptr = std::move(layout);
	});
	auto &ht = *gstate.hash_table;

	ht.MergePerfectHashBounds(gstate.local_hash_tables);
	gstate.total_size =
	    ht.GetTotalSize(gstate.local_hash_tables, gstate.max_partition_size, gstate.max_partition_count);
	gstate.probe_side_requirement =
	    GetPartitioningSpaceRequirement(context, gstate.probe_types, ht.GetRadixBits(), gstate.num_threads);
	const auto max_partition_ht_size =
	    gstate.max_partition_size + gstate.hash_table->PointerTableSize(gstate.max_partition_count);
	gstate.temporary_memory_state->SetMinimumReservation(max_partition_ht_size + gstate.probe_side_requirement +
	                                                     ht.GetRetainedDictionarySize());

	bool all_constant;
	gstate.temporary_memory_state->SetMaterializationPenalty(GetTupleWidth(gstate.probe_types, all_constant));
	gstate.temporary_memory_state->SetRemainingSize(gstate.total_size);
}

static void ExecuteHashJoinTableInitTask(HashJoinGlobalSinkState &sink, idx_t entry_idx_from, idx_t entry_idx_to) {
	sink.hash_table->InitializePointerTable(entry_idx_from, entry_idx_to);
}

struct PrefixRangeBuildLane {
	JoinHashTable::PrefixRangeBuildStates &GetStates(JoinHashTable &ht) {
		// Allow build workers to initialize different lanes concurrently.
		CallOnce(initialize_once, [&] { states = ht.InitializePrefixRangeBuildState(); });
		return states;
	}

	JoinHashTable::PrefixRangeBuildStates states;
	idx_t task_count = 0;

private:
	OnceFlag initialize_once;
};

struct JoinBuildRange {
	idx_t begin;
	idx_t end;
};

static void ExecuteHashJoinFinalizeTask(HashJoinGlobalSinkState &sink, const JoinBuildRange &chunk_range, bool parallel,
                                        optional_ptr<PrefixRangeBuildLane> prefix_range_lane) {
	optional_ptr<JoinHashTable::PrefixRangeBuildStates> prefix_range_states;
	bool prefix_range_parallel = false;
	if (prefix_range_lane) {
		prefix_range_states = prefix_range_lane->GetStates(*sink.hash_table);
		prefix_range_parallel = prefix_range_lane->task_count > 1;
	}
	sink.hash_table->Finalize(chunk_range.begin, chunk_range.end, parallel, prefix_range_states, prefix_range_parallel);
}

//! Event-owned ranges, consumed near their preferred CPU group before stealing.
class JoinBuildQueue {
public:
	explicit JoinBuildQueue(idx_t partitions) : partitions(partitions), group_count(GetGroupCount()) {
		const auto count = MinValue(partitions, group_count);
		for (idx_t i = 0; i < count; i++) {
			shards.push_back(make_uniq<Shard>());
		}
	}

	void Add(idx_t partition, idx_t begin, idx_t end) {
		D_ASSERT(begin < end);
		shards[partition * shards.size() / partitions]->ranges.push_back({begin, end});
		range_count++;
	}

	idx_t Count() const {
		return range_count;
	}

	idx_t StartShard() const {
		const auto group = (TaskScheduler::GetEstimatedCPUId() / CPUS_PER_GROUP) % group_count;
		return group * shards.size() / group_count;
	}

	bool Next(idx_t start, idx_t &pass, JoinBuildRange &range) {
		for (; pass < shards.size(); pass++) {
			auto &shard = *shards[(start + pass) % shards.size()];
			const auto next = shard.next.fetch_add(1, std::memory_order_relaxed);
			if (next < shard.ranges.size()) {
				range = shard.ranges[next];
				return true;
			}
		}
		return false;
	}

private:
	static constexpr idx_t CPUS_PER_GROUP = 8;

	static idx_t GetGroupCount() {
#ifndef DUCKDB_NO_THREADS
		const idx_t cpus = std::thread::hardware_concurrency();
		return MaxValue<idx_t>(1, (cpus + CPUS_PER_GROUP - 1) / CPUS_PER_GROUP);
#else
		return 1;
#endif
	}

	struct alignas(64) Shard {
		vector<JoinBuildRange> ranges;
		atomic<idx_t> next {0};
	};
	vector<unique_ptr<Shard>> shards;
	const idx_t partitions;
	const idx_t group_count;
	idx_t range_count = 0;
};

class HashJoinTableInitTask : public ExecutorTask {
public:
	HashJoinTableInitTask(shared_ptr<Event> event_p, ClientContext &context, HashJoinGlobalSinkState &sink_p,
	                      const PhysicalOperator &op_p, JoinBuildQueue &queue_p)
	    : ExecutorTask(context, std::move(event_p), op_p), sink(sink_p), queue(queue_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		const auto start = queue.StartShard();
		idx_t pass = 0;
		JoinBuildRange range;
		while (queue.Next(start, pass, range)) {
			sink.context.FastInterruptCheck();
			ExecuteHashJoinTableInitTask(sink, range.begin, range.end);
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "HashJoinTableInitTask";
	}

private:
	HashJoinGlobalSinkState &sink;
	JoinBuildQueue &queue;
};

class HashJoinTableInitEvent : public BasePipelineEvent {
public:
	HashJoinTableInitEvent(Pipeline &pipeline_p, HashJoinGlobalSinkState &sink)
	    : BasePipelineEvent(pipeline_p), sink(sink) {
	}

	HashJoinGlobalSinkState &sink;

public:
	vector<shared_ptr<Task>> GetTasks() {
		auto &ht = *sink.hash_table;
		const auto entry_count = ht.capacity;
		auto &context = pipeline->GetClientContext();
		vector<shared_ptr<Task>> finalize_tasks;
		auto num_threads = NumericCast<idx_t>(sink.num_threads);
		// Aim for four ranges per thread, with a minimum range size.
		const idx_t entries_per_task = MaxValue(entry_count / num_threads / 4, MINIMUM_ENTRIES_PER_TASK);
		// With unshifted buckets, partitions share the entire pointer table.
		const auto partitions = ht.GetBucketShift() ? RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()) : 1;
		queue = make_uniq<JoinBuildQueue>(partitions);
		const auto partition_size = entry_count / partitions;
		for (idx_t partition = 0; partition < partitions; partition++) {
			const auto end = (partition + 1) * partition_size;
			for (idx_t begin = partition * partition_size; begin < end; begin += entries_per_task) {
				queue->Add(partition, begin, MinValue(begin + entries_per_task, end));
			}
		}
		const auto tasks = MinValue<idx_t>(queue->Count(), sink.num_threads);
		for (idx_t i = 0; i < tasks; i++) {
			finalize_tasks.push_back(
			    make_uniq<HashJoinTableInitTask>(shared_from_this(), context, sink, sink.op, *queue));
		}
		return finalize_tasks;
	}

	void ExecuteDirectly() {
		ExecuteHashJoinTableInitTask(sink, 0U, sink.hash_table->capacity);
	}

	void Schedule() override {
		SetTasks(GetTasks());
	}
	static constexpr const idx_t MINIMUM_ENTRIES_PER_TASK = 131072;

private:
	unique_ptr<JoinBuildQueue> queue;
};

class HashJoinFinalizeTask : public ExecutorTask {
public:
	HashJoinFinalizeTask(HashJoinGlobalSinkState &sink_p, shared_ptr<Event> event, JoinBuildQueue &queue_p,
	                     bool parallel_p, optional_ptr<PrefixRangeBuildLane> prefix_range_lane_p = nullptr)
	    : ExecutorTask(sink_p.context, std::move(event), sink_p.op), sink(sink_p), parallel(parallel_p),
	      prefix_range_lane(prefix_range_lane_p), queue(queue_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		const auto start = queue.StartShard();
		idx_t pass = 0;
		JoinBuildRange range;
		while (queue.Next(start, pass, range)) {
			sink.context.FastInterruptCheck();
			ExecuteHashJoinFinalizeTask(sink, range, parallel, prefix_range_lane);
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}
	string TaskType() const override {
		return "HashJoinFinalizeTask";
	}

private:
	HashJoinGlobalSinkState &sink;
	bool parallel;
	optional_ptr<PrefixRangeBuildLane> prefix_range_lane;
	JoinBuildQueue &queue;
};

class HashJoinFinalizeEvent : public BasePipelineEvent {
public:
	HashJoinFinalizeEvent(Pipeline &pipeline_p, HashJoinGlobalSinkState &sink)
	    : BasePipelineEvent(pipeline_p), sink(sink) {
	}

	HashJoinGlobalSinkState &sink;

public:
	vector<shared_ptr<Task>> GetTasks() {
		auto &ht = *sink.hash_table;
		auto &data_collection = ht.GetDataCollection();
		const bool parallel = !FinalizeSingleThreaded(sink) && ht.GetRadixBits() != 0;
		const auto partitions = RadixPartitioning::NumberOfPartitions(ht.GetRadixBits());
		queue = make_uniq<JoinBuildQueue>(partitions);
		if (!parallel) {
			queue->Add(0, 0, data_collection.ChunkCount());
		} else {
			const auto &current_partitions = ht.GetCurrentPartitions();
			for (idx_t partition = 0; partition < partitions; partition++) {
				if (sink.external && !current_partitions.RowIsValidUnsafe(partition)) {
					continue;
				}
				for (const auto &range : data_collection.GetChunkRangesForPartition(partition)) {
					for (auto begin = range.first; begin < range.second; begin += CHUNKS_PER_TASK) {
						queue->Add(partition, begin, MinValue(begin + CHUNKS_PER_TASK, range.second));
					}
				}
			}
		}

		const auto tasks = MinValue<idx_t>(queue->Count(), sink.num_threads);
		InitializePrefixRangeLanes(ht, tasks);
		vector<shared_ptr<Task>> finalize_tasks;
		finalize_tasks.reserve(tasks);
		for (idx_t task_idx = 0; task_idx < tasks; task_idx++) {
			optional_ptr<PrefixRangeBuildLane> lane;
			if (!prefix_range_lanes.empty()) {
				lane = *prefix_range_lanes[task_idx % prefix_range_lanes.size()];
				lane->task_count++;
			}
			finalize_tasks.push_back(make_uniq<HashJoinFinalizeTask>(sink, shared_from_this(), *queue, parallel, lane));
		}
		return finalize_tasks;
	}

	void ExecuteDirectly(Event &event) {
		auto &ht = *sink.hash_table;
		InitializePrefixRangeLanes(ht, 1);
		optional_ptr<PrefixRangeBuildLane> lane;
		if (!prefix_range_lanes.empty()) {
			lane = *prefix_range_lanes[0];
			lane->task_count = 1;
		}
		ExecuteHashJoinFinalizeTask(sink, {0, ht.GetDataCollection().ChunkCount()}, false, lane);
		FinishTasks(event);
	}

	void Schedule() override {
		SetTasks(GetTasks());
	}

	void FinishEvent() override {
		FinishTasks(*this);
	}

	static constexpr idx_t CHUNKS_PER_TASK = 64;

private:
	void FinishTasks(Event &event) {
		for (auto &lane : prefix_range_lanes) {
			if (!lane->states.empty()) {
				sink.hash_table->MergePrefixRangeBuildState(lane->states);
			}
		}
		sink.hash_table->GetDataCollection().VerifyEverythingPinned();
		auto &ht = *sink.hash_table;
		if (!sink.external && ht.TryEnableExactMembershipLookup()) {
			const auto bucket_size = ht.PointerTableSize(ht.Count());
			D_ASSERT(bucket_size <= sink.total_size);
			sink.UpdateInMemoryBuildSize(sink.total_size - bucket_size);
		}

		// Both finalize paths finish writing the chains before reaching here,
		// so dictionary emission is safe on either path
		const auto dictionary_size = sink.hash_table->GetDictionaryReservationSize(
		    sink.op, sink.external, sink.op.children[0].get().estimated_cardinality);
		if (dictionary_size > 0) {
			auto &memory = *sink.temporary_memory_state;
			const auto requested_size = sink.total_size + dictionary_size;
			memory.SetRemainingSizeAndUpdateReservation(sink.context.GetContext(), requested_size);
			if (sink.GetMaxInMemoryHTSize() >= requested_size) {
				sink.hash_table->BuildDictionaryArrays(sink.op, dictionary_size);
			}
			const auto retained_size = sink.total_size + sink.hash_table->GetMaterializedDictionarySize();
			memory.SetMinimumReservation(retained_size);
			memory.SetRemainingSizeAndUpdateReservation(sink.context.GetContext(), retained_size);
		}

		JoinFilterPushdownInfo::FinalizeRuntimeFilters(*pipeline, event, sink.op, *sink.hash_table,
		                                               sink.global_filter_state, sink.num_threads);
	}

	void InitializePrefixRangeLanes(JoinHashTable &ht, idx_t task_count) {
		if (!ht.ShouldBuildPrefixRangeFilter() || task_count == 0) {
			return;
		}
		const auto state_size = ht.GetPrefixRangeBuildStateSize();
		D_ASSERT(state_size > 0);
		const auto memory_budget = JoinFilterPushdownInfo::GetMemoryBudget(sink.context);
		const auto build_budget = ht.HasSingleEqualityKey()
		                              ? JoinFilterPushdownInfo::MAX_PREFIX_RANGE_BUILD_MEMORY
		                              : MinValue(JoinFilterPushdownInfo::MAX_PREFIX_RANGE_BUILD_MEMORY, memory_budget);
		const auto lanes_within_budget = MaxValue<idx_t>(build_budget / state_size, 1);
		const auto lane_count = MinValue<idx_t>(task_count, lanes_within_budget);
		prefix_range_lanes.reserve(lane_count);
		for (idx_t lane_idx = 0; lane_idx < lane_count; lane_idx++) {
			prefix_range_lanes.push_back(make_uniq<PrefixRangeBuildLane>());
		}
		if (lane_count == 1) {
			// With one lane there is no initialization to parallelize.
			prefix_range_lanes[0]->GetStates(ht);
		}
	}

	vector<unique_ptr<PrefixRangeBuildLane>> prefix_range_lanes;
	unique_ptr<JoinBuildQueue> queue;
};

void HashJoinGlobalSinkState::ScheduleFinalize(Pipeline &pipeline, Event &event) {
	if (hash_table->Count() == 0) {
		hash_table->MarkFinalized();
		return;
	}
	hash_table->AllocatePointerTable(!external && !FinalizeSingleThreaded(*this));

	auto new_init_event = make_shared_ptr<HashJoinTableInitEvent>(pipeline, *this);
	if (FinalizeSingleThreaded(*this)) {
		new_init_event->ExecuteDirectly();
		auto new_finalize_event = make_shared_ptr<HashJoinFinalizeEvent>(pipeline, *this);
		new_finalize_event->ExecuteDirectly(event);
		return;
	}
	event.InsertEvent(new_init_event);

	auto new_finalize_event = make_shared_ptr<HashJoinFinalizeEvent>(pipeline, *this);
	new_init_event->InsertEvent(std::move(new_finalize_event));
}

void HashJoinGlobalSinkState::InitializeProbeSpill() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!probe_spill) {
		probe_spill = make_uniq<JoinHashTable::ProbeSpill>(*hash_table, context, probe_types);
	}
}

//! Computes and registers the runtime filters of an external join. Both external paths call this exactly once,
//! after the whole build side has been merged into the global hash table and before the finalize event is
//! scheduled. Every input is accumulated during Sink, so it does not matter which partitions are materialized.
static void FinalizeExternalRuntimeFilters(ClientContext &context, const PhysicalHashJoin &op,
                                           HashJoinGlobalSinkState &sink) {
	// External finalize materializes only some partitions. The anti scan uses the complete in-memory build.
	if (!sink.global_filter_state || op.join_type == JoinType::ANTI) {
		return;
	}
	auto &ht = *sink.hash_table;
	if (ht.GetSinkCollection().Count() == 0) {
		return;
	}
	auto filter_min_max = op.filter_pushdown->FinalizeMinMax(*sink.global_filter_state);
	// prefix-range filters are built from the materialized hash table, which only ever holds one round
	op.filter_pushdown->FinalizeFilters(context, op, std::move(filter_min_max), &ht, JoinFilterBuildMode::EXTERNAL,
	                                    sink.global_filter_state.get());
}

class HashJoinRepartitionTask : public ExecutorTask {
public:
	HashJoinRepartitionTask(shared_ptr<Event> event_p, ClientContext &context, JoinHashTable &global_ht,
	                        JoinHashTable &local_ht, const PhysicalOperator &op_p)
	    : ExecutorTask(context, std::move(event_p), op_p), global_ht(global_ht), local_ht(local_ht) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		local_ht.Repartition(global_ht);
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "HashJoinRepartitionTask";
	}

private:
	JoinHashTable &global_ht;
	JoinHashTable &local_ht;
};

class HashJoinRepartitionEvent : public BasePipelineEvent {
public:
	HashJoinRepartitionEvent(Pipeline &pipeline_p, const PhysicalHashJoin &op_p, HashJoinGlobalSinkState &sink,
	                         vector<reference<JoinHashTable>> &local_hts)
	    : BasePipelineEvent(pipeline_p), op(op_p), sink(sink), local_hts(local_hts) {
	}

	const PhysicalHashJoin &op;
	HashJoinGlobalSinkState &sink;
	vector<reference<JoinHashTable>> &local_hts;

public:
	void Schedule() override {
		D_ASSERT(sink.hash_table->GetRadixBits() > sink.initial_radix_bits);
		auto block_size = sink.hash_table->buffer_manager.GetBlockSize();

		idx_t total_size = 0;
		idx_t total_count = 0;
		for (auto &local_ht : local_hts) {
			auto &sink_collection = local_ht.get().GetSinkCollection();
			total_size += sink_collection.SizeInBytes();
			total_count += sink_collection.Count();
		}
		auto total_blocks = (total_size + block_size - 1) / block_size;
		auto count_per_block = total_count / total_blocks;
		auto blocks_per_vector = MaxValue<idx_t>(STANDARD_VECTOR_SIZE / count_per_block, 2);

		// Assume 8 blocks per partition per thread (4 input, 4 output)
		auto partition_multiplier =
		    RadixPartitioning::NumberOfPartitions(sink.hash_table->GetRadixBits() - sink.initial_radix_bits);
		auto thread_memory = 2 * blocks_per_vector * partition_multiplier * block_size;
		auto repartition_threads = MaxValue<idx_t>(sink.temporary_memory_state->GetReservation() / thread_memory, 1);

		if (repartition_threads < local_hts.size()) {
			// Limit the number of threads working on repartitioning based on our memory reservation
			for (idx_t thread_idx = repartition_threads; thread_idx < local_hts.size(); thread_idx++) {
				local_hts[thread_idx % repartition_threads].get().Merge(local_hts[thread_idx].get());
			}
			auto repartition_end =
			    local_hts.begin() + static_cast<vector<reference<JoinHashTable>>::difference_type>(repartition_threads);
			local_hts.erase(repartition_end, local_hts.end());
		}

		auto &context = pipeline->GetClientContext();

		vector<shared_ptr<Task>> partition_tasks;
		partition_tasks.reserve(local_hts.size());
		for (auto &local_ht : local_hts) {
			partition_tasks.push_back(
			    make_uniq<HashJoinRepartitionTask>(shared_from_this(), context, *sink.hash_table, local_ht.get(), op));
		}
		SetTasks(std::move(partition_tasks));
	}

	void FinishEvent() override {
		local_hts.clear();
		sink.owned_local_hash_tables.clear();

		// Minimum reservation is now the new smallest partition size
		const auto num_partitions = RadixPartitioning::NumberOfPartitions(sink.hash_table->GetRadixBits());
		vector<idx_t> partition_sizes(num_partitions, 0);
		vector<idx_t> partition_counts(num_partitions, 0);
		sink.hash_table->GetSinkCollection().GetSizesAndCounts(partition_sizes, partition_counts);
		sink.total_size = sink.hash_table->GetTotalSize(partition_sizes, partition_counts, sink.max_partition_size,
		                                                sink.max_partition_count);
		sink.probe_side_requirement =
		    GetPartitioningSpaceRequirement(sink.context, op.types, sink.hash_table->GetRadixBits(), sink.num_threads);

		sink.temporary_memory_state->SetMinimumReservation(
		    sink.max_partition_size + sink.hash_table->PointerTableSize(sink.max_partition_count) +
		    sink.probe_side_requirement + sink.hash_table->GetRetainedDictionarySize());
		sink.temporary_memory_state->SetRemainingSize(sink.total_size);
		sink.temporary_memory_state->UpdateReservation(executor.context.GetContext());

		FinalizeExternalRuntimeFilters(sink.context, op, sink);

		sink.hash_table->PrepareExternalFinalize(sink.GetMaxExternalHTSize());
		sink.ScheduleFinalize(*pipeline, *this);
	}
};

//! The IN filter threshold limits the number of distinct values of a key column, not the number of build rows.
SinkFinalizeType PhysicalHashJoin::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	auto &sink = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &ht = *sink.hash_table;

	// the filter covers the whole build side once Sink is done
	ht.SealBloomFilters();

	sink.temporary_memory_state->UpdateReservation(context.GetContext());
	sink.external = sink.GetMaxInMemoryHTSize() < sink.total_size;
	if (sink.external) {
		// For external join we reduce the load factor, this may even prevent the external join altogether
		ht.load_factor = JoinHashTable::EXTERNAL_LOAD_FACTOR;

		idx_t temp_max_partition_size;
		idx_t temp_max_partition_count;
		idx_t temp_total_size =
		    ht.GetTotalSize(sink.local_hash_tables, temp_max_partition_size, temp_max_partition_count);

		if (temp_total_size <= sink.GetMaxInMemoryHTSize()) {
			// We prevented the external join by reducing the load factor. Update the state accordingly
			sink.temporary_memory_state->SetMinimumReservation(temp_total_size);
			sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), temp_total_size);

			sink.total_size = temp_total_size;
			sink.max_partition_size = temp_max_partition_size;
			sink.max_partition_count = temp_max_partition_count;

			sink.external = false;
		}
	}
	DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalHashJoin", "Finalize",
	           {{"external", to_string(sink.external)},
	            {"build_size", to_string(sink.total_size)},
	            {"reservation", to_string(sink.temporary_memory_state->GetReservation())}});
	if (sink.external) {
		// External Hash Join
		// Recursive preserved-build reuse only applies to the in-memory finalized HT. External hash join
		// runs through repeated build/probe rounds with partition/probe-spill state, so it cannot be
		// treated as a stable materialized build that later recursive iterations may skip entirely.
		sink.preserve_build_for_reuse = false;
		sink.total_size = ht.GetTotalSize(sink.local_hash_tables, sink.max_partition_size, sink.max_partition_count,
		                                  JoinHashTable::LookupSizing::HASH_ONLY);
		sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), sink.total_size);

		const auto max_partition_ht_size = sink.max_partition_size + ht.PointerTableSize(sink.max_partition_count);
		const auto very_very_skewed = // No point in repartitioning if it's this skewed
		    static_cast<double>(max_partition_ht_size) >= 0.8 * static_cast<double>(sink.total_size);
		if (!very_very_skewed && max_partition_ht_size > sink.GetMaxExternalHTSize()) {
			// We have to repartition
			const auto radix_bits_before = ht.GetRadixBits();
			ht.SetRepartitionRadixBits(sink.GetMaxExternalHTSize(), sink.max_partition_size, sink.max_partition_count);
			DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalHashJoin", "Repartition",
			           {{"partitions_before", to_string(RadixPartitioning::NumberOfPartitions(radix_bits_before))},
			            {"partitions_after", to_string(RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()))}});
			auto new_event = make_shared_ptr<HashJoinRepartitionEvent>(pipeline, *this, sink, sink.local_hash_tables);
			event.InsertEvent(std::move(new_event));
		} else {
			// No repartitioning!
			for (auto &local_ht : sink.local_hash_tables) {
				ht.Merge(local_ht.get());
			}
			sink.local_hash_tables.clear();
			sink.owned_local_hash_tables.clear();
			FinalizeExternalRuntimeFilters(context, *this, sink);
			sink.hash_table->PrepareExternalFinalize(sink.GetMaxExternalHTSize());
			sink.ScheduleFinalize(pipeline, event);
		}
		sink.finalized = true;
		return SinkFinalizeType::READY;
	}

	// In-memory Hash Join
	sink.temporary_memory_state->SetMinimumReservation(sink.total_size);
	for (auto &local_ht : sink.local_hash_tables) {
		ht.Merge(local_ht.get());
	}
	sink.local_hash_tables.clear();
	if (sink.owned_local_hash_tables.size() >= 64) {
		auto &scheduler = TaskScheduler::GetScheduler(context);
		const auto task_count = MinValue<idx_t>(4, scheduler.NumberOfThreads());
		if (task_count > 1) {
			ParallelDestroyTask<decltype(sink.owned_local_hash_tables)>::Schedule(
			    scheduler, sink.owned_local_hash_tables.begin(), sink.owned_local_hash_tables.end(), task_count);
		}
	}
	sink.owned_local_hash_tables.clear();
	ht.Unpartition();

	const auto use_perfect_hash = ht.TryInitializePerfectHashTable();

	const auto estimated_probe_count = children[0].get().estimated_cardinality;
	const bool use_probe_filter =
	    !use_perfect_hash && (join_type == JoinType::ANTI || !filter_pushdown || filter_pushdown->probe_info.empty());
	if (sink.global_filter_state && ht.Count() > 0) {
		auto filter_min_max = filter_pushdown->FinalizeMinMax(*sink.global_filter_state);
		if (filter_min_max && !use_perfect_hash) {
			const auto min = filter_min_max->data[0].GetValue(0);
			const auto max = filter_min_max->data[1].GetValue(0);
			ht.TryInitializeExactProbeFilter(estimated_probe_count, min, max);
			if (use_probe_filter) {
				// An anti scan can reuse the bitmap chosen for the join probe.
				ht.InitializeProbeFilter(estimated_probe_count, min, max);
			}
		}
		const auto tuple_only = !filter_min_max;
		filter_pushdown->FinalizeFilters(context, *this, std::move(filter_min_max), &ht,
		                                 use_perfect_hash ? JoinFilterBuildMode::PERFECT_HASH
		                                                  : JoinFilterBuildMode::IN_MEMORY,
		                                 sink.global_filter_state.get());
		if (tuple_only && !use_perfect_hash) {
			// Rows admitted by the other arm can still miss this join. Reuse the scan's tuple bitmap when possible.
			ht.InitializeProbeFilter(estimated_probe_count, Value(), Value());
		}
	} else {
		if (sink.global_filter_state) {
			filter_pushdown->FinalizeEmpty(*this);
		}
		if (use_probe_filter) {
			ht.InitializeProbeFilter(estimated_probe_count, Value(), Value());
		}
	}
	if (ht.ShouldBuildPrefixRangeFilter()) {
		// Finalize merges the build lanes into one retained bitmap per filtered key.
		sink.UpdateInMemoryBuildSize(sink.total_size + ht.GetPrefixRangeBuildStateSize());
	}
	sink.ScheduleFinalize(pipeline, event);
	sink.finalized = true;
	if (ht.Count() == 0 && EmptyResultIfRHSIsEmpty()) {
		return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
//! Structural gate for the compressed-vector probe paths; evaluated once per operator state.
//! Decides whether to allocate ProbeState::dict_state; Probe() dispatches into the fast paths
//! whenever that allocation is present.
static bool CanUseCompressedProbe(const HashJoinGlobalSinkState &sink, const vector<JoinCondition> &conditions) {
	if (sink.external) {
		// external joins re-finalize the HT mid-probe, invalidating the per-id pointer cache
		return false;
	}
	if (conditions.size() != 1) {
		return false;
	}
	const auto cmp = conditions[0].GetComparisonType();
	if (cmp != ExpressionType::COMPARE_EQUAL && cmp != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return false;
	}
	if (conditions[0].GetLHS().GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	if (conditions[0].GetLHS().GetReturnType().InternalType() == PhysicalType::STRUCT) {
		return false;
	}
	return true;
}

class HashJoinOperatorState : public CachingOperatorState {
public:
	HashJoinOperatorState(ClientContext &context, const PhysicalHashJoin &op_p, HashJoinGlobalSinkState &sink)
	    : op(op_p), probe_executor(context), scan_structure(*sink.hash_table, join_key_state) {
	}

	const PhysicalHashJoin &op;
	DataChunk lhs_join_keys;
	TupleDataChunkState join_key_state;
	DataChunk lhs_probe_data;
	DataChunk lhs_output_data;

	ExpressionExecutor probe_executor;
	JoinHashTable::ScanStructure scan_structure;

	JoinHashTable::ProbeSpillLocalAppendState spill_state;
	JoinHashTable::ProbeState probe_state;
	//! Chunk to sink data into for external join
	DataChunk spill_chunk;

public:
	void Finalize(const PhysicalOperator &op, ExecutionContext &context) override {
		scan_structure.dictionary_gather_state.Reset();
		context.thread.profiler.Flush(op);
	}

	bool SupportsReuse() const override {
		return true;
	}

	void Reset() override {
		ResetCachingState();
		lhs_join_keys.Reset();
		lhs_probe_data.Reset();
		lhs_output_data.Reset();
		scan_structure.Reset();
		spill_state = JoinHashTable::ProbeSpillLocalAppendState();
		TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);
		if (spill_chunk.ColumnCount() != 0) {
			spill_chunk.Reset();
		}
		probe_state.Reset();
		if (CanUseCompressedProbe(op.sink_state->Cast<HashJoinGlobalSinkState>(), op.conditions)) {
			probe_state.dict_state = make_uniq<JoinHashTable::ProbeDictionaryState>();
		}
	}
};

unique_ptr<OperatorState> PhysicalHashJoin::GetOperatorState(ExecutionContext &context) const {
	auto &allocator = BufferAllocator::Get(context.client);
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	auto state = make_uniq<HashJoinOperatorState>(context.client, *this, sink);
	state->lhs_join_keys.Initialize(allocator, condition_types);

	// initialize probe data with ALL probe columns (output + predicate)
	if (!lhs_probe_columns.col_types.empty()) {
		state->lhs_probe_data.InitializeEmpty(lhs_probe_columns.col_types);
	}
	if (!lhs_output_columns.col_types.empty()) {
		state->lhs_output_data.InitializeEmpty(lhs_output_columns.col_types);
	}

	for (auto &cond : conditions) {
		state->probe_executor.AddExpression(cond.GetLHS());
	}
	TupleDataCollection::InitializeChunkState(state->join_key_state, condition_types);

	if (sink.external) {
		state->spill_chunk.Initialize(allocator, sink.probe_types, vector<bool>(sink.probe_types.size(), false));
		sink.InitializeProbeSpill();
	}

	if (CanUseCompressedProbe(sink, conditions)) {
		// non-null dict_state is the enabling signal for the compressed-vector probe paths in Probe()
		state->probe_state.dict_state = make_uniq<JoinHashTable::ProbeDictionaryState>();
	}

	return std::move(state);
}

void PhysicalHashJoin::InitializeOutputChunk(Allocator &allocator, DataChunk &chunk) const {
	if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
		PhysicalOperator::InitializeOutputChunk(allocator, chunk);
		return;
	}
	// the probe-side output columns are always referenced or sliced from the probe input
	vector<bool> initialize(types.size(), true);
	for (idx_t i = 0; i < lhs_output_columns.col_idxs.size(); i++) {
		initialize[i] = false;
	}
	chunk.Initialize(allocator, types, initialize);
}

OperatorResultType PhysicalHashJoin::ExecuteInternal(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                     GlobalOperatorState &gstate, OperatorState &state_p) const {
	auto &state = state_p.Cast<HashJoinOperatorState>();
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	D_ASSERT(sink.finalized);
	D_ASSERT(!sink.scanned_data);

	if (sink.hash_table->Count() == 0) {
		if (sink.hash_table->HasUncorrelatedMarkJoin()) {
			state.lhs_join_keys.Reset();
			state.probe_executor.Execute(input, state.lhs_join_keys);
			state.lhs_probe_data.ReferenceColumns(input, lhs_probe_columns.col_idxs);
			sink.hash_table->ConstructMarkJoinResult(state.lhs_join_keys, state.lhs_probe_data, chunk);
			return OperatorResultType::NEED_MORE_INPUT;
		}
		if (EmptyResultIfRHSIsEmpty()) {
			return OperatorResultType::FINISHED;
		}
		// for empty result, only need output columns (no predicate evaluation)
		state.lhs_output_data.ReferenceColumns(input, lhs_output_columns.col_idxs);
		ConstructEmptyJoinResult(sink.hash_table->join_type, sink.hash_table->has_null, state.lhs_output_data, chunk);
		return OperatorResultType::NEED_MORE_INPUT;
	}

	if (sink.external && !state.initialized) {
		// some initialization for external hash join
		if (state.spill_chunk.ColumnCount() == 0) {
			// a reused state (recursive CTE) can have been created while the join was in-memory.
			// Every Finalize decides again whether the join is external
			state.spill_chunk.Initialize(BufferAllocator::Get(context.client), sink.probe_types,
			                             vector<bool>(sink.probe_types.size(), false));
		}
		if (!sink.probe_spill) {
			sink.InitializeProbeSpill();
		}
		state.spill_state = sink.probe_spill->RegisterThread();
		state.initialized = true;
	}

	if (state.scan_structure.is_null) {
		// probe the HT, start by resolving the join keys for the left chunk
		state.lhs_join_keys.Reset();
		state.probe_executor.Execute(input, state.lhs_join_keys);

		// perform the actual probe
		if (sink.external) {
			sink.hash_table->ProbeAndSpill(state.scan_structure, state.lhs_join_keys, state.join_key_state,
			                               state.probe_state, input, *sink.probe_spill, state.spill_state,
			                               state.spill_chunk);
		} else {
			sink.hash_table->Probe(state.scan_structure, state.lhs_join_keys, state.join_key_state, state.probe_state);
		}
	}

	// pass probe data and mapping to Next
	state.lhs_probe_data.ReferenceColumns(input, lhs_probe_columns.col_idxs);
	state.scan_structure.Next(state.lhs_join_keys, state.lhs_probe_data, chunk);

	if (state.scan_structure.PointersExhausted() && chunk.size() == 0) {
		state.scan_structure.is_null = true;
		return OperatorResultType::NEED_MORE_INPUT;
	}
	return OperatorResultType::HAVE_MORE_OUTPUT;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
enum class HashJoinSourceStage : uint8_t { INIT, BUILD, PROBE, SCAN_HT, DONE };

class HashJoinLocalSourceState;

class HashJoinGlobalSourceState : public GlobalSourceState {
public:
	HashJoinGlobalSourceState(const PhysicalHashJoin &op, ClientContext &context);

	//! Initialize this source state using the info in the sink
	void Initialize(HashJoinGlobalSinkState &sink);
	//! Try to prepare the next stage
	bool TryPrepareNextStage(HashJoinGlobalSinkState &sink);
	//! Prepare the next build/probe/scan_ht stage for external hash join (must hold lock)
	void PrepareBuild(HashJoinGlobalSinkState &sink);
	void PrepareProbe(HashJoinGlobalSinkState &sink);
	void PrepareScanHT(HashJoinGlobalSinkState &sink);
	//! Assigns a task to a local source state
	bool AssignTask(HashJoinGlobalSinkState &sink, HashJoinLocalSourceState &lstate);

	idx_t MaxThreads() override {
		D_ASSERT(op.sink_state);
		auto &gstate = op.sink_state->Cast<HashJoinGlobalSinkState>();

		idx_t count;
		if (gstate.probe_spill) {
			count = probe_count;
		} else if (PropagatesBuildSide(op.join_type)) {
			count = gstate.hash_table->Count();
		} else {
			return 0;
		}
		// An in-memory source only scans the build rows for output after probing.
		idx_t chunks_per_thread = gstate.external ? 120 : 32;
		if (ClientConfig::GetConfig(gstate.context).verify_parallelism) {
			chunks_per_thread = 1;
		}
		return count / (STANDARD_VECTOR_SIZE * chunks_per_thread);
	}

	bool SupportsReuse() const override {
		return true;
	}

public:
	const PhysicalHashJoin &op;

	//! For synchronizing the external hash join
	atomic<HashJoinSourceStage> global_stage;

	//! For HT build synchronization
	idx_t build_chunk_idx = DConstants::INVALID_INDEX;
	idx_t build_chunk_count;
	idx_t build_chunk_done;
	idx_t build_chunks_per_thread = DConstants::INVALID_INDEX;

	//! For probe synchronization
	atomic<idx_t> probe_chunk_count;
	atomic<idx_t> probe_chunk_done;
	//! Last reported progress, also used while partition masks are being updated
	MonotonicProgress external_progress;

	//! To determine the number of threads
	idx_t probe_count;

	//! For full/outer synchronization
	idx_t full_outer_chunk_idx = DConstants::INVALID_INDEX;
	atomic<idx_t> full_outer_chunk_count;
	atomic<idx_t> full_outer_chunk_done;
	//! Chunks of the full/outer scan that have been scanned, updated while scanning (for progress)
	atomic<idx_t> full_outer_chunk_progress;
	idx_t full_outer_chunks_per_thread = DConstants::INVALID_INDEX;

	vector<InterruptState> blocked_tasks;

private:
	void ResetState(ClientContext &context) {
		global_stage = HashJoinSourceStage::INIT;
		build_chunk_idx = DConstants::INVALID_INDEX;
		build_chunk_count = 0;
		build_chunk_done = 0;
		build_chunks_per_thread = DConstants::INVALID_INDEX;
		probe_chunk_count = 0;
		probe_chunk_done = 0;
		external_progress.Reset();
		probe_count = op.children[0].get().estimated_cardinality;
		full_outer_chunk_idx = DConstants::INVALID_INDEX;
		full_outer_chunk_count = 0;
		full_outer_chunk_done = 0;
		full_outer_chunk_progress = 0;
		full_outer_chunks_per_thread = DConstants::INVALID_INDEX;
		blocked_tasks.clear();
		GlobalSourceState::Reset(context);
	}

public:
	void Reset(ClientContext &context) override {
		ResetState(context);
	}
};

class HashJoinLocalSourceState : public LocalSourceState {
public:
	HashJoinLocalSourceState(ExecutionContext &context, GlobalSourceState &gstate, const PhysicalHashJoin &op,
	                         const HashJoinGlobalSinkState &sink, Allocator &allocator);

	//! Do the work this thread has been assigned
	void ExecuteTask(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate, DataChunk &chunk);
	//! Whether this thread has finished the work it has been assigned
	bool TaskFinished() const;
	//! Build, probe and scan for external hash join
	void ExternalBuild(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate);
	void ExternalProbe(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate, DataChunk &chunk);
	void ExternalScanHT(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate, DataChunk &chunk);

public:
	const PhysicalHashJoin &op;
	//! The stage that this thread was assigned work for
	HashJoinSourceStage local_stage;
	//! Vector with pointers here so we don't have to re-initialize
	Vector addresses;

	//! Chunks assigned to this thread for building the pointer table
	idx_t build_chunk_idx_from = DConstants::INVALID_INDEX;
	idx_t build_chunk_idx_to = DConstants::INVALID_INDEX;

	//! Local scan state for probe spill
	ColumnDataConsumerScanState probe_local_scan;
	//! Chunks for holding the scanned probe collection
	DataChunk lhs_probe_chunk;
	DataChunk lhs_join_keys;
	DataChunk lhs_probe_data;
	DataChunk lhs_output_data;
	TupleDataChunkState join_key_state;
	ExpressionExecutor lhs_join_key_executor;

	//! Scan structure for the external probe
	JoinHashTable::ScanStructure scan_structure;
	JoinHashTable::ProbeState probe_state;
	bool empty_ht_probe_in_progress = false;

	//! Chunks assigned to this thread for a full/outer scan
	idx_t full_outer_chunk_idx_from = DConstants::INVALID_INDEX;
	idx_t full_outer_chunk_idx_to = DConstants::INVALID_INDEX;
	unique_ptr<JoinHTScanState> full_outer_scan_state;
	//! Chunks of the current full/outer scan that were added to the global progress
	idx_t full_outer_chunks_reported = 0;

private:
	void ResetState() {
		local_stage = HashJoinSourceStage::INIT;
		build_chunk_idx_from = DConstants::INVALID_INDEX;
		build_chunk_idx_to = DConstants::INVALID_INDEX;
		probe_local_scan.allocator = nullptr;
		probe_local_scan.current_chunk_state.handles.clear();
		probe_local_scan.current_chunk_state.properties = ColumnDataScanProperties::ALLOW_ZERO_COPY;
		probe_local_scan.chunk_index = DConstants::INVALID_INDEX;
		lhs_probe_chunk.Reset();
		lhs_join_keys.Reset();
		lhs_probe_data.Reset();
		lhs_output_data.Reset();
		TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);
		scan_structure.Reset();
		empty_ht_probe_in_progress = false;
		full_outer_chunk_idx_from = DConstants::INVALID_INDEX;
		full_outer_chunk_idx_to = DConstants::INVALID_INDEX;
		full_outer_scan_state.reset();
		full_outer_chunks_reported = 0;
	}

public:
	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ExecutionContext &context, GlobalSourceState &gstate_p) override {
		ResetState();
	}
};

unique_ptr<GlobalSourceState> PhysicalHashJoin::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<HashJoinGlobalSourceState>(*this, context);
}

unique_ptr<LocalSourceState> PhysicalHashJoin::GetLocalSourceState(ExecutionContext &context,
                                                                   GlobalSourceState &gstate) const {
	return make_uniq<HashJoinLocalSourceState>(context, gstate, *this, sink_state->Cast<HashJoinGlobalSinkState>(),
	                                           BufferAllocator::Get(context.client));
}

HashJoinGlobalSourceState::HashJoinGlobalSourceState(const PhysicalHashJoin &op, ClientContext &context) : op(op) {
	ResetState(context);
}

void HashJoinGlobalSourceState::Initialize(HashJoinGlobalSinkState &sink) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (global_stage != HashJoinSourceStage::INIT) {
		// Another thread initialized
		return;
	}

	// Finalize the probe spill
	if (sink.probe_spill) {
		sink.probe_spill->Finalize();
	}

	global_stage = HashJoinSourceStage::PROBE;
	TryPrepareNextStage(sink);
}

bool HashJoinGlobalSourceState::TryPrepareNextStage(HashJoinGlobalSinkState &sink) {
	switch (global_stage.load()) {
	case HashJoinSourceStage::BUILD:
		if (build_chunk_done == build_chunk_count) {
			sink.hash_table->GetDataCollection().VerifyEverythingPinned();
			sink.hash_table->MarkFinalized();
			PrepareProbe(sink);
			return true;
		}
		break;
	case HashJoinSourceStage::PROBE:
		if (probe_chunk_done == probe_chunk_count) {
			if (PropagatesBuildSide(op.join_type)) {
				PrepareScanHT(sink);
			} else {
				PrepareBuild(sink);
			}
			return true;
		}
		break;
	case HashJoinSourceStage::SCAN_HT:
		if (full_outer_chunk_done == full_outer_chunk_count) {
			PrepareBuild(sink);
			return true;
		}
		break;
	default:
		break;
	}
	return false;
}

void HashJoinGlobalSourceState::PrepareBuild(HashJoinGlobalSinkState &sink) {
	D_ASSERT(global_stage != HashJoinSourceStage::BUILD);
	auto &ht = *sink.hash_table;

	// Only an external join has another round to reserve for
	if (sink.external) {
		sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
		    sink.context.GetContext(), ht.GetRemainingSize() + sink.probe_side_requirement);
	}

	// Try to put the next partitions in the block collection of the HT
	if (!sink.external || !ht.PrepareExternalFinalize(sink.GetMaxExternalHTSize())) {
		global_stage = HashJoinSourceStage::DONE;
		// Recursive CTEs only reuse builds that are not scanned, which finish in GetData
		D_ASSERT(!sink.preserve_build_for_reuse);
		// Dictionary rows point into the hash table and may still be cached by a later operator
		if (ht.GetMaterializedDictionarySize() == 0) {
			ht.Reset();
			sink.temporary_memory_state->SetZero();
		}
		DUCKDB_LOG(sink.context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "Done",
		           {{"reservation", to_string(sink.temporary_memory_state->GetReservation())}});
		return;
	}

	auto &data_collection = ht.GetDataCollection();
	if (data_collection.Count() == 0 && op.EmptyResultIfRHSIsEmpty()) {
		ht.Reset();
		PrepareBuild(sink);
		return;
	}

	build_chunk_idx = 0;
	build_chunk_count = data_collection.ChunkCount();
	build_chunk_done = 0;

	if (ClientConfig::GetConfig(sink.context).verify_parallelism) {
		build_chunks_per_thread = 1;
	} else {
		if (KeysAreSkewed(sink)) {
			build_chunks_per_thread = build_chunk_count; // This forces single-threaded building
		} else {
			build_chunks_per_thread = // Same task size as in HashJoinFinalizeEvent
			    MaxValue<idx_t>(MinValue(build_chunk_count, HashJoinFinalizeEvent::CHUNKS_PER_TASK), 1);
		}
	}

	ht.AllocatePointerTable();
	ht.InitializePointerTable(0, ht.capacity);

	global_stage = HashJoinSourceStage::BUILD;
}

void HashJoinGlobalSourceState::PrepareProbe(HashJoinGlobalSinkState &sink) {
	sink.probe_spill->PrepareNextProbe();
	const auto &consumer = *sink.probe_spill->consumer;

	probe_chunk_count = consumer.Count() == 0 ? 0 : consumer.ChunkCount();
	probe_chunk_done = 0;

	global_stage = HashJoinSourceStage::PROBE;
	if (probe_chunk_count == 0) {
		TryPrepareNextStage(sink);
		return;
	}
}

void HashJoinGlobalSourceState::PrepareScanHT(HashJoinGlobalSinkState &sink) {
	D_ASSERT(global_stage != HashJoinSourceStage::SCAN_HT);
	auto &ht = *sink.hash_table;

	auto &data_collection = ht.GetDataCollection();
	full_outer_chunk_idx = 0;
	full_outer_chunk_count = data_collection.ChunkCount();
	full_outer_chunk_done = 0;
	full_outer_chunk_progress = 0;

	full_outer_chunks_per_thread =
	    MaxValue<idx_t>((full_outer_chunk_count + sink.num_threads - 1) / sink.num_threads, 1);

	global_stage = HashJoinSourceStage::SCAN_HT;
}

bool HashJoinGlobalSourceState::AssignTask(HashJoinGlobalSinkState &sink, HashJoinLocalSourceState &lstate) {
	D_ASSERT(lstate.TaskFinished());

	annotated_unique_lock<annotated_mutex> guard(lock);
	switch (global_stage.load()) {
	case HashJoinSourceStage::BUILD:
		if (build_chunk_idx != build_chunk_count) {
			lstate.local_stage = global_stage;
			lstate.build_chunk_idx_from = build_chunk_idx;
			build_chunk_idx = MinValue<idx_t>(build_chunk_count, build_chunk_idx + build_chunks_per_thread);
			lstate.build_chunk_idx_to = build_chunk_idx;
			return true;
		}
		break;
	case HashJoinSourceStage::PROBE:
		if (sink.probe_spill->consumer && sink.probe_spill->consumer->AssignChunk(lstate.probe_local_scan)) {
			lstate.local_stage = global_stage;
			lstate.empty_ht_probe_in_progress = false;
			return true;
		}
		guard.unlock();
		// Only touch local handles after unlocking: another thread may replace the consumer.
		lstate.probe_local_scan.current_chunk_state.handles.clear();
		return false;
	case HashJoinSourceStage::SCAN_HT:
		if (full_outer_chunk_idx != full_outer_chunk_count) {
			lstate.local_stage = global_stage;
			lstate.full_outer_chunk_idx_from = full_outer_chunk_idx;
			full_outer_chunk_idx =
			    MinValue<idx_t>(full_outer_chunk_count, full_outer_chunk_idx + full_outer_chunks_per_thread);
			lstate.full_outer_chunk_idx_to = full_outer_chunk_idx;
			return true;
		}
		break;
	case HashJoinSourceStage::DONE:
		break;
	default:
		throw InternalException("Unexpected HashJoinSourceStage in AssignTask!");
	}
	return false;
}

HashJoinLocalSourceState::HashJoinLocalSourceState(ExecutionContext &context, GlobalSourceState &gstate,
                                                   const PhysicalHashJoin &op, const HashJoinGlobalSinkState &sink,
                                                   Allocator &allocator)
    : op(op), addresses(LogicalType::POINTER), lhs_join_key_executor(sink.context),
      scan_structure(*sink.hash_table, join_key_state) {
	lhs_probe_chunk.Initialize(allocator, sink.probe_types);
	lhs_join_keys.Initialize(allocator, op.condition_types);

	// initialize with PROBE columns (not just output)
	lhs_probe_data.InitializeEmpty(op.lhs_probe_columns.col_types);
	lhs_output_data.InitializeEmpty(op.lhs_output_columns.col_types);

	TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);

	for (auto &cond : op.conditions) {
		lhs_join_key_executor.AddExpression(cond.GetLHS());
	}
	ResetState();
}

void HashJoinLocalSourceState::ExecuteTask(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate,
                                           DataChunk &chunk) {
	switch (local_stage) {
	case HashJoinSourceStage::BUILD:
		ExternalBuild(sink, gstate);
		break;
	case HashJoinSourceStage::PROBE:
		ExternalProbe(sink, gstate, chunk);
		break;
	case HashJoinSourceStage::SCAN_HT:
		ExternalScanHT(sink, gstate, chunk);
		break;
	default:
		throw InternalException("Unexpected HashJoinSourceStage in ExecuteTask!");
	}
}

bool HashJoinLocalSourceState::TaskFinished() const {
	switch (local_stage) {
	case HashJoinSourceStage::INIT:
	case HashJoinSourceStage::BUILD:
		return true;
	case HashJoinSourceStage::PROBE:
		return scan_structure.is_null && !empty_ht_probe_in_progress;
	case HashJoinSourceStage::SCAN_HT:
		return full_outer_scan_state == nullptr;
	default:
		throw InternalException("Unexpected HashJoinSourceStage in TaskFinished!");
	}
}

void HashJoinLocalSourceState::ExternalBuild(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate) {
	D_ASSERT(local_stage == HashJoinSourceStage::BUILD);

	auto &ht = *sink.hash_table;
	ht.Finalize(build_chunk_idx_from, build_chunk_idx_to, true);

	annotated_lock_guard<annotated_mutex> guard(gstate.lock);
	gstate.build_chunk_done += build_chunk_idx_to - build_chunk_idx_from;
}

void HashJoinLocalSourceState::ExternalProbe(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate,
                                             DataChunk &chunk) {
	D_ASSERT(local_stage == HashJoinSourceStage::PROBE && sink.hash_table->finalized);

	if (!scan_structure.is_null) {
		// still have elements remaining
		scan_structure.Next(lhs_join_keys, lhs_probe_data, chunk);
		if (chunk.size() != 0 || !scan_structure.PointersExhausted()) {
			return;
		}
	}

	if (!scan_structure.is_null || empty_ht_probe_in_progress) {
		scan_structure.is_null = true;
		empty_ht_probe_in_progress = false;
		sink.probe_spill->consumer->FinishChunk(probe_local_scan);
		annotated_lock_guard<annotated_mutex> guard(gstate.lock);
		gstate.probe_chunk_done++;
		return;
	}

	// Scan input chunk for next probe
	sink.probe_spill->consumer->ScanChunk(probe_local_scan, lhs_probe_chunk);

	// Get the probe chunk columns/hashes
	lhs_join_keys.Reset();
	lhs_join_key_executor.Execute(lhs_probe_chunk, lhs_join_keys);

	// reference ALL probe columns
	lhs_probe_data.ReferenceColumns(lhs_probe_chunk, gstate.op.lhs_probe_columns.col_idxs);

	if (sink.hash_table->Count() == 0 && sink.hash_table->HasUncorrelatedMarkJoin()) {
		sink.hash_table->ConstructMarkJoinResult(lhs_join_keys, lhs_probe_data, chunk);
		empty_ht_probe_in_progress = true;
		return;
	}
	if (sink.hash_table->Count() == 0 && !gstate.op.EmptyResultIfRHSIsEmpty()) {
		// for empty result, only need output columns (no predicate evaluation)
		lhs_output_data.ReferenceColumns(lhs_probe_chunk, gstate.op.lhs_output_columns.col_idxs);
		gstate.op.ConstructEmptyJoinResult(sink.hash_table->join_type, sink.hash_table->has_null, lhs_output_data,
		                                   chunk);
		empty_ht_probe_in_progress = true;
		return;
	}

	// Perform the probe
	auto precomputed_hashes = &lhs_probe_chunk.data.back();
	sink.hash_table->Probe(scan_structure, lhs_join_keys, join_key_state, probe_state, precomputed_hashes);
	scan_structure.Next(lhs_join_keys, lhs_probe_data, chunk);
}

void HashJoinLocalSourceState::ExternalScanHT(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate,
                                              DataChunk &chunk) {
	D_ASSERT(local_stage == HashJoinSourceStage::SCAN_HT);

	if (!full_outer_scan_state) {
		full_outer_scan_state =
		    make_uniq<JoinHTScanState>(sink.hash_table->GetDataCollection(), full_outer_chunk_idx_from,
		                               full_outer_chunk_idx_to, sink.hash_table->output_columns.size());
		full_outer_chunks_reported = 0;
	}
	sink.hash_table->ScanFullOuter(*full_outer_scan_state, addresses, chunk);

	auto chunks_scanned =
	    chunk.size() == 0 ? full_outer_chunk_idx_to - full_outer_chunk_idx_from : full_outer_scan_state->chunks_done;
	if (chunks_scanned > full_outer_chunks_reported) {
		gstate.full_outer_chunk_progress.fetch_add(chunks_scanned - full_outer_chunks_reported,
		                                           std::memory_order_relaxed);
		full_outer_chunks_reported = chunks_scanned;
	}
	if (chunk.size() == 0) {
		full_outer_scan_state = nullptr;
		annotated_lock_guard<annotated_mutex> guard(gstate.lock);
		gstate.full_outer_chunk_done += full_outer_chunk_idx_to - full_outer_chunk_idx_from;
	}
}

SourceResultType PhysicalHashJoin::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSourceInput &input) const {
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	auto &gstate = input.global_state.Cast<HashJoinGlobalSourceState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSourceState>();
	sink.scanned_data = true;

	if (!sink.external && !PropagatesBuildSide(join_type)) {
		annotated_lock_guard<annotated_mutex> guard(gstate.lock);
		if (gstate.global_stage != HashJoinSourceStage::DONE) {
			gstate.global_stage = HashJoinSourceStage::DONE;
			if (sink.preserve_build_for_reuse) {
				sink.scanned_data = false;
			} else {
				sink.hash_table->Reset();
				sink.temporary_memory_state->SetZero();
			}
		}
		return SourceResultType::FINISHED;
	}

	if (gstate.global_stage == HashJoinSourceStage::INIT) {
		gstate.Initialize(sink);
	}

	// Any call to GetData must produce tuples, otherwise the pipeline executor thinks that we're done
	// Therefore, we loop until we've produced tuples, or until the operator is actually done
	while (gstate.global_stage != HashJoinSourceStage::DONE && chunk.size() == 0) {
		if (!lstate.TaskFinished() || gstate.AssignTask(sink, lstate)) {
			lstate.ExecuteTask(sink, gstate, chunk);
		} else {
			annotated_lock_guard<annotated_mutex> guard(gstate.lock);
			if (gstate.TryPrepareNextStage(sink) || gstate.global_stage == HashJoinSourceStage::DONE) {
				gstate.UnblockTasks();
			} else if (!sink.external && gstate.global_stage == HashJoinSourceStage::SCAN_HT) {
				// Without spilling, scanning the hash table is the last stage and all of its tasks have been assigned,
				// so there is nothing left for this task to do. Do not block until the other tasks finish: this task
				// has already handed probe rows to the sink, which may in turn be waiting for this task
				// (e.g., a partitioned COPY cannot flush until every producer has combined).
				return SourceResultType::FINISHED;
			} else {
				return gstate.BlockSource(input.interrupt_state);
			}
		}
	}

	return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalHashJoin::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	auto &gstate = gstate_p.Cast<HashJoinGlobalSourceState>();

	ProgressData res;

	if (!sink.external) {
		if (PropagatesBuildSide(join_type)) {
			res.done = static_cast<double>(gstate.full_outer_chunk_progress.load(std::memory_order_relaxed));
			res.total = static_cast<double>(gstate.full_outer_chunk_count);
			return res;
		}
		res.done = gstate.global_stage == HashJoinSourceStage::DONE ? 1.0 : 0.0;
		res.total = 1.0;
		return res;
	}

	const auto &ht = *sink.hash_table;
	res.total = static_cast<double>(RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()));

	// Progress holds the executor lock, which workers may acquire while holding this lock.
	if (!gstate.lock.try_lock()) {
		return gstate.external_progress.Update(res);
	}
	annotated_lock_guard<annotated_mutex> guard(gstate.lock, std::adopt_lock);

	res.done = static_cast<double>(ht.FinishedPartitionCount());

	const auto probe_chunk_done = static_cast<double>(gstate.probe_chunk_done);
	const auto probe_chunk_count = static_cast<double>(gstate.probe_chunk_count);
	if (probe_chunk_count != 0) {
		// Progress of the current round of probing
		auto probe_progress = probe_chunk_done / probe_chunk_count;
		// Weighed by the number of partitions
		probe_progress *= static_cast<double>(ht.CurrentPartitionCount());
		// Add it to the progress
		res.done += probe_progress;
	}

	return gstate.external_progress.Update(res);
}

InsertionOrderPreservingMap<string> PhysicalHashJoin::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Join Type"] = EnumUtil::ToString(join_type);

	string condition_info;
	for (idx_t i = 0; i < conditions.size(); i++) {
		auto &join_condition = conditions[i];
		if (i > 0) {
			condition_info += "\n";
		}
		condition_info += StringUtil::Format("%s %s %s", join_condition.GetLHS().GetName().GetIdentifierName(),
		                                     ExpressionTypeToOperator(join_condition.GetComparisonType()),
		                                     join_condition.GetRHS().GetName().GetIdentifierName());
	}

	if (predicate) {
		if (!condition_info.empty()) {
			condition_info += "\n";
		}
		condition_info += predicate->ToString();
	}

	result["Conditions"] = condition_info;

	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
