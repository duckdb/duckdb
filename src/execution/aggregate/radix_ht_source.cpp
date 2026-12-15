#include "duckdb/execution/radix_partitioned_hashtable.hpp"
#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/execution/aggregate/radix_ht_partition.hpp"
#include "duckdb/common/row_operations/row_operations.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

idx_t RadixPartitionedHashTable::MaxThreads(GlobalSinkState &sink_p) const {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	if (sink.partitions.empty()) {
		return 0;
	}

	// Small aggregates are not worth parallelizing: limit the threads by the amount of data to combine and scan
	const auto data_size = sink.size_before_combining + sink.retained_arena_size.load();
	const auto threads_for_size = MaxValue<idx_t>(data_size / RadixHTConfig::MINIMUM_SOURCE_BYTES_PER_THREAD, 1);
	const auto max_threads =
	    MinValue<idx_t>(MinValue<idx_t>(TaskScheduler::GetScheduler(sink.context).NumberOfThreads(), threads_for_size),
	                    sink.partitions.size());
	sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
	    sink.context.GetContext(), sink.retained_arena_size.load() + max_threads * sink.max_partition_size);

	// we cannot spill aggregate state memory
	const auto usable_memory = sink.temporary_memory_state->GetReservation() > sink.retained_arena_size.load()
	                               ? sink.temporary_memory_state->GetReservation() - sink.retained_arena_size.load()
	                               : 0;
	// This many partitions will fit given our reservation (at least 1))
	const auto partitions_fit = MaxValue<idx_t>(usable_memory / sink.max_partition_size, 1);

	// Minimum of the two
	return MinValue<idx_t>(partitions_fit, max_threads);
}

void RadixPartitionedHashTable::SetMultiScan(GlobalSinkState &sink_p) {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	sink.scan_pin_properties = TupleDataPinProperties::UNPIN_AFTER_DONE;
}

enum class RadixHTSourceTaskType : uint8_t { NO_TASK, FINALIZE, SCAN };

class RadixHTLocalSourceState;

class RadixHTGlobalSourceState : public GlobalSourceState {
public:
	RadixHTGlobalSourceState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);

public:
	//! Assigns a task to a local source state
	SourceResultType AssignTask(RadixHTGlobalSinkState &sink, RadixHTLocalSourceState &lstate,
	                            InterruptState &interrupt_state);

public:
	//! The client context
	ClientContext &context;
	//! For synchronizing the source phase
	atomic<bool> finished;

	//! Column ids for scanning
	vector<column_t> column_ids;

	//! For synchronizing tasks
	atomic<idx_t> task_idx;
	atomic<idx_t> task_done;
	//! Scan progress: the partitions whose scan started, the rows in these partitions, and the rows scanned
	atomic<idx_t> started_partitions;
	atomic<idx_t> started_rows;
	atomic<idx_t> scanned_rows;
	//! The scan progress estimate drops when a larger partition starts scanning
	MonotonicProgress scan_progress;
};

enum class RadixHTScanStatus : uint8_t { INIT, IN_PROGRESS, DONE };

class RadixHTLocalSourceState : public LocalSourceState {
public:
	explicit RadixHTLocalSourceState(ExecutionContext &context, const RadixPartitionedHashTable &radix_ht);

public:
	//! Reset local scan state for another execution.
	void ResetForReuse();

	//! Do the work this thread has been assigned
	void ExecuteTask(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, DataChunk &chunk);
	//! Whether this thread has finished the work it has been assigned
	bool TaskFinished();

private:
	//! Execute the finalize or scan task
	void Finalize(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate);
	void Scan(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, DataChunk &chunk);

public:
	//! Current task and index
	RadixHTSourceTaskType task;
	idx_t task_idx;

	//! Thread-local HT that is re-used to Finalize
	unique_ptr<GroupedAggregateHashTable> ht;
	//! Current status of a Scan
	RadixHTScanStatus scan_status;

private:
	//! Allocator and layout for finalizing state
	TupleDataLayout layout;
	ArenaAllocator aggregate_allocator;
	RowOperationsState row_state;

	//! State and chunk for scanning
	TupleDataScanState scan_state;
	DataChunk scan_chunk;
};

unique_ptr<GlobalSourceState> RadixPartitionedHashTable::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<RadixHTGlobalSourceState>(context, *this);
}

unique_ptr<LocalSourceState> RadixPartitionedHashTable::GetLocalSourceState(ExecutionContext &context) const {
	return make_uniq<RadixHTLocalSourceState>(context, *this);
}

void RadixPartitionedHashTable::ResetGlobalSourceState(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSourceState>();
	gstate.finished = false;
	gstate.task_idx = 0;
	gstate.task_done = 0;
	gstate.started_partitions = 0;
	gstate.started_rows = 0;
	gstate.scanned_rows = 0;
	gstate.scan_progress.Reset();
}

RadixHTGlobalSourceState::RadixHTGlobalSourceState(ClientContext &context_p, const RadixPartitionedHashTable &radix_ht)
    : context(context_p), finished(false), task_idx(0), task_done(0), started_partitions(0), started_rows(0),
      scanned_rows(0) {
	for (column_t column_id = 0; column_id < radix_ht.group_types.size(); column_id++) {
		column_ids.push_back(column_id);
	}
}

SourceResultType RadixHTGlobalSourceState::AssignTask(RadixHTGlobalSinkState &sink, RadixHTLocalSourceState &lstate,
                                                      InterruptState &interrupt_state) {
	// First, try to get a partition index
	lstate.task_idx = task_idx++;
	if (finished || lstate.task_idx >= sink.partitions.size()) {
		lstate.ht.reset();
		return SourceResultType::FINISHED;
	}

	// We got a partition index
	auto &partition = *sink.partitions[lstate.task_idx];
	const annotated_lock_guard<annotated_mutex> partition_guard {partition.lock};
	switch (partition.state) {
	case AggregatePartitionState::READY_TO_FINALIZE:
		partition.state = AggregatePartitionState::FINALIZE_IN_PROGRESS;
		lstate.task = RadixHTSourceTaskType::FINALIZE;
		return SourceResultType::HAVE_MORE_OUTPUT;
	case AggregatePartitionState::FINALIZE_IN_PROGRESS:
		lstate.task = RadixHTSourceTaskType::SCAN;
		lstate.scan_status = RadixHTScanStatus::INIT;
		return partition.BlockSource(interrupt_state);
	case AggregatePartitionState::READY_TO_SCAN:
		lstate.task = RadixHTSourceTaskType::SCAN;
		lstate.scan_status = RadixHTScanStatus::INIT;
		return SourceResultType::HAVE_MORE_OUTPUT;
	default:
		throw InternalException("Unexpected AggregatePartitionState in RadixHTLocalSourceState::Finalize!");
	}
}

RadixHTLocalSourceState::RadixHTLocalSourceState(ExecutionContext &context, const RadixPartitionedHashTable &radix_ht)
    : layout(radix_ht.GetLayout().Copy()), aggregate_allocator(BufferAllocator::Get(context.client)),
      row_state(aggregate_allocator) {
	auto &allocator = BufferAllocator::Get(context.client);
	auto scan_chunk_types = radix_ht.group_types;
	for (auto &aggr_type : radix_ht.op.aggregate_return_types) {
		scan_chunk_types.push_back(aggr_type);
	}
	scan_chunk.Initialize(allocator, scan_chunk_types);
	ResetForReuse();
}

void RadixHTLocalSourceState::ResetForReuse() {
	task = RadixHTSourceTaskType::NO_TASK;
	task_idx = DConstants::INVALID_INDEX;
	ht.reset();
	scan_status = RadixHTScanStatus::DONE;
	aggregate_allocator.Reset();
	row_state.addresses.reset();
	scan_state.Reset();
	scan_chunk.Reset();
}

void RadixPartitionedHashTable::ResetLocalSourceState(ExecutionContext &context, LocalSourceState &lstate_p) const {
	auto &lstate = lstate_p.Cast<RadixHTLocalSourceState>();
	lstate.ResetForReuse();
}

void RadixHTLocalSourceState::ExecuteTask(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate,
                                          DataChunk &chunk) {
	D_ASSERT(task != RadixHTSourceTaskType::NO_TASK);
	switch (task) {
	case RadixHTSourceTaskType::FINALIZE:
		Finalize(sink, gstate);
		break;
	case RadixHTSourceTaskType::SCAN:
		Scan(sink, gstate, chunk);
		break;
	default:
		throw InternalException("Unexpected RadixHTSourceTaskType in ExecuteTask!");
	}
}

void RadixHTRawInput::Scan(ClientContext &context, idx_t hash_column,
                           const std::function<void(DataChunk &, Vector &, DataChunk &)> &callback) {
	const auto &types = data->Types();
	D_ASSERT(hash_column < types.size() && types[hash_column] == LogicalType::HASH);
	const auto hash_type = types.begin() + NumericCast<vector<LogicalType>::difference_type>(hash_column);

	DataChunk groups;
	DataChunk payload;
	groups.InitializeEmpty(vector<LogicalType>(types.begin(), hash_type));
	payload.InitializeEmpty(vector<LogicalType>(hash_type + 1, types.end()));

	ColumnDataScanState state;
	DataChunk chunk;
	data->InitializeScan(state);
	data->InitializeScanChunk(chunk);
	while (data->Scan(state, chunk)) {
		context.FastInterruptCheck();
		for (idx_t i = 0; i < groups.ColumnCount(); i++) {
			groups.data[i].Reference(chunk.data[i]);
		}
		for (idx_t i = 0; i < payload.ColumnCount(); i++) {
			payload.data[i].Reference(chunk.data[hash_column + 1 + i]);
		}
		groups.SetChildCardinality(chunk.size());
		payload.SetChildCardinality(chunk.size());
		callback(groups, chunk.data[hash_column], payload);
	}
}

void RadixHTLocalSourceState::Finalize(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate) {
	D_ASSERT(task == RadixHTSourceTaskType::FINALIZE);
	D_ASSERT(scan_status != RadixHTScanStatus::IN_PROGRESS);
	auto &partition = *sink.partitions[task_idx];

	// Imported states and replayed inputs can allocate a new arena for each partition.
	const auto owns_arena = !partition.exported_data.empty() || !partition.raw_data.empty();
	if (!ht || owns_arena) {
		idx_t count = partition.Count();
		for (auto &exported : partition.exported_data) {
			count += exported->Count();
		}
		// Prefer observed distinct groups; ordinary growth handles an underestimate.
		const auto capacity =
		    GroupedAggregateHashTable::GetCapacityForCount(MinValue(count, sink.estimated_groups_per_partition));
		const auto n_threads = TaskScheduler::GetScheduler(gstate.context).NumberOfThreads();
		const auto memory_limit = BufferManager::GetBufferManager(gstate.context).GetMaxMemory();
		const idx_t thread_limit = LossyNumericCast<idx_t>(0.6 * double(memory_limit) / double(n_threads));
		const auto size_per_entry = partition.SizeInBytes() / MaxValue<idx_t>(partition.Count(), 1) +
		                            idx_t(GroupedAggregateHashTable::LOAD_FACTOR * sizeof(ht_entry_t));
		const auto capacity_limit =
		    MaxValue(NextPowerOfTwo(thread_limit / size_per_entry), GroupedAggregateHashTable::InitialCapacity());
		ht = sink.radix_ht.CreateHT(gstate.context, MinValue(capacity, capacity_limit), 0);
	}
	const auto allocator_size = ht->GetAggregateAllocator()->AllocationSize();
	for (auto &input : partition.data) {
		partition.combine_chunk_count += input->Rows().ChunkCount();
	}
	for (auto &input : partition.raw_data) {
		partition.combine_chunk_count += input.data->ChunkCount();
	}
	for (auto &input : partition.data) {
		ht->Combine(*input, &partition.combined_chunks);
	}
	partition.data.clear();
	if (!partition.exported_data.empty()) {
		auto import_allocator = make_shared_ptr<ArenaAllocator>(BufferAllocator::Get(gstate.context));
		ht->RetainAllocator(import_allocator);
		for (auto &exported : partition.exported_data) {
			AggregateStateSpilling::ImportStates(gstate.context, sink.radix_ht.GetLayoutPtr(), *sink.spill_plan,
			                                     *exported, *import_allocator,
			                                     [&](TupleDataCollection &imported) { ht->Combine(imported); });
		}
		partition.exported_data.clear();
	}
	for (auto &input : partition.raw_data) {
		input.Scan(gstate.context, ht->GetLayout().ColumnCount() - 1,
		           [&](DataChunk &groups, Vector &hashes, DataChunk &payload) {
			           ht->AddChunk(groups, hashes, payload, input.filter);
			           partition.combined_chunks++;
		           });
		input.data.reset();
	}
	partition.raw_data.clear();
	auto output = ht->AcquireData();
	D_ASSERT(output.size() <= 1);
	if (!output.empty()) {
		D_ASSERT(output[0].radix_bits == 0 && output[0].partition_index == 0);
		partition.output = std::move(output[0].data);
	}
	partition.finalized = true;
	const annotated_lock_guard<annotated_mutex> guard {sink.lock};
	if (owns_arena) {
		// The output keeps this partition's arena alive until scan completes.
		ht.reset();
	} else {
		sink.retained_arena_size += ht->GetAggregateAllocator()->AllocationSize() - allocator_size;
	}
	const auto finalizes_done = ++sink.finalize_done;
	D_ASSERT(finalizes_done <= sink.partitions.size());
	if (finalizes_done == sink.partitions.size()) {
		sink.temporary_memory_state->SetZero();
	}

	// Update partition state
	const annotated_lock_guard<annotated_mutex> partition_guard {partition.lock};
	partition.state = AggregatePartitionState::READY_TO_SCAN;
	partition.UnblockTasks();

	// This thread will scan the partition
	task = RadixHTSourceTaskType::SCAN;
	scan_status = RadixHTScanStatus::INIT;
}

void RadixHTLocalSourceState::Scan(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, DataChunk &chunk) {
	D_ASSERT(task == RadixHTSourceTaskType::SCAN);
	D_ASSERT(scan_status != RadixHTScanStatus::DONE);

	auto &partition = *sink.partitions[task_idx];
	D_ASSERT(partition.state == AggregatePartitionState::READY_TO_SCAN);
	if (scan_status == RadixHTScanStatus::INIT) {
		gstate.started_rows.fetch_add(partition.Count(), std::memory_order_relaxed);
		gstate.started_partitions.fetch_add(1, std::memory_order_relaxed);
		if (partition.output) {
			partition.output->Rows().InitializeScan(scan_state, gstate.column_ids, sink.scan_pin_properties);
		}
		scan_status = RadixHTScanStatus::IN_PROGRESS;
	}
	if (!partition.output || !partition.output->Rows().Scan(scan_state, scan_chunk)) {
		scan_state.Reset();
		if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE) {
			partition.output.reset();
		}
		scan_status = RadixHTScanStatus::DONE;
		const annotated_lock_guard<annotated_mutex> guard {sink.lock};
		if (++gstate.task_done == sink.partitions.size()) {
			gstate.finished = true;
		}
		return;
	}
	gstate.scanned_rows.fetch_add(scan_chunk.size(), std::memory_order_relaxed);
	const auto group_cols = layout.ColumnCount() - 1;
	RowOperations::FinalizeStates(row_state, layout, scan_state.chunk_state.row_locations, scan_chunk, group_cols);
	if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE) {
		if (layout.HasDestructor()) {
			RowOperations::DestroyStates(row_state, layout, scan_state.chunk_state.row_locations);
		}
		partition.output->RetireChunk();
	}

	auto &radix_ht = sink.radix_ht;
	idx_t chunk_index = 0;
	for (auto &entry : radix_ht.grouping_set) {
		chunk.data[entry].Reference(scan_chunk.data[chunk_index++]);
	}
	for (auto null_group : radix_ht.null_groups) {
		ConstantVector::SetNull(chunk.data[null_group], count_t(scan_chunk.size()));
	}
	D_ASSERT(radix_ht.grouping_set.size() + radix_ht.null_groups.size() == radix_ht.op.GroupCount());
	for (idx_t col_idx = 0; col_idx < radix_ht.op.aggregates.size(); col_idx++) {
		chunk.data[radix_ht.op.GroupCount() + col_idx].Reference(
		    scan_chunk.data[radix_ht.group_types.size() + col_idx]);
	}
	D_ASSERT(radix_ht.op.grouping_functions.size() == radix_ht.grouping_values.size());
	for (idx_t i = 0; i < radix_ht.op.grouping_functions.size(); i++) {
		chunk.data[radix_ht.op.GroupCount() + radix_ht.op.aggregates.size() + i].Reference(radix_ht.grouping_values[i],
		                                                                                   count_t(scan_chunk.size()));
	}
	if (chunk.ColumnCount() == 0) {
		// Empty grouping sets can produce rows without any output vectors to carry their cardinality.
		chunk.SetChildCardinality(scan_chunk.size());
	}
	D_ASSERT(chunk.size() != 0);
}

bool RadixHTLocalSourceState::TaskFinished() {
	switch (task) {
	case RadixHTSourceTaskType::FINALIZE:
		return true;
	case RadixHTSourceTaskType::SCAN:
		return scan_status == RadixHTScanStatus::DONE;
	default:
		D_ASSERT(task == RadixHTSourceTaskType::NO_TASK);
		return true;
	}
}

SourceResultType RadixPartitionedHashTable::GetData(ExecutionContext &context, DataChunk &chunk,
                                                    GlobalSinkState &sink_p, OperatorSourceInput &input) const {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	D_ASSERT(sink.finalized);

	auto &gstate = input.global_state.Cast<RadixHTGlobalSourceState>();
	auto &lstate = input.local_state.Cast<RadixHTLocalSourceState>();
	D_ASSERT(sink.scan_pin_properties == TupleDataPinProperties::UNPIN_AFTER_DONE ||
	         sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE);

	if (gstate.finished) {
		lstate.ht.reset();
		return SourceResultType::FINISHED;
	}

	if (sink.count_before_combining == 0) {
		if (grouping_set.empty()) {
			// Special case hack to sort out aggregating from empty intermediates for aggregations without groups
			D_ASSERT(chunk.ColumnCount() == null_groups.size() + op.aggregates.size() + op.grouping_functions.size());
			// For each column in the aggregates, set to initial state
			chunk.SetChildCardinality(1);
			for (auto null_group : null_groups) {
				ConstantVector::SetNull(chunk.data[null_group], count_t(1));
			}
			ArenaAllocator allocator(BufferAllocator::Get(context.client));
			for (idx_t i = 0; i < op.aggregates.size(); i++) {
				D_ASSERT(op.aggregates[i]->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
				auto &aggr = op.aggregates[i]->Cast<BoundAggregateExpression>();
				AggregateStateInput state_input(aggr.Function(), aggr.BindInfo().get());
				auto aggr_state =
				    make_unsafe_uniq_array_uninitialized<data_t>(aggr.Function().GetStateSizeCallback()(state_input));
				data_ptr_t state_ptr = aggr_state.get();
				aggr.Function().GetStateInitCallback()(state_input, &state_ptr, 1);

				AggregateFinalizeInputData aggr_input_data(aggr, allocator);
				Vector state_vector(Value::POINTER(CastPointerToValue(aggr_state.get())), count_t(1));
				auto &agg_result = chunk.data[null_groups.size() + i];
				aggr.Function().GetStateFinalizeCallback()(state_vector, aggr_input_data, agg_result, 1, 0);
				FlatVector::SetSize(agg_result, count_t(1));
				if (aggr.Function().HasStateDestructorCallback()) {
					aggr.Function().GetStateDestructorCallback()(state_vector, aggr_input_data, 1);
				}
			}
			// Place the grouping values (all the groups of the grouping_set condensed into a single value)
			// Behind the null groups + aggregates
			for (idx_t i = 0; i < op.grouping_functions.size(); i++) {
				chunk.data[null_groups.size() + op.aggregates.size() + i].Reference(grouping_values[i], count_t(1));
			}
		}
		gstate.finished = true;
		return SourceResultType::FINISHED;
	}

	while (!gstate.finished && chunk.size() == 0) {
		if (lstate.TaskFinished()) {
			const auto res = gstate.AssignTask(sink, lstate, input.interrupt_state);
			if (res != SourceResultType::HAVE_MORE_OUTPUT) {
				D_ASSERT(res == SourceResultType::FINISHED || res == SourceResultType::BLOCKED);
				return res;
			}
		}
		lstate.ExecuteTask(sink, gstate, chunk);
	}

	if (chunk.size() != 0) {
		return SourceResultType::HAVE_MORE_OUTPUT;
	} else {
		lstate.ht.reset();
		return SourceResultType::FINISHED;
	}
}

ProgressData RadixPartitionedHashTable::GetProgress(ClientContext &, GlobalSinkState &sink_p,
                                                    GlobalSourceState &gstate_p) const {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	auto &gstate = gstate_p.Cast<RadixHTGlobalSourceState>();

	if (sink.count_before_combining == 0) {
		return ProgressData {gstate.finished ? 1.0 : 0.0, 1.0, false};
	}

	// Get partition combine progress, weigh it 2x
	ProgressData progress;
	for (auto &partition : sink.partitions) {
		progress.done += 2.0 * partition->GetCombineProgress();
	}

	// Get scan progress in partitions, weigh it 1x - weigh the partitions whose scan started by the scanned rows
	const auto partition_count = static_cast<double>(sink.partitions.size());
	const auto started_partitions = static_cast<double>(gstate.started_partitions.load(std::memory_order_relaxed));
	const auto started_rows = gstate.started_rows.load(std::memory_order_relaxed);
	const auto scanned_rows = gstate.scanned_rows.load(std::memory_order_relaxed);
	double scanned_partitions = started_partitions;
	if (started_rows > 0) {
		scanned_partitions *=
		    static_cast<double>(MinValue(scanned_rows, started_rows)) / static_cast<double>(started_rows);
	}
	auto scan_progress =
	    gstate.scan_progress.Update(ProgressData {scanned_partitions, MaxValue(partition_count, 1.0), false});
	progress.done += 1.0 * scan_progress.done;

	// Divide by 3x for the weights, and the number of partitions to get a value between 0 and 1 again
	progress.total += 3.0 * partition_count;

	return progress;
}

} // namespace duckdb
