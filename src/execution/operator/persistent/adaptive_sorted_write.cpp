#include "duckdb/execution/operator/persistent/adaptive_sorted_write.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/sorting/sort.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/persistent/batch_memory_manager.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/optimistic_data_writer.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/storage/sorted/sort_metadata.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/planner/constraints/bound_foreign_key_constraint.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/table/data_table_info.hpp"

#include <algorithm>
#include <tuple>

namespace duckdb {

AdaptiveSortedWrite::AdaptiveSortedWrite(ClientContext &context, DuckTableEntry &table_p,
                                         vector<BoundOrderByNode> orders_p,
                                         const vector<unique_ptr<BoundConstraint>> &bound_constraints_p)
    : table(table_p), input_types(table.GetTypes()), bound_constraints(bound_constraints_p),
      orders(std::move(orders_p)), row_group_size(table.GetStorage().GetRowGroupSize()),
      staging_limit(MaxValue<idx_t>(
          65536, MinValue<idx_t>(8ULL << 20, BufferManager::GetBufferManager(context).GetMaxMemory() / 64))) {
}

unique_ptr<AdaptiveSortedWrite>
AdaptiveSortedWrite::TryCreate(ClientContext &context, DuckTableEntry &table,
                               const vector<unique_ptr<BoundConstraint>> &bound_constraints) {
	if (table.temporary || table.internal || table.catalog.InMemory()) {
		return nullptr;
	}
	for (auto &constraint : bound_constraints) {
		// Self references depend on rows becoming available through the native append path.
		if (constraint->type == ConstraintType::FOREIGN_KEY &&
		    constraint->Cast<BoundForeignKeyConstraint>().info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
			return nullptr;
		}
	}
	auto rule = SortMetadata::GetRule(context, table);
	if (!rule) {
		return nullptr;
	}
	auto keys = BindSortKeySQL(context, table.GetColumns(), rule->keys);
	return make_uniq<AdaptiveSortedWrite>(context, table, std::move(keys.orders), bound_constraints);
}

AdaptiveSortedWrite::~AdaptiveSortedWrite() {
	for (auto &writer : drain_writers) {
		try {
			writer->Rollback();
		} catch (...) {
		}
	}
}

void AdaptiveSortedWrite::SetFailure(std::exception_ptr exception) {
	lock_guard<mutex> guard(lock);
	if (phase != AdaptiveInsertPhase::FAILED) {
		failure = std::move(exception);
		phase = AdaptiveInsertPhase::FAILED;
	}
}

void AdaptiveSortedWrite::CheckFailure() const {
	if (phase == AdaptiveInsertPhase::FAILED) {
		D_ASSERT(failure);
		std::rethrow_exception(failure);
	}
}

void AdaptiveSortedWrite::InitializeSort(ClientContext &context) {
	D_ASSERT(phase == AdaptiveInsertPhase::BUFFERING);
	try {
		sort = make_uniq<Sort>(context, orders, input_types, vector<idx_t>());
		sort_sink = sort->GetGlobalSinkState(context);
	} catch (...) {
		failure = std::current_exception();
		phase = AdaptiveInsertPhase::FAILED;
		throw;
	}
	phase = AdaptiveInsertPhase::SORTING;
}

void AdaptiveSortedWrite::SinkToSort(ExecutionContext &context, DataChunk &chunk,
                                     unique_ptr<LocalSinkState> &local_sort, InterruptState &interrupt_state) {
	if (!local_sort) {
		local_sort = sort->GetLocalSinkState(context);
	}
	OperatorSinkInput sort_input {*sort_sink, *local_sort, interrupt_state};
	auto result = sort->Sink(context, chunk, sort_input);
	if (result != SinkResultType::NEED_MORE_INPUT) {
		throw InternalException("Adaptive sorted write sorter unexpectedly blocked");
	}
}

SinkResultType AdaptiveSortedWrite::Sink(ExecutionContext &context, DataChunk &chunk,
                                         unique_ptr<LocalSinkState> &local_sort, InterruptState &interrupt_state,
                                         idx_t batch_index) try {
	if (chunk.size() == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}

	unique_ptr<ColumnDataCollection> initial_staging;
	bool staged_input = false;
	{
		lock_guard<mutex> guard(lock);
		CheckFailure();
		if (total_count > NumericLimits<idx_t>::Maximum() - chunk.size()) {
			throw OutOfRangeException("Adaptive sorted write row count overflow");
		}
		total_count += chunk.size();

		if (phase == AdaptiveInsertPhase::BUFFERING) {
			// Keep small input in arrival or source batch order until either threshold is reached.
			auto chunk_bytes = chunk.GetDataSize();
			auto staging_bytes = staging_data ? staging_data->SizeInBytes() : 0;
			if (total_count < row_group_size && chunk_bytes < staging_limit - staging_bytes) {
				if (!staging_data) {
					staging_data = make_uniq<ColumnDataCollection>(context.client, input_types);
				}
				auto row_start = staging_data->Count();
				staging_data->Append(chunk);
				if (!staging_ranges.empty() && staging_ranges.back().batch_index == batch_index) {
					staging_ranges.back().row_count += chunk.size();
				} else {
					staging_ranges.push_back({batch_index, row_start, chunk.size()});
				}
				// Materializing dictionary vectors can exceed the input size estimate.
				if (staging_data->SizeInBytes() < staging_limit) {
					return SinkResultType::NEED_MORE_INPUT;
				}
				staged_input = true;
			}
			InitializeSort(context.client);
			// Only this thread replays the staging data, outside the lock used by other sink threads.
			initial_staging = std::move(staging_data);
			staging_ranges.clear();
		} else if (phase != AdaptiveInsertPhase::SORTING) {
			throw InternalException("Adaptive sorted write received input after sink completion");
		}
	}

	if (initial_staging) {
		for (auto &staged_chunk : initial_staging->Chunks()) {
			SinkToSort(context, staged_chunk, local_sort, interrupt_state);
		}
	}
	initial_staging.reset();
	// The current chunk may already have been replayed as part of the staging data.
	if (!staged_input) {
		SinkToSort(context, chunk, local_sort, interrupt_state);
	}
	return SinkResultType::NEED_MORE_INPUT;
} catch (...) {
	SetFailure(std::current_exception());
	throw;
}

SinkCombineResultType AdaptiveSortedWrite::Combine(ExecutionContext &context, unique_ptr<LocalSinkState> &local_sort,
                                                   InterruptState &interrupt_state) try {
	{
		lock_guard<mutex> guard(lock);
		CheckFailure();
		if (phase == AdaptiveInsertPhase::BUFFERING || !local_sort) {
			return SinkCombineResultType::FINISHED;
		}
		if (phase != AdaptiveInsertPhase::SORTING) {
			throw InternalException("Adaptive sorted write combined after sink completion");
		}
	}
	OperatorSinkCombineInput sort_input {*sort_sink, *local_sort, interrupt_state};
	auto result = sort->Combine(context, sort_input);
	local_sort.reset();
	return result;
} catch (...) {
	SetFailure(std::current_exception());
	throw;
}

void AdaptiveSortedWrite::DrainUnsorted(ClientContext &context, unique_ptr<ColumnDataCollection> data,
                                        vector<StagedRange> ranges) {
	if (total_count == 0) {
		return;
	}
	// A batch's chunks arrive in order. The staging offset breaks ties when other batches interleave.
	std::sort(ranges.begin(), ranges.end(), [](const StagedRange &left, const StagedRange &right) {
		return std::tie(left.batch_index, left.row_start) < std::tie(right.batch_index, right.row_start);
	});
	LocalAppendState append_state;
	auto &storage = table.GetStorage();
	storage.InitializeLocalAppend(append_state, table, context, bound_constraints);
	ColumnDataScanState scan_state;
	data->InitializeScan(scan_state);
	DataChunk scanned_chunk;
	data->InitializeScanChunk(scanned_chunk);
	DataChunk chunk;
	chunk.InitializeEmpty(input_types);
	for (auto &entry : ranges) {
		auto row = entry.row_start;
		auto end = row + entry.row_count;
		while (row < end) {
			chunk.Reset();
			if (!data->Seek(row, scan_state, scanned_chunk)) {
				throw InternalException("Adaptive sorted write lost a staged input range");
			}
			auto scan_end = MinValue(end, scan_state.next_row_index);
			chunk.Slice(scanned_chunk, row - scan_state.current_row_index, scan_end - scan_state.current_row_index);
			storage.LocalAppend(append_state, table, context, chunk, true);
			row = scan_end;
		}
	}
	storage.FinalizeLocalAppend(append_state);
}

void AdaptiveSortedWrite::RegisterDrainPartition(idx_t partition_index, PhysicalIndex collection_index,
                                                 idx_t row_count) {
	lock_guard<mutex> guard(lock);
	CheckFailure();
	if (phase != AdaptiveInsertPhase::DRAINING || row_count == 0) {
		throw InternalException("Adaptive sorted write registered an invalid drain partition");
	}
	if (partition_index >= drain_partitions.size() || drain_partitions[partition_index].collection_index.IsValid()) {
		throw InternalException("Adaptive sorted write produced an invalid or duplicate output partition");
	}
	drain_partitions[partition_index] = {collection_index, row_count};
}

void AdaptiveSortedWrite::PrepareParallelDrain(ClientContext &context) {
	auto max_threads = sort_source->MaxThreads();
	if (max_threads == 0) {
		throw InternalException("Adaptive sorted write sorter has no output partitions");
	}
	auto scheduler_threads = TaskScheduler::GetScheduler(context).NumberOfThreads();
	// Avoid partial groups at partition boundaries when the row group size differs from Sort's default.
	const bool parallel = row_group_size == DEFAULT_ROW_GROUP_SIZE && scheduler_threads > 1;
	auto task_count = parallel ? MinValue(max_threads, scheduler_threads) : 1;
	if (task_count > 1) {
		// Sort still holds its input while workers build and compress output row groups.
		drain_memory = make_uniq<BatchMemoryManager>(context, 0);
		task_count =
		    drain_memory->MaxThreads(task_count, BatchMemoryManager::MinimumMemoryPerThread(input_types.size()));
	}
	drain_partitions.resize(parallel ? max_threads : 1);
	// Own every writer before scheduling tasks so cancellation and errors share the same rollback path.
	drain_writers.reserve(task_count);
	for (idx_t i = 0; i < task_count; i++) {
		drain_writers.push_back(make_uniq<OptimisticDataWriter>(table.GetStorage()));
	}
}

void AdaptiveSortedWrite::FinishParallelDrain(ClientContext &context) {
	{
		lock_guard<mutex> guard(lock);
		CheckFailure();
		if (phase != AdaptiveInsertPhase::DRAINING ||
		    std::any_of(drain_partitions.begin(), drain_partitions.end(),
		                [](const DrainPartition &p) { return !p.collection_index.IsValid(); })) {
			throw InternalException("Adaptive sorted write did not drain every sorted partition");
		}
	}

	auto &storage = table.GetStorage();
	auto &target_writer = storage.GetOptimisticWriter(context);
	// Transfer block ownership before LocalMerge can throw while updating indexes.
	for (auto &writer : drain_writers) {
		target_writer.Merge(context.GetContext(), *writer);
	}
	idx_t merged_count = 0;
	// Merge in Sort partition order, regardless of task completion order.
	for (auto &partition : drain_partitions) {
		auto &collection = storage.GetOptimisticCollection(context, partition.collection_index);
		if (collection.collection->GetTotalRows() != partition.row_count) {
			throw InternalException("Adaptive sorted write partition row count changed before merge");
		}
		storage.LocalMerge(context, table, collection);
		storage.ResetOptimisticCollection(context, partition.collection_index);
		merged_count += partition.row_count;
	}
	if (merged_count != total_count) {
		throw InternalException("Adaptive sorted write merged an invalid row count");
	}

	target_writer.FinalFlush(context.GetContext());
	drain_memory.reset();
	drain_partitions.clear();
	MarkFinished();
}

void AdaptiveSortedWrite::MarkFinished() {
	lock_guard<mutex> guard(lock);
	if (phase != AdaptiveInsertPhase::DRAINING) {
		throw InternalException("Adaptive sorted write finished from an invalid phase");
	}
	phase = AdaptiveInsertPhase::FINISHED;
}

// Write Sort partitions into transaction-owned collections; the event merges them after all tasks finish.
class AdaptiveSortedWriteDrainTask : public ExecutorTask {
public:
	AdaptiveSortedWriteDrainTask(Pipeline &pipeline_p, shared_ptr<Event> event_p, const PhysicalOperator &op,
	                             AdaptiveSortedWrite &write_p, OptimisticDataWriter &writer_p)
	    : ExecutorTask(pipeline_p.GetClientContext(), std::move(event_p), op), pipeline(pipeline_p), write(write_p),
	      writer(writer_p), collection_index(DConstants::INVALID_INDEX), partition_row_count(0) {
		ExecutionContext execution(pipeline.GetClientContext(), *thread_context, &pipeline);
		local_source = write.sort->GetLocalSourceState(execution, *write.sort_source);
		output.Initialize(execution.client, write.input_types);
	}

	void FinalizePartition(ExecutionContext &execution) {
		if (!partition_index.IsValid()) {
			return;
		}
		auto &storage = write.table.GetStorage();
		auto &collection = storage.GetOptimisticCollection(execution.client, collection_index);
		collection.collection->FinalizeAppend(TransactionData::Unversioned(), append_state);
		writer.WriteUnflushedRowGroups(execution.client.GetContext(), collection);
		write.RegisterDrainPartition(partition_index.GetIndex(), collection_index, partition_row_count);
		partition_index = optional_idx();
		collection_index = PhysicalIndex(DConstants::INVALID_INDEX);
		partition_row_count = 0;
	}

	void InitializePartition(ExecutionContext &execution, idx_t new_partition_index) {
		auto collection =
		    writer.CreateCollection(execution.client.GetContext(), write.table.GetStorage(), write.input_types);
		collection->collection->InitializeEmpty();
		collection->collection->InitializeAppend(append_state);
		collection_index = write.table.GetStorage().CreateOptimisticCollection(execution.client, std::move(collection));
		partition_index = new_partition_index;
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		(void)mode;
		try {
			ExecutionContext execution(pipeline.GetClientContext(), *thread_context, &pipeline);
			execution.client.FastInterruptCheck();
			InterruptState interrupt_state {weak_ptr<Task>(shared_from_this())};
			OperatorSourceInput sort_input {*write.sort_source, *local_source, interrupt_state};
			output.Reset();
			auto result = write.sort->GetData(execution, output, sort_input);
			if (result == SourceResultType::BLOCKED) {
				return TaskExecutionResult::TASK_BLOCKED;
			}
			if (result == SourceResultType::FINISHED) {
				FinalizePartition(execution);
				event->FinishTask();
				return TaskExecutionResult::TASK_FINISHED;
			}
			auto partition = write.drain_partitions.size() == 1
			                     ? 0
			                     : write.sort
			                           ->GetPartitionData(execution, output, *write.sort_source, *local_source,
			                                              OperatorPartitionInfo())
			                           .batch_index;
			if (!partition_index.IsValid() || partition_index.GetIndex() != partition) {
				FinalizePartition(execution);
				InitializePartition(execution, partition);
			}
			auto &collection = write.table.GetStorage().GetOptimisticCollection(execution.client, collection_index);
			auto flushed_row_group = collection.collection->Append(output, append_state);
			if (flushed_row_group.IsValid()) {
				writer.WriteNewRowGroup(execution.client.GetContext(), collection, flushed_row_group.GetIndex());
			}
			partition_row_count += output.size();
			return TaskExecutionResult::TASK_NOT_FINISHED;
		} catch (...) {
			write.SetFailure(std::current_exception());
			throw;
		}
	}

	string TaskType() const override {
		return "AdaptiveSortedWriteDrainTask";
	}

private:
	Pipeline &pipeline;
	AdaptiveSortedWrite &write;
	unique_ptr<LocalSourceState> local_source;
	DataChunk output;
	TableAppendState append_state;
	OptimisticDataWriter &writer;
	optional_idx partition_index;
	PhysicalIndex collection_index;
	idx_t partition_row_count;
};

class AdaptiveSortedWriteDrainEvent : public BasePipelineEvent {
public:
	AdaptiveSortedWriteDrainEvent(Pipeline &pipeline_p, const PhysicalOperator &op_p, AdaptiveSortedWrite &write_p)
	    : BasePipelineEvent(pipeline_p), op(op_p), write(write_p) {
	}

	void Schedule() override {
		vector<shared_ptr<Task>> tasks;
		for (auto &writer : write.drain_writers) {
			tasks.push_back(make_uniq<AdaptiveSortedWriteDrainTask>(*pipeline, shared_from_this(), op, write, *writer));
		}
		SetTasks(std::move(tasks));
	}

	void FinishEvent() override {
		try {
			write.FinishParallelDrain(GetClientContext());
		} catch (...) {
			write.SetFailure(std::current_exception());
			throw;
		}
	}

private:
	const PhysicalOperator &op;
	AdaptiveSortedWrite &write;
};

SinkFinalizeType AdaptiveSortedWrite::Finalize(Pipeline &pipeline, Event &event, const PhysicalOperator &op,
                                               ClientContext &context, InterruptState &interrupt_state) try {
	{
		lock_guard<mutex> guard(lock);
		CheckFailure();
		if (phase != AdaptiveInsertPhase::BUFFERING && phase != AdaptiveInsertPhase::SORTING) {
			throw InternalException("Adaptive sorted write finalized more than once");
		}
		phase = AdaptiveInsertPhase::DRAINING;
	}
	if (!sort) {
		DrainUnsorted(context, std::move(staging_data), std::move(staging_ranges));
		MarkFinished();
		return SinkFinalizeType::READY;
	}

	OperatorSinkFinalizeInput sort_input {*sort_sink, interrupt_state};
	auto result = sort->Finalize(context, sort_input);
	if (result != SinkFinalizeType::READY) {
		throw InternalException("Adaptive sorted write sorter produced no output after reaching its threshold");
	}
	sort_source = sort->GetGlobalSourceState(context, *sort_sink);
	PrepareParallelDrain(context);
	auto drain_event = make_shared_ptr<AdaptiveSortedWriteDrainEvent>(pipeline, op, *this);
	// Delay insert completion until every sorted partition has been written and merged.
	event.InsertEvent(std::move(drain_event));
	return SinkFinalizeType::READY;
} catch (...) {
	SetFailure(std::current_exception());
	throw;
}

idx_t AdaptiveSortedWrite::TotalCount() const {
	lock_guard<mutex> guard(lock);
	return total_count;
}

} // namespace duckdb
