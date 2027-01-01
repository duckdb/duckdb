#include "duckdb/execution/operator/persistent/physical_batch_copy_to_file.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/file_system.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/queue.hpp"
#include "duckdb/common/types/batched_data_collection.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/operator/persistent/batch_memory_manager.hpp"
#include "duckdb/execution/operator/persistent/copy_batch_slicer.hpp"
#include "duckdb/execution/operator/persistent/copy_output_lifecycle.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/logging/log_type.hpp"

#include <algorithm>
#include <deque>

namespace duckdb {

struct ActiveFlushGuard {
	explicit ActiveFlushGuard(atomic<bool> &bool_value_p) : bool_value(bool_value_p) {
		bool_value = true;
	}
	~ActiveFlushGuard() {
		bool_value = false;
	}

	atomic<bool> &bool_value;
};

PhysicalBatchCopyToFile::PhysicalBatchCopyToFile(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                                 CopyFunction function_p, cow_ptr<FunctionData> bind_data_p,
                                                 idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::BATCH_COPY_TO_FILE, std::move(types),
                       estimated_cardinality),
      function(std::move(function_p)), bind_data(std::move(bind_data_p)) {
	if (!function.flush_batch || !function.prepare_batch) {
		throw InternalException("PhysicalFixedBatchCopy created for copy function that does not have "
		                        "prepare_batch/flush_batch defined");
	}
}

InsertionOrderPreservingMap<string> PhysicalBatchCopyToFile::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["FORMAT"] = StringUtil::Upper(function.name.GetIdentifierName());
	return result;
}

OperatorPartitionInfo PhysicalBatchCopyToFile::RequiredPartitionInfo() const {
	return OperatorPartitionInfo::BatchIndex(batch_size.IsValid() ? batch_size : optional_idx(DEFAULT_ROW_GROUP_SIZE));
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
struct FixedRawBatchData {
	FixedRawBatchData(idx_t memory_usage_p, unique_ptr<ColumnDataCollection> collection_p)
	    : memory_usage(memory_usage_p), collection(std::move(collection_p)) {
	}

	idx_t memory_usage;
	idx_t batch_index = 0;
	unique_ptr<ColumnDataCollection> collection;
	//! The owned result of the optional ordered planning, consumed by the batch's preparation
	unique_ptr<CopyBatchPlan> plan;
};

struct FixedPreparedBatchData {
	idx_t memory_usage;
	unique_ptr<PreparedBatchData> prepared_data;
	CopyFunctionBatchAnalyzer batch_analyzer;
};

class FixedBatchCopyGlobalState : public GlobalSinkState {
public:
	// heuristic - we need at least 4MB of cache space per column per thread we launch
	static constexpr const idx_t MINIMUM_MEMORY_PER_COLUMN_PER_THREAD = 4ULL * 1024ULL * 1024ULL;

public:
	explicit FixedBatchCopyGlobalState(ClientContext &context_p, idx_t minimum_memory_per_thread)
	    : output_lifecycle(context_p), memory_manager(context_p, minimum_memory_per_thread), rows_copied(0),
	      scheduled_batch_index(0), flushed_batch_index(0), any_flushing(false),
	      minimum_memory_per_thread(minimum_memory_per_thread) {
	}

	//! Destroy after global_state so its handle closes before cleanup.
	CopyOutputLifecycle output_lifecycle;
	BatchMemoryManager memory_manager;
	annotated_mutex lock;
	//! Serializes batch assembly without holding the state lock while copying or preparing.
	annotated_mutex repartition_lock;
	annotated_mutex flush_lock;
	atomic<bool> initialized {false};
	//! The total number of rows copied to the file
	atomic<idx_t> rows_copied;
	//! Global copy state of the file being written
	unique_ptr<GlobalFunctionData> global_state;
	//! The state every batch is prepared against: the first file's, which rotation keeps open until the end
	atomic<optional_ptr<GlobalFunctionData>> prepare_state {nullptr};
	//! The first file's state once rotation has moved past it
	unique_ptr<GlobalFunctionData> first_file_state;
	//! Path of the file being written
	string current_file_path;
	//! Batches flushed to the file being written
	idx_t current_file_batches = 0;
	//! Files opened so far
	idx_t file_count = 0;
	//! Files a rotating copy has written, in order (for RETURN_FILES and RETURN_STATS)
	vector<unique_ptr<CopyToFileInfo>> rotated_files;
	//! Unpartitioned batches
	map<idx_t, unique_ptr<FixedRawBatchData>> raw_batches DUCKDB_GUARDED_BY(lock);
	//! The prepared batch data by batch index - ready to flush
	map<idx_t, unique_ptr<FixedPreparedBatchData>> batch_data DUCKDB_GUARDED_BY(lock);
	//! The index of the latest batch index that has been scheduled
	atomic<idx_t> scheduled_batch_index;
	//! The index of the latest batch index that has been flushed
	atomic<idx_t> flushed_batch_index;
	//! Whether the copy function wants ordered planning for this query, decided once when the state is
	//! initialized: never for a rotating copy, since a batch planned against one file's chunkers cannot move
	bool planning_enabled = false;
	//! Batches waiting for their order-dependent planning, and whether a plan task is in flight. Planning runs
	//! one batch at a time, so the file's chunkers see the values in file order
	std::deque<unique_ptr<FixedRawBatchData>> plan_queue DUCKDB_GUARDED_BY(lock);
	bool plan_in_flight DUCKDB_GUARDED_BY(lock) = false;
	//! Whether or not any thread is flushing
	atomic<bool> any_flushing;
	//! Minimum memory per thread
	idx_t minimum_memory_per_thread;
	//! Written file info (for RETURN_STATS)
	unique_ptr<CopyToFileInfo> written_file_info;

	void Initialize(ClientContext &context, const PhysicalBatchCopyToFile &op) {
		if (initialized.load(std::memory_order_acquire)) {
			return;
		}
		annotated_lock_guard<annotated_mutex> guard(lock);
		if (initialized.load(std::memory_order_relaxed)) {
			return;
		}
		OpenFile(context, op);
		prepare_state.store(*global_state, std::memory_order_release);
		planning_enabled = op.function.plan_batch && global_state->NeedsBatchPlanning() && !op.Rotate();
		initialized.store(true, std::memory_order_release);
	}

	//! Opens the output file, or the next file of a rotating copy
	void OpenFile(ClientContext &context, const PhysicalBatchCopyToFile &op) {
		auto path = op.file_path;
		if (op.Rotate()) {
			auto &fs = FileSystem::GetFileSystem(context);
			path = op.filename_pattern.CreateFilename(fs, op.file_path, op.file_extension, file_count);
		}
		output_lifecycle.RegisterFile(path);
		auto new_global_state = op.function.copy_to_initialize_global(context, *op.bind_data, path);
		if (op.function.initialize_operator) {
			op.function.initialize_operator(*new_global_state, op);
		}
		unique_ptr<CopyToFileInfo> new_written_file_info;
		if (op.Rotate() ||
		    GetCopyFunctionBaseReturnType(op.return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
			new_written_file_info = make_uniq<CopyToFileInfo>(path);
		}
		if (GetCopyFunctionBaseReturnType(op.return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS) {
			new_written_file_info->file_stats = make_uniq<CopyFunctionFileStatistics>();
			op.function.copy_to_get_written_statistics(context, *op.bind_data, *new_global_state,
			                                           *new_written_file_info->file_stats);
		}
		global_state = std::move(new_global_state);
		if (op.Rotate()) {
			rotated_files.push_back(std::move(new_written_file_info));
		} else {
			written_file_info = std::move(new_written_file_info);
		}
		current_file_path = std::move(path);
		current_file_batches = 0;
		file_count++;
	}

	void AddBatchData(idx_t batch_index, unique_ptr<PreparedBatchData> new_batch, idx_t memory_usage,
	                  const CopyFunctionBatchAnalyzer &batch_analyzer) {
		// move the batch data to the set of prepared batch data
		annotated_lock_guard<annotated_mutex> l(lock);
		auto prepared_data = unique_ptr<FixedPreparedBatchData>(
		    new FixedPreparedBatchData {memory_usage, std::move(new_batch), batch_analyzer});
		auto entry = batch_data.insert(make_pair(batch_index, std::move(prepared_data)));
		if (!entry.second) {
			throw InternalException("Duplicate batch index %llu encountered in PhysicalFixedBatchCopy", batch_index);
		}
	}

	idx_t MaxThreads(idx_t source_max_threads) override {
		// try to request 4MB per column per thread
		memory_manager.SetMemorySize(source_max_threads * minimum_memory_per_thread);
		// cap the concurrent threads working on this task based on the amount of available memory
		return MinValue<idx_t>(source_max_threads, memory_manager.AvailableMemory() / minimum_memory_per_thread + 1);
	}
};

class FixedBatchCopyLocalState : public LocalSinkState {
public:
	explicit FixedBatchCopyLocalState(unique_ptr<LocalFunctionData> local_state_p)
	    : local_state(std::move(local_state_p)), rows_copied(0), local_memory_usage(0) {
	}

	//! Local copy state
	unique_ptr<LocalFunctionData> local_state;
	//! The current collection we are appending to
	unique_ptr<ColumnDataCollection> collection;
	//! The append state of the collection
	ColumnDataAppendState append_state;
	//! How many rows have been copied in total
	idx_t rows_copied;
	//! Memory usage of the thread-local collection
	idx_t local_memory_usage;
	//! The current batch index
	optional_idx batch_index;

	void InitializeCollection(ClientContext &context, const PhysicalOperator &op) {
		collection = make_uniq<ColumnDataCollection>(context, op.children[0].get().GetTypes());
		collection->SetPartitionIndex(0); // Makes the buffer manager less likely to spill this data
		collection->InitializeAppend(append_state);
		local_memory_usage = 0;
	}
};

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalBatchCopyToFile::Sink(ExecutionContext &context, DataChunk &chunk,
                                             OperatorSinkInput &input) const {
	auto &state = input.local_state.Cast<FixedBatchCopyLocalState>();
	auto &gstate = input.global_state.Cast<FixedBatchCopyGlobalState>();
	auto &memory_manager = gstate.memory_manager;
	auto batch_index = state.partition_info.batch_index.GetIndex();
	memory_manager.UpdateMinBatchIndex(state.partition_info.min_batch_index.GetIndex());
	if (memory_manager.IsMinimumBatchIndex(batch_index) &&
	    memory_manager.GetUnflushedMemory() >= memory_manager.AvailableMemory()) {
		// Let an active assembler free memory before the minimum producer buffers more.
		annotated_lock_guard<annotated_mutex> guard(gstate.repartition_lock);
	}
	if (!memory_manager.IsMinimumBatchIndex(batch_index) && memory_manager.OutOfMemory(batch_index)) {
		RepartitionBatches(context.client, gstate);
		annotated_lock_guard<annotated_mutex> guard(memory_manager.lock);
		if (!memory_manager.IsMinimumBatchIndex(batch_index) &&
		    memory_manager.GetUnflushedMemory() >= memory_manager.AvailableMemory()) {
			return memory_manager.BlockSink(input.interrupt_state);
		}
	}
	if (!write_empty_file) {
		// if we are not writing empty files - initialize after we have received rows
		gstate.Initialize(context.client, *this);
	}
	if (!state.collection) {
		state.InitializeCollection(context.client, *this);
		state.batch_index = batch_index;
	}
	state.rows_copied += chunk.size();
	state.collection->Append(state.append_state, chunk);
	auto new_memory_usage = state.collection->AllocationSize();
	if (new_memory_usage > state.local_memory_usage) {
		// memory usage increased - add to global state
		memory_manager.IncreaseUnflushedMemory(new_memory_usage - state.local_memory_usage);
		state.local_memory_usage = new_memory_usage;
	} else if (new_memory_usage < state.local_memory_usage) {
		throw InternalException("PhysicalFixedBatchCopy - memory usage decreased somehow?");
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalBatchCopyToFile::Combine(ExecutionContext &context,
                                                       OperatorSinkCombineInput &input) const {
	auto &state = input.local_state.Cast<FixedBatchCopyLocalState>();
	auto &gstate = input.global_state.Cast<FixedBatchCopyGlobalState>();
	auto &memory_manager = gstate.memory_manager;
	gstate.rows_copied += state.rows_copied;

	// add any final remaining local batches
	AddLocalBatch(context.client, gstate, state);

	memory_manager.UpdateMinBatchIndex(state.partition_info.min_batch_index.GetIndex());
	RepartitionBatches(context.client, gstate);

	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalBatchCopyToFile::FinalFlush(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<FixedBatchCopyGlobalState>();
	FlushBatchData(context, gstate_p);
	if (gstate.scheduled_batch_index != gstate.flushed_batch_index) {
		throw InternalException("Not all batches were flushed to disk - incomplete file?");
	}
	gstate.memory_manager.FinalCheck();
	if (function.copy_to_finalize && gstate.global_state) {
		function.copy_to_finalize(context, *bind_data, *gstate.global_state);
		if (use_tmp_file) {
			PhysicalCopyToFile::MoveTmpFile(context, file_path);
		}
	}
	if (gstate.first_file_state) {
		// nothing is prepared anymore
		gstate.prepare_state.store(nullptr, std::memory_order_release);
		if (function.copy_to_finalize) {
			function.copy_to_finalize(context, *bind_data, *gstate.first_file_state);
		}
		gstate.first_file_state.reset();
	}
	gstate.output_lifecycle.MarkSuccessful();
	return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalBatchCopyToFile::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                   OperatorSinkFinalizeInput &input) const {
	RepartitionBatches(context, input.global_state, true);
	return FinalFlush(context, input.global_state);
}

//===--------------------------------------------------------------------===//
// Tasks
//===--------------------------------------------------------------------===//
class PrepareBatchTask : public BaseExecutorTask {
public:
	PrepareBatchTask(TaskExecutor &executor, const PhysicalBatchCopyToFile &op, ClientContext &context,
	                 FixedBatchCopyGlobalState &gstate, idx_t batch_index, unique_ptr<FixedRawBatchData> batch_data)
	    : BaseExecutorTask(executor), op(op), context(context), gstate(gstate), batch_index(batch_index),
	      batch_data(std::move(batch_data)) {
	}

	void ExecuteTask() override {
		auto memory_usage = batch_data->memory_usage;
		const CopyFunctionBatchAnalyzer batch_analyzer(*batch_data->collection, op.batch_size, op.batch_size_bytes);
		CopyBatch batch(std::move(batch_data->collection), std::move(batch_data->plan));
		auto prepared_batch = op.function.prepare_batch(
		    context, *op.bind_data, *gstate.prepare_state.load(std::memory_order_acquire), std::move(batch));
		gstate.AddBatchData(batch_index, std::move(prepared_batch), memory_usage, batch_analyzer);
		op.FlushBatchData(context, gstate);
	}

	string TaskType() const override {
		return "PrepareBatchTask";
	}

private:
	const PhysicalBatchCopyToFile &op;
	ClientContext &context;
	FixedBatchCopyGlobalState &gstate;
	idx_t batch_index;
	unique_ptr<FixedRawBatchData> batch_data;
};

//! Runs the optional ordered planning phase for one batch, outside COPY's locks. One plan task at a time, in
//! batch order: the task publishes its batch's preparation and schedules the plan of the next queued batch, so
//! a plan sees the file's values in file order and a published preparation can run while the next scan does.
class PlanBatchTask : public BaseExecutorTask {
public:
	PlanBatchTask(TaskExecutor &executor, const PhysicalBatchCopyToFile &op, ClientContext &context,
	              FixedBatchCopyGlobalState &gstate, unique_ptr<FixedRawBatchData> batch_data)
	    : BaseExecutorTask(executor), executor(executor), op(op), context(context), gstate(gstate),
	      batch_data(std::move(batch_data)) {
	}

	void ExecuteTask() override {
		D_ASSERT(batch_data->plan == nullptr);
		auto plan =
		    op.function.plan_batch(context, *op.bind_data, *gstate.prepare_state.load(std::memory_order_acquire),
		                           *batch_data->collection, batch_data->batch_index);
		unique_ptr<PrepareBatchTask> prepare;
		unique_ptr<FixedRawBatchData> next;
		{
			annotated_lock_guard<annotated_mutex> guard(gstate.lock);
			batch_data->plan = std::move(plan);
			prepare = make_uniq<PrepareBatchTask>(executor, op, context, gstate, batch_data->batch_index,
			                                      std::move(batch_data));
			if (gstate.plan_queue.empty()) {
				gstate.plan_in_flight = false;
			} else {
				next = std::move(gstate.plan_queue.front());
				gstate.plan_queue.pop_front();
			}
		}
		executor.ScheduleTask(std::move(prepare));
		if (next) {
			executor.ScheduleTask(make_uniq<PlanBatchTask>(executor, op, context, gstate, std::move(next)));
		}
	}

	string TaskType() const override {
		return "PlanBatchTask";
	}

private:
	TaskExecutor &executor;
	const PhysicalBatchCopyToFile &op;
	ClientContext &context;
	FixedBatchCopyGlobalState &gstate;
	unique_ptr<FixedRawBatchData> batch_data;
};

//===--------------------------------------------------------------------===//
// Batch Data Handling
//===--------------------------------------------------------------------===//
void PhysicalBatchCopyToFile::AddRawBatchData(ClientContext &context, GlobalSinkState &gstate_p, idx_t batch_index,
                                              unique_ptr<FixedRawBatchData> raw_batch) const {
	auto &gstate = gstate_p.Cast<FixedBatchCopyGlobalState>();

	// add the batch index to the set of raw batches
	annotated_lock_guard<annotated_mutex> l(gstate.lock);
	auto entry = gstate.raw_batches.insert(make_pair(batch_index, std::move(raw_batch)));
	if (!entry.second) {
		throw InternalException("Duplicate batch index %llu encountered in PhysicalFixedBatchCopy", batch_index);
	}
}

void PhysicalBatchCopyToFile::RepartitionBatches(ClientContext &context, GlobalSinkState &gstate_p, bool final) const {
	auto &gstate = gstate_p.Cast<FixedBatchCopyGlobalState>();
	annotated_unique_lock<annotated_mutex> guard(gstate.lock);
	annotated_unique_lock<annotated_mutex> repartition_guard(gstate.repartition_lock, std::try_to_lock);
	if (!repartition_guard.owns_lock()) {
		// The current assembler will pick up newly ready batches before releasing the state lock.
		D_ASSERT(!final);
		return;
	}
	TaskExecutor executor(context);
	const auto max_tasks =
	    MinValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(),
	                    gstate.memory_manager.AvailableMemory() / gstate.minimum_memory_per_thread + 1);
	idx_t pending_tasks = 0;
	auto schedule_batch = [&](unique_ptr<FixedRawBatchData> batch) {
		const auto batch_index = gstate.scheduled_batch_index++;
		if (gstate.planning_enabled) {
			// ordered planning runs one batch at a time, in batch order, outside COPY's locks; batches queue
			// here and the chain publishes each batch's preparation after its scan. Scheduling happens after
			// the lock is released: ScheduleTask takes the executor mutex, and acquiring it under the state
			// lock inverts the lock order with the executor running this operator's state initialization
			bool schedule_plan_task = false;
			unique_ptr<FixedRawBatchData> planned;
			{
				annotated_lock_guard<annotated_mutex> guard(gstate.lock);
				batch->batch_index = batch_index;
				gstate.plan_queue.push_back(std::move(batch));
				if (!gstate.plan_in_flight) {
					gstate.plan_in_flight = true;
					planned = std::move(gstate.plan_queue.front());
					gstate.plan_queue.pop_front();
					schedule_plan_task = true;
				}
			}
			if (schedule_plan_task) {
				executor.ScheduleTask(make_uniq<PlanBatchTask>(executor, *this, context, gstate, std::move(planned)));
			}
		} else {
			executor.ScheduleTask(
			    make_uniq<PrepareBatchTask>(executor, *this, context, gstate, batch_index, std::move(batch)));
		}
		if (++pending_tasks >= max_tasks) {
			executor.WorkOnTasks();
			FlushBatchData(context, gstate);
			pending_tasks = 0;
		}
	};
	while (true) {
		auto min_index =
		    final ? idx_t(NumericLimits<int64_t>::Maximum()) : gstate.memory_manager.GetMinimumBatchIndex();
		if (gstate.raw_batches.empty() || gstate.raw_batches.begin()->first >= min_index) {
			return;
		}
		if (!final) {
			idx_t candidate_rows = 0;
			idx_t candidate_size_bytes = 0;
			for (auto &entry : gstate.raw_batches) {
				if (entry.first >= min_index) {
					break;
				}
				candidate_rows += entry.second->collection->Count();
				candidate_size_bytes += entry.second->collection->SizeInBytes();
			}
			if (!CopyFunctionBatchAnalyzer(candidate_rows, candidate_size_bytes, batch_size, batch_size_bytes)
			         .MeetsFlushCriteria()) {
				return;
			}
		}
		// gather all collections we can repartition
		idx_t max_batch_index = 0;
		vector<unique_ptr<FixedRawBatchData>> raw_batches;
		for (auto entry = gstate.raw_batches.begin(); entry != gstate.raw_batches.end();) {
			if (entry->first >= min_index) {
				break;
			}
			max_batch_index = entry->first;
			raw_batches.push_back(std::move(entry->second));
			entry = gstate.raw_batches.erase(entry);
		}
		unique_ptr<FixedRawBatchData> append_batch;
		ColumnDataAppendState append_state;
		CopyBatchSlicer batch_slicer(children[0].get().GetTypes(), batch_size_bytes);
		guard.unlock();
		// now perform the actual repartitioning
		for (auto &current_batch : raw_batches) {
			if (!append_batch) {
				const CopyFunctionBatchAnalyzer batch_analyzer(*current_batch->collection, batch_size,
				                                               batch_size_bytes);
				if (batch_analyzer.MeetsFlushCriteria() && batch_analyzer.IsAcceptable()) {
					// the collection is ~approximately equal to the batch size (off by at most one vector)
					// use it directly
					schedule_batch(std::move(current_batch));
					current_batch.reset();
				} else if (!batch_analyzer.MeetsFlushCriteria()) {
					// the collection is smaller than the batch size - use it as a starting point
					append_batch = std::move(current_batch);
					current_batch.reset();
				}
				if (append_batch) {
					append_batch->collection->InitializeAppend(append_state);
				}
			}
			if (!current_batch) {
				// we have consumed the collection already - no need to append
				continue;
			}
			auto &current_collection = *current_batch->collection;
			// iterate the collection while appending
			for (auto &chunk : current_collection.Chunks()) {
				idx_t offset = 0;
				while (offset < chunk.size()) {
					if (!append_batch) {
						auto new_collection = make_uniq<ColumnDataCollection>(context, children[0].get().GetTypes());
						new_collection->SetPartitionIndex(0); // Makes the buffer manager less likely to spill this data
						append_batch = make_uniq<FixedRawBatchData>(0U, std::move(new_collection));
						append_batch->collection->InitializeAppend(append_state);
					}
					auto &slice = batch_slicer.Slice(chunk, offset, *append_batch->collection);
					append_batch->collection->Append(append_state, slice);
					auto allocation_size = append_batch->collection->AllocationSize();
					gstate.memory_manager.IncreaseUnflushedMemory(allocation_size - append_batch->memory_usage);
					append_batch->memory_usage = allocation_size;
					const CopyFunctionBatchAnalyzer batch_analyzer(*append_batch->collection, batch_size,
					                                               batch_size_bytes);
					if (!batch_analyzer.MeetsFlushCriteria()) {
						continue; // the collection is still under the desired batch size
					}
					// the collection is full - move it to the result
					append_state.current_chunk_state.handles.clear();
					schedule_batch(std::move(append_batch));
					append_batch.reset();
				}
			}
			auto memory_usage = current_batch->memory_usage;
			current_batch.reset();
			gstate.memory_manager.ReduceUnflushedMemory(memory_usage);
		}
		if (final && append_batch && append_batch->collection->Count() > 0) {
			append_state.current_chunk_state.handles.clear();
			schedule_batch(std::move(append_batch));
			append_batch.reset();
		}
		executor.WorkOnTasks();
		FlushBatchData(context, gstate);
		pending_tasks = 0;
		guard.lock();
		if (append_batch && append_batch->collection->Count() > 0) {
			gstate.raw_batches[max_batch_index] = std::move(append_batch);
		}
	}
}

void PhysicalBatchCopyToFile::FlushBatchData(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<FixedBatchCopyGlobalState>();
	auto &memory_manager = gstate.memory_manager;

	// flush batch data to disk (if there are any to flush)
	// grab the flush lock - we can only call flush_batch with this lock
	// otherwise the data might end up in the wrong order
	{
		annotated_lock_guard<annotated_mutex> l(gstate.flush_lock);
		if (gstate.any_flushing) {
			return;
		}
		gstate.any_flushing = true;
	}
	ActiveFlushGuard active_flush(gstate.any_flushing);
	while (true) {
		unique_ptr<FixedPreparedBatchData> batch_data;
		{
			annotated_lock_guard<annotated_mutex> l(gstate.lock);
			if (gstate.batch_data.empty()) {
				// no batch data left to flush
				break;
			}
			auto entry = gstate.batch_data.begin();
			if (entry->first != gstate.flushed_batch_index) {
				// this entry is not yet ready to be flushed
				break;
			}
			if (entry->first < gstate.flushed_batch_index) {
				throw InternalException("Batch index was out of order!?");
			}
			batch_data = std::move(entry->second);
			gstate.batch_data.erase(entry);
		}
		RotateFile(context, gstate_p);
		DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalBatchCopyToFile", "FlushBatch",
		           {{"file", gstate.current_file_path},
		            {"rows", to_string(batch_data->batch_analyzer.current_batch_size)},
		            {"size", to_string(batch_data->batch_analyzer.current_batch_size_bytes)},
		            {"reason", EnumUtil::ToString(batch_data->batch_analyzer.ToReason())}});
		function.flush_batch(context, *bind_data, *gstate.global_state, *batch_data->prepared_data);
		gstate.current_file_batches++;
		batch_data->prepared_data.reset();
		memory_manager.ReduceUnflushedMemory(batch_data->memory_usage);
		gstate.flushed_batch_index++;
		annotated_lock_guard<annotated_mutex> guard(memory_manager.lock);
		memory_manager.UnblockTasks();
	}
}

void PhysicalBatchCopyToFile::RotateFile(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<FixedBatchCopyGlobalState>();
	if (!Rotate() || gstate.current_file_batches == 0) {
		// never rotate a file that holds no data yet
		return;
	}
	const bool size_reached = file_size_bytes.IsValid() && function.file_size_bytes &&
	                          function.file_size_bytes(*gstate.global_state) >= file_size_bytes.GetIndex();
	const bool batches_reached =
	    batches_per_file.IsValid() && gstate.current_file_batches >= batches_per_file.GetIndex();
	if (!size_reached && !batches_reached) {
		return;
	}
	// only the flushing thread gets here, and prepares do not use global_state
	if (gstate.file_count == 1) {
		// batches are still prepared against the first file's state: finalize it last
		gstate.first_file_state = std::move(gstate.global_state);
	} else {
		if (function.copy_to_finalize) {
			function.copy_to_finalize(context, *bind_data, *gstate.global_state);
		}
		gstate.global_state.reset();
	}
	gstate.OpenFile(context, *this);
}

//===--------------------------------------------------------------------===//
// Next Batch
//===--------------------------------------------------------------------===//
void PhysicalBatchCopyToFile::AddLocalBatch(ClientContext &context, GlobalSinkState &gstate_p,
                                            LocalSinkState &lstate) const {
	auto &state = lstate.Cast<FixedBatchCopyLocalState>();
	auto &gstate = gstate_p.Cast<FixedBatchCopyGlobalState>();
	auto &memory_manager = gstate.memory_manager;
	if (!state.collection || state.collection->Count() == 0) {
		return;
	}
	// we finished processing this batch
	// start flushing data
	// push the raw batch data into the set of unprocessed batches
	auto raw_batch = make_uniq<FixedRawBatchData>(state.local_memory_usage, std::move(state.collection));
	state.append_state.current_chunk_state.handles.clear();
	AddRawBatchData(context, gstate, state.batch_index.GetIndex(), std::move(raw_batch));
	// attempt to repartition to our desired batch size
	memory_manager.UpdateMinBatchIndex(state.partition_info.min_batch_index.GetIndex());
	RepartitionBatches(context, gstate);
}

SinkNextBatchType PhysicalBatchCopyToFile::NextBatch(ExecutionContext &context,
                                                     OperatorSinkNextBatchInput &input) const {
	auto &lstate = input.local_state;
	auto &state = lstate.Cast<FixedBatchCopyLocalState>();
	auto &gstate = input.global_state.Cast<FixedBatchCopyGlobalState>();
	auto &memory_manager = gstate.memory_manager;

	// add the previously finished batch (if any) to the state
	AddLocalBatch(context.client, gstate, state);

	// update the minimum batch index
	memory_manager.UpdateMinBatchIndex(state.partition_info.min_batch_index.GetIndex());
	state.batch_index = lstate.partition_info.batch_index.GetIndex();

	state.InitializeCollection(context.client, *this);
	return SinkNextBatchType::READY;
}

SinkNextBatchType PhysicalBatchCopyToFile::UpdateMinBatchIndex(ExecutionContext &context,
                                                               OperatorSinkNextBatchInput &input) const {
	auto &gstate = input.global_state.Cast<FixedBatchCopyGlobalState>();
	gstate.memory_manager.UpdateMinBatchIndex(input.local_state.partition_info.min_batch_index.GetIndex());
	RepartitionBatches(context.client, gstate);
	return SinkNextBatchType::READY;
}

unique_ptr<LocalSinkState> PhysicalBatchCopyToFile::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<FixedBatchCopyLocalState>(function.copy_to_initialize_local(context, *bind_data));
}

unique_ptr<GlobalSinkState> PhysicalBatchCopyToFile::GetGlobalSinkState(ClientContext &context) const {
	// request memory based on the minimum amount of memory per column
	auto minimum_memory_per_thread =
	    FixedBatchCopyGlobalState::MINIMUM_MEMORY_PER_COLUMN_PER_THREAD * children[0].get().GetTypes().size();
	auto result = make_uniq<FixedBatchCopyGlobalState>(context, minimum_memory_per_thread);
	if (Rotate()) {
		D_ASSERT(!use_tmp_file);
		PhysicalCopyToFile::PrepareOutputDirectory(context, file_path, overwrite_mode, result->output_lifecycle);
	}
	if (write_empty_file) {
		// if we are writing the file also if it is empty - initialize now
		result->Initialize(context, *this);
	}
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class BatchCopyGlobalSourceState : public GlobalSourceState {
public:
	idx_t offset = 0;

	idx_t MaxThreads() override {
		return 1;
	}
};

unique_ptr<GlobalSourceState> PhysicalBatchCopyToFile::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<BatchCopyGlobalSourceState>();
}

SourceResultType PhysicalBatchCopyToFile::GetRotatedFiles(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &g = sink_state->Cast<FixedBatchCopyGlobalState>();
	auto &files = g.rotated_files;
	auto return_column_types = CopyFunctionReturnsColumnTypes(return_type);
	switch (GetCopyFunctionBaseReturnType(return_type)) {
	case CopyFunctionReturnType::CHANGED_ROWS:
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(g.rows_copied.load())));
		break;
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST: {
		vector<Value> file_list;
		for (auto &file : files) {
			file_list.emplace_back(file->file_path);
		}
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(g.rows_copied.load())));
		chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, std::move(file_list)));
		break;
	}
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS: {
		auto &source_state = input.global_state.Cast<BatchCopyGlobalSourceState>();
		const auto next_end = MinValue<idx_t>(source_state.offset + STANDARD_VECTOR_SIZE, files.size());
		for (idx_t file_idx = source_state.offset; file_idx < next_end; file_idx++) {
			PhysicalCopyToFile::ReturnStatistics(context.client.GetContext(), chunk, *files[file_idx]);
		}
		if (return_column_types) {
			if (files.empty()) {
				// WRITE_EMPTY_FILE false writes no file without rows
				PhysicalCopyToFile::ReturnNoFileStatistics(chunk);
			}
			PhysicalCopyToFile::ReturnColumnTypes(chunk, query_names, query_types);
		}
		source_state.offset = next_end;
		return next_end < files.size() ? SourceResultType::HAVE_MORE_OUTPUT : SourceResultType::FINISHED;
	}
	default:
		throw NotImplementedException("Unknown CopyFunctionReturnType");
	}
	if (return_column_types) {
		PhysicalCopyToFile::ReturnColumnTypes(chunk, query_names, query_types);
	}
	return SourceResultType::FINISHED;
}

SourceResultType PhysicalBatchCopyToFile::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &g = sink_state->Cast<FixedBatchCopyGlobalState>();
	auto fp = use_tmp_file ? PhysicalCopyToFile::GetNonTmpFile(context.client, file_path) : file_path;
	auto return_column_types = CopyFunctionReturnsColumnTypes(return_type);
	if (Rotate()) {
		return GetRotatedFiles(context, chunk, input);
	}
	switch (GetCopyFunctionBaseReturnType(return_type)) {
	case CopyFunctionReturnType::CHANGED_ROWS:
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(g.rows_copied.load())));
		break;
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST: {
		vector<Value> file_list;
		if (g.global_state) {
			file_list.emplace_back(std::move(fp));
		}
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(g.rows_copied.load())));
		chunk.data[1].Append(Value::LIST(LogicalType::VARCHAR, std::move(file_list)));
		break;
	}
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS: {
		if (g.written_file_info) {
			g.written_file_info->file_path = std::move(fp);
			PhysicalCopyToFile::ReturnStatistics(context.client.GetContext(), chunk, *g.written_file_info);
		} else if (return_column_types) {
			// WRITE_EMPTY_FILE false writes no file without rows
			PhysicalCopyToFile::ReturnNoFileStatistics(chunk);
		}
		break;
	}
	default:
		throw NotImplementedException("Unknown CopyFunctionReturnType");
	}

	if (return_column_types) {
		PhysicalCopyToFile::ReturnColumnTypes(chunk, query_names, query_types);
	}
	return SourceResultType::FINISHED;
}

} // namespace duckdb
