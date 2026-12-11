#include "duckdb/common/sorting/sort.hpp"
#include "duckdb/main/client_context.hpp"

#include "duckdb/main/settings.hpp"
#include "duckdb/common/sorting/buffered_merge.hpp"
#include "duckdb/common/sorting/sort_key.hpp"
#include "duckdb/common/sorting/sorted_run.hpp"
#include "duckdb/common/sorting/sorted_run_merger.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/batched_data_collection.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"

namespace duckdb {

Sort::Sort(ClientContext &client_context_p, const vector<BoundOrderByNode> &orders,
           const vector<LogicalType> &input_types, vector<idx_t> projection_map, bool is_index_sort_p)
    : client_context(client_context_p), key_layout(make_shared_ptr<TupleDataLayout>()),
      payload_layout(make_shared_ptr<TupleDataLayout>()), is_index_sort(is_index_sort_p) {
	// Convert orders to a single "create_sort_key" expression (and corresponding "decode_sort_key")
	FunctionBinder binder(client_context);
	vector<unique_ptr<Expression>> create_children;
	child_list_t<LogicalType> decode_columns;
	vector<OrderModifiers> decode_modifiers;
	for (idx_t col_idx = 0; col_idx < orders.size(); col_idx++) {
		const auto &order = orders[col_idx];
		const auto order_modifier = order.GetOrderModifier();

		// Create: for each column we have two arguments: 1. the column, 2. sort specifier
		create_children.emplace_back(order.expression->Copy());
		create_children.emplace_back(make_uniq<BoundConstantExpression>(Value(order_modifier)));

		// Decode: bind field types directly and use the same modifiers as the encoder
		decode_columns.emplace_back(StringUtil::Format("c%llu", col_idx), order.expression->GetReturnType());
		decode_modifiers.push_back(OrderModifiers::Parse(order_modifier));
	}

	ErrorData error;
	create_sort_key =
	    binder.BindScalarFunction(Identifier::DefaultSchema(), "create_sort_key", std::move(create_children), error);
	if (!create_sort_key) {
		throw InternalException("Unable to bind create_sort_key in Sort::Sort");
	}

	auto sort_key_reference =
	    make_uniq<BoundReferenceExpression>(create_sort_key->GetReturnType(), static_cast<storage_t>(0));
	decode_sort_key =
	    DecodeSortKeyFun::Bind(std::move(sort_key_reference), std::move(decode_columns), std::move(decode_modifiers));

	// For convenience, we fill the projection map if it is empty
	if (projection_map.empty()) {
		projection_map.reserve(input_types.size());
		for (idx_t col_idx = 0; col_idx < input_types.size(); col_idx++) {
			projection_map.push_back(col_idx);
		}
	}

	// We need to output this many columns, reserve
	output_projection_columns.reserve(projection_map.size());

	// Create mapping from input column to key (so we won't duplicate columns in key/payload)
	unordered_map<idx_t, idx_t> input_column_to_key;
	for (idx_t key_idx = 0; key_idx < orders.size(); key_idx++) {
		const auto &key_order_expr = *orders[key_idx].expression;
		if (key_order_expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
			input_column_to_key.emplace(key_order_expr.Cast<BoundReferenceExpression>().Index(), key_idx);
		}
	}

	// Construct payload layout (excluding columns that also appear as key)
	vector<LogicalType> payload_types;
	for (idx_t output_col_idx = 0; output_col_idx < projection_map.size(); output_col_idx++) {
		const auto &input_col_idx = projection_map[output_col_idx];
		const auto &input_col_type = input_types[input_col_idx];
		const auto it = input_column_to_key.find(input_col_idx);
		//! The sort key encoding for FLOAT/DOUBLE is not injective around zero (-0.0 and 0.0 encode
		//! identically, since they must compare equal), so re-decoding the key would turn -0.0 into 0.0.
		//! Route such columns through the payload instead, where the original bits are preserved.
		const bool key_encoding_is_lossy = TypeVisitor::Contains(input_col_type, LogicalTypeId::FLOAT) ||
		                                   TypeVisitor::Contains(input_col_type, LogicalTypeId::DOUBLE);
		if (it != input_column_to_key.end() && !key_encoding_is_lossy) {
			// Projected column also appears as a key, just reference it
			output_projection_columns.push_back({false, it->second, output_col_idx});
		} else {
			// Projected column does not appear as a key, add to payload layout
			output_projection_columns.push_back({true, payload_types.size(), output_col_idx});
			payload_types.push_back(input_col_type);
			input_projection_map.push_back(input_col_idx);
		}
	}
	payload_layout->Initialize(payload_types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);

	// Sort the output projection columns so we're gathering the columns in order
	std::sort(output_projection_columns.begin(), output_projection_columns.end(),
	          [](const SortProjectionColumn &lhs, const SortProjectionColumn &rhs) {
		          if (lhs.is_payload == rhs.is_payload) {
			          return lhs.layout_col_idx < rhs.layout_col_idx;
		          }
		          return lhs.is_payload < rhs.is_payload;
	          });

	// Finally, initialize the key layout (now that we know whether we have a payload)
	key_layout->Initialize(orders, create_sort_key->GetReturnType(), !payload_types.empty());
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class SortLocalSinkState : public LocalSinkState {
public:
	SortLocalSinkState(const Sort &sort, ClientContext &context)
	    : maximum_run_size(0), external(false), key_executor(context, *sort.create_sort_key) {
		key.Initialize(context, {sort.create_sort_key->GetReturnType()});
		payload.Initialize(context, sort.payload_layout->GetTypes());
	}

public:
	void InitializeSortedRun(const Sort &sort, ClientContext &context) {
		D_ASSERT(!sorted_run);
		sorted_run = make_uniq<SortedRun>(context, sort, false);
	}

public:
	//! The sorted run that we're appending to
	unique_ptr<SortedRun> sorted_run;
	//! The current maximum run size (in bytes, retrieved from global state)
	idx_t maximum_run_size;
	//! Whether this is an external sort (retrieved from global state)
	bool external;

	ExpressionExecutor key_executor;
	DataChunk key;
	DataChunk payload;
};

//! Physically reorders a run that was sorted in memory before the sort went external
class SortedRunMakeExternalTask : public BaseExecutorTask {
public:
	SortedRunMakeExternalTask(TaskExecutor &executor, SortedRun &sorted_run_p)
	    : BaseExecutorTask(executor), sorted_run(sorted_run_p) {
	}

	void ExecuteTask() override {
		sorted_run.MakeExternal();
	}

	string TaskType() const override {
		return "SortedRunMakeExternalTask";
	}

private:
	SortedRun &sorted_run;
};

class SortGlobalSinkState : public GlobalSinkState {
public:
	explicit SortGlobalSinkState(ClientContext &context)
	    : num_threads(TaskScheduler::GetScheduler(context).NumberOfThreads()),
	      temporary_memory_state(TemporaryMemoryManager::Get(context.GetContext()).Register(context.GetContext())),
	      sorted_tuples(0), sunk_tuples(0), external(Settings::Get<DebugForceExternalSetting>(context)), total_count(0),
	      partition_size(0) {
	}

public:
	void UpdateLocalState(SortLocalSinkState &lstate) const {
		lstate.maximum_run_size = temporary_memory_state->GetReservation() / num_threads;
		lstate.external = external;
	}

	void TryIncreaseReservation(ClientContext &context, SortLocalSinkState &lstate, bool is_index_sort,
	                            const unique_lock<mutex> &guard) {
		D_ASSERT(!external);

		// If we already got less than we requested last time, have to go external
		if (temporary_memory_state->GetReservation() < temporary_memory_state->GetRemainingSize()) {
			GoExternal(context);
			return;
		}

		// Double until it fits
		auto required = num_threads * lstate.sorted_run->SizeInBytesForSorting();
		if (is_index_sort) {
			required *= 4; // Index creation is pretty intense, so we are very conservative here
		}
		auto request = temporary_memory_state->GetRemainingSize() * 2;
		while (request < required) {
			request *= 2;
		}

		// Send the request
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), request);

		// If we got less than we required, we have to go external
		if (temporary_memory_state->GetReservation() < required) {
			GoExternal(context);
		}
	}

	//! Go external, reordering in parallel the runs that threads that finished early sorted in memory
	void GoExternal(ClientContext &context) {
		external = true;
		if (sorted_runs.empty()) {
			return;
		}
		TaskExecutor executor(context);
		vector<unique_ptr<BaseExecutorTask>> tasks;
		tasks.reserve(sorted_runs.size());
		for (auto &sorted_run : sorted_runs) {
			tasks.push_back(make_uniq<SortedRunMakeExternalTask>(executor, *sorted_run));
		}
		executor.ScheduleTasks(std::move(tasks));
		executor.WorkOnTasks();
	}

	void AddSortedRun(SortLocalSinkState &lstate) {
		unique_lock<mutex> guard(lock);
		if (external && !lstate.sorted_run->external) {
			// Reorder a run that was sorted in memory before the sort went external, without holding the lock
			guard.unlock();
			lstate.sorted_run->MakeExternal();
			guard.lock();
		}
		sorted_runs.push_back(std::move(lstate.sorted_run));
		sorted_tuples += sorted_runs.back()->Count();
	}

public:
	//! Total number of threads
	const idx_t num_threads;
	//! Temporary memory state for managing this sort's memory usage
	unique_ptr<TemporaryMemoryState> temporary_memory_state;
	//! Runs that have been sorted locally before being appended to this global state
	vector<unique_ptr<SortedRun>> sorted_runs;
	//! Sorted tuple count (for progress)
	atomic<idx_t> sorted_tuples;
	//! Sunk tuple count (for progress)
	atomic<idx_t> sunk_tuples;
	//! Keeps the sink progress monotonic
	MonotonicProgress sink_progress;

	//! Whether this is an external sort
	atomic<bool> external;

	//! Total count (for the source phase)
	idx_t total_count;
	//! Partition size (for the source phase)
	idx_t partition_size;
	//! Memory-bounded maximum concurrent merge threads (set only when merge thread throttling activates)
	optional_idx max_merge_threads;
};

unique_ptr<LocalSinkState> Sort::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<SortLocalSinkState>(*this, context.client);
}

unique_ptr<GlobalSinkState> Sort::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<SortGlobalSinkState>(context);
}

//! Returns true if the Sink call is done (either because run size is small or because run was finalized)
idx_t Sort::GetLocalSizeInBytes(LocalSinkState &lstate_p) const {
	auto &lstate = lstate_p.Cast<SortLocalSinkState>();
	return lstate.sorted_run ? lstate.sorted_run->SizeInBytesForSorting() : 0;
}

static bool TryFinishSink(SortGlobalSinkState &gstate, SortLocalSinkState &lstate, unique_lock<mutex> &guard) {
	// Check if we exceed the limit (sorting the run needs a merge buffer on top of the run itself)
	const auto sorted_run_size = lstate.sorted_run->SizeInBytesForSorting();
	if (sorted_run_size < lstate.maximum_run_size) {
		return true; // Sink is done
	}

	// Run size exceeds the limit. If external, the limit will never be updated, so we need to sort
	if (lstate.external) {
		// Finalize, i.e., sort, the run lock-free
		if (guard.owns_lock()) {
			guard.unlock();
		}
		lstate.sorted_run->Finalize(true);

		// Append to global state (grabs lock)
		gstate.AddSortedRun(lstate);
		return true; // Sink is done
	}

	return false; // Sink is not done yet
}

SinkResultType Sort::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	auto &lstate = input.local_state.Cast<SortLocalSinkState>();

	if (!lstate.sorted_run) {
		lstate.InitializeSortedRun(*this, context.client);
		gstate.UpdateLocalState(lstate);
	}

	// Sink data into sorted run
	lstate.key.Reset();
	lstate.payload.Reset();
	lstate.key_executor.Execute(chunk, lstate.key);
	lstate.payload.ReferenceColumns(chunk, input_projection_map);
	lstate.sorted_run->Sink(lstate.key, lstate.payload);
	gstate.sunk_tuples.fetch_add(chunk.size(), std::memory_order_relaxed);

	// Try to finish this call to Sink
	unique_lock<mutex> guard;
	if (TryFinishSink(gstate, lstate, guard)) {
		return SinkResultType::NEED_MORE_INPUT;
	}

	// Grab the lock, update the local state, and see if we can finish now
	guard = unique_lock<mutex>(gstate.lock);
	gstate.UpdateLocalState(lstate);
	if (TryFinishSink(gstate, lstate, guard)) {
		return SinkResultType::NEED_MORE_INPUT;
	}

	// Still no, this thread must try to increase the limit
	gstate.TryIncreaseReservation(context.client, lstate, is_index_sort, guard);
	gstate.UpdateLocalState(lstate);
	guard.unlock(); // Can unlock now, local state is definitely up-to-date

	// This can return false if we somehow still don't have enough memory
	// We'll likely run into an OOM exception
	TryFinishSink(gstate, lstate, guard);

	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType Sort::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	auto &lstate = input.local_state.Cast<SortLocalSinkState>();

	if (!lstate.sorted_run) {
		return SinkCombineResultType::FINISHED;
	}

	// Do the final local sort (lock-free)
	lstate.sorted_run->Finalize(gstate.external);

	// Append to global state (grabs lock)
	gstate.AddSortedRun(lstate);

	return SinkCombineResultType::FINISHED;
}

static idx_t ComputeMaxRunRowSize(const SortGlobalSinkState &gstate) {
	idx_t max_row_size = 0;
	for (const auto &run : gstate.sorted_runs) {
		auto row_size = run->key_data->GetMaxChunkPartRowSize();
		if (run->payload_data) {
			const auto payload_size = run->payload_data->GetMaxChunkPartRowSize();
			if (payload_size > NumericLimits<idx_t>::Maximum() - row_size) {
				return NumericLimits<idx_t>::Maximum();
			}
			row_size += payload_size;
		}
		max_row_size = MaxValue(max_row_size, row_size);
	}
	return max_row_size;
}

static idx_t EstimateMergePartitionBytes(const SortGlobalSinkState &gstate, idx_t partition_size, idx_t max_row_size) {
	if (partition_size == 0) {
		return 0;
	}
	const auto key_size = gstate.sorted_runs[0]->key_data->GetLayout().GetRowWidth();
	const auto buffer_keys = partition_size + SortMergeBuffer::MaximumKeyCount(partition_size);
	const auto key_buffer_size = key_size > NumericLimits<idx_t>::Maximum() / buffer_keys
	                                 ? NumericLimits<idx_t>::Maximum()
	                                 : buffer_keys * key_size;
	const auto row_bytes = max_row_size > NumericLimits<idx_t>::Maximum() / partition_size
	                           ? NumericLimits<idx_t>::Maximum()
	                           : partition_size * max_row_size;
	if (key_buffer_size > NumericLimits<idx_t>::Maximum() - row_bytes) {
		return NumericLimits<idx_t>::Maximum();
	}
	return key_buffer_size + row_bytes;
}

static idx_t EstimatePerRunPinBytes(const SortGlobalSinkState &gstate, idx_t block_alloc_size) {
	const auto &first_run = *gstate.sorted_runs[0];
	idx_t blocks_per_run = 1 + (!first_run.key_data->GetLayout().AllConstant() ? 1 : 0);
	if (first_run.payload_data) {
		blocks_per_run += 1 + (!first_run.payload_data->GetLayout().AllConstant() ? 1 : 0);
	}
	return blocks_per_run * block_alloc_size;
}

static idx_t EstimateRunPinOverhead(const SortGlobalSinkState &gstate, idx_t per_run_pin_bytes) {
	if (gstate.sorted_runs.size() <= 1) {
		return 0;
	}
	idx_t total = 0;
	for (const auto &run : gstate.sorted_runs) {
		const auto run_pin = MinValue(run->SizeInBytes(), per_run_pin_bytes);
		if (run_pin > NumericLimits<idx_t>::Maximum() - total) {
			return NumericLimits<idx_t>::Maximum();
		}
		total += run_pin;
	}
	return total;
}

static void ReduceRunsByMultiLevelMerge(const Sort &sort, ClientContext &context, SortGlobalSinkState &gstate,
                                        idx_t reservation, idx_t max_row_size, idx_t per_run_pin_bytes) {
	if (gstate.sorted_runs.size() <= 2) {
		return;
	}
	// Reserve one run's active append blocks for the materialized target alongside source runs.
	const auto half_reservation = reservation / 2;
	const auto available_for_sources = half_reservation > per_run_pin_bytes ? half_reservation - per_run_pin_bytes : 0;
	const auto max_fan_in = MaxValue<idx_t>(2, available_for_sources / MaxValue<idx_t>(per_run_pin_bytes, 1));
	if (gstate.sorted_runs.size() <= max_fan_in) {
		return;
	}

	auto estimate_inter_part_bytes = [&](idx_t part_size) -> idx_t {
		const auto src_bytes = EstimateMergePartitionBytes(gstate, part_size, max_row_size);
		const auto target_rows = MinValue<idx_t>(part_size, STANDARD_VECTOR_SIZE);
		const auto target_bytes = max_row_size > NumericLimits<idx_t>::Maximum() / target_rows
		                              ? NumericLimits<idx_t>::Maximum()
		                              : target_rows * max_row_size;
		if (src_bytes > NumericLimits<idx_t>::Maximum() - target_bytes) {
			return NumericLimits<idx_t>::Maximum();
		}
		return src_bytes + target_bytes;
	};

	idx_t inter_part_size = MinValue<idx_t>(gstate.total_count, DEFAULT_ROW_GROUP_SIZE);
	const auto inter_part_budget = reservation / 4;
	while (inter_part_size > STANDARD_VECTOR_SIZE && estimate_inter_part_bytes(inter_part_size) > inter_part_budget) {
		inter_part_size = MaxValue<idx_t>(STANDARD_VECTOR_SIZE,
		                                  ((inter_part_size / 2) / STANDARD_VECTOR_SIZE) * STANDARD_VECTOR_SIZE);
	}
	// When even a single vector partition exceeds inter_part_budget, skip multi-level merging only if direct merging
	// of all runs requires no more peak memory (e.g. few runs with very wide rows); otherwise collapse runs at
	// minimum partition size so total K-way pin footprint shrinks.
	const auto inter_part_bytes = estimate_inter_part_bytes(inter_part_size);
	if (inter_part_bytes > inter_part_budget) {
		const auto direct_part_bytes = EstimateMergePartitionBytes(gstate, inter_part_size, max_row_size);
		const auto direct_pin_bytes = EstimateRunPinOverhead(gstate, per_run_pin_bytes);
		const auto direct_total = direct_part_bytes > NumericLimits<idx_t>::Maximum() - direct_pin_bytes
		                              ? NumericLimits<idx_t>::Maximum()
		                              : direct_part_bytes + direct_pin_bytes;
		const auto safe_pin = MaxValue<idx_t>(per_run_pin_bytes, 1);
		const auto inter_pin_bytes = (max_fan_in + 1) > NumericLimits<idx_t>::Maximum() / safe_pin
		                                 ? NumericLimits<idx_t>::Maximum()
		                                 : (max_fan_in + 1) * per_run_pin_bytes;
		const auto inter_total = inter_part_bytes > NumericLimits<idx_t>::Maximum() - inter_pin_bytes
		                             ? NumericLimits<idx_t>::Maximum()
		                             : inter_part_bytes + inter_pin_bytes;
		if (inter_total >= direct_total) {
			return;
		}
	}

	while (gstate.sorted_runs.size() > max_fan_in) {
		context.FastInterruptCheck();
		// Merge smallest runs by byte size with short batch first (optimal k-ary Huffman merge order).
		std::sort(gstate.sorted_runs.begin(), gstate.sorted_runs.end(),
		          [](const unique_ptr<SortedRun> &lhs, const unique_ptr<SortedRun> &rhs) {
			          return lhs->SizeInBytes() < rhs->SizeInBytes();
		          });

		const auto excess = gstate.sorted_runs.size() - max_fan_in;
		const auto rem = excess % (max_fan_in - 1);
		const auto batch_size = rem == 0 ? max_fan_in : rem + 1;
		D_ASSERT(batch_size >= 2 && batch_size <= max_fan_in);

		vector<unique_ptr<SortedRun>> batch_runs;
		batch_runs.reserve(batch_size);
		for (idx_t i = 0; i < batch_size; i++) {
			batch_runs.push_back(std::move(gstate.sorted_runs[i]));
		}
		gstate.sorted_runs.erase(gstate.sorted_runs.begin(),
		                         gstate.sorted_runs.begin() + static_cast<std::ptrdiff_t>(batch_size));

		SortedRunMerger batch_merger(sort, std::move(batch_runs), inter_part_size, true, false);
		auto merged = batch_merger.MaterializeSingleSortedRun(context);
		// Release source runs synchronously so their blocks and temp space are freed before the next batch.
		batch_merger.sorted_runs.clear();

		if (merged && merged->Count() > 0) {
			gstate.sorted_runs.push_back(std::move(merged));
		}
	}
}

SinkFinalizeType Sort::Finalize(ClientContext &context, OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSinkState>();
	if (gstate.sorted_runs.empty()) {
		return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
	}

	idx_t maximum_run_count = 0;
	for (const auto &sorted_run : gstate.sorted_runs) {
		gstate.total_count += sorted_run->Count();
		maximum_run_count = MaxValue(maximum_run_count, sorted_run->Count());
	}
	if (ClientConfig::GetConfig(context).verify_parallelism) {
		gstate.partition_size = STANDARD_VECTOR_SIZE;
	} else {
		gstate.partition_size = MinValue<idx_t>(gstate.total_count, DEFAULT_ROW_GROUP_SIZE);
	}

	// Adapt external merge partition size both upward (to amortize boundary searches) and downward (to keep pinned
	// key/payload/merge-buffer footprint within per-worker budget), reduce excessive run counts via multi-level
	// intermediate merges, and cap concurrent merge threads when K-way run pinning still exceeds the budget.
	if (gstate.external && !is_index_sort && !ClientConfig::GetConfig(context).verify_parallelism) {
		gstate.temporary_memory_state->UpdateReservation(context.GetContext());
		const auto reservation = gstate.temporary_memory_state->GetReservation();
		const auto max_row_size = ComputeMaxRunRowSize(gstate);
		const auto block_alloc_size = BufferManager::GetBufferManager(context).GetBlockAllocSize();
		const auto per_run_pin_bytes = EstimatePerRunPinBytes(gstate, block_alloc_size);
		ReduceRunsByMultiLevelMerge(*this, context, gstate, reservation, max_row_size, per_run_pin_bytes);

		const auto run_pin_overhead = EstimateRunPinOverhead(gstate, per_run_pin_bytes);
		auto estimate_worker_bytes = [&](idx_t part_size) -> idx_t {
			const auto data_bytes = EstimateMergePartitionBytes(gstate, part_size, max_row_size);
			if (data_bytes > NumericLimits<idx_t>::Maximum() - run_pin_overhead) {
				return NumericLimits<idx_t>::Maximum();
			}
			return data_bytes + run_pin_overhead;
		};
		// Leave half the worker's reservation share for block rounding, iterator pins and output.
		const auto worker_budget = reservation / gstate.num_threads / 2;

		const auto larger_partition_size = gstate.partition_size * 4;
		if (gstate.total_count / gstate.num_threads >= larger_partition_size &&
		    estimate_worker_bytes(larger_partition_size) <= worker_budget) {
			gstate.partition_size = larger_partition_size;
		} else {
			while (gstate.partition_size > STANDARD_VECTOR_SIZE &&
			       estimate_worker_bytes(gstate.partition_size) > worker_budget) {
				gstate.partition_size = MaxValue<idx_t>(
				    STANDARD_VECTOR_SIZE,
				    ((gstate.partition_size / 2) / STANDARD_VECTOR_SIZE) * STANDARD_VECTOR_SIZE);
			}
			const auto min_worker_bytes = estimate_worker_bytes(gstate.partition_size);
			if (min_worker_bytes > worker_budget) {
				gstate.max_merge_threads = MaxValue<idx_t>(1, (reservation / 2) / min_worker_bytes);
			}
		}
	}

	return SinkFinalizeType::READY;
}

ProgressData Sort::GetSinkProgress(ClientContext &context, GlobalSinkState &gstate_p,
                                   const ProgressData source_progress) const {
	auto &gstate = gstate_p.Cast<SortGlobalSinkState>();
	return GetSinkProgress(source_progress, gstate.sorted_tuples, gstate.sunk_tuples, gstate.sink_progress);
}

idx_t Sort::GetSortedCount(GlobalSinkState &gstate) const {
	return gstate.Cast<SortGlobalSinkState>().sorted_tuples;
}

ProgressData Sort::GetSinkProgress(const ProgressData &source_progress, idx_t sorted_count, idx_t sunk_count,
                                   MonotonicProgress &monotonic_progress) {
	ProgressData res;
	res.total = source_progress.total;
	res.invalid = source_progress.invalid;
	if (source_progress.total <= 0) {
		return res;
	}
	const auto source_fraction = MinValue<double>(source_progress.done / source_progress.total, 1.0);
	// the total number of tuples is unknown - relate the sorted tuples to the tuples sunk so far
	double sorted_fraction;
	if (sunk_count == 0) {
		// there is nothing to sort if the source finished without producing any tuples
		sorted_fraction = source_fraction >= 1.0 ? 1.0 : 0.0;
	} else {
		sorted_fraction = MinValue<double>(static_cast<double>(sorted_count) / static_cast<double>(sunk_count), 1.0);
	}
	res.done = source_progress.total * source_fraction * (1.0 + sorted_fraction) / 2;
	// the sorted fraction drops when tuples are sunk faster than they are sorted
	return monotonic_progress.Update(res);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class SortGlobalSourceState : public GlobalSourceState {
public:
	SortGlobalSourceState(const Sort &sort, ClientContext &context, SortGlobalSinkState &sink_p)
	    : sink(sink_p), merger(sort, std::move(sink.sorted_runs), sink.partition_size, sink.external, false),
	      merger_global_state(merger.total_count == 0 ? nullptr : merger.GetGlobalSourceState(context)), registered(0) {
	}

public:
	idx_t MaxThreads() override {
		if (!merger_global_state) {
			return 1;
		}
		auto max_threads = merger_global_state->MaxThreads();
		if (sink.max_merge_threads.IsValid()) {
			max_threads = MinValue(max_threads, sink.max_merge_threads.GetIndex());
		}
		return max_threads;
	}

	void Destroy() {
		if (!merger_global_state) {
			return;
		}
		const lock_guard<mutex> guard {merger_global_state->lock};
		merger.sorted_runs.clear();
		sink.temporary_memory_state.reset();
	}

public:
	//! The global sink state
	SortGlobalSinkState &sink;
	//! Sorted run merger and associated global state
	SortedRunMerger merger;
	unique_ptr<GlobalSourceState> merger_global_state;
	//! How many local states have been registered
	atomic<idx_t> registered;

	//! Materialized column data (optional)
	unique_ptr<BatchedDataCollection> column_data;
};

class SortLocalSourceState : public LocalSourceState {
public:
	SortLocalSourceState(const Sort &sort, ExecutionContext &context, SortGlobalSourceState &gstate)
	    : merger_local_state(gstate.merger.total_count == 0
	                             ? nullptr
	                             : gstate.merger.GetLocalSourceState(context, *gstate.merger_global_state)) {
		gstate.registered++;
	}

public:
	unique_ptr<LocalSourceState> merger_local_state;
};

unique_ptr<LocalSourceState> Sort::GetLocalSourceState(ExecutionContext &context, GlobalSourceState &gstate) const {
	return make_uniq<SortLocalSourceState>(*this, context, gstate.Cast<SortGlobalSourceState>());
}

unique_ptr<GlobalSourceState> Sort::GetGlobalSourceState(ClientContext &context, GlobalSinkState &sink) const {
	return make_uniq<SortGlobalSourceState>(*this, context, sink.Cast<SortGlobalSinkState>());
}

SourceResultType Sort::GetData(ExecutionContext &context, DataChunk &chunk, OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	if (gstate.merger.total_count == 0) {
		return SourceResultType::FINISHED;
	}
	auto &lstate = input.local_state.Cast<SortLocalSourceState>();
	OperatorSourceInput merger_input {*gstate.merger_global_state, *lstate.merger_local_state, input.interrupt_state};
	const auto res = gstate.merger.GetData(context, chunk, merger_input);
	if (res == SourceResultType::FINISHED) {
		lstate.merger_local_state.reset();
		if (--gstate.registered == 0) {
			gstate.Destroy();
		}
	}
	return res;
}

ProgressData Sort::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<SortGlobalSourceState>();
	if (gstate.merger.total_count == 0) {
		return ProgressData {};
	}
	return gstate.merger.GetProgress(context, *gstate.merger_global_state);
}

OperatorPartitionData Sort::GetPartitionData(ExecutionContext &context, DataChunk &chunk, GlobalSourceState &gstate_p,
                                             LocalSourceState &lstate_p,
                                             const OperatorPartitionInfo &partition_info) const {
	auto &gstate = gstate_p.Cast<SortGlobalSourceState>();
	auto &lstate = lstate_p.Cast<SortLocalSourceState>();
	return gstate.merger.GetPartitionData(context, chunk, *gstate.merger_global_state, *lstate.merger_local_state,
	                                      partition_info);
}

//===--------------------------------------------------------------------===//
// Non-Standard Interface
//===--------------------------------------------------------------------===//
void Sort::SetExpectedSize(ClientContext &context, GlobalSinkState &gstate, idx_t count,
                           idx_t variable_data_size) const {
	auto &sink = gstate.Cast<SortGlobalSinkState>();
	D_ASSERT(sink.sunk_tuples == 0);
	// key and payload rows, variable-size data and merge buffer, as SizeInBytesForSorting measures them
	const auto key_width = key_layout->GetRowWidth();
	auto expected_size = count * (key_width + payload_layout->GetRowWidth()) + variable_data_size +
	                     SortMergeBuffer::MaximumSize(count, key_width);
	auto &state = *sink.temporary_memory_state;
	// only lower the reservation: a larger sort keeps the default minimum and grows on demand
	expected_size = MinValue(expected_size, state.GetMinimumReservation());
	if (expected_size == 0) {
		return;
	}
	state.SetRemainingSizeAndUpdateReservation(context.GetContext(), expected_size);
}

SourceResultType Sort::MaterializeColumnData(ExecutionContext &context, OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();

	// Derive output types
	vector<LogicalType> types;
	types.resize(output_projection_columns.size());
	for (auto &opc : output_projection_columns) {
		const auto &type = opc.is_payload
		                       ? payload_layout->GetTypes()[opc.layout_col_idx]
		                       : StructType::GetChildType(decode_sort_key->GetReturnType(), opc.layout_col_idx);
		types[opc.output_col_idx] = type;
	}

	// Initialize scan chunk
	DataChunk chunk;
	chunk.Initialize(context.client, types);

	// Initialize local output collection
	auto local_column_data =
	    make_uniq<BatchedDataCollection>(context.client, types, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);

	while (true) {
		// Check for interrupts since this could be a long-running task
		context.client.FastInterruptCheck();
		// Scan a chunk
		chunk.Reset();
		GetData(context, chunk, input);
		if (chunk.size() == 0) {
			break;
		}
		// Append to the output collection
		const auto batch_index =
		    GetPartitionData(context, chunk, input.global_state, input.local_state, OperatorPartitionInfo())
		        .batch_index;
		local_column_data->Append(chunk, batch_index);
	}

	// Merge into global output collection
	{
		const lock_guard<mutex> guard {gstate.lock};
		if (!gstate.column_data) {
			gstate.column_data = std::move(local_column_data);
		} else {
			gstate.column_data->Merge(*local_column_data);
		}
	}

	// Destroy local state before returning
	input.local_state.Cast<SortLocalSourceState>().merger_local_state.reset();

	// Return type indicates whether materialization is done
	if (gstate.merger.total_count == 0 || gstate.merger.IsFinished(*gstate.merger_global_state)) {
		// Destroy global state before returning
		gstate.Destroy();
		return SourceResultType::FINISHED;
	}
	return SourceResultType::HAVE_MORE_OUTPUT;
}

unique_ptr<ColumnDataCollection> Sort::GetColumnData(OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	const lock_guard<mutex> guard {gstate.lock};
	return gstate.column_data->FetchCollection();
}

SourceResultType Sort::MaterializeSortedRun(ExecutionContext &context, OperatorSourceInput &input) const {
	auto &gstate = input.global_state.Cast<SortGlobalSourceState>();
	if (gstate.merger.total_count == 0) {
		return SourceResultType::FINISHED;
	}
	auto &lstate = input.local_state.Cast<SortLocalSourceState>();
	OperatorSourceInput merger_input {*gstate.merger_global_state, *lstate.merger_local_state, input.interrupt_state};
	return gstate.merger.MaterializeSortedRun(context, merger_input);
}

unique_ptr<SortedRun> Sort::GetSortedRun(GlobalSourceState &global_state) {
	auto &gstate = global_state.Cast<SortGlobalSourceState>();
	if (gstate.merger.total_count == 0) {
		return nullptr;
	}
	return gstate.merger.GetSortedRun(*gstate.merger_global_state);
}

} // namespace duckdb
