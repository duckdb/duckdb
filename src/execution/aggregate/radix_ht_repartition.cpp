#include "duckdb/execution/aggregate/aggregate_data.hpp"
#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"

#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//! Groups a chunk's row indices into contiguous child selections for one radix split.
class AggregatePartitionSelection {
public:
	AggregatePartitionSelection(idx_t old_bits, idx_t new_bits);

public:
	//! Build and read the contiguous selection for each child partition.
	void Build(const Vector &hashes, idx_t count, idx_t partition_index);
	SelectionVector GetSelection(idx_t child);
	idx_t Count(idx_t child) const;

private:
	//! Target width and row selections grouped by child.
	const idx_t new_bits;
	SelectionVector selection;

	//! Prefix offsets and write positions within the selection.
	vector<idx_t> offsets;
	vector<idx_t> positions;
};

AggregatePartitionSelection::AggregatePartitionSelection(idx_t old_bits, idx_t new_bits_p)
    : new_bits(new_bits_p), selection(STANDARD_VECTOR_SIZE),
      offsets(RadixPartitioning::NumberOfPartitions(new_bits - old_bits) + 1), positions(offsets.size() - 1) {
}

void AggregatePartitionSelection::Build(const Vector &hashes, idx_t count, idx_t partition_index) {
	const auto fanout = positions.size();
	const auto values = hashes.Values<hash_t>();
	std::fill(offsets.begin(), offsets.end(), 0);
	for (idx_t i = 0; i < count; i++) {
		const auto target = RadixPartitioning::ApplyMask(values[i].GetValue(), new_bits);
		D_ASSERT(target / fanout == partition_index);
		offsets[target % fanout + 1]++;
	}
	for (idx_t child = 0; child < fanout; child++) {
		offsets[child + 1] += offsets[child];
		positions[child] = offsets[child];
	}
	for (idx_t i = 0; i < count; i++) {
		const auto child = RadixPartitioning::ApplyMask(values[i].GetValue(), new_bits) % fanout;
		selection.set_index(positions[child]++, i);
	}
}

idx_t AggregatePartitionSelection::Count(idx_t child) const {
	return offsets[child + 1] - offsets[child];
}

SelectionVector AggregatePartitionSelection::GetSelection(idx_t child) {
	return SelectionVector(selection.data() + offsets[child], Count(child));
}

vector<unique_ptr<AggregateData>> AggregateData::Repartition(ClientContext &context, idx_t radix_bits,
                                                             idx_t partition_index, idx_t new_radix_bits) {
	D_ASSERT(retired_chunks == 0);
	D_ASSERT(new_radix_bits > radix_bits && new_radix_bits <= RadixPartitioning::MAX_RADIX_BITS);
	const auto fanout = RadixPartitioning::NumberOfPartitions(new_radix_bits - radix_bits);
	auto metadata_allocator =
	    make_shared_ptr<ArenaAllocator>(BufferManager::GetBufferManager(context).GetBufferAllocator());
	vector<unique_ptr<AggregateData>> result;
	vector<unique_ptr<TupleDataCollection>> staging;
	vector<unique_ptr<TupleDataAppendState>> append_states;
	for (idx_t i = 0; i < fanout; i++) {
		result.push_back(make_uniq<AggregateData>(allocators));
		staging.push_back(make_uniq<TupleDataCollection>(BufferManager::GetBufferManager(context), rows->GetLayoutPtr(),
		                                                 MemoryTag::HASH_TABLE, metadata_allocator, context));
		staging.back()->SetPartitionIndex(partition_index * fanout + i);
		append_states.push_back(make_uniq<TupleDataAppendState>());
		staging.back()->InitializeAppend(*append_states.back());
	}

	Vector hashes(LogicalType::HASH);
	AggregatePartitionSelection selection(radix_bits, new_radix_bits);
	// Destructor-free inputs can release each source block as the scan advances.
	auto consumed_rows = rows->GetLayout().HasDestructor() ? nullptr : std::move(rows);
	auto &source = consumed_rows ? *consumed_rows : *rows;
	if (source.Count()) {
		const auto pin_properties =
		    consumed_rows ? TupleDataPinProperties::DESTROY_AFTER_DONE : TupleDataPinProperties::UNPIN_AFTER_DONE;
		TupleDataChunkIterator iterator(source, pin_properties, true);
		do {
			context.FastInterruptCheck();
			auto &input = iterator.GetChunkState();
			const auto count = iterator.GetCurrentChunkCount();
			source.Gather(input.row_locations, *FlatVector::IncrementalSelectionVector(), count,
			              source.GetLayout().ColumnCount() - 1, hashes, *FlatVector::IncrementalSelectionVector(),
			              nullptr);
			selection.Build(hashes, count, partition_index);
			for (idx_t child = 0; child < fanout; child++) {
				const auto selected = selection.Count(child);
				if (!selected) {
					continue;
				}
				auto selected_rows = selection.GetSelection(child);
				auto &append = *append_states[child];
				if (!source.GetLayout().AllConstant()) {
					VectorOperations::Copy(input.heap_sizes, append.chunk_state.heap_sizes, selected_rows,
					                       input.heap_sizes.size(), 0, 0, selected);
				}
				staging[child]->Build(append.pin_state, append.chunk_state, 0, selected);
				staging[child]->CopyRows(append.chunk_state, input, selected_rows, selected);
			}
		} while (iterator.Next());
	}
	for (idx_t i = 0; i < fanout; i++) {
		staging[i]->FinalizePinState(append_states[i]->pin_state);
	}
	// All throwing work is complete. The children now inherit the destruction obligation.
	for (idx_t i = 0; i < fanout; i++) {
		result[i]->TakeRows(std::move(staging[i]));
	}
	ReleaseRows();
	return result;
}

struct AggregateRepartitionWork {
public:
	//! Largest input chunk that one task must hold while copying.
	idx_t MaximumChunkSize() const {
		idx_t size = 0;
		if (native) {
			TupleDataChunkCursor cursor(native->Rows());
			while (cursor.Next()) {
				size = MaxValue(size, cursor.HeapSize() + cursor.Count() * native->Rows().GetLayout().GetRowWidth());
			}
		} else {
			ColumnDataChunkCursor cursor(*columns);
			while (cursor.Next()) {
				size = MaxValue(size, cursor.AllocationSize());
			}
		}
		return size;
	}

public:
	//! Actual input width and partition index.
	idx_t radix_bits;
	idx_t partition_index;

	//! Exclusive native rows or columnar data to partition by the stored hash.
	unique_ptr<AggregateData> native;
	unique_ptr<ColumnDataCollection> columns;
	bool raw;
	unsafe_vector<idx_t> filter;
};

static vector<unique_ptr<ColumnDataCollection>> SplitColumnData(ClientContext &context, ColumnDataCollection &source,
                                                                idx_t hash_column, idx_t old_bits,
                                                                idx_t partition_index, idx_t new_bits) {
	const auto fanout = RadixPartitioning::NumberOfPartitions(new_bits - old_bits);
	vector<unique_ptr<ColumnDataCollection>> result(fanout);
	DataChunk chunk;
	source.InitializeScanChunk(chunk);
	ColumnDataAppendState append_state;
	ColumnDataScanState state;
	source.InitializeScan(state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
	AggregatePartitionSelection selection(old_bits, new_bits);
	while (source.Scan(state, chunk)) {
		context.FastInterruptCheck();
		selection.Build(chunk.data[hash_column], chunk.size(), partition_index);
		for (idx_t child = 0; child < fanout; child++) {
			const auto count = selection.Count(child);
			if (!count) {
				continue;
			}
			if (!result[child]) {
				result[child] =
				    make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), source.Types());
			}
			auto selected_rows = selection.GetSelection(child);
			result[child]->InitializeAppend(append_state);
			result[child]->Append(append_state, chunk, selected_rows, count);
			append_state.current_chunk_state.handles.clear();
		}
	}
	return result;
}

struct AggregateRepartitionState {
public:
	AggregateRepartitionState(ClientContext &context_p, idx_t target_bits_p, idx_t pass_bits_p, idx_t hash_column_p,
	                          vector<AggregateRepartitionWork> &work_p, RadixHTContribution &output_p)
	    : context(context_p), target_bits(target_bits_p), pass_bits(pass_bits_p), hash_column(hash_column_p),
	      work(work_p), output(output_p) {
	}

public:
	//! Split one exclusive input and publish its owned children.
	void Execute(idx_t index) {
		D_ASSERT(index < work.size());
		auto &input = work[index];
		const auto bits = MinValue(target_bits, input.radix_bits + pass_bits);
		const auto fanout = RadixPartitioning::NumberOfPartitions(bits - input.radix_bits);
		if (input.native) {
			auto children = input.native->Repartition(context, input.radix_bits, input.partition_index, bits);
			input.native.reset();
			const annotated_lock_guard<annotated_mutex> guard {lock};
			for (idx_t child = 0; child < fanout; child++) {
				if (children[child]->Rows().Count()) {
					output.native[bits][input.partition_index * fanout + child].push_back(std::move(children[child]));
				}
			}
		} else {
			auto children =
			    SplitColumnData(context, *input.columns, hash_column, input.radix_bits, input.partition_index, bits);
			input.columns.reset();
			const annotated_lock_guard<annotated_mutex> guard {lock};
			for (idx_t child = 0; child < fanout; child++) {
				if (!children[child]) {
					continue;
				}
				const auto target = input.partition_index * fanout + child;
				if (input.raw) {
					output.raw[bits][target].push_back({input.filter, std::move(children[child])});
				} else {
					output.exported[bits][target].push_back(std::move(children[child]));
				}
			}
		}
	}

public:
	//! Immutable parameters for this partitioning pass.
	ClientContext &context;
	const idx_t target_bits;
	const idx_t pass_bits;
	const idx_t hash_column;

	//! Exclusive inputs, shared output and successor scheduling.
	vector<AggregateRepartitionWork> &work;
	RadixHTContribution &output;
	atomic<idx_t> next {0};
	//! Protects publication into the shared output buckets.
	annotated_mutex lock;
};

class AggregateRepartitionTask : public BaseExecutorTask {
public:
	AggregateRepartitionTask(TaskExecutor &executor, AggregateRepartitionState &state_p, idx_t index_p)
	    : BaseExecutorTask(executor), state(state_p), index(index_p) {
	}

public:
	//! Complete one input and schedule at most one successor.
	void ExecuteTask() override {
		state.Execute(index);
		const auto next = state.next++;
		if (next < state.work.size()) {
			executor.ScheduleTask(make_uniq<AggregateRepartitionTask>(executor, state, next));
		}
	}
	string TaskType() const override {
		return "AggregateRepartitionTask";
	}

private:
	//! Shared pass state and the input assigned to this task.
	AggregateRepartitionState &state;
	const idx_t index;
};

void RadixHTGlobalSinkState::Repartition(idx_t target_bits) {
	while (true) {
		context.FastInterruptCheck();
		vector<AggregateRepartitionWork> work;
		for (auto &contribution : contributions) {
			for (idx_t bits = 0; bits < target_bits; bits++) {
				auto &native = contribution->native[bits];
				for (idx_t i = 0; i < native.size(); i++) {
					for (auto &input : native[i]) {
						work.push_back({bits, i, std::move(input), nullptr, false, {}});
					}
				}
				native.clear();
				auto &exported = contribution->exported[bits];
				for (idx_t i = 0; i < exported.size(); i++) {
					for (auto &input : exported[i]) {
						work.push_back({bits, i, nullptr, std::move(input), false, {}});
					}
				}
				exported.clear();
				auto &raw = contribution->raw[bits];
				for (idx_t i = 0; i < raw.size(); i++) {
					for (auto &input : raw[i]) {
						work.push_back({bits, i, nullptr, std::move(input.data), true, std::move(input.filter)});
					}
				}
				raw.clear();
			}
		}
		if (work.empty()) {
			return;
		}
		idx_t maximum_chunk = 0;
		idx_t maximum_columns = radix_ht.GetLayout().ColumnCount();
		idx_t maximum_delta = 0;
		idx_t rows = 0;
		for (auto &input : work) {
			maximum_chunk = MaxValue(maximum_chunk, input.MaximumChunkSize());
			maximum_delta = MaxValue(maximum_delta, target_bits - input.radix_bits);
			rows += input.native ? input.native->Rows().Count() : input.columns->Count();
			if (input.raw) {
				maximum_columns = MaxValue(maximum_columns, input.columns->ColumnCount());
			}
		}
		const auto vector_state_size = STANDARD_VECTOR_SIZE * (128 + 16 * maximum_columns);
		const auto retained = retained_arena_size.load();
		auto &memory = *temporary_memory_state;
		const auto available = [&] {
			const auto grant =
			    MinValue(memory.GetReservation(), BufferManager::GetBufferManager(context).GetOperatorMemoryLimit());
			return RadixHTConfig::UsableMemory(grant - MinValue(grant, retained));
		};
		const auto task_bytes = [&](idx_t bits) {
			// Source pins and copied vectors, child row/heap buffers, and private append/selection buffers.
			const auto fanout = RadixPartitioning::NumberOfPartitions(bits);
			return 2 * maximum_chunk + (2 + 2 * fanout) * block_alloc_size + (1 + fanout) * vector_state_size;
		};
		const auto desired_workers =
		    rows < idx_t(8) * STANDARD_VECTOR_SIZE ? 1 : MinValue<idx_t>(work.size(), number_of_threads);
		idx_t pass_bits = maximum_delta;
		while (pass_bits > 1 && task_bytes(pass_bits) > available() / desired_workers) {
			pass_bits--;
		}
		const auto per_task = task_bytes(pass_bits);
		const auto reservation_per_task = RadixHTConfig::RequiredReservation(per_task);
		memory.SetMinimumReservation(retained + reservation_per_task);
		memory.SetRemainingSizeAndUpdateReservation(context.GetContext(),
		                                            retained + desired_workers * reservation_per_task);
		// Use the reservation to bound concurrent repartition tasks.
		const auto workers = MaxValue<idx_t>(1, MinValue<idx_t>(desired_workers, available() / per_task));
		auto output = make_uniq<RadixHTContribution>();
		for (auto &input : work) {
			const auto bits = MinValue(target_bits, input.radix_bits + pass_bits);
			if (input.native && output->native[bits].empty()) {
				output->native[bits].resize(RadixPartitioning::NumberOfPartitions(bits));
			} else if (input.raw && output->raw[bits].empty()) {
				output->raw[bits].resize(RadixPartitioning::NumberOfPartitions(bits));
			} else if (input.columns && !input.raw && output->exported[bits].empty()) {
				output->exported[bits].resize(RadixPartitioning::NumberOfPartitions(bits));
			}
		}
		AggregateRepartitionState state {context, target_bits, pass_bits, radix_ht.GetLayout().ColumnCount() - 1,
		                                 work,    *output};
		if (workers == 1) {
			for (idx_t i = 0; i < work.size(); i++) {
				state.Execute(i);
			}
		} else {
			TaskExecutor executor(context);
			state.next = workers;
			for (idx_t i = 0; i < workers; i++) {
				executor.ScheduleTask(make_uniq<AggregateRepartitionTask>(executor, state, i));
			}
			executor.WorkOnTasks();
		}
		contributions.push_back(std::move(output));
	}
}

} // namespace duckdb
