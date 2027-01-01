#include "duckdb/common/types/row/partitioned_tuple_data.hpp"
#include "duckdb/main/client_context.hpp"

#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

PartitionedTupleData::PartitionedTupleData(PartitionedTupleDataType type_p, BufferManager &buffer_manager_p,
                                           shared_ptr<TupleDataLayout> &layout_ptr_p, MemoryTag tag_p,
                                           Context &context_p)
    : type(type_p), buffer_manager(buffer_manager_p), context(context_p),
      stl_allocator(make_shared_ptr<ArenaAllocator>(buffer_manager.GetBufferAllocator())), layout_ptr(layout_ptr_p),
      layout(*layout_ptr), tag(tag_p), count(0), data_size(0) {
}

PartitionedTupleData::PartitionedTupleData(PartitionedTupleData &other)
    : PartitionedTupleData(other.type, other.buffer_manager, other.layout_ptr, other.tag, other.context) {
}

PartitionedTupleData::~PartitionedTupleData() {
}

shared_ptr<TupleDataLayout> PartitionedTupleData::GetLayoutPtr() const {
	return layout_ptr;
}

const TupleDataLayout &PartitionedTupleData::GetLayout() const {
	return *layout_ptr;
}

PartitionedTupleDataType PartitionedTupleData::GetType() const {
	return type;
}

void PartitionedTupleData::InitializeAppendState(PartitionedTupleDataAppendState &state,
                                                 TupleDataPinProperties properties) const {
	state.Initialize(MaxPartitionIndex());

	InitializeAppendStateInternal(state, properties);
}

void PartitionedTupleData::InitializeAppendStateInternal(PartitionedTupleDataAppendState &state,
                                                         TupleDataPinProperties properties) const {
	// Init pin state per partition
	const auto num_partitions = partitions.size();
	state.partition_pin_states.reserve(num_partitions);
	for (idx_t i = 0; i < num_partitions; i++) {
		state.partition_pin_states.emplace_back();
		partitions[i]->InitializeAppend(state.partition_pin_states[i], properties);
	}

	// Init single chunk state
	auto column_count = layout.ColumnCount();
	vector<column_t> column_ids;
	column_ids.reserve(column_count);
	for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
		column_ids.emplace_back(col_idx);
	}
	partitions[0]->InitializeChunkState(state.chunk_state, std::move(column_ids));
}

void PartitionedTupleData::ResetAppendState(PartitionedTupleDataAppendState &state,
                                            TupleDataPinProperties properties) const {
	state.Initialize(MaxPartitionIndex());

	const auto num_partitions = partitions.size();
	if (state.partition_pin_states.size() != num_partitions) {
		state.partition_pin_states.clear();
		state.partition_pin_states.reserve(num_partitions);
		for (idx_t i = 0; i < num_partitions; i++) {
			state.partition_pin_states.emplace_back();
		}
	}
	for (idx_t i = 0; i < num_partitions; i++) {
		auto &pin_state = state.partition_pin_states[i];
		pin_state.row_handles.clear();
		pin_state.heap_handles.clear();
		partitions[i]->InitializeAppend(pin_state, properties);
	}

	if (state.chunk_state.column_ids.empty()) {
		auto column_count = layout.ColumnCount();
		vector<column_t> column_ids;
		column_ids.reserve(column_count);
		for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
			column_ids.emplace_back(col_idx);
		}
		partitions[0]->InitializeChunkState(state.chunk_state, std::move(column_ids));
	}
	state.chunk_state.chunk_lock = nullptr;
	state.chunk_state.chunk_parts.clear();
	state.chunk_state.chunk_part_indices.clear();
}

void PartitionedTupleData::Append(PartitionedTupleDataAppendState &state, DataChunk &input,
                                  const SelectionVector &append_sel, const idx_t append_count) {
	TupleDataCollection::ToUnifiedFormat(state.chunk_state, input);
	AppendUnified(state, input, append_sel, append_count);
}

bool PartitionedTupleData::UseFixedSizeMap() const {
	return MaxPartitionIndex() < PartitionSelectionState::MAP_THRESHOLD;
}

void PartitionedTupleData::AppendUnified(PartitionedTupleDataAppendState &state, DataChunk &input,
                                         const SelectionVector &append_sel, const idx_t append_count) {
	const idx_t actual_append_count = append_count == DConstants::INVALID_INDEX ? input.size() : append_count;
	if (actual_append_count == 0) {
		return;
	}
	const auto max_partition_idx = MaxPartitionIndex();
	const auto use_fixed_size_map = max_partition_idx < PartitionSelectionState::MAP_THRESHOLD;

	// Compute partition indices and store them in state.partition_indices
	if (max_partition_idx > 0) {
		state.EnsurePartitionIndices();
		ComputePartitionIndices(state, input, append_sel, actual_append_count);
	}

	// Build the selection vector for the partitions
	state.Build(append_sel, actual_append_count, max_partition_idx);

	// Early out: check if everything belongs to a single partition
	const auto partition_index = state.GetPartitionIndexIfSinglePartition(use_fixed_size_map);
	if (partition_index.IsValid()) {
		auto &partition = *partitions[partition_index.GetIndex()];
		auto &partition_pin_state = state.partition_pin_states[partition_index.GetIndex()];

		const auto size_before = partition.data_size;
		partition.AppendUnified(partition_pin_state, state.chunk_state, input, append_sel, actual_append_count);
		data_size += partition.data_size - size_before;
	} else {
		// Compute the heap sizes for the whole chunk
		if (!layout.AllConstant()) {
			TupleDataCollection::ComputeHeapSizes(state.chunk_state, input, state.partition_sel, actual_append_count);
		}

		// Build the buffer space
		BuildBufferSpace(state);

		// Now scatter everything in one go
		partitions[0]->Scatter(state.chunk_state, input, state.partition_sel, actual_append_count);
	}

	count += actual_append_count;
	Verify();
}

void PartitionedTupleData::Append(PartitionedTupleDataAppendState &state, TupleDataChunkState &input,
                                  const idx_t append_count, const SelectionVector &append_sel) {
	if (append_count == 0) {
		return;
	}
	const auto max_partition_idx = MaxPartitionIndex();
	const auto use_fixed_size_map = max_partition_idx < PartitionSelectionState::MAP_THRESHOLD;

	// Compute partition indices and store them in state.partition_indices
	if (max_partition_idx > 0) {
		state.EnsurePartitionIndices();
		ComputePartitionIndices(input.row_locations, append_count, state.partition_indices, state.utility_vector,
		                        append_sel);
	}

	// Build the selection vector for the partitions
	state.Build(append_sel, append_count, max_partition_idx);

	// Early out: check if everything belongs to a single partition
	auto partition_index = state.GetPartitionIndexIfSinglePartition(use_fixed_size_map);
	if (partition_index.IsValid()) {
		auto &partition = *partitions[partition_index.GetIndex()];
		auto &partition_pin_state = state.partition_pin_states[partition_index.GetIndex()];

		if (!layout.AllConstant()) {
			VectorOperations::Copy(input.heap_sizes, state.chunk_state.EnsureHeapSizes(), append_sel,
			                       input.heap_sizes.size(), 0, 0, append_count);
		}

		const auto size_before = partition.data_size;
		partition.Build(partition_pin_state, state.chunk_state, 0, append_count);
		data_size += partition.data_size - size_before;

		partition.CopyRows(state.chunk_state, input, append_sel, append_count);
	} else {
		// Build the buffer space
		if (!layout.AllConstant()) {
			VectorOperations::Copy(input.heap_sizes, state.chunk_state.EnsureHeapSizes(), state.partition_sel,
			                       input.heap_sizes.size(), 0, 0, append_count);
		}
		BuildBufferSpace(state);

		// Copy the rows
		partitions[0]->CopyRows(state.chunk_state, input, state.partition_sel, append_count);
	}

	count += append_count;
	Verify();
}

void PartitionedTupleData::BuildBufferSpace(PartitionedTupleDataAppendState &state) {
	if (UseFixedSizeMap()) {
		BuildBufferSpace<true>(state);
	} else {
		BuildBufferSpace<false>(state);
	}
}

template <bool FIXED>
void PartitionedTupleData::BuildBufferSpace(PartitionedTupleDataAppendState &state) {
	using GETTER = TemplatedMapGetter<list_entry_t, FIXED>;
	const auto &partition_entries = state.GetMap<FIXED>();
	for (auto it = partition_entries.begin(); it != partition_entries.end(); ++it) {
		const auto &partition_index = GETTER::GetKey(it);

		// Partition, pin state for this partition index
		auto &partition = *partitions[partition_index];
		auto &partition_pin_state = state.partition_pin_states[partition_index];

		// Length and offset for this partition
		const auto &partition_entry = GETTER::GetValue(it);
		const auto &partition_length = partition_entry.length;
		const auto partition_offset = partition_entry.offset;

		// Build out the buffer space for this partition
		const auto size_before = partition.data_size;
		partition.Build(partition_pin_state, state.chunk_state, partition_offset, partition_length);
		data_size += partition.data_size - size_before;
	}
}

void PartitionedTupleData::FlushAppendState(PartitionedTupleDataAppendState &state) {
	for (idx_t partition_index = 0; partition_index < partitions.size(); partition_index++) {
		auto &partition = *partitions[partition_index];
		auto &partition_pin_state = state.partition_pin_states[partition_index];
		partition.FinalizePinState(partition_pin_state);
	}
}

void PartitionedTupleData::Combine(PartitionedTupleData &other) {
	if (other.Count() == 0) {
		return;
	}

	// Now combine the state's partitions into this
	lock_guard<mutex> guard(lock);
	if (partitions.empty()) {
		// This is the first merge, we just copy them over
		partitions = std::move(other.partitions);
	} else {
		D_ASSERT(partitions.size() == other.partitions.size());
		// Combine the append state's partitions into this PartitionedTupleData
		for (idx_t i = 0; i < other.partitions.size(); i++) {
			partitions[i]->Combine(*other.partitions[i]);
		}
	}
	this->count += other.count;
	this->data_size += other.data_size;
	Verify();
}

void PartitionedTupleData::Reset() {
	for (auto &partition : partitions) {
		partition->Reset();
	}
	this->count = 0;
	this->data_size = 0;
	Verify();
}

void PartitionedTupleData::Repartition(ClientContext &context, PartitionedTupleData &new_partitioned_data,
                                       optional_ptr<PartitionedTupleDataRepartitionKeyTracker> key_tracker) {
	D_ASSERT(layout.GetTypes() == new_partitioned_data.layout.GetTypes());

	if (partitions.size() == new_partitioned_data.partitions.size()) {
		new_partitioned_data.Combine(*this);
		return;
	}

	// Repartitioning only ever goes to more partitions - fewer would underflow the partition math and index
	// out of bounds, so throw instead of corrupting memory.
	if (partitions.size() > new_partitioned_data.partitions.size()) {
		throw InternalException("PartitionedTupleData::Repartition into fewer partitions (%llu -> %llu)",
		                        partitions.size(), new_partitioned_data.partitions.size());
	}

	PartitionedTupleDataAppendState append_state;
	new_partitioned_data.InitializeAppendState(append_state);

	for (idx_t partition_idx = 0; partition_idx < partitions.size(); partition_idx++) {
		auto &partition = *partitions[partition_idx];

		if (partition.Count() > 0) {
			TupleDataChunkIterator iterator(partition, TupleDataPinProperties::DESTROY_AFTER_DONE, true);
			auto &chunk_state = iterator.GetChunkState();
			do {
				// Check for interrupts with each chunk
				context.FastInterruptCheck();
				const auto count = iterator.GetCurrentChunkCount();
				new_partitioned_data.Append(append_state, chunk_state, count);
				if (key_tracker) {
					key_tracker->RepartitionChunk(partition, chunk_state, append_state, count);
				}
			} while (iterator.Next());

			RepartitionFinalizeStates(*this, new_partitioned_data, append_state, partition_idx);
		}
		partitions[partition_idx]->Reset();
	}
	new_partitioned_data.FlushAppendState(append_state);

	count = 0;
	data_size = 0;

	Verify();
}

void PartitionedTupleData::Unpin() {
	for (auto &partition : partitions) {
		partition->Unpin();
	}
}

unsafe_vector<unique_ptr<TupleDataCollection>> &PartitionedTupleData::GetPartitions() {
	return partitions;
}

unique_ptr<TupleDataCollection> PartitionedTupleData::GetUnpartitioned() {
	auto data_collection = std::move(partitions[0]);
	partitions[0] = make_uniq<TupleDataCollection>(buffer_manager, layout_ptr, tag, nullptr, context);

	for (idx_t i = 1; i < partitions.size(); i++) {
		data_collection->Combine(*partitions[i]);
	}
	count = 0;
	data_size = 0;

	data_collection->Verify();
	Verify();

	return data_collection;
}

idx_t PartitionedTupleData::Count() const {
	return count;
}

idx_t PartitionedTupleData::SizeInBytes() const {
	return data_size + stl_allocator->AllocationSize();
}

idx_t PartitionedTupleData::GetAllocatedSizeInBytes() const {
	idx_t result = stl_allocator->AllocationSize();
	for (const auto &partition : partitions) {
		result += partition->GetBlockAllocationSize();
	}
	return result;
}

idx_t PartitionedTupleData::PartitionCount() const {
	return partitions.size();
}

void PartitionedTupleData::GetSizesAndCounts(vector<idx_t> &partition_sizes, vector<idx_t> &partition_counts) const {
	D_ASSERT(partition_sizes.size() == PartitionCount());
	D_ASSERT(partition_sizes.size() == partition_counts.size());
	for (idx_t i = 0; i < PartitionCount(); i++) {
		auto &partition = *partitions[i];
		partition_sizes[i] += partition.SizeInBytes();
		partition_counts[i] += partition.Count();
	}
}

void PartitionedTupleData::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
	idx_t total_count = 0;
	idx_t total_size = 0;
	for (auto &partition : partitions) {
		partition->Verify();
		total_count += partition->Count();
		total_size += partition->data_size;
	}
	D_ASSERT(total_count == this->count);
	D_ASSERT(total_size == this->data_size);
#endif
}

// LCOV_EXCL_START
string PartitionedTupleData::ToString() {
	string result =
	    StringUtil::Format("PartitionedTupleData - [%llu Partitions, %llu Rows]\n", partitions.size(), Count());
	for (idx_t partition_idx = 0; partition_idx < partitions.size(); partition_idx++) {
		result += StringUtil::Format("Partition %llu: ", partition_idx) + partitions[partition_idx]->ToString();
	}
	return result;
}

void PartitionedTupleData::Print() {
	Printer::Print(ToString());
}
// LCOV_EXCL_STOP

} // namespace duckdb
