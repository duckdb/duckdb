#include "duckdb/common/types/column/partitioned_column_data.hpp"

#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

PartitionedColumnData::PartitionedColumnData(PartitionedColumnDataType type_p, ClientContext &context_p,
                                             vector<LogicalType> types_p)
    : type(type_p), context(context_p), types(std::move(types_p)),
      allocators(make_shared_ptr<PartitionColumnDataAllocators>()) {
}

PartitionedColumnData::PartitionedColumnData(const PartitionedColumnData &other)
    : type(other.type), context(other.context), types(other.types), allocators(other.allocators) {
}

unique_ptr<PartitionedColumnData> PartitionedColumnData::CreateShared() {
	switch (type) {
	case PartitionedColumnDataType::RADIX:
		return make_uniq<RadixPartitionedColumnData>(Cast<RadixPartitionedColumnData>());
	default:
		throw NotImplementedException("CreateShared for this type of PartitionedColumnData");
	}
}

PartitionedColumnData::~PartitionedColumnData() {
}

void PartitionedColumnData::InitializeAppendState(PartitionedColumnDataAppendState &state) const {
	state.partition_sel.Initialize();
	InitializeAppendStateInternal(state);
}

void PartitionedColumnData::FlushPartitionBuffer(PartitionedColumnDataAppendState &state, idx_t partition_index) {
	if (partition_index >= state.partition_buffers.size() || !state.partition_buffers[partition_index]) {
		return;
	}
	auto &buffer = *state.partition_buffers[partition_index];
	if (buffer.size() == 0) {
		return;
	}
	buffered_rows -= buffer.size();
	partitions[partition_index]->Append(*state.partition_append_states[partition_index], buffer);
	buffer.Reset();
}

void PartitionedColumnData::FlushAppendState(PartitionedColumnDataAppendState &state) {
	for (idx_t i = 0; i < state.partition_buffers.size(); i++) {
		FlushPartitionBuffer(state, i);
	}
	D_ASSERT(buffered_rows == 0);
}

bool PartitionedColumnData::UseFixedSizeMap() const {
	return MaxPartitionIndex() < PartitionedTupleDataAppendState::MAP_THRESHOLD;
}

void PartitionedColumnData::Append(PartitionedColumnDataAppendState &state, DataChunk &input) {
	// Compute partition indices and store them in state.partition_indices
	ComputePartitionIndices(state, input);

	// Build the selection vector for the partitions
	BuildPartitionSel(state, input.size());

	// Early out: check if everything belongs to a single partition
	const auto partition_index = state.GetPartitionIndexIfSinglePartition(UseFixedSizeMap());
	if (partition_index.IsValid()) {
		// the rows its buffer holds came first
		FlushPartitionBuffer(state, partition_index.GetIndex());
		auto &partition = *partitions[partition_index.GetIndex()];
		auto &partition_append_state = *state.partition_append_states[partition_index.GetIndex()];
		partition.Append(partition_append_state, input);
		return;
	}

	if (UseFixedSizeMap()) {
		AppendInternal<true>(state, input);
	} else {
		AppendInternal<false>(state, input);
	}
}

void PartitionedColumnData::BuildPartitionSel(PartitionedColumnDataAppendState &state, const idx_t append_count) const {
	if (UseFixedSizeMap()) {
		BuildPartitionSel<true>(state, append_count);
	} else {
		BuildPartitionSel<false>(state, append_count);
	}
}

template <class MAP_TYPE>
MAP_TYPE &PartitionedColumnDataGetMap(PartitionedColumnDataAppendState &) {
	throw InternalException("Unknown MAP_TYPE for PartitionedTupleDataGetMap");
}

template <>
fixed_size_map_t<list_entry_t> &PartitionedColumnDataGetMap(PartitionedColumnDataAppendState &state) {
	return state.fixed_partition_entries;
}

template <>
perfect_map_t<list_entry_t> &PartitionedColumnDataGetMap(PartitionedColumnDataAppendState &state) {
	return state.partition_entries;
}

template <bool fixed>
void PartitionedColumnData::BuildPartitionSel(PartitionedColumnDataAppendState &state, const idx_t append_count) {
	using GETTER = TemplatedMapGetter<list_entry_t, fixed>;
	auto &partition_entries = state.GetMap<fixed>();
	partition_entries.clear();
	switch (state.partition_indices.GetVectorType()) {
	case VectorType::FLAT_VECTOR: {
		const auto partition_indices = FlatVector::GetData<idx_t>(state.partition_indices);
		for (idx_t i = 0; i < append_count; i++) {
			const auto &partition_index = partition_indices[i];
			auto partition_entry = partition_entries.find(partition_index);
			if (partition_entry == partition_entries.end()) {
				partition_entries[partition_index] = list_entry_t(0, 1);
			} else {
				GETTER::GetValue(partition_entry).length++;
			}
		}
		break;
	}
	case VectorType::CONSTANT_VECTOR:
		partition_entries[*ConstantVector::GetData<idx_t>(state.partition_indices)] = list_entry_t(0, append_count);
		break;
	default:
		throw InternalException("Unexpected VectorType in PartitionedTupleData::Append");
	}

	// Early out: check if everything belongs to a single partition
	if (partition_entries.size() == 1) {
		return;
	}

	// Compute offsets from the counts
	idx_t offset = 0;
	for (auto it = partition_entries.begin(); it != partition_entries.end(); ++it) {
		auto &partition_entry = GETTER::GetValue(it);
		partition_entry.offset = offset;
		offset += partition_entry.length;
	}

	// Now initialize a single selection vector that acts as a selection vector for every partition
	D_ASSERT(state.partition_indices.GetVectorType() == VectorType::FLAT_VECTOR);
	const auto partition_indices = FlatVector::GetData<idx_t>(state.partition_indices);
	auto &partition_sel = state.partition_sel;
	for (idx_t i = 0; i < append_count; i++) {
		const auto &partition_index = partition_indices[i];
		auto &partition_offset = partition_entries[partition_index].offset;
		partition_sel[partition_offset++] = UnsafeNumericCast<sel_t>(i);
	}
}

template <bool fixed>
void PartitionedColumnData::AppendInternal(PartitionedColumnDataAppendState &state, DataChunk &input) {
	using GETTER = TemplatedMapGetter<list_entry_t, fixed>;
	const auto &partition_entries = state.GetMap<fixed>();

	// buffer a partition's few rows, and any rows that fit while its buffer holds some
	const idx_t half_buffer = BufferSize() / 2;
	const idx_t small_rows = MinValue<idx_t>(SMALL_APPEND_ROWS, half_buffer);
	auto &targets = state.partition_targets;
	targets.clear();
	SelectionVector stretch;
	for (auto it = partition_entries.begin(); it != partition_entries.end(); ++it) {
		const auto partition_index = GETTER::GetKey(it);
		const auto &entry = GETTER::GetValue(it);
		if (state.partition_buffers.size() <= partition_index) {
			state.partition_buffers.resize(partition_index + 1);
		}
		auto &buffer = state.partition_buffers[partition_index];
		// BuildPartitionSel left the entry's offset at the end of its stretch
		const idx_t start = entry.offset - entry.length;
		const idx_t buffered = buffer ? buffer->size() : 0;
		if (entry.length < small_rows || (buffered > 0 && buffered + entry.length <= BufferSize())) {
			if (!buffer) {
				buffer = make_uniq<DataChunk>();
				buffer->Initialize(BufferAllocator::Get(context), types, BufferSize());
			}
			stretch.Initialize(state.partition_sel.data() + start, state.partition_sel.Capacity() - start);
			buffer->Append(input, stretch, entry.length);
			buffered_rows += entry.length;
			if (buffer->size() >= half_buffer) {
				FlushPartitionBuffer(state, partition_index);
			}
			continue;
		}
		FlushPartitionBuffer(state, partition_index);
		targets.push_back(
		    {*partitions[partition_index], *state.partition_append_states[partition_index], start, entry.offset});
	}
	ColumnDataCollection::AppendBatch(input, state.partition_sel, input.size(), targets);
}

void PartitionedColumnData::Combine(PartitionedColumnData &other) {
	if (other.buffered_rows != 0) {
		throw InternalException("PartitionedColumnData::Combine: rows are still buffered, call FlushAppendState first");
	}
	// Now combine the state's partitions into this
	lock_guard<mutex> guard(lock);

	if (partitions.empty()) {
		// This is the first merge, we just copy them over
		partitions = std::move(other.partitions);
	} else {
		D_ASSERT(partitions.size() == other.partitions.size());
		// Combine the append state's partitions into this PartitionedColumnData
		for (idx_t i = 0; i < other.partitions.size(); i++) {
			if (!other.partitions[i]) {
				continue;
			}
			if (!partitions[i]) {
				partitions[i] = std::move(other.partitions[i]);
			} else {
				partitions[i]->Combine(*other.partitions[i]);
			}
		}
	}
}

vector<unique_ptr<ColumnDataCollection>> &PartitionedColumnData::GetPartitions() {
	return partitions;
}

void PartitionedColumnData::CreateAllocator() {
	allocators->allocators.emplace_back(make_shared_ptr<ColumnDataAllocator>(BufferManager::GetBufferManager(context)));
	allocators->allocators.back()->MakeShared();
}

} // namespace duckdb
