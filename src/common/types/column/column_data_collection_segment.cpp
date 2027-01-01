#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "duckdb/common/vector/shared_child_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/types/column/column_data_collection_segment.hpp"

#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

static idx_t UsedBytes(const map<idx_t, idx_t> &segments_by_used) {
	return segments_by_used.empty() ? 0 : segments_by_used.rbegin()->first;
}

void ColumnDataSharedChildAccounting::SetUsed(Entry &entry, idx_t previous_used) {
	used_size = used_size - previous_used + UsedBytes(entry.segments_by_used);
}

void ColumnDataSharedChildAccounting::AddReference(idx_t id, idx_t size, idx_t used) {
	auto inserted = entries.emplace(id, Entry {size, {}});
	auto &entry = inserted.first->second;
	if (inserted.second) {
		allocation_size += size;
	}
	const auto previous_used = UsedBytes(entry.segments_by_used);
	entry.segments_by_used[used]++;
	SetUsed(entry, previous_used);
}

void ColumnDataSharedChildAccounting::UpdateUsed(idx_t id, idx_t previous, idx_t used) {
	auto &entry = entries.find(id)->second;
	const auto previous_used = UsedBytes(entry.segments_by_used);
	auto count = entry.segments_by_used.find(previous);
	D_ASSERT(count != entry.segments_by_used.end());
	if (--count->second == 0) {
		entry.segments_by_used.erase(count);
	}
	entry.segments_by_used[used]++;
	SetUsed(entry, previous_used);
}

void ColumnDataSharedChildAccounting::RemoveReference(idx_t id, idx_t used) {
	auto it = entries.find(id);
	D_ASSERT(it != entries.end());
	auto &entry = it->second;
	const auto previous_used = UsedBytes(entry.segments_by_used);
	auto count = entry.segments_by_used.find(used);
	D_ASSERT(count != entry.segments_by_used.end());
	if (--count->second == 0) {
		entry.segments_by_used.erase(count);
	}
	// the used size drops to the longest prefix the remaining segments reference
	SetUsed(entry, previous_used);
	if (entry.segments_by_used.empty()) {
		allocation_size -= entry.size;
		entries.erase(it);
	}
}

ColumnDataSegmentSharedChildren::ColumnDataSegmentSharedChildren(
    shared_ptr<ColumnDataSharedChildAccounting> accounting_p)
    : accounting(std::move(accounting_p)) {
}

ColumnDataSegmentSharedChildren::~ColumnDataSegmentSharedChildren() {
	ReleaseAccounting();
}

void ColumnDataSegmentSharedChildren::ReleaseAccounting() {
	for (auto &entry : sizes) {
		accounting->RemoveReference(entry.first, entry.second.second);
	}
}

idx_t ColumnDataSegmentSharedChildren::Add(SharedChildPrefix prefix) {
	D_ASSERT(Enabled() && prefix);
	// the collection accounts each distinct storage once, its used size is the longest prefix still referenced
	const auto id = prefix.StorageId();
	const auto allocation = prefix.AllocationSize();
	const auto used = prefix.Count() * prefix.TypeSize();
	auto entry = sizes.emplace(id, make_pair(allocation, used));
	if (entry.second) {
		accounting->AddReference(id, allocation, used);
	} else if (used > entry.first->second.second) {
		accounting->UpdateUsed(id, entry.first->second.second, used);
		entry.first->second.second = used;
	}
	prefixes.push_back(std::move(prefix));
	return prefixes.size() - 1;
}

void ColumnDataSegmentSharedChildren::Reset() {
	ReleaseAccounting();
	sizes.clear();
	prefixes.clear();
}

void ColumnDataSegmentSharedChildren::MoveAccounting(shared_ptr<ColumnDataSharedChildAccounting> target) {
	D_ASSERT(Enabled() && target);
	if (target == accounting) {
		return;
	}
	for (auto &entry : sizes) {
		target->AddReference(entry.first, entry.second.first, entry.second.second);
	}
	ReleaseAccounting();
	accounting = std::move(target);
}

ColumnDataCollectionSegment::ColumnDataCollectionSegment(shared_ptr<ColumnDataAllocator> allocator_p,
                                                         vector<LogicalType> types_p,
                                                         shared_ptr<ColumnDataSharedChildAccounting> accounting)
    : allocator(std::move(allocator_p)), total_allocated(0), last_chunk_total_allocated(0), constant_metadata_size(0),
      types(std::move(types_p)), count(0), shared_children(std::move(accounting)),
      heap(make_shared_ptr<StringHeap>(allocator->GetAllocator())) {
}

void ColumnDataCollectionSegment::Reset() {
	count = 0;
	total_allocated = 0;
	last_chunk_total_allocated = 0;
	constant_metadata_size = 0;
	chunk_data.clear();
	vector_data.clear();
	child_indices.clear();
	dictionaries.clear();
	dictionary_map.clear();
	shared_children.Reset();
	heap->GetAllocator().Reset();
}

VectorDataIndex ColumnDataCollectionSegment::AddSharedLargeVector(SharedChildPrefix prefix, ChunkMetaData &chunk_meta,
                                                                  VectorDataIndex prev_index) {
	// like every LARGE_FLAT entry it holds more than a vector, a count-0 head would hide the rest of its chain
	D_ASSERT(prefix && prefix.Count() > STANDARD_VECTOR_SIZE);
	const auto count_p = prefix.Count();
	VectorMetaData meta_data;
	// the capacity equals the count, so appends continue on a new entry instead of writing into shared data
	meta_data.count = NumericCast<uint32_t>(count_p);
	meta_data.representation = ColumnDataRepresentation::LARGE_FLAT;
	// chunk estimates charge the bytes the reference covers
	total_allocated += count_p * prefix.TypeSize();
	meta_data.shared_child_slot = shared_children.Add(std::move(prefix));

	VectorDataIndex index(vector_data.size());
	vector_data.push_back(std::move(meta_data));
	if (prev_index.IsValid()) {
		GetVectorData(prev_index).next_data = index;
	}
	return index;
}

idx_t ColumnDataCollectionSegment::GetDataSize(idx_t type_size, idx_t capacity) {
	return AlignValue(type_size * capacity);
}

validity_t *ColumnDataCollectionSegment::GetValidityPointerForWriting(data_ptr_t base_ptr, idx_t type_size,
                                                                      idx_t capacity) {
	return reinterpret_cast<validity_t *>(base_ptr + GetDataSize(type_size, capacity));
}

validity_t *ColumnDataCollectionSegment::GetValidityPointer(data_ptr_t base_ptr, idx_t type_size, idx_t count,
                                                            idx_t capacity) {
	auto validity_mask = reinterpret_cast<validity_t *>(base_ptr + GetDataSize(type_size, capacity));

	// Optimized check to see if all entries are valid
	for (idx_t i = 0; i < (count / ValidityMask::BITS_PER_VALUE); i++) {
		if (!ValidityMask::AllValid(validity_mask[i])) {
			return validity_mask;
		}
	}

	if ((count % ValidityMask::BITS_PER_VALUE) != 0) {
		// Create a mask with the lower `bits_to_check` bits set to 1
		validity_t mask = (1ULL << (count % ValidityMask::BITS_PER_VALUE)) - 1;
		if ((validity_mask[(count / ValidityMask::BITS_PER_VALUE)] & mask) != mask) {
			return validity_mask;
		}
	}
	// All entries are valid, no need to initialize the validity mask
	return nullptr;
}

void ColumnDataCollectionSegment::AllocateVectorStorage(VectorDataIndex index, idx_t allocation_size,
                                                        ChunkMetaData &chunk_meta, ChunkManagementState *chunk_state) {
	uint32_t block_id;
	uint32_t offset;
	allocator->AllocateData(allocation_size, block_id, offset, chunk_state);
	total_allocated += allocation_size;

	auto &meta_data = GetVectorData(index);
	meta_data.block_id = block_id;
	meta_data.offset = offset;
	meta_data.is_allocated = true;
	if (allocator->GetType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR ||
	    allocator->GetType() == ColumnDataAllocatorType::HYBRID) {
		chunk_meta.block_ids.insert(block_id);
	}
}

VectorDataIndex ColumnDataCollectionSegment::AllocateVectorInternal(const LogicalType &type, ChunkMetaData &chunk_meta,
                                                                    ChunkManagementState *chunk_state,
                                                                    bool defer_allocation) {
	VectorMetaData meta_data;
	meta_data.count = 0;

	auto index = vector_data.size();
	vector_data.push_back(meta_data);
	VectorDataIndex result(index);
	if (!defer_allocation) {
		auto internal_type = type.InternalType();
		auto struct_or_array = internal_type == PhysicalType::STRUCT || internal_type == PhysicalType::ARRAY;
		auto type_size = struct_or_array ? 0 : GetTypeIdSize(internal_type);
		AllocateVectorStorage(result, GetDataSize(type_size) + ValidityMask::STANDARD_MASK_SIZE, chunk_meta,
		                      chunk_state);
	}
	return result;
}

VectorDataIndex ColumnDataCollectionSegment::AllocateLargeVector(idx_t type_size, idx_t count,
                                                                 ChunkMetaData &chunk_meta,
                                                                 ChunkManagementState *chunk_state) {
	D_ASSERT(count > STANDARD_VECTOR_SIZE);
	VectorMetaData meta_data;
	// the capacity equals the count, so appends continue on a new entry
	meta_data.count = NumericCast<uint32_t>(count);
	meta_data.representation = ColumnDataRepresentation::LARGE_FLAT;

	VectorDataIndex index(vector_data.size());
	vector_data.push_back(std::move(meta_data));
	AllocateVectorStorage(index, GetDataSize(type_size, count) + ValidityMask::ValidityMaskSize(count), chunk_meta,
	                      chunk_state);
	return index;
}

idx_t ColumnDataCollectionSegment::GetVectorCapacity(const VectorMetaData &vdata) {
	if (vdata.representation == ColumnDataRepresentation::LARGE_FLAT) {
		// allocated for exactly its rows
		return vdata.count;
	}
	return STANDARD_VECTOR_SIZE;
}

VectorDataIndex ColumnDataCollectionSegment::AllocateVector(const LogicalType &type, ChunkMetaData &chunk_meta,
                                                            ChunkManagementState *chunk_state,
                                                            VectorDataIndex prev_index, bool defer_allocation) {
	auto index = AllocateVectorInternal(type, chunk_meta, chunk_state, defer_allocation);
	if (prev_index.IsValid()) {
		GetVectorData(prev_index).next_data = index;
	}
	if (type.InternalType() == PhysicalType::STRUCT) {
		// initialize the struct children
		auto &child_types = StructType::GetChildTypes(type);
		auto base_child_index = ReserveChildren(child_types.size());
		for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
			VectorDataIndex prev_child_index;
			if (prev_index.IsValid()) {
				prev_child_index = GetChildIndex(GetVectorData(prev_index).child_index, child_idx);
			}
			auto child_index = AllocateVector(child_types[child_idx].second, chunk_meta, chunk_state, prev_child_index,
			                                  defer_allocation);
			SetChildIndex(base_child_index, child_idx, child_index);
		}
		GetVectorData(index).child_index = base_child_index;
	}
	return index;
}

VectorDataIndex ColumnDataCollectionSegment::AllocateVector(const LogicalType &type, ChunkMetaData &chunk_meta,
                                                            ColumnDataAppendState &append_state,
                                                            VectorDataIndex prev_index) {
	return AllocateVector(type, chunk_meta, &append_state.current_chunk_state, prev_index);
}

VectorDataIndex ColumnDataCollectionSegment::AllocateStringHeap(idx_t size, ChunkMetaData &chunk_meta,
                                                                ColumnDataAppendState &append_state,
                                                                VectorDataIndex prev_index) {
	D_ASSERT(allocator->GetType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
	D_ASSERT(size != 0);

	VectorMetaData meta_data;
	meta_data.count = 0;

	const auto allocation_size = AlignValue(size);
	allocator->AllocateData(allocation_size, meta_data.block_id, meta_data.offset, &append_state.current_chunk_state);
	total_allocated += allocation_size;
	meta_data.is_allocated = true;

	chunk_meta.block_ids.insert(meta_data.block_id);

	VectorDataIndex index(vector_data.size());
	vector_data.push_back(meta_data);

	if (prev_index.IsValid()) {
		GetVectorData(prev_index).next_data = index;
	}

	return index;
}

void ColumnDataCollectionSegment::AllocateNewChunk() {
	if (!chunk_data.empty()) {
		chunk_data.back().allocation_size = total_allocated - last_chunk_total_allocated;
	}
	last_chunk_total_allocated = total_allocated;

	ChunkMetaData meta_data;
	meta_data.count = 0;
	meta_data.vector_data.reserve(types.size());
	meta_data.allocation_sizes.reserve(types.size());
	for (idx_t i = 0; i < types.size(); i++) {
		const auto allocated_before = total_allocated;
		// block storage is allocated lazily so that entries appended in a compact form never claim row-wise space
		auto vector_idx = AllocateVector(types[i], meta_data, nullptr, VectorDataIndex(), true);
		meta_data.vector_data.push_back(vector_idx);
		meta_data.allocation_sizes.push_back(total_allocated - allocated_before);
	}
	chunk_data.push_back(std::move(meta_data));
}

void ColumnDataCollectionSegment::InitializeChunkState(idx_t chunk_index, ChunkManagementState &state) {
	auto &chunk = chunk_data[chunk_index];
	allocator->InitializeChunkState(state, chunk);
}

VectorDataIndex ColumnDataCollectionSegment::GetChildIndex(VectorChildIndex index, idx_t child_entry) {
	D_ASSERT(index.IsValid());
	D_ASSERT(index.index + child_entry < child_indices.size());
	return VectorDataIndex(child_indices[index.index + child_entry]);
}

VectorChildIndex ColumnDataCollectionSegment::AddChildIndex(VectorDataIndex index) {
	auto result = child_indices.size();
	child_indices.push_back(index);
	return VectorChildIndex(result);
}

VectorChildIndex ColumnDataCollectionSegment::ReserveChildren(idx_t child_count) {
	auto result = child_indices.size();
	for (idx_t i = 0; i < child_count; i++) {
		child_indices.emplace_back();
	}
	return VectorChildIndex(result);
}

void ColumnDataCollectionSegment::SetChildIndex(VectorChildIndex base_idx, idx_t child_number, VectorDataIndex index) {
	D_ASSERT(base_idx.IsValid());
	D_ASSERT(index.IsValid());
	D_ASSERT(base_idx.index + child_number < child_indices.size());
	child_indices[base_idx.index + child_number] = index;
}

bool TypeHasData(const LogicalType &type) {
	return type.InternalType() != PhysicalType::STRUCT && type.InternalType() != PhysicalType::ARRAY;
}

void ColumnDataCollectionSegment::UnswizzleEntryPointers(ChunkManagementState &state, VectorMetaData &vdata,
                                                         const LogicalType &type) {
	if (vdata.swizzle_data.empty()) {
		return;
	}
	D_ASSERT(vdata.is_allocated);
	const auto capacity = GetVectorCapacity(vdata);
	auto base_ptr = allocator->GetDataPointer(state, vdata.block_id, vdata.offset);
	auto validity_data = GetValidityPointerForWriting(base_ptr, sizeof(string_t), capacity);
	ValidityMask validity(validity_data, capacity);
	for (auto &swizzle_segment : vdata.swizzle_data) {
		auto &string_heap_segment = GetVectorData(swizzle_segment.child_index);
		allocator->UnswizzlePointers(state, base_ptr, validity, type, swizzle_segment, string_heap_segment);
	}
}

string_t ColumnDataCollectionSegment::GetConstantString(ChunkManagementState &state, const VectorMetaData &vdata) {
	D_ASSERT(vdata.representation == ColumnDataRepresentation::CONSTANT && vdata.constant.is_valid);
	auto stored = Load<string_t>(vdata.constant.data);
	if (!vdata.constant.heap_index.IsValid()) {
		// inlined string, or string bytes kept in the segment string heap
		return stored;
	}
	// non-inlined string with the bytes in a heap entry: resolve the current block pointer
	auto heap_index = vdata.constant.heap_index;
	auto &heap_vdata = GetVectorData(heap_index);
	auto heap_ptr = allocator->GetDataPointer(state, heap_vdata.block_id, heap_vdata.offset);
	return string_t(const_char_ptr_cast(heap_ptr), UnsafeNumericCast<uint32_t>(stored.GetSize()));
}

Vector ColumnDataCollectionSegment::ReadSegmentDictionary(ChunkManagementState &state, idx_t slot) {
	auto &dict_data = dictionaries[slot];
	auto &dict_vdata = GetVectorData(dict_data.data_index);
	D_ASSERT(!dict_vdata.next_data.IsValid());
	UnswizzleEntryPointers(state, dict_vdata, dict_data.type);
	auto type_size = GetTypeIdSize(dict_data.type.InternalType());
	auto base_ptr = allocator->GetDataPointer(state, dict_vdata.block_id, dict_vdata.offset);
	auto validity_data = GetValidityPointer(base_ptr, type_size, dict_vdata.count);
	Vector dict(dict_data.type, base_ptr, dict_vdata.count);
	FlatVector::ValidityMutable(dict).Initialize(validity_data, STANDARD_VECTOR_SIZE);
	return dict;
}

idx_t ColumnDataCollectionSegment::ReadCompactVector(ChunkManagementState &state, VectorDataIndex vector_index,
                                                     Vector &result) {
	auto &vdata = GetVectorData(vector_index);
	D_ASSERT(!vdata.next_data.IsValid());
	const idx_t count = vdata.count;
	const auto zero_copy = state.properties != ColumnDataScanProperties::DISALLOW_ZERO_COPY;
	if (vdata.representation == ColumnDataRepresentation::CONSTANT) {
		auto &constant = vdata.constant;
		auto internal_type = result.GetType().InternalType();
		if (!constant.is_valid) {
			if (zero_copy) {
				FlatVector::SetSize(result, count_t(count));
				result.SetVectorType(VectorType::CONSTANT_VECTOR);
				ConstantVector::SetNull(result, true);
			} else {
				auto &validity = FlatVector::ValidityMutable(result);
				for (idx_t i = 0; i < count; i++) {
					validity.SetInvalid(i);
				}
				FlatVector::SetSize(result, count_t(count));
			}
			return count;
		}
		if (internal_type == PhysicalType::VARCHAR) {
			auto value = GetConstantString(state, vdata);
			auto result_strings = FlatVector::GetDataMutable<string_t>(result);
			if (zero_copy) {
				result_strings[0] = value;
				FlatVector::SetSize(result, count_t(count));
				result.SetVectorType(VectorType::CONSTANT_VECTOR);
			} else {
				auto owned_value = StringVector::AddStringOrBlob(result, value);
				for (idx_t i = 0; i < count; i++) {
					result_strings[i] = owned_value;
				}
				FlatVector::SetSize(result, count_t(count));
			}
			return count;
		}
		auto type_size = GetTypeIdSize(internal_type);
		auto result_data = FlatVector::GetDataMutable(result);
		if (zero_copy) {
			memcpy(result_data, constant.data, type_size);
			FlatVector::SetSize(result, count_t(count));
			result.SetVectorType(VectorType::CONSTANT_VECTOR);
		} else {
			for (idx_t i = 0; i < count; i++) {
				memcpy(result_data + i * type_size, constant.data, type_size);
			}
			FlatVector::SetSize(result, count_t(count));
		}
		return count;
	}
	D_ASSERT(vdata.representation == ColumnDataRepresentation::DICTIONARY);
	auto codes = reinterpret_cast<sel_t *>(allocator->GetDataPointer(state, vdata.block_id, vdata.offset));
	SelectionVector sel(codes, count);
	auto dict_entry = make_buffer<DictionaryEntry>(ReadSegmentDictionary(state, vdata.dictionary_slot));
	dict_entry->id = dictionaries[vdata.dictionary_slot].id;
	if (zero_copy) {
		result.Dictionary(std::move(dict_entry), sel, count);
		return count;
	}
	Vector dictionary_vector(result.GetType());
	dictionary_vector.Dictionary(std::move(dict_entry), sel, count);
	VectorOperations::Copy(dictionary_vector, result, count, 0, 0);
	FlatVector::SetSize(result, count_t(count));
	return count;
}

idx_t ColumnDataCollectionSegment::ReadVectorInternal(ChunkManagementState &state, VectorDataIndex vector_index,
                                                      Vector &result) {
	auto &vector_type = result.GetType();
	auto internal_type = vector_type.InternalType();
	auto type_size = GetTypeIdSize(internal_type);
	auto &vdata = GetVectorData(vector_index);
	const auto shared_head = IsSharedListChild(vdata);
	D_ASSERT(vdata.is_allocated || shared_head);

	const auto zero_copy = state.properties != ColumnDataScanProperties::DISALLOW_ZERO_COPY;
	if (!vdata.next_data.IsValid() && zero_copy && shared_head) {
		// a complete shared list child: reference the shared storage through a scan-local view
		SharedChildVector::SetView(result, GetSharedListChild(vdata));
		return vdata.count;
	}
	if (!vdata.next_data.IsValid() && zero_copy) {
		// no next data, we can do a zero-copy read of this vector
		const auto capacity = GetVectorCapacity(vdata);
		auto base_ptr = allocator->GetDataPointer(state, vdata.block_id, vdata.offset);
		auto validity_data = GetValidityPointer(base_ptr, type_size, vdata.count, capacity);
		if (TypeHasData(result.GetType())) {
			FlatVector::SetData(result, base_ptr, count_t(vdata.count));
		}
		FlatVector::ValidityMutable(result).Initialize(validity_data, capacity);
		FlatVector::SetSize(result, count_t(vdata.count));
		return vdata.count;
	}

	// the data for this vector is spread over multiple vector data entries
	// we need to copy over the data for each of the vectors
	// first figure out how many rows we need to copy by looping over all of the child vector indexes
	idx_t vector_count = 0;
	auto next_index = vector_index;
	while (next_index.IsValid()) {
		auto &current_vdata = GetVectorData(next_index);
		vector_count += current_vdata.count;
		next_index = current_vdata.next_data;
	}
	// the values are overwritten below, a borrowed buffer is replaced instead of copied
	FlatVector::PrepareForOverwrite(result, vector_count);
	// resize the result vector
	result.Reserve(vector_count);
	next_index = vector_index;
	// now perform the copy of each of the vectors
	auto target_data = FlatVector::GetDataMutable(result);
	auto &target_validity = FlatVector::ValidityMutable(result);
	idx_t current_offset = 0;
	while (next_index.IsValid()) {
		auto &current_vdata = GetVectorData(next_index);
		if (IsSharedListChild(current_vdata)) {
			if (type_size > 0) {
				GetSharedListChild(current_vdata).CopyTo(target_data + current_offset * type_size);
			}
			// shared storage holds no NULLs
			target_validity.SliceInPlace(ValidityMask(nullptr, current_vdata.count), current_offset, 0,
			                             current_vdata.count);
			current_offset += current_vdata.count;
			next_index = current_vdata.next_data;
			continue;
		}
		const auto current_capacity = GetVectorCapacity(current_vdata);
		auto base_ptr = allocator->GetDataPointer(state, current_vdata.block_id, current_vdata.offset);
		auto validity_data = GetValidityPointer(base_ptr, type_size, current_vdata.count, current_capacity);
		if (type_size > 0) {
			memcpy(target_data + current_offset * type_size, base_ptr, current_vdata.count * type_size);
		}
		ValidityMask current_validity(validity_data, current_capacity);
		target_validity.SliceInPlace(current_validity, current_offset, 0, current_vdata.count);
		current_offset += current_vdata.count;
		next_index = current_vdata.next_data;
	}
	FlatVector::SetSize(result, count_t(vector_count));
	return vector_count;
}

idx_t ColumnDataCollectionSegment::ReadVector(ChunkManagementState &state, VectorDataIndex vector_index,
                                              Vector &result) {
	auto &vector_type = result.GetType();
	auto internal_type = vector_type.InternalType();
	auto &vdata = GetVectorData(vector_index);
	if (vdata.count == 0) {
		FlatVector::SetSize(result, 0);
		return 0;
	}
	if (vdata.representation == ColumnDataRepresentation::CONSTANT ||
	    vdata.representation == ColumnDataRepresentation::DICTIONARY) {
		return ReadCompactVector(state, vector_index, result);
	}
	if (internal_type == PhysicalType::VARCHAR &&
	    allocator->GetType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR) {
		auto next_index = vector_index;
		while (next_index.IsValid()) {
			auto &current_vdata = GetVectorData(next_index);
			UnswizzleEntryPointers(state, current_vdata, vector_type);
			next_index = current_vdata.next_data;
		}
	}
	auto vcount = ReadVectorInternal(state, vector_index, result);
	if (internal_type == PhysicalType::LIST) {
		// list: copy child
		auto &child_vector = ListVector::GetChildMutable(result);
		auto child_count = ReadVector(state, GetChildIndex(vdata.child_index), child_vector);
		ListVector::SetListSize(result, child_count);
	} else if (internal_type == PhysicalType::ARRAY) {
		auto &child_vector = ArrayVector::GetChildMutable(result);
		auto child_count = ReadVector(state, GetChildIndex(vdata.child_index), child_vector);
		(void)child_count;
	} else if (internal_type == PhysicalType::STRUCT) {
		auto &child_vectors = StructVector::GetEntries(result);
		for (idx_t child_idx = 0; child_idx < child_vectors.size(); child_idx++) {
			auto child_count = ReadVector(state, GetChildIndex(vdata.child_index, child_idx), child_vectors[child_idx]);
			if (child_count != vcount) {
				throw InternalException("Column Data Collection: mismatch in struct child sizes");
			}
		}
	} else if (internal_type == PhysicalType::VARCHAR) {
		if (state.properties == ColumnDataScanProperties::DISALLOW_ZERO_COPY) {
			VectorOperations::Copy(result, result, vcount, 0, 0);
		}
	}
	return vcount;
}

void ColumnDataCollectionSegment::ReadChunk(idx_t chunk_index, ChunkManagementState &state, DataChunk &chunk,
                                            const vector<column_t> &column_ids) {
	D_ASSERT(chunk.ColumnCount() == column_ids.size());
	D_ASSERT(state.properties != ColumnDataScanProperties::INVALID);
	chunk.Reset();
	InitializeChunkState(chunk_index, state);
	auto &chunk_meta = chunk_data[chunk_index];
	for (idx_t i = 0; i < column_ids.size(); i++) {
		auto vector_idx = column_ids[i];
		D_ASSERT(vector_idx < chunk_meta.vector_data.size());
		ReadVector(state, chunk_meta.vector_data[vector_idx], chunk.data[i]);
	}
	chunk.SetChildCardinality(chunk_meta.count);
}

Value ColumnDataCollectionSegment::ReadFlatValue(const LogicalType &type, const VectorMetaData &vdata,
                                                 idx_t row_index) {
	D_ASSERT(!type.IsNested());
	D_ASSERT(vdata.representation == ColumnDataRepresentation::FLAT);
	D_ASSERT(!vdata.next_data.IsValid());
	D_ASSERT(vdata.is_allocated);
	D_ASSERT(row_index < vdata.count);

	auto internal_type = type.InternalType();
	auto type_size = GetTypeIdSize(internal_type);
	auto capacity = GetVectorCapacity(vdata);

	BufferHandle data_handle;
	auto base_ptr = allocator->GetDataPointer(vdata.block_id, vdata.offset, data_handle);
	auto validity_data = reinterpret_cast<validity_t *>(base_ptr + GetDataSize(type_size, capacity));
	ValidityMask validity(validity_data, capacity);
	if (!validity.RowIsValid(row_index)) {
		return Value(type);
	}
	if (internal_type == PhysicalType::VARCHAR &&
	    allocator->GetType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR) {
		const auto entries = reinterpret_cast<const string_t *>(base_ptr);
		if (entries[row_index].IsInlined()) {
			return StandardVectorBuffer::GetValueFromData(type, base_ptr, row_index);
		}
		for (const auto &swizzle : vdata.swizzle_data) {
			if (row_index < swizzle.offset || row_index >= static_cast<idx_t>(swizzle.offset) + swizzle.count) {
				continue;
			}
			auto &heap_vdata = GetVectorData(swizzle.child_index);
			BufferHandle heap_handle;
			data_ptr_t heap_ptr;
			if (heap_vdata.block_id == vdata.block_id) {
				heap_ptr = data_handle.GetDataMutable() + heap_vdata.offset;
			} else {
				heap_ptr = allocator->GetDataPointer(heap_vdata.block_id, heap_vdata.offset, heap_handle);
			}
			auto resolved = allocator->UnswizzleString(entries[row_index], swizzle, heap_ptr);
			return StandardVectorBuffer::GetValueFromData(type, const_data_ptr_cast(&resolved), 0);
		}
		throw InternalException("Failed to find string swizzle metadata in ColumnDataCollectionSegment");
	}
	return StandardVectorBuffer::GetValueFromData(type, base_ptr, row_index);
}

Value ColumnDataCollectionSegment::ReadValue(idx_t chunk_index, idx_t column_index, idx_t row_index) {
	D_ASSERT(chunk_index < chunk_data.size());
	auto &chunk_meta = chunk_data[chunk_index];
	D_ASSERT(column_index < chunk_meta.vector_data.size());
	D_ASSERT(row_index < chunk_meta.count);

	auto &type = types[column_index];
	auto vector_idx = chunk_meta.vector_data[column_index];
	auto &vdata = GetVectorData(vector_idx);
	if (!type.IsNested() && !vdata.next_data.IsValid()) {
		switch (vdata.representation) {
		case ColumnDataRepresentation::FLAT:
			return ReadFlatValue(type, vdata, row_index);
		case ColumnDataRepresentation::CONSTANT: {
			if (!vdata.constant.is_valid) {
				return Value(type);
			}
			if (type.InternalType() == PhysicalType::VARCHAR && vdata.constant.heap_index.IsValid()) {
				auto stored = Load<string_t>(vdata.constant.data);
				auto &heap_vdata = GetVectorData(vdata.constant.heap_index);
				BufferHandle heap_handle;
				auto heap_ptr = allocator->GetDataPointer(heap_vdata.block_id, heap_vdata.offset, heap_handle);
				string_t resolved(const_char_ptr_cast(heap_ptr), UnsafeNumericCast<uint32_t>(stored.GetSize()));
				return StandardVectorBuffer::GetValueFromData(type, const_data_ptr_cast(&resolved), 0);
			}
			return StandardVectorBuffer::GetValueFromData(type, vdata.constant.data, 0);
		}
		case ColumnDataRepresentation::DICTIONARY: {
			sel_t code;
			{
				BufferHandle code_handle;
				auto codes = reinterpret_cast<const sel_t *>(
				    allocator->GetDataPointer(vdata.block_id, vdata.offset, code_handle));
				code = codes[row_index];
			}
			auto &dict_vdata = GetVectorData(dictionaries[vdata.dictionary_slot].data_index);
			return ReadFlatValue(type, dict_vdata, code);
		}
		default:
			break;
		}
	}

	ChunkManagementState state;
	state.properties = ColumnDataScanProperties::ALLOW_ZERO_COPY;
	InitializeChunkState(chunk_index, state);
	VectorCache cache(allocator->GetAllocator(), type);
	Vector result(cache);
	ReadVector(state, vector_idx, result);
	return result.GetValue(row_index);
}

idx_t ColumnDataCollectionSegment::ChunkCount() const {
	return chunk_data.size();
}

idx_t ColumnDataCollectionSegment::SizeInBytes() const {
	D_ASSERT(!allocator->IsShared());
	return allocator->SizeInBytes() + heap->SizeInBytes() + constant_metadata_size;
}

idx_t ColumnDataCollectionSegment::AllocationSize() const {
	D_ASSERT(!allocator->IsShared());
	return allocator->AllocationSize() + heap->AllocationSize() + constant_metadata_size;
}

idx_t ColumnDataCollectionSegment::GetChunkAllocationSize(const idx_t chunk_idx) const {
	auto &chunk_meta = chunk_data[chunk_idx];
	if (chunk_meta.allocation_size.IsValid()) {
		return chunk_meta.allocation_size.GetIndex();
	}
	// Last chunk - derive it
	return total_allocated - last_chunk_total_allocated;
}

idx_t ColumnDataCollectionSegment::GetChunkAllocationSize(const idx_t chunk_idx,
                                                          const vector<column_t> &column_ids) const {
	const auto &allocation_sizes = chunk_data[chunk_idx].allocation_sizes;
	idx_t result = 0;
	for (const auto &column_id : column_ids) {
		result += allocation_sizes[column_id];
	}
	return result;
}

void ColumnDataCollectionSegment::FetchChunk(idx_t chunk_idx, DataChunk &result) {
	vector<column_t> column_ids;
	column_ids.reserve(types.size());
	for (idx_t i = 0; i < types.size(); i++) {
		column_ids.push_back(i);
	}
	FetchChunk(chunk_idx, result, column_ids);
}

void ColumnDataCollectionSegment::FetchChunk(idx_t chunk_idx, DataChunk &result, const vector<column_t> &column_ids) {
	D_ASSERT(chunk_idx < chunk_data.size());
	ChunkManagementState state;
	state.properties = ColumnDataScanProperties::DISALLOW_ZERO_COPY;
	ReadChunk(chunk_idx, state, result, column_ids);
}

void ColumnDataCollectionSegment::Verify() {
#ifdef DEBUG
	idx_t total_count = 0;
	for (idx_t i = 0; i < chunk_data.size(); i++) {
		total_count += chunk_data[i].count;
		idx_t allocation_size = 0;
		for (const auto &column_size : chunk_data[i].allocation_sizes) {
			allocation_size += column_size;
		}
		D_ASSERT(allocation_size == GetChunkAllocationSize(i));
	}
	D_ASSERT(total_count == this->count);
#endif
}

} // namespace duckdb
