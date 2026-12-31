#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/shared_child_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

#include "duckdb/common/printer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection_segment.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/uhugeint.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/result_set_manager.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"

namespace duckdb {

struct ColumnDataMetaData;

typedef void (*column_data_copy_function_t)(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data,
                                            Vector &source, idx_t offset, idx_t copy_count);

struct ColumnDataCopyFunction {
	column_data_copy_function_t function;
	vector<ColumnDataCopyFunction> child_functions;
};

struct ColumnDataMetaData {
	ColumnDataMetaData(ColumnDataCopyFunction &copy_function, ColumnDataCollectionSegment &segment,
	                   ColumnDataAppendState &state, ChunkMetaData &chunk_data, VectorDataIndex vector_data_index)
	    : copy_function(copy_function), segment(segment), state(state), chunk_data(chunk_data),
	      vector_data_index(vector_data_index) {
	}
	ColumnDataMetaData(ColumnDataCopyFunction &copy_function, ColumnDataMetaData &parent,
	                   VectorDataIndex vector_data_index)
	    : copy_function(copy_function), segment(parent.segment), state(parent.state), chunk_data(parent.chunk_data),
	      vector_data_index(vector_data_index), child_selections(parent.child_selections), depth(parent.depth + 1) {
	}

	ColumnDataCopyFunction &copy_function;
	ColumnDataCollectionSegment &segment;
	ColumnDataAppendState &state;
	ChunkMetaData &chunk_data;
	VectorDataIndex vector_data_index;
	//! Where the copies of nested columns build their children's selections
	optional_ptr<ColumnDataChildSelections> child_selections;
	//! The nesting depth of the column, 0 for a top-level column
	idx_t depth = 0;
	idx_t child_list_size = DConstants::INVALID_INDEX;

	VectorMetaData &GetVectorMetaData() {
		return segment.GetVectorData(vector_data_index);
	}
};

//! Selections and validity masks over the children of nested columns, one per nesting depth, reused by the appends
//! of one call
struct ColumnDataChildSelections {
	vector<unique_ptr<SelectionVector>> by_depth;
	vector<unique_ptr<ValidityMask>> masks_by_depth;
};

//! A selection of at least `count` entries over the children of the column that `meta_data` copies.  There is one
//! per nesting depth, so a child's copy does not overwrite the selection its parent reads through.
static SelectionVector &ChildSelection(ColumnDataMetaData &meta_data, idx_t count) {
	D_ASSERT(meta_data.child_selections);
	auto &selections = meta_data.child_selections->by_depth;
	while (selections.size() <= meta_data.depth) {
		selections.push_back(make_uniq<SelectionVector>());
	}
	auto &sel = *selections[meta_data.depth];
	if (sel.Capacity() < count) {
		sel.Initialize(NextPowerOfTwo(count));
	}
	return sel;
}

//! An all-valid mask of at least `capacity` rows for the children of the column that `meta_data` copies, one per
//! nesting depth.  The caller sets valid again every row it sets invalid.
static ValidityMask &ChildValidity(ColumnDataMetaData &meta_data, idx_t capacity) {
	D_ASSERT(meta_data.child_selections);
	auto &masks = meta_data.child_selections->masks_by_depth;
	while (masks.size() <= meta_data.depth) {
		masks.push_back(make_uniq<ValidityMask>());
	}
	auto &mask = *masks[meta_data.depth];
	if (!mask.IsMaskSet() || mask.Capacity() < capacity) {
		mask.Initialize(capacity);
	}
	return mask;
}

//! Explicitly initialized without types
ColumnDataCollection::ColumnDataCollection(Allocator &allocator_p) {
	types.clear();
	count = 0;
	this->finished_append = false;
	allocator_config.type = ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR;
	allocator_config.alloc.allocator = &allocator_p;
}

ColumnDataCollection::ColumnDataCollection(Allocator &allocator_p, vector<LogicalType> types_p)
    : ColumnDataCollection(allocator_p) {
	Initialize(std::move(types_p));
}

ColumnDataCollection::ColumnDataCollection(BufferManager &buffer_manager, vector<LogicalType> types_p,
                                           ColumnDataCollectionLifetime lifetime) {
	Initialize(std::move(types_p));
	InitializeBufferManagerConfig(buffer_manager, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR, lifetime);
}

ColumnDataCollection::ColumnDataCollection(shared_ptr<ColumnDataAllocator> allocator_p, vector<LogicalType> types_p) {
	D_ASSERT(allocator_p);
	Initialize(std::move(types_p));
	this->allocator = std::move(allocator_p);
	allocator_config.type = allocator->GetType();
	if (allocator_config.type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		allocator_config.alloc.allocator = &allocator->GetAllocator();
	} else {
		if (allocator->IsManagedResultSet()) {
			allocator_config.lifetime = ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES;
			allocator_config.db = allocator->GetDatabaseWeak();
			auto db = allocator_config.db.lock();
			allocator_config.alloc.buffer_manager = db ? &allocator->GetBufferManager() : nullptr;
		} else {
			allocator_config.alloc.buffer_manager = &allocator->GetBufferManager();
		}
	}
}

ColumnDataCollection::ColumnDataCollection(ClientContext &context, vector<LogicalType> types_p,
                                           ColumnDataAllocatorType type, ColumnDataCollectionLifetime lifetime)
    : ColumnDataCollection(context.GetContext(), std::move(types_p), type, lifetime) {
}

ColumnDataCollection::ColumnDataCollection(Context &context, vector<LogicalType> types_p, ColumnDataAllocatorType type,
                                           ColumnDataCollectionLifetime lifetime) {
	Initialize(std::move(types_p));
	switch (type) {
	case ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR:
	case ColumnDataAllocatorType::HYBRID:
		InitializeBufferManagerConfig(context.GetBufferManager(), type, lifetime);
		break;
	case ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR:
		allocator_config.type = ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR;
		allocator_config.alloc.allocator = &Allocator::Get(context.GetDatabase());
		break;
	default:
		throw InternalException("Unrecognized column data allocator type");
	}
}

ColumnDataCollection::ColumnDataCollection(ColumnDataCollection &other)
    : ColumnDataCollection(other.EnsureAllocator(), other.types) {
	other.finished_append = true;
}

ColumnDataCollection::~ColumnDataCollection() {
}

void ColumnDataCollection::Initialize(vector<LogicalType> types_p) {
	this->types = std::move(types_p);
	this->count = 0;
	this->finished_append = false;
	copy_functions.reserve(types.size());
	for (auto &type : types) {
		copy_functions.push_back(GetCopyFunction(type));
	}
}

void ColumnDataCollection::InitializeBufferManagerConfig(BufferManager &buffer_manager, ColumnDataAllocatorType type,
                                                         ColumnDataCollectionLifetime lifetime) {
	D_ASSERT(type == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR || type == ColumnDataAllocatorType::HYBRID);
	allocator_config.type = type;
	allocator_config.alloc.buffer_manager = &buffer_manager;
	allocator_config.lifetime = lifetime;
	if (lifetime == ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES) {
		allocator_config.db = ResultSetManager::Get(buffer_manager.GetDatabase()).GetDatabaseWeak();
	}
}

shared_ptr<DatabaseInstance> ColumnDataCollection::GetDatabase() const {
	if (allocator_config.lifetime != ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES) {
		return nullptr;
	}
	auto db = allocator_config.db.lock();
	if (!db) {
		throw ConnectionException("Trying to access a query result after the database instance has been closed");
	}
	return db;
}

BufferManager &ColumnDataCollection::GetBufferManagerInternal() const {
	if (allocator_config.type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		throw InternalException("cannot obtain the buffer manager for in memory allocations");
	}
	if (allocator_config.lifetime == ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES &&
	    allocator_config.db.expired()) {
		throw ConnectionException("Trying to access a query result after the database instance has been closed");
	}
	D_ASSERT(allocator_config.alloc.buffer_manager);
	return *allocator_config.alloc.buffer_manager;
}

shared_ptr<ColumnDataAllocator> &ColumnDataCollection::EnsureAllocator() {
	if (!allocator) {
		// Keep the database instance alive across allocator construction when managed.
		auto db = GetDatabase();
		if (allocator_config.type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
			allocator = make_shared_ptr<ColumnDataAllocator>(*allocator_config.alloc.allocator);
		} else {
			allocator = make_shared_ptr<ColumnDataAllocator>(*allocator_config.alloc.buffer_manager,
			                                                 allocator_config.type, allocator_config.lifetime);
		}
		if (partition_index.IsValid()) {
			allocator->SetPartitionIndex(partition_index.GetIndex());
		}
	}
	return allocator;
}

void ColumnDataCollection::CreateSegment() {
	// Keep the database instance alive across allocator and segment construction when managed.
	auto db = GetDatabase();
	auto &segment_allocator = EnsureAllocator();
	if (share_list_children && !shared_child_accounting) {
		shared_child_accounting = make_shared_ptr<ColumnDataSharedChildAccounting>();
	}
	segments.emplace_back(make_uniq<ColumnDataCollectionSegment>(
	    segment_allocator, types, share_list_children ? shared_child_accounting : nullptr));
}

Allocator &ColumnDataCollection::GetAllocator() const {
	if (allocator_config.type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		return *allocator_config.alloc.allocator;
	}
	return GetBufferManagerInternal().GetBufferAllocator();
}

idx_t ColumnDataCollection::SizeInBytes() const {
	idx_t total_size = shared_child_accounting ? shared_child_accounting->UsedSize() : 0;
	for (const auto &segment : segments) {
		total_size += segment->SizeInBytes();
	}
	return total_size;
}

idx_t ColumnDataCollection::AllocationSize() const {
	idx_t total_size = shared_child_accounting ? shared_child_accounting->AllocationSize() : 0;
	for (const auto &segment : segments) {
		total_size += segment->AllocationSize();
	}
	return total_size;
}

void ColumnDataCollection::EnableSharedListChildren() {
	D_ASSERT(segments.empty());
	share_list_children = true;
}

void ColumnDataCollection::SetPartitionIndex(const idx_t index) {
	D_ASSERT(!partition_index.IsValid());
	D_ASSERT(Count() == 0);
	partition_index = index;
	if (allocator) {
		allocator->SetPartitionIndex(index);
	}
}

//===--------------------------------------------------------------------===//
// ColumnDataRow
//===--------------------------------------------------------------------===//
ColumnDataRow::ColumnDataRow(DataChunk &chunk_p, idx_t row_index, idx_t base_index)
    : chunk(chunk_p), row_index(row_index), base_index(base_index) {
}

Value ColumnDataRow::GetValue(idx_t column_index) const {
	D_ASSERT(column_index < chunk.ColumnCount());
	D_ASSERT(row_index < chunk.size());
	return chunk.data[column_index].GetValue(row_index);
}

idx_t ColumnDataRow::RowIndex() const {
	return base_index + row_index;
}

//===--------------------------------------------------------------------===//
// ColumnDataRowCollection
//===--------------------------------------------------------------------===//
ColumnDataRowCollection::ColumnDataRowCollection(const ColumnDataCollection &collection,
                                                 const ColumnDataScanProperties properties) {
	if (collection.Count() == 0) {
		return;
	}
	// read all the chunks
	ColumnDataScanState temp_scan_state;
	collection.InitializeScan(temp_scan_state, properties);
	while (true) {
		auto chunk = make_uniq<DataChunk>();
		// Use default allocator so the chunk is independently usable even after the DB allocator is destroyed
		if (properties == ColumnDataScanProperties::DISALLOW_ZERO_COPY) {
			collection.InitializeScanChunk(Allocator::DefaultAllocator(), *chunk);
		} else {
			collection.InitializeScanChunk(*chunk);
		}
		if (!collection.Scan(temp_scan_state, *chunk)) {
			break;
		}
		chunks.push_back(std::move(chunk));
	}
	// now create all of the column data rows
	rows.reserve(collection.Count());
	idx_t base_row = 0;
	for (auto &chunk : chunks) {
		for (idx_t row_idx = 0; row_idx < chunk->size(); row_idx++) {
			rows.emplace_back(*chunk, row_idx, base_row);
		}
		base_row += chunk->size();
	}
}

ColumnDataRow &ColumnDataRowCollection::operator[](idx_t i) {
	return rows[i];
}

const ColumnDataRow &ColumnDataRowCollection::operator[](idx_t i) const {
	return rows[i];
}

Value ColumnDataRowCollection::GetValue(idx_t column, idx_t index) const {
	return rows[index].GetValue(column);
}

//===--------------------------------------------------------------------===//
// ColumnDataChunkIterator
//===--------------------------------------------------------------------===//
ColumnDataChunkIterationHelper ColumnDataCollection::Chunks() const {
	vector<column_t> column_ids;
	for (idx_t i = 0; i < ColumnCount(); i++) {
		column_ids.push_back(i);
	}
	return Chunks(column_ids);
}

ColumnDataChunkIterationHelper ColumnDataCollection::Chunks(vector<column_t> column_ids) const {
	return ColumnDataChunkIterationHelper(*this, std::move(column_ids));
}

ColumnDataChunkIterationHelper::ColumnDataChunkIterationHelper(const ColumnDataCollection &collection_p,
                                                               vector<column_t> column_ids_p)
    : collection(collection_p), column_ids(std::move(column_ids_p)) {
}

ColumnDataChunkIterationHelper::ColumnDataChunkIterator::ColumnDataChunkIterator(
    optional_ptr<const ColumnDataCollection> collection_p, vector<column_t> column_ids_p)
    : collection(collection_p), scan_chunk(make_uniq<DataChunk>()), row_index(0) {
	if (!collection) {
		return;
	}
	collection->InitializeScan(scan_state, std::move(column_ids_p));
	collection->InitializeScanChunk(scan_state, *scan_chunk);
	collection->Scan(scan_state, *scan_chunk);
}

ColumnDataChunkIterationHelper::ColumnDataChunkIterator::ColumnDataChunkIterator(
    ColumnDataChunkIterator &&other) noexcept
    : row_index(0) {
	std::swap(collection, other.collection);
	std::swap(scan_state, other.scan_state);
	std::swap(scan_chunk, other.scan_chunk);
	std::swap(row_index, other.row_index);
}

void ColumnDataChunkIterationHelper::ColumnDataChunkIterator::Next() {
	if (!collection) {
		return;
	}
	if (!collection->Scan(scan_state, *scan_chunk)) {
		collection = nullptr;
		row_index = 0;
	} else {
		row_index += scan_chunk->size();
	}
}

ColumnDataChunkIterationHelper::ColumnDataChunkIterator &
ColumnDataChunkIterationHelper::ColumnDataChunkIterator::operator++() {
	Next();
	return *this;
}

bool ColumnDataChunkIterationHelper::ColumnDataChunkIterator::operator!=(const ColumnDataChunkIterator &other) const {
	return collection != other.collection || row_index != other.row_index;
}

DataChunk &ColumnDataChunkIterationHelper::ColumnDataChunkIterator::operator*() const {
	return *scan_chunk;
}

//===--------------------------------------------------------------------===//
// ColumnDataRowIterator
//===--------------------------------------------------------------------===//
ColumnDataRowIterationHelper ColumnDataCollection::Rows() const {
	return ColumnDataRowIterationHelper(*this);
}

ColumnDataRowIterationHelper::ColumnDataRowIterationHelper(const ColumnDataCollection &collection_p)
    : collection(collection_p) {
}

ColumnDataRowIterationHelper::ColumnDataRowIterator::ColumnDataRowIterator(const ColumnDataCollection *collection_p,
                                                                           ColumnDataScanProperties properties)
    : collection(collection_p), scan_chunk(make_shared_ptr<DataChunk>()), current_row(*scan_chunk, 0, 0) {
	if (!collection) {
		return;
	}
	collection->InitializeScan(scan_state, properties);
	collection->InitializeScanChunk(*scan_chunk);
	collection->Scan(scan_state, *scan_chunk);
}

void ColumnDataRowIterationHelper::ColumnDataRowIterator::Next() {
	if (!collection) {
		return;
	}
	current_row.row_index++;
	if (current_row.row_index >= scan_chunk->size()) {
		current_row.base_index += scan_chunk->size();
		current_row.row_index = 0;
		if (!collection->Scan(scan_state, *scan_chunk)) {
			// exhausted collection: move iterator to nop state
			current_row.base_index = 0;
			collection = nullptr;
		}
	}
}

ColumnDataRowIterationHelper::ColumnDataRowIterator ColumnDataRowIterationHelper::begin() { // NOLINT
	return ColumnDataRowIterationHelper::ColumnDataRowIterator(collection.Count() == 0 ? nullptr : &collection);
}
ColumnDataRowIterationHelper::ColumnDataRowIterator ColumnDataRowIterationHelper::end() { // NOLINT
	return ColumnDataRowIterationHelper::ColumnDataRowIterator(nullptr);
}

ColumnDataRowIterationHelper::ColumnDataRowIterator &ColumnDataRowIterationHelper::ColumnDataRowIterator::operator++() {
	Next();
	return *this;
}

bool ColumnDataRowIterationHelper::ColumnDataRowIterator::operator!=(const ColumnDataRowIterator &other) const {
	return collection != other.collection || current_row.row_index != other.current_row.row_index ||
	       current_row.base_index != other.current_row.base_index;
}

const ColumnDataRow &ColumnDataRowIterationHelper::ColumnDataRowIterator::operator*() const {
	return current_row;
}

//===--------------------------------------------------------------------===//
// Append
//===--------------------------------------------------------------------===//
void ColumnDataCollection::InitializeAppend(ColumnDataAppendState &state) {
	D_ASSERT(!finished_append);
	state.current_chunk_state.handles.clear();
	state.vector_data.resize(types.size());
	if (segments.empty()) {
		CreateSegment();
	}
	auto &segment = *segments.back();
	if (segment.chunk_data.empty()) {
		segment.AllocateNewChunk();
	}
	segment.InitializeChunkState(segment.chunk_data.size() - 1, state.current_chunk_state);
}

void ColumnDataCopyValidity(const UnifiedVectorFormat &source_data, validity_t *target, idx_t source_offset,
                            idx_t target_offset, idx_t copy_count) {
	ValidityMask validity(target, STANDARD_VECTOR_SIZE);
	if (target_offset == 0) {
		// first time appending to this vector
		// all data here is still uninitialized
		// initialize the validity mask to set all to valid
		validity.SetAllValid(STANDARD_VECTOR_SIZE);
	}
	// FIXME: we can do something more optimized here using bitshifts & bitwise ors
	if (source_data.validity.CanHaveNull()) {
		for (idx_t i = 0; i < copy_count; i++) {
			auto idx = source_data.sel->get_index(source_offset + i);
			if (!source_data.validity.RowIsValid(idx)) {
				validity.SetInvalid(target_offset + i);
			}
		}
	}
}

template <class T>
struct BaseValueCopy {
	static idx_t TypeSize() {
		return sizeof(T);
	}

	template <class OP>
	static void Assign(ColumnDataMetaData &meta_data, data_ptr_t target, const_data_ptr_t source, idx_t target_idx,
	                   idx_t source_idx) {
		auto result_data = (T *)target;
		auto source_data = (const T *)source;
		result_data[target_idx] = OP::Operation(meta_data, source_data[source_idx]);
	}
};

template <class T>
struct StandardValueCopy : public BaseValueCopy<T> {
	static T Operation(ColumnDataMetaData &, T input) {
		return input;
	}
};

struct StringValueCopy : public BaseValueCopy<string_t> {
	static string_t Operation(ColumnDataMetaData &meta_data, string_t input) {
		return meta_data.segment.heap->AddBlob(input);
	}
};

struct ConstListValueCopy : public BaseValueCopy<list_entry_t> {
	using TYPE = list_entry_t;

	static TYPE Operation(ColumnDataMetaData &meta_data, TYPE input) {
		input.offset = meta_data.child_list_size;
		return input;
	}
};

struct ListValueCopy : public BaseValueCopy<list_entry_t> {
	using TYPE = list_entry_t;

	static TYPE Operation(ColumnDataMetaData &meta_data, TYPE input) {
		input.offset = meta_data.child_list_size;
		meta_data.child_list_size += input.length;
		return input;
	}
};

struct StructValueCopy {
	static idx_t TypeSize() {
		return 0;
	}

	template <class OP>
	static void Assign(ColumnDataMetaData &meta_data, data_ptr_t target, const_data_ptr_t source, idx_t target_idx,
	                   idx_t source_idx) {
	}
};

static void EnsureVectorDataAllocated(ColumnDataMetaData &meta_data, VectorDataIndex index, idx_t type_size) {
	auto &segment = meta_data.segment;
	if (segment.GetVectorData(index).is_allocated) {
		return;
	}
	const auto allocation_size = ColumnDataCollectionSegment::GetDataSize(type_size) + ValidityMask::STANDARD_MASK_SIZE;
	segment.AllocateVectorStorage(index, allocation_size, meta_data.chunk_data, &meta_data.state.current_chunk_state);
}

template <class OP>
static void TemplatedColumnDataCopy(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data,
                                    Vector &source, idx_t offset, idx_t count) {
	auto &segment = meta_data.segment;
	auto &append_state = meta_data.state;

	auto current_index = meta_data.vector_data_index;
	idx_t remaining = count;
	while (remaining > 0) {
		if (ColumnDataCollectionSegment::IsSharedListChild(segment.GetVectorData(current_index))) {
			// shared list children are immutable - continue the append on the next entry
			if (!segment.GetVectorData(current_index).next_data.IsValid()) {
				segment.AllocateVector(source.GetType(), meta_data.chunk_data, append_state, current_index);
			}
			current_index = segment.GetVectorData(current_index).next_data;
			continue;
		}
		EnsureVectorDataAllocated(meta_data, current_index, OP::TypeSize());
		auto &current_segment = segment.GetVectorData(current_index);
		const auto capacity = ColumnDataCollectionSegment::GetVectorCapacity(current_segment);
		D_ASSERT(current_segment.count <= capacity);
		idx_t append_count = MinValue<idx_t>(capacity - current_segment.count, remaining);

		auto base_ptr = segment.allocator->GetDataPointer(append_state.current_chunk_state, current_segment.block_id,
		                                                  current_segment.offset);
		auto validity_data =
		    ColumnDataCollectionSegment::GetValidityPointerForWriting(base_ptr, OP::TypeSize(), capacity);

		ValidityMask result_validity(validity_data, capacity);
		if (current_segment.count == 0) {
			// first time appending to this vector
			// all data here is still uninitialized
			// initialize the validity mask to set all to valid
			result_validity.SetAllValid(capacity);
		}
		if (source_data.validity.CannotHaveNull()) {
			// Fast path: all valid
			for (idx_t i = 0; i < append_count; i++) {
				auto source_idx = source_data.sel->get_index(offset + i);
				OP::template Assign<OP>(meta_data, base_ptr, source_data.data, current_segment.count + i, source_idx);
			}
		} else {
			for (idx_t i = 0; i < append_count; i++) {
				auto source_idx = source_data.sel->get_index(offset + i);
				if (source_data.validity.RowIsValid(source_idx)) {
					OP::template Assign<OP>(meta_data, base_ptr, source_data.data, current_segment.count + i,
					                        source_idx);
				} else {
					result_validity.SetInvalid(current_segment.count + i);
				}
			}
		}
		current_segment.count += append_count;
		offset += append_count;
		remaining -= append_count;
		if (remaining > 0) {
			// need to append more, check if we need to allocate a new vector or not
			if (!current_segment.next_data.IsValid()) {
				segment.AllocateVector(source.GetType(), meta_data.chunk_data, append_state, current_index);
			}
			D_ASSERT(segment.GetVectorData(current_index).next_data.IsValid());
			current_index = segment.GetVectorData(current_index).next_data;
		}
	}
}

template <class T>
static void ColumnDataCopy(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                           idx_t offset, idx_t copy_count) {
	TemplatedColumnDataCopy<StandardValueCopy<T>>(meta_data, source_data, source, offset, copy_count);
}

//! Shares the string bytes of constant and small-dictionary appends that did not become a compact entry,
//! e.g. in managed result collections or entries that already hold flat rows
bool ColumnDataCopyCompressedStrings(ColumnDataMetaData &meta_data, const VectorDataIndex &current_index,
                                     VectorDataIndex &child_index, const UnifiedVectorFormat &source_data,
                                     Vector &source, const idx_t &offset, const idx_t &vector_remaining,
                                     idx_t &append_count, idx_t &heap_size, data_ptr_t &base_heap_ptr) {
	// check if we can do the optimization at all
	switch (source.GetVectorType()) {
	case VectorType::CONSTANT_VECTOR: {
		const auto &constant_string = ConstantVector::GetData<string_t>(source)[0];
		if (ConstantVector::IsNull(source) || constant_string.IsInlined()) {
			return false; // regular path is OK
		}
		heap_size = constant_string.GetSize();
		break;
	}
	case VectorType::DICTIONARY_VECTOR: {
		const auto dictionary_size = DictionaryVector::DictionarySize(source);
		if (!dictionary_size.IsValid() || dictionary_size.GetIndex() >= vector_remaining / 2) {
			return false; // not a dictionary from storage or dictionary too large
		}

		const auto &dictionary_vector = DictionaryVector::Child(source);
		const auto dictionary_strings = FlatVector::GetData<string_t>(dictionary_vector);
		const auto &dictionary_validity = FlatVector::Validity(dictionary_vector);

		// Compute total size needed for dictionary strings
		const auto dictionary_size_idx = dictionary_size.GetIndex();
		if (dictionary_validity.CannotHaveNull()) {
			for (idx_t i = 0; i < dictionary_size_idx; i++) {
				const auto &dictionary_string = dictionary_strings[i];
				heap_size += !dictionary_string.IsInlined() * dictionary_string.GetSize();
			}
		} else {
			for (idx_t i = 0; i < dictionary_size_idx; i++) {
				const auto &dictionary_string = dictionary_strings[i];
				const auto add_size = dictionary_validity.RowIsValidUnsafe(i) && !dictionary_string.IsInlined();
				heap_size += add_size * dictionary_string.GetSize();
			}
		}

		if (heap_size == 0) {
			return false; // regular path is OK
		}
		break;
	}
	default:
		return false;
	}
	D_ASSERT(heap_size != 0);

	auto &segment = meta_data.segment;
	auto &append_state = meta_data.state;

	// allocate string heap for the compressed strings
	child_index = segment.AllocateStringHeap(heap_size, meta_data.chunk_data, append_state, child_index);
	if (!meta_data.GetVectorMetaData().child_index.IsValid()) {
		meta_data.GetVectorMetaData().child_index = meta_data.segment.AddChildIndex(child_index);
	}
	auto &child_segment = segment.GetVectorData(child_index);
	base_heap_ptr = segment.allocator->GetDataPointer(append_state.current_chunk_state, child_segment.block_id,
	                                                  child_segment.offset);

	auto &current_segment = segment.GetVectorData(current_index);
	const auto base_ptr = segment.allocator->GetDataPointer(append_state.current_chunk_state, current_segment.block_id,
	                                                        current_segment.offset);

	// initialize validity mask
	auto validity_data = ColumnDataCollectionSegment::GetValidityPointerForWriting(base_ptr, sizeof(string_t));
	ValidityMask target_validity(validity_data, STANDARD_VECTOR_SIZE);
	if (current_segment.count == 0) {
		// first time appending to this vector
		// all data here is still uninitialized
		// initialize the validity mask to set all to valid
		target_validity.SetAllValid(STANDARD_VECTOR_SIZE);
	}

	// now write the compressed data
	const auto target_entries = reinterpret_cast<string_t *>(base_ptr);
	if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		// copy over the constant string
		auto constant_string = ConstantVector::GetData<string_t>(source)[0];
		memcpy(base_heap_ptr, constant_string.GetData(), constant_string.GetSize());
		constant_string.SetPointer(char_ptr_cast(base_heap_ptr));

		// duplicate it
		for (idx_t i = 0; i < vector_remaining; i++) {
			const auto target_idx = current_segment.count + i;
			target_entries[target_idx] = constant_string;
		}
	} else {
		D_ASSERT(source.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		const auto dictionary_size = DictionaryVector::DictionarySize(source);
		const auto &dictionary_vector = DictionaryVector::Child(source);
		const auto dictionary_strings = FlatVector::GetData<string_t>(dictionary_vector);
		const auto &dictionary_validity = FlatVector::Validity(dictionary_vector);

		// Copy over dictionary, computing offsets as we go
		idx_t current_string_offset = 0;
		idx_t string_offsets[STANDARD_VECTOR_SIZE];
		const auto dictionary_size_idx = dictionary_size.GetIndex();
		for (idx_t i = 0; i < dictionary_size_idx; i++) {
			const auto &dictionary_string = dictionary_strings[i];
			if (dictionary_validity.RowIsValid(i) && !dictionary_string.IsInlined()) {
				string_offsets[i] = current_string_offset;
				memcpy(base_heap_ptr + current_string_offset, dictionary_string.GetPointer(),
				       dictionary_string.GetSize());
				current_string_offset += dictionary_string.GetSize();
			}
		}

		// Now copy over the string vector, pointing to the new dictionary
		const auto source_entries = UnifiedVectorFormat::GetData<string_t>(source_data);
		for (idx_t i = 0; i < vector_remaining; i++) {
			const auto source_idx = UnsafeNumericCast<idx_t>((*source_data.sel)[offset + i]);
			const auto target_idx = current_segment.count + i;
			if (!source_data.validity.RowIsValid(source_idx)) {
				target_validity.SetInvalid(target_idx);
				continue;
			}
			const auto &source_entry = source_entries[source_idx];
			auto &target_entry = target_entries[target_idx];
			target_entry = source_entry;
			if (!source_entry.IsInlined()) {
				target_entry.SetPointer(char_ptr_cast(base_heap_ptr + string_offsets[source_idx]));
#ifdef D_ASSERT_IS_ENABLED
				if (source.GetType() == LogicalType::VARCHAR) {
					target_entry.Verify();
				}
#endif
			}
		}
	}

	append_count = vector_remaining;
	return true;
}

struct ColumnDataStringAppendInfo {
	idx_t append_count = 0;
	idx_t heap_size = 0;
	const char *contiguous_source_ptr = nullptr;
	bool source_bytes_are_contiguous = true;
};

static inline void AnalyzeColumnDataStringEntry(ColumnDataStringAppendInfo &result, const string_t &entry,
                                                const idx_t block_size, bool &appending,
                                                bool &has_contiguous_source_ptr, uintptr_t &expected_next_ptr) {
	const auto entry_size = entry.GetSize();
	const idx_t heap_size = entry_size * idx_t(entry_size > string_t::INLINE_LENGTH);
	const auto next_heap_size = result.heap_size + heap_size;
	const bool append_entry = appending & (next_heap_size <= block_size);
	const bool copy_bytes = append_entry & (heap_size != 0);
	const auto source_ptr = entry.GetData();
	const auto source_ptr_value = reinterpret_cast<uintptr_t>(source_ptr);
	const bool source_matches = !has_contiguous_source_ptr | (source_ptr_value == expected_next_ptr);

	result.append_count += idx_t(append_entry);
	result.heap_size += idx_t(append_entry) * heap_size;
	result.source_bytes_are_contiguous &= !copy_bytes | source_matches;
	result.contiguous_source_ptr =
	    (!has_contiguous_source_ptr & copy_bytes) ? source_ptr : result.contiguous_source_ptr;
	expected_next_ptr = copy_bytes ? source_ptr_value + heap_size : expected_next_ptr;
	has_contiguous_source_ptr |= copy_bytes;
	appending &= append_entry;
}

template <bool HAS_SELECTION, bool ALL_VALID>
static ColumnDataStringAppendInfo
AnalyzeColumnDataStringAppendInternal(const UnifiedVectorFormat &source_data, const idx_t offset,
                                      const idx_t vector_remaining, const idx_t block_size) {
	ColumnDataStringAppendInfo result;
	const auto source_entries = UnifiedVectorFormat::GetData<string_t>(source_data);
	bool appending = true;
	bool has_contiguous_source_ptr = false;
	uintptr_t expected_next_ptr = 0;

	for (idx_t i = 0; i < vector_remaining; i++) {
		const auto source_idx = HAS_SELECTION ? source_data.sel->get_index_unsafe(offset + i) : offset + i;
		if constexpr (!ALL_VALID) {
			if (!source_data.validity.RowIsValidUnsafe(source_idx)) {
				result.append_count += static_cast<idx_t>(appending);
				continue;
			}
		}
		AnalyzeColumnDataStringEntry(result, source_entries[source_idx], block_size, appending,
		                             has_contiguous_source_ptr, expected_next_ptr);
	}

	if (vector_remaining != 0 && result.append_count == 0) {
		// The string exceeds Storage::DEFAULT_BLOCK_SIZE, so we allocate one block at a time for long strings.
		auto source_idx = HAS_SELECTION ? source_data.sel->get_index_unsafe(offset) : offset;
		if constexpr (!ALL_VALID) {
			D_ASSERT(source_data.validity.RowIsValidUnsafe(source_idx));
		}
		D_ASSERT(!source_entries[source_idx].IsInlined());
		D_ASSERT(source_entries[source_idx].GetSize() > block_size);
		result.contiguous_source_ptr = source_entries[source_idx].GetData();
		result.heap_size += source_entries[source_idx].GetSize();
		result.append_count++;
	}

	return result;
}

static ColumnDataStringAppendInfo AnalyzeColumnDataStringAppend(const UnifiedVectorFormat &source_data,
                                                                const idx_t offset, const idx_t vector_remaining,
                                                                const idx_t block_size) {
	const auto has_selection = source_data.sel->IsSet();
	const auto all_valid = source_data.validity.CannotHaveNull();
	if (has_selection) {
		return all_valid ? AnalyzeColumnDataStringAppendInternal<true, true>(source_data, offset, vector_remaining,
		                                                                     block_size)
		                 : AnalyzeColumnDataStringAppendInternal<true, false>(source_data, offset, vector_remaining,
		                                                                      block_size);
	}
	return all_valid
	           ? AnalyzeColumnDataStringAppendInternal<false, true>(source_data, offset, vector_remaining, block_size)
	           : AnalyzeColumnDataStringAppendInternal<false, false>(source_data, offset, vector_remaining, block_size);
}

template <>
void ColumnDataCopy<string_t>(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                              idx_t offset, idx_t copy_count) {
	const auto &allocator_type = meta_data.segment.allocator->GetType();
	if (allocator_type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR ||
	    allocator_type == ColumnDataAllocatorType::HYBRID) {
		// strings cannot be spilled to disk - use StringHeap
		TemplatedColumnDataCopy<StringValueCopy>(meta_data, source_data, source, offset, copy_count);
		return;
	}
	D_ASSERT(allocator_type == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);

	auto &segment = meta_data.segment;
	auto &append_state = meta_data.state;

	VectorDataIndex child_index;
	if (meta_data.GetVectorMetaData().child_index.IsValid()) {
		// find the last child index
		child_index = segment.GetChildIndex(meta_data.GetVectorMetaData().child_index);
		auto next_child_index = segment.GetVectorData(child_index).next_data;
		while (next_child_index.IsValid()) {
			child_index = next_child_index;
			next_child_index = segment.GetVectorData(child_index).next_data;
		}
	}

	auto current_index = meta_data.vector_data_index;
	idx_t remaining = copy_count;
	auto block_size = meta_data.segment.allocator->GetBufferManager().GetBlockSize();
	while (remaining > 0) {
		EnsureVectorDataAllocated(meta_data, current_index, sizeof(string_t));
		// how many values fit in the current string vector, which keeps the standard layout (16-bit swizzle offsets)
		const idx_t current_count = segment.GetVectorData(current_index).count;
		D_ASSERT(ColumnDataCollectionSegment::GetVectorCapacity(segment.GetVectorData(current_index)) ==
		         STANDARD_VECTOR_SIZE);
		D_ASSERT(current_count <= STANDARD_VECTOR_SIZE);
		const auto vector_remaining = MinValue<idx_t>(STANDARD_VECTOR_SIZE - current_count, remaining);

		idx_t append_count = 0;
		idx_t heap_size = 0;
		data_ptr_t base_heap_ptr = nullptr;
		if (!ColumnDataCopyCompressedStrings(meta_data, current_index, child_index, source_data, source, offset,
		                                     vector_remaining, append_count, heap_size, base_heap_ptr)) {
			// 'append_count' is less if we cannot fit that amount of non-inlined strings on one buffer-managed block
			const auto append_info = AnalyzeColumnDataStringAppend(source_data, offset, vector_remaining, block_size);
			append_count = append_info.append_count;
			heap_size = append_info.heap_size;
			const auto source_entries = UnifiedVectorFormat::GetData<string_t>(source_data);

			// allocate string heap for the next 'append_count' strings
			if (heap_size != 0) {
				child_index = segment.AllocateStringHeap(heap_size, meta_data.chunk_data, append_state, child_index);
				if (!meta_data.GetVectorMetaData().child_index.IsValid()) {
					meta_data.GetVectorMetaData().child_index = meta_data.segment.AddChildIndex(child_index);
				}
				const auto &child_segment = segment.GetVectorData(child_index);
				base_heap_ptr = segment.allocator->GetDataPointer(append_state.current_chunk_state,
				                                                  child_segment.block_id, child_segment.offset);
				if (append_info.source_bytes_are_contiguous) {
					memcpy(base_heap_ptr, append_info.contiguous_source_ptr, heap_size);
				}
			}

			// We get a reference to the "current_segment" only after allocating the string heap above,
			// because this can resize the vector holding the segments, moving it somewhere else
			auto &current_segment = segment.GetVectorData(current_index);
			auto base_ptr = segment.allocator->GetDataPointer(append_state.current_chunk_state,
			                                                  current_segment.block_id, current_segment.offset);
			auto validity_data = ColumnDataCollectionSegment::GetValidityPointerForWriting(base_ptr, sizeof(string_t));
			ValidityMask target_validity(validity_data, STANDARD_VECTOR_SIZE);
			if (current_segment.count == 0) {
				// first time appending to this vector
				// all data here is still uninitialized
				// initialize the validity mask to set all to valid
				target_validity.SetAllValid(STANDARD_VECTOR_SIZE);
			}

			auto target_entries = reinterpret_cast<string_t *>(base_ptr);
			idx_t heap_offset = 0;
			for (idx_t i = 0; i < append_count; i++) {
				auto source_idx = source_data.sel->get_index(offset + i);
				auto target_idx = current_segment.count + i;
				if (!source_data.validity.RowIsValid(source_idx)) {
					target_validity.SetInvalid(target_idx);
					continue;
				}
				const auto &source_entry = source_entries[source_idx];
				auto &target_entry = target_entries[target_idx];
				if (source_entry.IsInlined()) {
					target_entry = source_entry;
				} else {
					D_ASSERT(base_heap_ptr != nullptr);
					auto target_ptr = base_heap_ptr + heap_offset;
					if (!append_info.source_bytes_are_contiguous) {
						memcpy(target_ptr, source_entry.GetData(), source_entry.GetSize());
					}
					target_entry = source_entry;
					target_entry.SetPointer(char_ptr_cast(target_ptr));
					heap_offset += source_entry.GetSize();
				}
			}
		}

		auto &current_segment = segment.GetVectorData(current_index);
		if (heap_size != 0) {
#ifdef D_ASSERT_IS_ENABLED
			const auto &child_segment = segment.GetVectorData(child_index);
			D_ASSERT(base_heap_ptr == segment.allocator->GetDataPointer(append_state.current_chunk_state,
			                                                            child_segment.block_id, child_segment.offset));
#endif
			current_segment.swizzle_data.emplace_back(child_index, base_heap_ptr,
			                                          UnsafeNumericCast<uint16_t>(current_segment.count),
			                                          UnsafeNumericCast<uint16_t>(append_count));
		}

		current_segment.count += append_count;
		offset += append_count;
		remaining -= append_count;

		if (remaining != 0 && vector_remaining - append_count == 0) {
			// need to append more, check if we need to allocate a new vector or not
			if (!current_segment.next_data.IsValid()) {
				segment.AllocateVector(source.GetType(), meta_data.chunk_data, append_state, current_index);
			}
			D_ASSERT(segment.GetVectorData(current_index).next_data.IsValid());
			current_index = segment.GetVectorData(current_index).next_data;
		}
	}
}

//! Block capacities are 32-bit
static constexpr idx_t MAXIMUM_LARGE_LIST_CHILD_SIZE = NumericLimits<uint32_t>::Maximum();

//! Whether 'length' list elements of 'child_type' appended into the list's child chain are stored as a single
//! LARGE_FLAT entry, so scans read them without copying: a chain that is still empty, of a buffer-managed collection,
//! longer than a vector, of a constant-size type
static bool StoresLargeListChild(ColumnDataMetaData &meta_data, const LogicalType &child_type, idx_t length) {
	if (meta_data.segment.allocator->GetType() == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR) {
		// in-memory blocks round their capacity up to a power of two, a child-sized block could double its footprint
		return false;
	}
	if (meta_data.GetVectorMetaData().child_index.IsValid() || length <= STANDARD_VECTOR_SIZE) {
		return false;
	}
	const auto internal_type = child_type.InternalType();
	if (!TypeIsConstantSize(internal_type)) {
		return false;
	}
	const auto type_size = GetTypeIdSize(internal_type);
	return ColumnDataCollectionSegment::GetDataSize(type_size, length) + ValidityMask::ValidityMaskSize(length) <=
	       MAXIMUM_LARGE_LIST_CHILD_SIZE;
}

//! Stores the elements at positions [source_offset, source_offset + length) of 'sel' over 'child_vector' as the list's
//! LARGE_FLAT child entry (StoresLargeListChild)
static void AppendLargeListChild(ColumnDataMetaData &meta_data, Vector &child_vector, const SelectionVector &sel,
                                 idx_t source_offset, idx_t length) {
	auto &segment = meta_data.segment;
	auto &child_type = child_vector.GetType();
	const auto type_size = GetTypeIdSize(child_type.InternalType());
	auto &chunk_state = meta_data.state.current_chunk_state;
	auto child_index = segment.AllocateLargeVector(type_size, length, meta_data.chunk_data, &chunk_state);
	meta_data.GetVectorMetaData().child_index = segment.AddChildIndex(child_index);
	auto &child_vdata = segment.GetVectorData(child_index);
	auto base_ptr = segment.allocator->GetDataPointer(chunk_state, child_vdata.block_id, child_vdata.offset);

	Vector target(child_type, base_ptr, length);
	VectorOperations::Copy(child_vector, target, sel, source_offset + length, source_offset, 0, length);
	auto validity_data = ColumnDataCollectionSegment::GetValidityPointerForWriting(base_ptr, type_size, length);
	auto &target_validity = FlatVector::Validity(target);
	if (target_validity.CanHaveNull()) {
		memcpy(validity_data, target_validity.GetData(), ValidityMask::ValidityMaskSize(length));
	} else {
		ValidityMask(validity_data, length).SetAllValid(length);
	}
}

//! Stores the consecutive list children of rows [offset, offset + copy_count) as a LARGE_FLAT entry where
//! StoresLargeListChild allows it. Returns false if they must be appended as a chain of vector-sized entries
static bool TryAppendLargeListChild(ColumnDataMetaData &meta_data, Vector &source, Vector &child_vector,
                                    const ConsecutiveChildListInfo &info, idx_t offset, idx_t copy_count) {
	const auto length = info.child_list_info.length;
	if (!StoresLargeListChild(meta_data, child_vector.GetType(), length)) {
		return false;
	}
	if (info.needs_slicing) {
		SelectionVector sel(length);
		ListVector::GetConsecutiveChildSelVector(source, sel, offset, copy_count);
		AppendLargeListChild(meta_data, child_vector, sel, 0, length);
	} else {
		AppendLargeListChild(meta_data, child_vector, *FlatVector::IncrementalSelectionVector(),
		                     info.child_list_info.offset, length);
	}
	return true;
}

//! The first entry of the chain a list column's elements are appended to, allocated when there is none yet
static VectorDataIndex ListChildChain(ColumnDataMetaData &meta_data, const LogicalType &child_type) {
	auto &segment = meta_data.segment;
	if (!meta_data.GetVectorMetaData().child_index.IsValid()) {
		auto child_index = segment.AllocateVector(child_type, meta_data.chunk_data, meta_data.state);
		meta_data.GetVectorMetaData().child_index = segment.AddChildIndex(child_index);
	}
	return segment.GetChildIndex(meta_data.GetVectorMetaData().child_index);
}

//! Copies the list entries of rows [offset, offset + copy_count), their elements following the 'list_size' the child
//! chain held before: one shared entry when 'is_constant'
static void CopyListEntries(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                            idx_t offset, idx_t copy_count, idx_t list_size, bool is_constant) {
	meta_data.child_list_size = list_size;
	if (is_constant) {
		TemplatedColumnDataCopy<ConstListValueCopy>(meta_data, source_data, source, offset, copy_count);
	} else {
		TemplatedColumnDataCopy<ListValueCopy>(meta_data, source_data, source, offset, copy_count);
	}
}

//! Calls 'f' with the list entry of each valid row at positions [offset, offset + count) of 'source_data'
template <class F>
static void ForEachSelectedList(const UnifiedVectorFormat &source_data, const list_entry_t *entries, idx_t offset,
                                idx_t count, F &&f) {
	for (idx_t i = 0; i < count; i++) {
		auto idx = source_data.sel->get_index(offset + i);
		if (source_data.validity.RowIsValid(idx)) {
			f(entries[idx]);
		}
	}
}

//! The prefix of shared child storage 'child_vector' presents unchanged, cut to the appended child, if the collection
//! should reference it instead of copying. The child must start the storage and cover at least half of it, so a
//! reference retains at most twice the bytes it covers (the bound capacity doubling in list_concat already accepts).
//! Shorter prefixes, e.g. a few elements selected from a large list, are copied rather than pinning the whole storage
static SharedChildPrefix GetReferenceablePrefix(Vector &child_vector, const ConsecutiveChildListInfo &info,
                                                BufferManager &buffer_manager) {
	if (info.needs_slicing || info.child_list_info.offset != 0) {
		return SharedChildPrefix();
	}
	auto prefix = SharedChildVector::GetUnchangedPrefix(child_vector);
	const auto length = info.child_list_info.length;
	if (!prefix || length > prefix.Count() || 2 * length < prefix.Capacity() || !prefix.IsBackedBy(buffer_manager)) {
		return SharedChildPrefix();
	}
	return prefix.Prefix(length);
}

//! In a collection that shares list children (recursive CTE tables), store a NULL-free list child longer than a vector,
//! appended to an empty or full child chain, as a LARGE_FLAT entry referencing shared child storage. Children that
//! arrive as a view of such storage are referenced again without any copy, so large list payloads carried or grown
//! across recursive CTE iterations cost O(1) per append. Returns false if the child must be appended as on main
static bool TryShareLargeListChild(ColumnDataMetaData &meta_data, Vector &source, Vector &child_vector,
                                   const ConsecutiveChildListInfo &info, idx_t offset, idx_t copy_count,
                                   VectorDataIndex last_child_index) {
	auto &segment = meta_data.segment;
	auto &allocator = *segment.allocator;
	D_ASSERT(segment.shared_children.Enabled());
	// shared storage is buffer-managed, and managed result sets must fail cleanly after the database closes
	if (allocator.GetType() == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR || allocator.IsManagedResultSet()) {
		return false;
	}
	if (last_child_index.IsValid()) {
		auto &last_vdata = segment.GetVectorData(last_child_index);
		if (last_vdata.count != ColumnDataCollectionSegment::GetVectorCapacity(last_vdata)) {
			// an entry after a partially filled entry would leave reusable space in the middle of the chain, and
			// later appends into that space would break the child offset order
			return false;
		}
	}
	const auto internal_type = child_vector.GetType().InternalType();
	if (!TypeIsConstantSize(internal_type)) {
		return false;
	}
	const auto type_size = GetTypeIdSize(internal_type);
	const auto length = info.child_list_info.length;
	// like every LARGE_FLAT entry, the entry count and block size are 32-bit, also for referenced storage
	if (length <= STANDARD_VECTOR_SIZE ||
	    ColumnDataCollectionSegment::GetDataSize(type_size, length) + ValidityMask::ValidityMaskSize(length) >
	        MAXIMUM_LARGE_LIST_CHILD_SIZE) {
		return false;
	}
	auto &buffer_manager = allocator.GetBufferManager();
	auto prefix = GetReferenceablePrefix(child_vector, info, buffer_manager);
	if (!prefix) {
		// materialize the child once into fresh shared storage, children with NULLs are not shared
		if (info.needs_slicing) {
			SelectionVector sel(length);
			ListVector::GetConsecutiveChildSelVector(source, sel, offset, copy_count);
			prefix = SharedChildVector::Materialize(buffer_manager, child_vector, sel, 0, length);
		} else {
			prefix =
			    SharedChildVector::Materialize(buffer_manager, child_vector, *FlatVector::IncrementalSelectionVector(),
			                                   info.child_list_info.offset, length);
		}
		if (!prefix) {
			return false;
		}
	}
	auto child_index = segment.AddSharedLargeVector(std::move(prefix), meta_data.chunk_data, last_child_index);
	if (!meta_data.GetVectorMetaData().child_index.IsValid()) {
		meta_data.GetVectorMetaData().child_index = segment.AddChildIndex(child_index);
	}
	return true;
}

template <>
void ColumnDataCopy<list_entry_t>(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                                  idx_t offset, idx_t copy_count) {
	auto &segment = meta_data.segment;

	auto &child_vector = ListVector::GetChildMutable(source);
	auto &child_type = child_vector.GetType();

	// figure out the current list size and the end of the chain by traversing the set of child entries
	idx_t current_list_size = 0;
	VectorDataIndex last_child_index;
	if (meta_data.GetVectorMetaData().child_index.IsValid()) {
		auto current_child_index = segment.GetChildIndex(meta_data.GetVectorMetaData().child_index);
		while (current_child_index.IsValid()) {
			auto &child_vdata = segment.GetVectorData(current_child_index);
			current_list_size += child_vdata.count;
			last_child_index = current_child_index;
			current_child_index = child_vdata.next_data;
		}
	}

	if (source_data.sel->IsSet()) {
		auto entries = UnifiedVectorFormat::GetData<list_entry_t>(source_data);
		idx_t element_count = 0;
		// whether every selected list is the same entry, as in a flattened constant: its elements are stored once
		optional_ptr<const list_entry_t> first;
		bool all_same = true;
		ForEachSelectedList(source_data, entries, offset, copy_count, [&](const list_entry_t &entry) {
			element_count += entry.length;
			if (!first) {
				first = &entry;
			} else if (entry.offset != first->offset || entry.length != first->length) {
				all_same = false;
			}
		});
		const bool is_constant = first && all_same;
		const idx_t length = is_constant ? first->length : element_count;
		const bool large = StoresLargeListChild(meta_data, child_type, length);
		// a LARGE_FLAT copy reads the child vector's rows, the copy functions the rows of its data
		UnifiedVectorFormat child_vector_data;
		if (large) {
			child_vector_data.sel = FlatVector::IncrementalSelectionVector();
		} else {
			child_vector.ToUnifiedFormat(child_vector_data);
		}
		const idx_t child_offset = is_constant ? first->offset : 0;
		if (!is_constant && length > 0) {
			// the elements of the selected lists, in order
			auto &element_sel = ChildSelection(meta_data, length);
			idx_t element = 0;
			ForEachSelectedList(source_data, entries, offset, copy_count, [&](const list_entry_t &entry) {
				for (idx_t j = 0; j < entry.length; j++) {
					element_sel.set_index(element++, child_vector_data.sel->get_index(entry.offset + j));
				}
			});
			child_vector_data.sel = &element_sel;
		}
		if (large) {
			AppendLargeListChild(meta_data, child_vector, *child_vector_data.sel, child_offset, length);
		} else {
			// the chain is allocated even for no elements, as a scan of the list reads its child chain
			auto &child_function = meta_data.copy_function.child_functions[0];
			ColumnDataMetaData child_meta_data(child_function, meta_data, ListChildChain(meta_data, child_type));
			if (length > 0) {
				child_function.function(child_meta_data, child_vector_data, child_vector, child_offset, length);
			}
		}
		CopyListEntries(meta_data, source_data, source, offset, copy_count, current_list_size, is_constant);
		return;
	}
	auto info = ListVector::GetConsecutiveChildListInfo(source, offset, copy_count);
	// only the consecutive (unselected) path shares: appends through a selection copy as on main
	const auto shared =
	    segment.shared_children.Enabled() &&
	    TryShareLargeListChild(meta_data, source, child_vector, info, offset, copy_count, last_child_index);
	if (!shared && !TryAppendLargeListChild(meta_data, source, child_vector, info, offset, copy_count)) {
		auto &child_function = meta_data.copy_function.child_functions[0];
		auto child_index = ListChildChain(meta_data, child_type);

		// set the child vector
		UnifiedVectorFormat child_vector_data;
		ColumnDataMetaData child_meta_data(child_function, meta_data, child_index);
		if (info.needs_slicing) {
			SelectionVector sel(info.child_list_info.length);
			ListVector::GetConsecutiveChildSelVector(source, sel, offset, copy_count);

			auto sliced_child_vector = Vector(child_vector, sel, info.child_list_info.length);
			sliced_child_vector.Flatten();
			info.child_list_info.offset = 0;

			sliced_child_vector.ToUnifiedFormat(child_vector_data);
			child_function.function(child_meta_data, child_vector_data, sliced_child_vector,
			                        info.child_list_info.offset, info.child_list_info.length);

		} else {
			child_vector.ToUnifiedFormat(child_vector_data);
			child_function.function(child_meta_data, child_vector_data, child_vector, info.child_list_info.offset,
			                        info.child_list_info.length);
		}
	}

	// now copy the list entries
	CopyListEntries(meta_data, source_data, source, offset, copy_count, current_list_size, info.is_constant);
}

void ColumnDataCopyStruct(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                          idx_t offset, idx_t copy_count) {
	auto &segment = meta_data.segment;

	// copy the NULL values for the main struct vector
	TemplatedColumnDataCopy<StructValueCopy>(meta_data, source_data, source, offset, copy_count);

	auto &child_types = StructType::GetChildTypes(source.GetType());
	// now copy all the child vectors
	D_ASSERT(meta_data.GetVectorMetaData().child_index.IsValid());
	auto &child_vectors = StructVector::GetEntries(source);
	for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
		auto &child_function = meta_data.copy_function.child_functions[child_idx];
		auto child_index = segment.GetChildIndex(meta_data.GetVectorMetaData().child_index, child_idx);
		ColumnDataMetaData child_meta_data(child_function, meta_data, child_index);

		UnifiedVectorFormat child_data;
		child_vectors[child_idx].ToUnifiedFormat(child_data);
		idx_t child_offset = offset;
		if (source_data.sel->IsSet() && !child_data.sel->IsSet()) {
			// a field's row is the struct's row at the same index
			child_data.sel = source_data.sel;
		} else if (source_data.sel->IsSet()) {
			// the copied rows' positions in the field; the fields are copied one after another
			auto &field_sel = ChildSelection(meta_data, copy_count);
			for (idx_t i = 0; i < copy_count; i++) {
				field_sel.set_index(i, child_data.sel->get_index(source_data.sel->get_index(offset + i)));
			}
			child_data.sel = &field_sel;
			child_offset = 0;
		}
		child_function.function(child_meta_data, child_data, child_vectors[child_idx], child_offset, copy_count);
	}
}

// Whether a NULL array row's elements must be NULL in their own vectors, not only in the array's child validity: a
// struct's fields must be NULL under a NULL struct, and a list copy writes the elements of every list it sees.
static bool ElementsNeedOwnNulls(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::STRUCT:
	case PhysicalType::LIST:
		return true;
	case PhysicalType::ARRAY:
		return ElementsNeedOwnNulls(ArrayType::GetChildType(type));
	default:
		return false;
	}
}

// Copies the elements of rows [offset, offset + copy_count) of an array, some of them NULL, as NULL under the NULL
// rows.  The input is not changed.
static void CopyArrayElementsUnderNullRows(ColumnDataMetaData &meta_data, ColumnDataMetaData &child_meta_data,
                                           ColumnDataCopyFunction &child_function,
                                           const UnifiedVectorFormat &source_data, Vector &child_vector,
                                           idx_t array_size, idx_t offset, idx_t copy_count) {
	const idx_t child_count = copy_count * array_size;
	if (!ElementsNeedOwnNulls(child_vector.GetType())) {
		// the elements' validity, NULL under the NULL rows, in a mask of their own
		UnifiedVectorFormat child_data;
		child_vector.ToUnifiedFormat(child_data);
		auto &element_sel = ChildSelection(meta_data, child_count);
		auto &validity = ChildValidity(meta_data, child_data.validity.Capacity());
		for (idx_t i = 0; i < copy_count; i++) {
			auto source_idx = source_data.sel->get_index(offset + i);
			const bool row_valid = source_data.validity.RowIsValid(source_idx);
			for (idx_t j = 0; j < array_size; j++) {
				auto idx = child_data.sel->get_index(source_idx * array_size + j);
				element_sel.set_index(i * array_size + j, idx);
				if (!row_valid || !child_data.validity.RowIsValid(idx)) {
					validity.SetInvalid(idx);
				}
			}
		}
		child_data.sel = &element_sel;
		child_data.validity = validity;
		child_function.function(child_meta_data, child_data, child_vector, 0, child_count);
		for (idx_t i = 0; i < child_count; i++) {
			validity.SetValid(element_sel.get_index(i));
		}
		return;
	}
	SelectionVector element_sel(child_count);
	for (idx_t i = 0; i < copy_count; i++) {
		auto source_idx = source_data.sel->get_index(offset + i);
		for (idx_t j = 0; j < array_size; j++) {
			element_sel.set_index(i * array_size + j, source_idx * array_size + j);
		}
	}
	// FlatVector::SetNull makes a nested element NULL in its own vectors too, in a copy of the elements
	Vector elements(child_vector.GetType(), child_count);
	VectorOperations::Copy(child_vector, elements, element_sel, child_count, 0, 0);
	for (idx_t i = 0; i < copy_count; i++) {
		if (!source_data.validity.RowIsValid(source_data.sel->get_index(offset + i))) {
			for (idx_t j = 0; j < array_size; j++) {
				FlatVector::SetNull(elements, i * array_size + j, true);
			}
		}
	}
	UnifiedVectorFormat elements_data;
	elements.ToUnifiedFormat(elements_data);
	child_function.function(child_meta_data, elements_data, elements, 0, child_count);
}

void ColumnDataCopyArray(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                         idx_t offset, idx_t copy_count) {
	auto &segment = meta_data.segment;

	// copy the NULL values for the main array vector (the same as for a struct vector)
	TemplatedColumnDataCopy<StructValueCopy>(meta_data, source_data, source, offset, copy_count);

	auto &child_vector = ArrayVector::GetChildMutable(source);
	auto &child_type = child_vector.GetType();
	auto array_size = ArrayType::GetSize(source.GetType());

	if (!meta_data.GetVectorMetaData().child_index.IsValid()) {
		auto child_index = segment.AllocateVector(child_type, meta_data.chunk_data, meta_data.state);
		meta_data.GetVectorMetaData().child_index = meta_data.segment.AddChildIndex(child_index);
	}

	auto &child_function = meta_data.copy_function.child_functions[0];
	auto child_index = segment.GetChildIndex(meta_data.GetVectorMetaData().child_index);
	ColumnDataMetaData child_meta_data(child_function, meta_data, child_index);

	bool any_null = false;
	if (source_data.validity.CanHaveNull()) {
		for (idx_t i = 0; i < copy_count && !any_null; i++) {
			any_null = !source_data.validity.RowIsValid(source_data.sel->get_index(offset + i));
		}
	}
	if (any_null) {
		CopyArrayElementsUnderNullRows(meta_data, child_meta_data, child_function, source_data, child_vector,
		                               array_size, offset, copy_count);
		return;
	}
	UnifiedVectorFormat child_vector_data;
	child_vector.ToUnifiedFormat(child_vector_data);
	if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		// a constant array: copy its child once per row
		for (idx_t i = 0; i < copy_count; i++) {
			child_function.function(child_meta_data, child_vector_data, child_vector, 0, array_size);
		}
		return;
	}
	if (source_data.sel->IsSet()) {
		// the elements of the selected rows, through the child's own selection
		const idx_t child_count = copy_count * array_size;
		auto &element_sel = ChildSelection(meta_data, child_count);
		for (idx_t i = 0; i < copy_count; i++) {
			auto source_idx = source_data.sel->get_index(offset + i);
			for (idx_t j = 0; j < array_size; j++) {
				element_sel.set_index(i * array_size + j,
				                      child_vector_data.sel->get_index(source_idx * array_size + j));
			}
		}
		child_vector_data.sel = &element_sel;
		child_function.function(child_meta_data, child_vector_data, child_vector, 0, child_count);
		return;
	}
	child_function.function(child_meta_data, child_vector_data, child_vector, offset * array_size,
	                        copy_count * array_size);
}

ColumnDataCopyFunction ColumnDataCollection::GetCopyFunction(const LogicalType &type) {
	ColumnDataCopyFunction result;
	column_data_copy_function_t function;
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
		function = ColumnDataCopy<bool>;
		break;
	case PhysicalType::INT8:
		function = ColumnDataCopy<int8_t>;
		break;
	case PhysicalType::INT16:
		function = ColumnDataCopy<int16_t>;
		break;
	case PhysicalType::INT32:
		function = ColumnDataCopy<int32_t>;
		break;
	case PhysicalType::INT64:
		function = ColumnDataCopy<int64_t>;
		break;
	case PhysicalType::INT128:
		function = ColumnDataCopy<hugeint_t>;
		break;
	case PhysicalType::UINT8:
		function = ColumnDataCopy<uint8_t>;
		break;
	case PhysicalType::UINT16:
		function = ColumnDataCopy<uint16_t>;
		break;
	case PhysicalType::UINT32:
		function = ColumnDataCopy<uint32_t>;
		break;
	case PhysicalType::UINT64:
		function = ColumnDataCopy<uint64_t>;
		break;
	case PhysicalType::UINT128:
		function = ColumnDataCopy<uhugeint_t>;
		break;
	case PhysicalType::FLOAT:
		function = ColumnDataCopy<float>;
		break;
	case PhysicalType::DOUBLE:
		function = ColumnDataCopy<double>;
		break;
	case PhysicalType::INTERVAL:
		function = ColumnDataCopy<interval_t>;
		break;
	case PhysicalType::VARCHAR:
		function = ColumnDataCopy<string_t>;
		break;
	case PhysicalType::STRUCT: {
		function = ColumnDataCopyStruct;
		auto &child_types = StructType::GetChildTypes(type);
		for (auto &kv : child_types) {
			result.child_functions.push_back(GetCopyFunction(kv.second));
		}
		break;
	}
	case PhysicalType::LIST: {
		function = ColumnDataCopy<list_entry_t>;
		auto child_function = GetCopyFunction(ListType::GetChildType(type));
		result.child_functions.push_back(child_function);
		break;
	}
	case PhysicalType::ARRAY: {
		function = ColumnDataCopyArray;
		auto child_function = GetCopyFunction(ArrayType::GetChildType(type));
		result.child_functions.push_back(child_function);
		break;
	}
	default:
		throw InternalException("Unsupported type %s for ColumnDataCollection::GetCopyFunction",
		                        EnumUtil::ToString(type.InternalType()));
	}
	result.function = function;
	return result;
}

//===--------------------------------------------------------------------===//
// Compact representations
//===--------------------------------------------------------------------===//
static bool UsesStringHeap(ColumnDataAllocatorType allocator_type) {
	return allocator_type == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR ||
	       allocator_type == ColumnDataAllocatorType::HYBRID;
}

static void AppendConstantEntry(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, Vector &source,
                                idx_t offset, idx_t copy_count) {
	auto &segment = meta_data.segment;
	auto internal_type = source.GetType().InternalType();
	auto source_idx = source_data.sel->get_index(offset);

	ColumnDataConstantValue constant;
	constant.is_valid = source_data.validity.RowIsValid(source_idx);
	if (constant.is_valid) {
		auto type_size = GetTypeIdSize(internal_type);
		D_ASSERT(type_size <= sizeof(constant.data));
		if (internal_type == PhysicalType::VARCHAR) {
			auto value = UnifiedVectorFormat::GetData<string_t>(source_data)[source_idx];
			if (!value.IsInlined()) {
				if (UsesStringHeap(segment.allocator->GetType())) {
					value = segment.heap->AddBlob(value);
				} else {
					// copy the string bytes once into a heap entry
					auto heap_index =
					    segment.AllocateStringHeap(value.GetSize(), meta_data.chunk_data, meta_data.state);
					auto &heap_vdata = segment.GetVectorData(heap_index);
					auto heap_ptr = segment.allocator->GetDataPointer(meta_data.state.current_chunk_state,
					                                                  heap_vdata.block_id, heap_vdata.offset);
					memcpy(heap_ptr, value.GetData(), value.GetSize());
					constant.heap_index = heap_index;
				}
			}
			Store<string_t>(value, constant.data);
		} else {
			memcpy(constant.data, source_data.data + source_idx * type_size, type_size);
		}
	}
	auto &vdata = meta_data.GetVectorMetaData();
	vdata.constant = constant;
	vdata.representation = ColumnDataRepresentation::CONSTANT;
	vdata.count = UnsafeNumericCast<uint32_t>(copy_count);
	// account the metadata bytes that hold the value
	segment.constant_metadata_size += sizeof(ColumnDataConstantValue);
	segment.total_allocated += sizeof(ColumnDataConstantValue);
}

static bool TryExtendConstantEntry(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data,
                                   Vector &source, idx_t offset, idx_t copy_count) {
	if (source.GetVectorType() != VectorType::CONSTANT_VECTOR) {
		return false;
	}
	auto &segment = meta_data.segment;
	auto &vdata = meta_data.GetVectorMetaData();
	D_ASSERT(vdata.count + copy_count <= STANDARD_VECTOR_SIZE);
	auto source_idx = source_data.sel->get_index(offset);
	if (vdata.constant.is_valid != source_data.validity.RowIsValid(source_idx)) {
		return false;
	}
	if (vdata.constant.is_valid) {
		auto internal_type = source.GetType().InternalType();
		if (internal_type == PhysicalType::VARCHAR) {
			auto stored = segment.GetConstantString(meta_data.state.current_chunk_state, vdata);
			auto value = UnifiedVectorFormat::GetData<string_t>(source_data)[source_idx];
			if (stored != value) {
				return false;
			}
		} else {
			auto type_size = GetTypeIdSize(internal_type);
			if (memcmp(vdata.constant.data, source_data.data + source_idx * type_size, type_size) != 0) {
				return false;
			}
		}
	}
	vdata.count += UnsafeNumericCast<uint32_t>(copy_count);
	return true;
}

static void MaterializeConstantEntry(ColumnDataMetaData &meta_data, const LogicalType &type) {
	auto &segment = meta_data.segment;
	auto &state = meta_data.state;
	auto internal_type = type.InternalType();
	auto type_size = GetTypeIdSize(internal_type);
	EnsureVectorDataAllocated(meta_data, meta_data.vector_data_index, type_size);

	auto &vdata = meta_data.GetVectorMetaData();
	auto base_ptr = segment.allocator->GetDataPointer(state.current_chunk_state, vdata.block_id, vdata.offset);
	auto validity_data = ColumnDataCollectionSegment::GetValidityPointerForWriting(base_ptr, type_size);
	ValidityMask validity(validity_data, STANDARD_VECTOR_SIZE);
	validity.SetAllValid(STANDARD_VECTOR_SIZE);

	const idx_t count = vdata.count;
	if (!vdata.constant.is_valid) {
		for (idx_t i = 0; i < count; i++) {
			validity.SetInvalid(i);
		}
	} else if (internal_type == PhysicalType::VARCHAR) {
		auto value = segment.GetConstantString(state.current_chunk_state, vdata);
		auto entries = reinterpret_cast<string_t *>(base_ptr);
		for (idx_t i = 0; i < count; i++) {
			entries[i] = value;
		}
		if (vdata.constant.heap_index.IsValid()) {
			// the entries point into the heap entry: track them so relocated blocks can be repaired
			auto &heap_vdata = segment.GetVectorData(vdata.constant.heap_index);
			auto heap_ptr =
			    segment.allocator->GetDataPointer(state.current_chunk_state, heap_vdata.block_id, heap_vdata.offset);
			vdata.swizzle_data.emplace_back(vdata.constant.heap_index, heap_ptr, 0, UnsafeNumericCast<uint16_t>(count));
		}
	} else {
		for (idx_t i = 0; i < count; i++) {
			memcpy(base_ptr + i * type_size, vdata.constant.data, type_size);
		}
	}
	vdata.representation = ColumnDataRepresentation::FLAT;
	vdata.constant = ColumnDataConstantValue();
	// the constant charge stays counted, like the storage of any superseded entry: batching
	// consumers require that collection sizes never shrink while appending
}

static idx_t DictionaryCodesAllocationSize() {
	return AlignValue(STANDARD_VECTOR_SIZE * sizeof(sel_t));
}

static idx_t GetOrCreateSegmentDictionary(ColumnDataMetaData &meta_data, Vector &dict_child, idx_t dict_size,
                                          const string &dict_id) {
	auto &segment = meta_data.segment;
	auto entry = segment.dictionary_map.find(dict_id);
	if (entry != segment.dictionary_map.end()) {
		auto slot = entry->second;
		auto &dict_data = segment.dictionaries[slot];
		if (dict_data.type != dict_child.GetType() || segment.GetVectorData(dict_data.data_index).count != dict_size) {
			return DConstants::INVALID_INDEX;
		}
		return slot;
	}
	auto &type = dict_child.GetType();
	auto allocator_type = segment.allocator->GetType();
	if (type.InternalType() == PhysicalType::VARCHAR && !UsesStringHeap(allocator_type)) {
		// the dictionary values must stay a single entry with a single string heap
		idx_t heap_size = 0;
		auto strings = FlatVector::GetData<string_t>(dict_child);
		auto &validity = FlatVector::Validity(dict_child);
		for (idx_t i = 0; i < dict_size; i++) {
			if (validity.RowIsValid(i) && !strings[i].IsInlined()) {
				heap_size += strings[i].GetSize();
			}
		}
		if (heap_size > segment.allocator->GetBufferManager().GetBlockSize()) {
			return DConstants::INVALID_INDEX;
		}
	}
	// materialize the dictionary values once for the whole segment
	auto dict_index = segment.AllocateVector(type, meta_data.chunk_data, meta_data.state);
	ColumnDataMetaData dict_meta(meta_data.copy_function, meta_data, dict_index);
	UnifiedVectorFormat dict_format;
	dict_child.ToUnifiedFormat(dict_format);
	meta_data.copy_function.function(dict_meta, dict_format, dict_child, 0, dict_size);

	auto &dict_vdata = segment.GetVectorData(dict_index);
	D_ASSERT(!dict_vdata.next_data.IsValid());
	D_ASSERT(dict_vdata.swizzle_data.size() <= 1);
	SegmentDictionaryData dict_data;
	dict_data.id = dict_id;
	dict_data.type = type;
	dict_data.data_index = dict_index;
	if (allocator_type == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR ||
	    allocator_type == ColumnDataAllocatorType::HYBRID) {
		dict_data.block_ids.insert(dict_vdata.block_id);
		for (auto &swizzle_segment : dict_vdata.swizzle_data) {
			dict_data.block_ids.insert(segment.GetVectorData(swizzle_segment.child_index).block_id);
		}
	}
	auto slot = segment.dictionaries.size();
	segment.dictionaries.push_back(std::move(dict_data));
	segment.dictionary_map[dict_id] = slot;
	return slot;
}

static void WriteDictionaryCodes(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data, idx_t offset,
                                 idx_t copy_count, idx_t target_offset) {
	auto &segment = meta_data.segment;
	auto &vdata = meta_data.GetVectorMetaData();
	auto base_ptr =
	    segment.allocator->GetDataPointer(meta_data.state.current_chunk_state, vdata.block_id, vdata.offset);
	auto codes = reinterpret_cast<sel_t *>(base_ptr);
	for (idx_t i = 0; i < copy_count; i++) {
		codes[target_offset + i] = UnsafeNumericCast<sel_t>(source_data.sel->get_index(offset + i));
	}
}

static bool TryAppendDictionaryEntry(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data,
                                     Vector &source, idx_t offset, idx_t copy_count) {
	auto internal_type = source.GetType().InternalType();
	if (GetTypeIdSize(internal_type) < sizeof(sel_t)) {
		// the codes would be larger than the values
		return false;
	}
	auto dict_size = DictionaryVector::DictionarySize(source);
	if (!dict_size.IsValid() || dict_size.GetIndex() > STANDARD_VECTOR_SIZE) {
		return false;
	}
	auto &dict_id = DictionaryVector::DictionaryId(source);
	if (dict_id.empty()) {
		// an ad hoc selection, not a re-occurring dictionary
		return false;
	}
	auto &dict_child = DictionaryVector::Child(source);
	if (dict_child.GetVectorType() != VectorType::FLAT_VECTOR) {
		return false;
	}
	auto &segment = meta_data.segment;
	if (segment.dictionary_map.find(dict_id) == segment.dictionary_map.end() && copy_count * 2 < dict_size.GetIndex()) {
		// copying a fresh dictionary only pays off when the append covers enough of it - the factor
		// matches the compressed string fallback gate; reusing an existing dictionary is always free
		return false;
	}
	auto slot = GetOrCreateSegmentDictionary(meta_data, dict_child, dict_size.GetIndex(), dict_id);
	if (slot == DConstants::INVALID_INDEX) {
		return false;
	}
	D_ASSERT(!meta_data.GetVectorMetaData().is_allocated);
	segment.AllocateVectorStorage(meta_data.vector_data_index, DictionaryCodesAllocationSize(), meta_data.chunk_data,
	                              &meta_data.state.current_chunk_state);
	// the chunk must reference and pin the dictionary blocks of earlier chunks
	for (auto &block_id : segment.dictionaries[slot].block_ids) {
		meta_data.chunk_data.block_ids.insert(block_id);
	}
	segment.allocator->InitializeChunkState(meta_data.state.current_chunk_state, meta_data.chunk_data);

	auto &vdata = meta_data.GetVectorMetaData();
	vdata.representation = ColumnDataRepresentation::DICTIONARY;
	vdata.dictionary_slot = slot;
	WriteDictionaryCodes(meta_data, source_data, offset, copy_count, 0);
	meta_data.GetVectorMetaData().count = UnsafeNumericCast<uint32_t>(copy_count);
	return true;
}

static bool TryExtendDictionaryEntry(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data,
                                     Vector &source, idx_t offset, idx_t copy_count) {
	if (source.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	auto &segment = meta_data.segment;
	auto &vdata = meta_data.GetVectorMetaData();
	auto &dict_data = segment.dictionaries[vdata.dictionary_slot];
	auto dict_size = DictionaryVector::DictionarySize(source);
	if (!dict_size.IsValid() || DictionaryVector::DictionaryId(source) != dict_data.id) {
		return false;
	}
	if (segment.GetVectorData(dict_data.data_index).count != dict_size.GetIndex()) {
		return false;
	}
	D_ASSERT(vdata.count + copy_count <= STANDARD_VECTOR_SIZE);
	WriteDictionaryCodes(meta_data, source_data, offset, copy_count, vdata.count);
	vdata.count += UnsafeNumericCast<uint32_t>(copy_count);
	return true;
}

static void MaterializeDictionaryEntry(ColumnDataMetaData &meta_data, const LogicalType &type) {
	auto &segment = meta_data.segment;
	auto &state = meta_data.state;
	auto internal_type = type.InternalType();
	auto type_size = GetTypeIdSize(internal_type);

	// copy out the codes before replacing the entry storage
	auto &vdata_before = meta_data.GetVectorMetaData();
	const idx_t count = vdata_before.count;
	const auto slot = vdata_before.dictionary_slot;
	sel_t codes[STANDARD_VECTOR_SIZE];
	auto codes_ptr =
	    segment.allocator->GetDataPointer(state.current_chunk_state, vdata_before.block_id, vdata_before.offset);
	memcpy(codes, codes_ptr, count * sizeof(sel_t));

	// read the dictionary with current pointers and decode into freshly allocated flat storage
	auto dict = segment.ReadSegmentDictionary(state.current_chunk_state, slot);
	auto dict_values = FlatVector::GetData(dict);
	auto &dict_validity = FlatVector::Validity(dict);
	segment.AllocateVectorStorage(meta_data.vector_data_index,
	                              ColumnDataCollectionSegment::GetDataSize(type_size) +
	                                  ValidityMask::STANDARD_MASK_SIZE,
	                              meta_data.chunk_data, &state.current_chunk_state);
	auto &vdata = meta_data.GetVectorMetaData();
	auto base_ptr = segment.allocator->GetDataPointer(state.current_chunk_state, vdata.block_id, vdata.offset);
	auto validity_data = ColumnDataCollectionSegment::GetValidityPointerForWriting(base_ptr, type_size);
	ValidityMask validity(validity_data, STANDARD_VECTOR_SIZE);
	validity.SetAllValid(STANDARD_VECTOR_SIZE);

	for (idx_t i = 0; i < count; i++) {
		auto code = codes[i];
		if (!dict_validity.RowIsValid(code)) {
			validity.SetInvalid(i);
			continue;
		}
		memcpy(base_ptr + i * type_size, dict_values + code * type_size, type_size);
	}
	if (internal_type == PhysicalType::VARCHAR) {
		auto &dict_vdata = segment.GetVectorData(segment.dictionaries[slot].data_index);
		if (!dict_vdata.swizzle_data.empty()) {
			// the decoded entries point into the dictionary heap entry
			auto &dict_swizzle = dict_vdata.swizzle_data[0];
			auto &heap_vdata = segment.GetVectorData(dict_swizzle.child_index);
			auto heap_ptr =
			    segment.allocator->GetDataPointer(state.current_chunk_state, heap_vdata.block_id, heap_vdata.offset);
			vdata.swizzle_data.emplace_back(dict_swizzle.child_index, heap_ptr, 0, UnsafeNumericCast<uint16_t>(count));
		}
	}
	vdata.representation = ColumnDataRepresentation::FLAT;
	vdata.dictionary_slot = DConstants::INVALID_INDEX;
}

//! Writes a constant or dictionary entry out as flat rows, so that rows can be copied after it
static void MaterializeCompactEntry(ColumnDataMetaData &meta_data, const LogicalType &type) {
	auto representation = meta_data.GetVectorMetaData().representation;
	if (representation == ColumnDataRepresentation::CONSTANT) {
		MaterializeConstantEntry(meta_data, type);
	} else if (representation == ColumnDataRepresentation::DICTIONARY) {
		MaterializeDictionaryEntry(meta_data, type);
	}
}

static bool TryAppendCompactVector(ColumnDataMetaData &meta_data, const UnifiedVectorFormat &source_data,
                                   Vector &source, idx_t offset, idx_t copy_count) {
	if (meta_data.segment.allocator->IsManagedResultSet()) {
		// client result sets keep flat data, external consumers may rely on it
		return false;
	}
	auto &vdata = meta_data.GetVectorMetaData();
	switch (vdata.representation) {
	case ColumnDataRepresentation::CONSTANT:
		return TryExtendConstantEntry(meta_data, source_data, source, offset, copy_count);
	case ColumnDataRepresentation::DICTIONARY:
		return TryExtendDictionaryEntry(meta_data, source_data, source, offset, copy_count);
	default:
		break;
	}
	if (vdata.count != 0) {
		return false;
	}
	if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		AppendConstantEntry(meta_data, source_data, source, offset, copy_count);
		return true;
	}
	if (source.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
		return TryAppendDictionaryEntry(meta_data, source_data, source, offset, copy_count);
	}
	return false;
}

static bool IsComplexType(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::STRUCT:
	case PhysicalType::LIST:
	case PhysicalType::ARRAY:
		return true;
	default:
		return false;
	};
}

void ColumnDataCollection::AppendRows(ColumnDataAppendState &state, const vector<UnifiedVectorFormat> &formats,
                                      DataChunk &input, idx_t input_offset, idx_t append_count, bool keep_compact,
                                      ColumnDataChildSelections &child_selections) {
	D_ASSERT(!finished_append);
#ifdef D_ASSERT_IS_ENABLED
	for (idx_t vector_idx = 0; vector_idx < types.size(); vector_idx++) {
		D_ASSERT(input.data[vector_idx].GetType() == types[vector_idx]);
	}
#endif
	auto &segment = *segments.back();
	idx_t remaining = append_count;
	while (remaining > 0) {
		auto &chunk_data = segment.chunk_data.back();
		idx_t append_amount = MinValue<idx_t>(remaining, STANDARD_VECTOR_SIZE - chunk_data.count);
		if (append_amount > 0) {
			const idx_t offset = input_offset + append_count - remaining;
			for (idx_t vector_idx = 0; vector_idx < types.size(); vector_idx++) {
				ColumnDataMetaData meta_data(copy_functions[vector_idx], segment, state, chunk_data,
				                             chunk_data.vector_data[vector_idx]);
				meta_data.child_selections = &child_selections;
				const auto allocated_before = segment.total_allocated;
				if (!keep_compact || !TryAppendCompactVector(meta_data, formats[vector_idx], input.data[vector_idx],
				                                             offset, append_amount)) {
					MaterializeCompactEntry(meta_data, types[vector_idx]);
					copy_functions[vector_idx].function(meta_data, formats[vector_idx], input.data[vector_idx], offset,
					                                    append_amount);
				}
				chunk_data.allocation_sizes[vector_idx] += segment.total_allocated - allocated_before;
			}
			chunk_data.count += append_amount;
		}
		remaining -= append_amount;
		if (remaining > 0) {
			segment.AllocateNewChunk();
			segment.InitializeChunkState(segment.chunk_data.size() - 1, state.current_chunk_state);
		}
	}
	segment.count += append_count;
	count += append_count;
}

void ColumnDataCollection::Append(ColumnDataAppendState &state, DataChunk &input) {
#ifdef D_ASSERT_IS_ENABLED
	D_ASSERT(types == input.GetTypes());
#endif
	for (idx_t vector_idx = 0; vector_idx < types.size(); vector_idx++) {
		if (IsComplexType(input.data[vector_idx].GetType())) {
			input.data[vector_idx].Flatten();
		}
		input.data[vector_idx].ToUnifiedFormat(state.vector_data[vector_idx]);
	}
	ColumnDataChildSelections child_selections;
	AppendRows(state, state.vector_data, input, 0, input.size(), true, child_selections);
}

void ColumnDataCollection::PrepareSelectedFormats(DataChunk &input, idx_t column_count, const SelectionVector &sel,
                                                  idx_t sel_count, vector<UnifiedVectorFormat> &formats) {
	D_ASSERT(input.ColumnCount() >= column_count);
	D_ASSERT(sel_count <= STANDARD_VECTOR_SIZE);
	D_ASSERT(formats.size() >= column_count);
	// each column's format reads its rows through `sel`
	for (idx_t vector_idx = 0; vector_idx < column_count; vector_idx++) {
		auto &vector = input.data[vector_idx];
		if (IsComplexType(vector.GetType())) {
			vector.Flatten();
		}
		auto &format = formats[vector_idx];
		vector.ToUnifiedFormat(format);
		if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
			continue;
		}
		if (!format.sel->IsSet()) {
			format.sel = &sel;
			continue;
		}
		format.owned_sel.Initialize(format.sel->Slice(sel, sel_count));
		format.sel = &format.owned_sel;
	}
}

void ColumnDataCollection::Append(ColumnDataAppendState &state, DataChunk &input, const SelectionVector &sel,
                                  idx_t append_count) {
	PrepareSelectedFormats(input, types.size(), sel, append_count, state.vector_data);
	ColumnDataChildSelections child_selections;
	AppendRows(state, state.vector_data, input, 0, append_count, false, child_selections);
}

void ColumnDataCollection::AppendBatch(DataChunk &input, const SelectionVector &sel, idx_t sel_count,
                                       const vector<ColumnDataSelectionTarget> &targets) {
	if (targets.empty()) {
		return;
	}
	const idx_t column_count = targets[0].collection.ColumnCount();
	// the formats are built once for all targets, which read different positions of `sel`
	vector<UnifiedVectorFormat> formats(column_count);
	PrepareSelectedFormats(input, column_count, sel, sel_count, formats);
	// the targets are appended one after another, so they share the selections over nested columns' children
	ColumnDataChildSelections child_selections;
	for (auto &target : targets) {
		D_ASSERT(target.collection.ColumnCount() == column_count);
		D_ASSERT(target.begin <= target.end && target.end <= sel_count);
		if (target.begin == target.end) {
			continue;
		}
		target.collection.AppendRows(target.state, formats, input, target.begin, target.end - target.begin, false,
		                             child_selections);
	}
}

void ColumnDataCollection::Append(DataChunk &input) {
	ColumnDataAppendState state;
	InitializeAppend(state);
	Append(state, input);
}

void ColumnDataCollection::Append(const ColumnDataCollection &other) {
	ColumnDataAppendState state;
	InitializeAppend(state);
	for (auto &chunk : other.Chunks()) {
		Append(state, chunk);
	}
}

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
void ColumnDataCollection::InitializeScan(ColumnDataScanState &state, ColumnDataScanProperties properties) const {
	vector<column_t> column_ids;
	column_ids.reserve(types.size());
	for (idx_t i = 0; i < types.size(); i++) {
		column_ids.push_back(i);
	}
	InitializeScan(state, std::move(column_ids), properties);
}

void ColumnDataCollection::InitializeScan(ColumnDataScanState &state, vector<column_t> column_ids,
                                          ColumnDataScanProperties properties) const {
	state.db = GetDatabase();
	state.chunk_index = 0;
	state.segment_index = 0;
	state.current_row_index = 0;
	state.next_row_index = 0;
	state.current_chunk_state.handles.clear();
	state.properties = properties;
	state.column_ids = std::move(column_ids);
}

void ColumnDataCollection::InitializeScan(ColumnDataParallelScanState &state,
                                          ColumnDataScanProperties properties) const {
	InitializeScan(state.scan_state, properties);
}

void ColumnDataCollection::InitializeScan(ColumnDataParallelScanState &state, vector<column_t> column_ids,
                                          ColumnDataScanProperties properties) const {
	InitializeScan(state.scan_state, std::move(column_ids), properties);
}

bool ColumnDataCollection::Scan(ColumnDataParallelScanState &state, ColumnDataLocalScanState &lstate,
                                DataChunk &result) const {
	D_ASSERT(result.GetTypes() == types);
	result.Reset();

	idx_t chunk_index;
	idx_t segment_index;
	idx_t row_index;
	{
		lock_guard<mutex> l(state.lock);
		if (!NextScanIndex(state.scan_state, chunk_index, segment_index, row_index)) {
			return false;
		}
	}
	ScanAtIndex(state, lstate, result, chunk_index, segment_index, row_index);
	return true;
}

void ColumnDataCollection::InitializeScanChunk(DataChunk &chunk) const {
	InitializeScanChunk(GetAllocator(), chunk);
}

void ColumnDataCollection::InitializeScanChunk(Allocator &allocator, DataChunk &chunk) const {
	chunk.Initialize(allocator, types);
}

void ColumnDataCollection::InitializeScanChunk(ColumnDataScanState &state, DataChunk &chunk, idx_t capacity) const {
	vector<LogicalType> chunk_types;
	chunk_types.reserve(state.column_ids.size());
	for (idx_t i = 0; i < state.column_ids.size(); i++) {
		auto column_idx = state.column_ids[i];
		D_ASSERT(column_idx < types.size());
		chunk_types.push_back(types[column_idx]);
	}
	chunk.Initialize(GetAllocator(), chunk_types, capacity);
}

bool ColumnDataCollection::NextScanIndex(ColumnDataScanState &state, idx_t &chunk_index, idx_t &segment_index,
                                         idx_t &row_index) const {
	row_index = state.current_row_index = state.next_row_index;
	// check if we still have collections to scan
	if (state.segment_index >= segments.size()) {
		// no more data left in the scan
		return false;
	}
	// check within the current collection if we still have chunks to scan
	while (state.chunk_index >= segments[state.segment_index]->chunk_data.size()) {
		// exhausted all chunks for this internal data structure: move to the next one
		state.chunk_index = 0;
		state.segment_index++;
		state.current_chunk_state.handles.clear();
		if (state.segment_index >= segments.size()) {
			return false;
		}
	}
	state.next_row_index += segments[state.segment_index]->chunk_data[state.chunk_index].count;
	segment_index = state.segment_index;
	chunk_index = state.chunk_index++;
	return true;
}

bool ColumnDataCollection::PrevScanIndex(ColumnDataScanState &state, idx_t &chunk_index, idx_t &segment_index,
                                         idx_t &row_index) const {
	// check within the current segment if we still have chunks to scan
	// Note that state.chunk_index is 1-indexed, with 0 as undefined.
	while (state.chunk_index <= 1) {
		if (!state.segment_index) {
			return false;
		}

		--state.segment_index;
		state.chunk_index = segments[state.segment_index]->chunk_data.size() + 1;
		state.current_chunk_state.handles.clear();
	}

	--state.chunk_index;
	segment_index = state.segment_index;
	chunk_index = state.chunk_index - 1;
	state.next_row_index = state.current_row_index;
	state.current_row_index -= segments[state.segment_index]->chunk_data[chunk_index].count;
	row_index = state.current_row_index;
	return true;
}

void ColumnDataCollection::ScanAtIndex(ColumnDataParallelScanState &state, ColumnDataLocalScanState &lstate,
                                       DataChunk &result, idx_t chunk_index, idx_t segment_index,
                                       idx_t row_index) const {
	if (segment_index != lstate.current_segment_index) {
		lstate.current_chunk_state.handles.clear();
		lstate.current_segment_index = segment_index;
	}
	auto &segment = *segments[segment_index];
	lstate.current_chunk_state.properties = state.scan_state.properties;
	segment.ReadChunk(chunk_index, lstate.current_chunk_state, result, state.scan_state.column_ids);
	lstate.current_row_index = row_index;
	result.Verify(state.scan_state.db);
}

bool ColumnDataCollection::Scan(ColumnDataScanState &state, DataChunk &result) const {
	for (idx_t i = 0; i < state.column_ids.size(); i++) {
		D_ASSERT(result.GetTypes()[i] == types[state.column_ids[i]]);
	}

	result.Reset();

	idx_t chunk_index;
	idx_t segment_index;
	idx_t row_index;
	if (!NextScanIndex(state, chunk_index, segment_index, row_index)) {
		return false;
	}

	// found a chunk to scan -> scan it
	auto &segment = *segments[segment_index];
	state.current_chunk_state.properties = state.properties;
	segment.ReadChunk(chunk_index, state.current_chunk_state, result, state.column_ids);
	result.Verify(state.db);
	return true;
}

unique_ptr<DataChunk> ColumnDataCollection::Scan(ColumnDataScanState &state) const {
	idx_t chunk_index;
	idx_t segment_index;
	idx_t row_index;
	if (!NextScanIndex(state, chunk_index, segment_index, row_index)) {
		return nullptr;
	}

	auto &segment = *segments[segment_index];
	auto result = make_uniq<DataChunk>();
	InitializeScanChunk(state, *result, segment.chunk_data[chunk_index].count);
	state.current_chunk_state.properties = state.properties;
	segment.ReadChunk(chunk_index, state.current_chunk_state, *result, state.column_ids);
	result->Verify(state.db);
	return result;
}

bool ColumnDataCollection::Seek(idx_t seek_idx, ColumnDataScanState &state, DataChunk &result) const {
	//	Idempotency: Don't change anything if the row is already in range
	if (state.current_row_index <= seek_idx && seek_idx < state.next_row_index) {
		return true;
	}

	result.Reset();

	//	Linear scan for now. We could use a current_row_index => chunk map at some point
	//	but most use cases should be pretty local
	idx_t chunk_index;
	idx_t segment_index;
	idx_t row_index;
	while (seek_idx < state.current_row_index) {
		if (!PrevScanIndex(state, chunk_index, segment_index, row_index)) {
			return false;
		}
	}
	while (state.next_row_index <= seek_idx) {
		if (!NextScanIndex(state, chunk_index, segment_index, row_index)) {
			return false;
		}
	}

	// found a chunk to scan -> scan it
	auto &segment = *segments[segment_index];
	state.current_chunk_state.properties = state.properties;
	segment.ReadChunk(chunk_index, state.current_chunk_state, result, state.column_ids);
	result.Verify(state.db);
	return true;
}

void ColumnDataCollection::SeekScan(ColumnDataScanState &state, const ColumnDataChunkPosition &position) const {
	D_ASSERT(position.segment_index < segments.size());
	D_ASSERT(position.chunk_index < segments[position.segment_index]->ChunkCount());
	state.segment_index = position.segment_index;
	state.chunk_index = position.chunk_index;
	state.current_row_index = position.row_offset;
	state.next_row_index = position.row_offset;
	state.current_chunk_state.handles.clear();
}

ColumnDataChunkCursor::ColumnDataChunkCursor(const ColumnDataCollection &collection_p) : collection(collection_p) {
}

bool ColumnDataChunkCursor::Next() {
	auto &segments = collection.GetSegments();
	if (!started) {
		started = true;
	} else if (position.segment_index < segments.size()) {
		position.row_offset += Count();
		position.chunk_index++;
	}
	while (position.segment_index < segments.size() &&
	       position.chunk_index >= segments[position.segment_index]->ChunkCount()) {
		position.segment_index++;
		position.chunk_index = 0;
	}
	return position.segment_index < segments.size();
}

idx_t ColumnDataChunkCursor::Count() const {
	return collection.GetSegments()[position.segment_index]->chunk_data[position.chunk_index].count;
}

idx_t ColumnDataChunkCursor::AllocationSize() const {
	return collection.GetSegments()[position.segment_index]->GetChunkAllocationSize(position.chunk_index);
}

idx_t ColumnDataChunkCursor::AllocationSize(const vector<column_t> &column_ids) const {
	return collection.GetSegments()[position.segment_index]->GetChunkAllocationSize(position.chunk_index, column_ids);
}

ColumnDataRowCollection ColumnDataCollection::GetRows() const {
	return ColumnDataRowCollection(*this);
}

Value ColumnDataCollection::GetValue(idx_t column, idx_t index) const {
	return GetRows().GetValue(column, index);
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
void ColumnDataCollection::Combine(ColumnDataCollection &other) {
	if (other.count == 0) {
		return;
	}
	if (types != other.types) {
		throw InternalException("Attempting to combine ColumnDataCollections with mismatching types");
	}
	if (share_list_children != other.share_list_children) {
		// moved segments would carry shared list children into a collection that does not share them, or the reverse
		throw InternalException("Attempting to combine ColumnDataCollections with mismatching list child sharing");
	}
	this->count += other.count;
	this->segments.reserve(segments.size() + other.segments.size());
	for (auto &other_seg : other.segments) {
		if (other_seg->shared_children.Enabled()) {
			// segments sharing list children move their storage into the accounting of this collection
			if (!shared_child_accounting) {
				shared_child_accounting = make_shared_ptr<ColumnDataSharedChildAccounting>();
			}
			other_seg->shared_children.MoveAccounting(shared_child_accounting);
		}
		segments.push_back(std::move(other_seg));
	}
	other.Reset();
	Verify();
}

void ColumnDataCollection::Swap(ColumnDataCollection &other) {
	if (types != other.types) {
		throw InternalException("Attempting to swap ColumnDataCollections with mismatching types");
	}
	if (share_list_children != other.share_list_children) {
		throw InternalException("Attempting to swap ColumnDataCollections with mismatching list child sharing");
	}
	std::swap(allocator, other.allocator);
	std::swap(allocator_config, other.allocator_config);
	std::swap(types, other.types);
	std::swap(count, other.count);
	std::swap(segments, other.segments);
	std::swap(shared_child_accounting, other.shared_child_accounting);
	std::swap(share_list_children, other.share_list_children);
	std::swap(copy_functions, other.copy_functions);
	std::swap(finished_append, other.finished_append);
	std::swap(partition_index, other.partition_index);
}

void ColumnDataCollection::Truncate(idx_t new_count) {
	if (Count() <= new_count) {
		return;
	}

	//	Run through the segments until we have too many rows
	idx_t segment_index = 0;
	idx_t segment_rows = 0;
	for (; segment_index < segments.size(); ++segment_index) {
		auto &segment = segments[segment_index];
		if (segment_rows + segment->count <= new_count) {
			segment_rows += segment->count;
			if (segment_rows <= new_count) {
				continue;
			}
			segments.resize(segment_index + 1);
			count = new_count;
			break;
		}

		// Replace the last partial segment with a truncated copy.
		auto truncated = std::move(segment);
		segments.resize(segment_index);
		this->count = segment_rows;

		ColumnDataScanState scan;
		DataChunk chunk;
		InitializeScan(scan);
		InitializeScanChunk(scan, chunk);

		//	If this collection has finished_append true, then calling InitializeAppend is not valid.
		//	So build the tail into a new collection and Combine it back in.
		auto tail = make_uniq<ColumnDataCollection>(EnsureAllocator(), types);
		if (share_list_children) {
			tail->EnableSharedListChildren();
		}
		ColumnDataAppendState append;
		tail->InitializeAppend(append);
		idx_t chunk_index = 0;
		while (segment_rows < new_count) {
			scan.current_chunk_state.properties = scan.properties;
			truncated->ReadChunk(chunk_index++, scan.current_chunk_state, chunk, scan.column_ids);
			idx_t append_count = MinValue(chunk.size(), new_count - segment_rows);
			chunk.SetChildCardinality(append_count);
			tail->Append(append, chunk);
			segment_rows += append_count;
		}
		Combine(*tail);
		break;
	}
}

//===--------------------------------------------------------------------===//
// Fetch
//===--------------------------------------------------------------------===//
idx_t ColumnDataCollection::ChunkCount() const {
	idx_t chunk_count = 0;
	for (auto &segment : segments) {
		chunk_count += segment->ChunkCount();
	}
	return chunk_count;
}

void ColumnDataCollection::FetchChunk(idx_t chunk_idx, DataChunk &result) const {
	D_ASSERT(result.GetTypes() == types);
	D_ASSERT(chunk_idx < ChunkCount());
	for (auto &segment : segments) {
		if (chunk_idx >= segment->ChunkCount()) {
			chunk_idx -= segment->ChunkCount();
		} else {
			segment->FetchChunk(chunk_idx, result);
			return;
		}
	}
	throw InternalException("Failed to find chunk in ColumnDataCollection");
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
void ColumnDataCollection::Verify() {
#ifdef DEBUG
	// verify counts
	idx_t total_segment_count = 0;
	for (auto &segment : segments) {
		segment->Verify();
		total_segment_count += segment->count;
	}
	D_ASSERT(total_segment_count == this->count);
#endif
}

// LCOV_EXCL_START
string ColumnDataCollection::ToString() const {
	DataChunk chunk;
	InitializeScanChunk(chunk);

	ColumnDataScanState scan_state;
	InitializeScan(scan_state);

	string result = StringUtil::Format("ColumnDataCollection - [%llu Chunks, %llu Rows]\n", ChunkCount(), Count());
	idx_t chunk_idx = 0;
	idx_t row_count = 0;
	while (Scan(scan_state, chunk)) {
		result +=
		    StringUtil::Format("Chunk %llu - [Rows %llu - %llu]\n", chunk_idx, row_count, row_count + chunk.size()) +
		    chunk.ToString();
		chunk_idx++;
		row_count += chunk.size();
	}

	return result;
}
// LCOV_EXCL_STOP

void ColumnDataCollection::Print() const {
	Printer::Print(ToString());
}

void ColumnDataCollection::Reset() {
	count = 0;
	segments.clear();
	allocator.reset();
}

void ColumnDataCollection::ResetForReuse() {
	count = 0;
	finished_append = false;
	if (segments.empty()) {
		if (allocator) {
			allocator->Reset();
		}
		return;
	}

	// Combined segments can retain an allocator distinct from the collection allocator.
	auto segment_allocator = segments.front()->allocator;
	for (auto &segment : segments) {
		segment->Reset();
	}

	if (segments.size() > 1) {
		segments.resize(1);
	}
	if (segment_allocator.get() != allocator.get()) {
		segment_allocator->ResetPreserveLastBlock();
	}
	if (allocator) {
		allocator->ResetPreserveLastBlock();
	}
}

struct ValueResultEquals {
	bool operator()(const Value &a, const Value &b) const {
		return Value::DefaultValuesAreEqual(a, b);
	}
};

bool ColumnDataCollection::ResultEquals(const ColumnDataCollection &left, const ColumnDataCollection &right,
                                        string &error_message, bool ordered) {
	if (left.ColumnCount() != right.ColumnCount()) {
		error_message = StringUtil::Format("Column count mismatch (%d vs %d)", left.Count(), right.Count());
		return false;
	}
	if (left.Count() != right.Count()) {
		error_message = StringUtil::Format("Row count mismatch (%d vs %d)", left.Count(), right.Count());
		return false;
	}
	auto left_rows = left.GetRows();
	auto right_rows = right.GetRows();
	for (idx_t r = 0; r < left.Count(); r++) {
		for (idx_t c = 0; c < left.ColumnCount(); c++) {
			auto lvalue = left_rows.GetValue(c, r);
			auto rvalue = right_rows.GetValue(c, r);

			if (!Value::DefaultValuesAreEqual(lvalue, rvalue)) {
				error_message =
				    StringUtil::Format("%s <> %s (row: %lld, col: %lld)\n", lvalue.ToString(), rvalue.ToString(), r, c);
				break;
			}
		}
		if (!error_message.empty()) {
			if (ordered) {
				return false;
			} else {
				break;
			}
		}
	}
	if (!error_message.empty()) {
		// do an unordered comparison
		bool found_all = true;
		for (idx_t c = 0; c < left.ColumnCount(); c++) {
			std::unordered_multiset<Value, ValueHashFunction, ValueResultEquals> lvalues;
			for (idx_t r = 0; r < left.Count(); r++) {
				auto lvalue = left_rows.GetValue(c, r);
				lvalues.insert(lvalue);
			}
			for (idx_t r = 0; r < right.Count(); r++) {
				auto rvalue = right_rows.GetValue(c, r);
				auto entry = lvalues.find(rvalue);
				if (entry == lvalues.end()) {
					found_all = false;
					break;
				}
				lvalues.erase(entry);
			}
			if (!found_all) {
				break;
			}
		}
		if (!found_all) {
			return false;
		}
		error_message = string();
	}
	return true;
}

vector<shared_ptr<StringHeap>> ColumnDataCollection::GetHeapReferences() {
	vector<shared_ptr<StringHeap>> result(segments.size(), nullptr);
	for (idx_t segment_idx = 0; segment_idx < segments.size(); segment_idx++) {
		result[segment_idx] = segments[segment_idx]->heap;
	}
	return result;
}

ColumnDataAllocatorType ColumnDataCollection::GetAllocatorType() const {
	return allocator_config.type;
}

BufferManager &ColumnDataCollection::GetBufferManager() const {
	D_ASSERT(allocator_config.type == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
	return GetBufferManagerInternal();
}

const vector<unique_ptr<ColumnDataCollectionSegment>> &ColumnDataCollection::GetSegments() const {
	return segments;
}

void ColumnDataCollection::Serialize(Serializer &serializer) const {
	vector<vector<Value>> values;
	values.resize(ColumnCount());
	for (auto &chunk : Chunks()) {
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			for (idx_t r = 0; r < chunk.size(); r++) {
				values[c].push_back(chunk.GetValue(c, r));
			}
		}
	}
	serializer.WriteProperty(100, "types", types);
	serializer.WriteProperty(101, "values", values);
}

unique_ptr<ColumnDataCollection> ColumnDataCollection::Deserialize(Deserializer &deserializer) {
	auto types = deserializer.ReadProperty<vector<LogicalType>>(100, "types");
	auto values = deserializer.ReadProperty<vector<vector<Value>>>(101, "values");

	auto collection = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), types);
	if (values.empty()) {
		return collection;
	}
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types);

	for (idx_t r = 0; r < values[0].size(); r++) {
		for (idx_t c = 0; c < types.size(); c++) {
			chunk.data[c].Append(values[c][r]);
		}
		// the appends above already grow the child vectors, so chunk.size() reflects the new cardinality
		if (chunk.size() == STANDARD_VECTOR_SIZE) {
			collection->Append(chunk);
			chunk.Reset();
		}
	}
	if (chunk.size() > 0) {
		collection->Append(chunk);
	}
	return collection;
}

} // namespace duckdb
