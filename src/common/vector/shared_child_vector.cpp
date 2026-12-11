#include "duckdb/common/vector/shared_child_vector.hpp"

#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//! NULL-free fixed-size entries in one buffer-managed block. Only SharedChildVector allocates storage, reserves and
//! writes entries, everything else reads written entries through a SharedChildPrefix.
class SharedChildStorage {
public:
	SharedChildStorage(BufferManager &buffer_manager_p, shared_ptr<BlockHandle> block_p, idx_t type_size_p,
	                   idx_t capacity_p)
	    : buffer_manager(buffer_manager_p), block(std::move(block_p)), type_size(type_size_p), capacity(capacity_p),
	      reserved_count(0) {
		static atomic<idx_t> next_id {0};
		id = next_id++;
	}

	//! Allocate storage for 'capacity' entries of 'type_size' bytes, nothing reserved yet. 'pin' pins it for writing
	static shared_ptr<SharedChildStorage> Create(BufferManager &buffer_manager, idx_t type_size, idx_t capacity,
	                                             BufferHandle &pin) {
		D_ASSERT(type_size > 0);
		pin = buffer_manager.Allocate(MemoryTag::COLUMN_DATA, AlignValue(type_size * capacity), false);
		return make_shared_ptr<SharedChildStorage>(buffer_manager, pin.GetBlockHandle(), type_size, capacity);
	}

	BufferHandle Pin() {
		return buffer_manager.Pin(block);
	}
	//! Reserve 'extra' entries behind 'current_end' for writing. At most one reservation succeeds for a given end
	//! position, so reserved regions never overlap. The entries become readable once the writer publishes a prefix
	//! covering them
	bool TryReserve(idx_t current_end, idx_t extra) {
		if (current_end + extra > capacity) {
			return false;
		}
		auto expected = current_end;
		return reserved_count.compare_exchange_strong(expected, current_end + extra);
	}

	BufferManager &buffer_manager;
	shared_ptr<BlockHandle> block;
	const idx_t type_size;
	const idx_t capacity;
	//! The end of the reserved entries, published prefixes never exceed it
	atomic<idx_t> reserved_count;
	idx_t id;
};

SharedChildPrefix::SharedChildPrefix(shared_ptr<SharedChildStorage> storage_p, idx_t count_p)
    : storage(std::move(storage_p)), count(count_p) {
	D_ASSERT(storage && count <= storage->reserved_count.load());
}

idx_t SharedChildPrefix::Capacity() const {
	D_ASSERT(storage);
	return storage->capacity;
}

idx_t SharedChildPrefix::TypeSize() const {
	D_ASSERT(storage);
	return storage->type_size;
}

idx_t SharedChildPrefix::AllocationSize() const {
	D_ASSERT(storage);
	return AlignValue(storage->type_size * storage->capacity);
}

idx_t SharedChildPrefix::StorageId() const {
	D_ASSERT(storage);
	return storage->id;
}

bool SharedChildPrefix::IsBackedBy(const BufferManager &buffer_manager) const {
	return storage && &storage->buffer_manager == &buffer_manager;
}

bool SharedChildPrefix::SharesStorage(const SharedChildPrefix &other) const {
	return storage && storage == other.storage;
}

SharedChildPrefix SharedChildPrefix::Prefix(idx_t new_count) const {
	D_ASSERT(storage && new_count <= count);
	return SharedChildPrefix(storage, new_count);
}

void SharedChildPrefix::CopyTo(data_ptr_t target) const {
	D_ASSERT(storage);
	auto pin = storage->Pin();
	memcpy(target, pin.Ptr(), count * storage->type_size);
}

SharedChildBuffer::SharedChildBuffer(const SharedChildPrefix &prefix, idx_t offset, idx_t count, bool owns_storage)
    : SharedChildBuffer(prefix.storage, prefix.storage->Pin(), offset, count, owns_storage) {
	D_ASSERT(offset + count <= prefix.Count());
}

SharedChildBuffer::SharedChildBuffer(shared_ptr<SharedChildStorage> storage_p, BufferHandle pin_p, idx_t offset,
                                     idx_t count, bool owns_storage_p)
    : StandardVectorBuffer(pin_p.GetDataMutable() + offset * storage_p->type_size, count_t(count),
                           storage_p->type_size),
      storage(std::move(storage_p)), pin(std::move(pin_p)), view_offset(offset), owns_storage(owns_storage_p) {
	buffer_type = VectorBufferType::SHARED_DATA_BUFFER;
}

SharedChildBuffer::~SharedChildBuffer() {
}

SharedChildPrefix SharedChildBuffer::GetUnchangedPrefix() const {
	// the storage holds no NULLs, a view presents it as long as no NULL was written to the view
	if (!storage || vector_type != VectorType::FLAT_VECTOR || view_offset != 0 || !validity.CannotHaveNull()) {
		return SharedChildPrefix();
	}
	return SharedChildPrefix(storage, capacity);
}

void SharedChildBuffer::Release() {
	storage.reset();
	pin = BufferHandle();
	owns_storage = false;
	buffer_type = VectorBufferType::STANDARD_BUFFER;
}

void SharedChildBuffer::DetachData(idx_t new_capacity) {
	D_ASSERT(storage);
	if (new_capacity > DConstants::MAX_VECTOR_SIZE / type_size) {
		throw OutOfRangeException("Vector capacity is too large");
	}
	auto private_data = Allocator::DefaultAllocator().Allocate(new_capacity * type_size);
	memcpy(private_data.get(), data_ptr, MinValue(capacity, new_capacity) * type_size);
	allocated_data = std::move(private_data);
	data_ptr = allocated_data.get();
	if (new_capacity != capacity) {
		validity.Resize(new_capacity);
	}
	capacity = new_capacity;
	Release();
}

data_ptr_t SharedChildBuffer::GetDataMutable() {
	if (storage) {
		DetachData(capacity);
	}
	return StandardVectorBuffer::GetDataMutable();
}

void SharedChildBuffer::ResetCapacity(idx_t capacity_p) {
	if (storage) {
		// the viewed entries are discarded, the buffer continues as a StandardVectorBuffer that allocates on use
		Release();
		data_ptr = nullptr;
		allocated_data = AllocatedData(Allocator::DefaultAllocator());
	}
	StandardVectorBuffer::ResetCapacity(capacity_p);
}

void SharedChildBuffer::SetValue(const LogicalType &type, idx_t index, const Value &val) {
	if (storage && !val.IsNull()) {
		DetachData(capacity);
	}
	// a NULL only writes the view's own validity
	StandardVectorBuffer::SetValue(type, index, val);
}

idx_t SharedChildBuffer::GetAllocationSize() const {
	auto size = StandardVectorBuffer::GetAllocationSize();
	if (storage && owns_storage) {
		size += AlignValue(storage->type_size * storage->capacity);
	}
	return size;
}

buffer_ptr<VectorBuffer> SharedChildBuffer::SliceInternal(const LogicalType &type, idx_t offset, idx_t end) {
	if (!storage) {
		return StandardVectorBuffer::SliceInternal(type, offset, end);
	}
	D_ASSERT(end <= capacity);
	const auto count = end - offset;
	auto result =
	    make_buffer<SharedChildBuffer>(SharedChildPrefix(storage, view_offset + capacity), view_offset + offset, count);
	// the slice reads the view's validity, including NULLs written to the view
	result->validity.Slice(validity, offset, count);
	return std::move(result);
}

buffer_ptr<VectorBuffer> SharedChildBuffer::ConstantSliceInternal(const LogicalType &type, count_t count) {
	if (!storage) {
		return StandardVectorBuffer::ConstantSliceInternal(type, count);
	}
	// a constant aliasing the storage could be written, copy the single entry instead
	return ConstantReferenceInternal(type, 0, count);
}

void SharedChildBuffer::CopyInternal(const Vector &source, const SelectionVector &source_sel, idx_t source_count,
                                     idx_t source_offset, idx_t target_offset, idx_t copy_count) {
	if (storage) {
		DetachData(capacity);
	}
	StandardVectorBuffer::CopyInternal(source, source_sel, source_count, source_offset, target_offset, copy_count);
}

void SharedChildBuffer::ReserveInternal(idx_t new_size) {
	if (storage) {
		DetachData(new_size);
		return;
	}
	StandardVectorBuffer::ReserveInternal(new_size);
}

SharedChildPrefix SharedChildVector::GetUnchangedPrefix(const Vector &child) {
	if (child.GetVectorType() != VectorType::FLAT_VECTOR) {
		return SharedChildPrefix();
	}
	auto &buffer = child.GetBufferRef();
	if (!buffer || buffer->GetBufferType() != VectorBufferType::SHARED_DATA_BUFFER) {
		return SharedChildPrefix();
	}
	return buffer->Cast<SharedChildBuffer>().GetUnchangedPrefix();
}

void SharedChildVector::SetView(Vector &result, const SharedChildPrefix &prefix) {
	D_ASSERT(prefix);
	result.SetBuffer(make_buffer<SharedChildBuffer>(prefix, 0, prefix.Count()));
}

//! Whether any of 'count' entries of 'source' from 'offset' (selected by 'sel') is NULL
static bool HasNull(const Vector &source, const SelectionVector &sel, idx_t offset, idx_t count) {
	UnifiedVectorFormat format;
	source.ToUnifiedFormat(format);
	if (format.validity.CannotHaveNull()) {
		return false;
	}
	for (idx_t i = 0; i < count; i++) {
		if (!format.validity.RowIsValid(format.sel->get_index(sel.get_index(offset + i)))) {
			return true;
		}
	}
	return false;
}

//! Copy the values of 'count' NULL-free entries of 'source' into 'pin' from 'target_offset'. The entries are of a
//! constant-size type, so their values hold no references into the temporary target vector
static void WriteEntries(SharedChildStorage &storage, BufferHandle &pin, const Vector &source,
                         const SelectionVector &sel, idx_t source_offset, idx_t target_offset, idx_t count) {
	D_ASSERT(TypeIsConstantSize(source.GetType().InternalType()));
	Vector target(source.GetType(), pin.GetDataMutable() + target_offset * storage.type_size, count);
	VectorOperations::Copy(source, target, sel, source_offset + count, source_offset, 0, count);
}

SharedChildPrefix SharedChildVector::Materialize(BufferManager &buffer_manager, const Vector &source,
                                                 const SelectionVector &sel, idx_t source_offset, idx_t count) {
	const auto internal_type = source.GetType().InternalType();
	// variable-size and nested values reference memory the storage does not own
	if (!TypeIsConstantSize(internal_type) || HasNull(source, sel, source_offset, count)) {
		return SharedChildPrefix();
	}
	BufferHandle pin;
	auto storage = SharedChildStorage::Create(buffer_manager, GetTypeIdSize(internal_type), count, pin);
	auto reserved = storage->TryReserve(0, count);
	D_ASSERT(reserved);
	(void)reserved;
	WriteEntries(*storage, pin, source, sel, source_offset, 0, count);
	return SharedChildPrefix(std::move(storage), count);
}

bool SharedChildVector::TryExtend(BufferManager &buffer_manager, const Vector &prefix_child, const list_entry_t &prefix,
                                  const vector<SharedChildExtra> &extras, Vector &result_child, idx_t &result_offset) {
	auto source = GetUnchangedPrefix(prefix_child);
	if (!source || !source.IsBackedBy(buffer_manager)) {
		return false;
	}
	D_ASSERT(TypeIsConstantSize(prefix_child.GetType().InternalType()));
	D_ASSERT(prefix.offset + prefix.length <= source.Count());
	auto &incremental = *FlatVector::IncrementalSelectionVector();
	idx_t extra_count = 0;
	for (auto &extra : extras) {
		if (extra.child.GetType().InternalType() != prefix_child.GetType().InternalType() ||
		    HasNull(extra.child, incremental, extra.entry.offset, extra.entry.length)) {
			return false;
		}
		extra_count += extra.entry.length;
	}
	const auto prefix_end = prefix.offset + prefix.length;
	const auto required = prefix.length + extra_count;

	shared_ptr<SharedChildStorage> target;
	BufferHandle pin;
	idx_t write_offset;
	bool owns_storage;
	if (source.storage->TryReserve(prefix_end, extra_count)) {
		// the entries behind the prefix are reserved for this extension, no published prefix covers them
		target = source.storage;
		pin = target->Pin();
		write_offset = prefix_end;
		result_offset = prefix.offset;
		owns_storage = false;
	} else {
		if (required <= STANDARD_VECTOR_SIZE) {
			// a list that fits a vector is cheaper to concatenate the regular way
			return false;
		}
		// copy the prefix once into storage with room to grow, so appends stay amortized constant
		target = SharedChildStorage::Create(buffer_manager, source.TypeSize(), NextPowerOfTwo(required + 1), pin);
		auto reserved = target->TryReserve(0, required);
		D_ASSERT(reserved);
		(void)reserved;
		WriteEntries(*target, pin, prefix_child, incremental, prefix.offset, 0, prefix.length);
		write_offset = prefix.length;
		result_offset = 0;
		owns_storage = true;
	}
	for (auto &extra : extras) {
		WriteEntries(*target, pin, extra.child, incremental, extra.entry.offset, write_offset, extra.entry.length);
		write_offset += extra.entry.length;
	}
	// publish the written prefix
	const auto published = result_offset + required;
	result_child.SetBuffer(
	    make_buffer<SharedChildBuffer>(SharedChildPrefix(std::move(target), published), 0, published, owns_storage));
	return true;
}

} // namespace duckdb
