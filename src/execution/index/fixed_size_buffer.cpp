#include "duckdb/execution/index/fixed_size_buffer.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/partial_block_manager.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// FixedSizeBuffer
//===--------------------------------------------------------------------===//

constexpr idx_t FixedSizeBuffer::BASE[];
constexpr uint8_t FixedSizeBuffer::SHIFT[];

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, idx_t segment_count, idx_t allocation_size,
                                 FixedSizeBufferPin pin)
    : block_manager(block_manager), readers(0), segment_count(segment_count), allocation_size(allocation_size),
      dirty(false), vacuum(false), loaded(false), block_pointer(), block_handle(nullptr) {
	if (pin == FixedSizeBufferPin::RELEASABLE) {
		// Without a registry, e.g., with a custom buffer manager, the pin stays permanent.
		idle_pin_registry = block_manager.buffer_manager.GetIdlePinRegistry();
	}
}

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, MemoryTag memory_tag, FixedSizeBufferPin pin)
    : FixedSizeBuffer(block_manager, 0, 0, pin) {
	auto &buffer_manager = block_manager.buffer_manager;
	// The block cannot be destroyed, so when the buffer manager evicts it, it goes to the temporary directory.
	buffer_handle = buffer_manager.Allocate(memory_tag, &block_manager, false);
	block_handle = buffer_handle.GetBlockHandle();
	loaded = true;

	// Zero-initialize the buffer as it might get serialized to storage.
	auto block_size = block_manager.GetBlockSize();
	memset(buffer_handle.GetDataMutable(), 0, block_size);
	// Once registered, the pin can be released at any time.
	RegisterPin();
}

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, const idx_t segment_count, const idx_t allocation_size,
                                 shared_ptr<BlockHandle> block_handle_p, FixedSizeBufferPin pin)
    : FixedSizeBuffer(block_manager, segment_count, allocation_size, pin) {
	block_handle = std::move(block_handle_p);
	D_ASSERT(block_handle);
	buffer_handle = block_manager.buffer_manager.Pin(block_handle);
	D_ASSERT(buffer_handle.IsValid());
	loaded = true;
	RegisterPin();
}

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, const idx_t segment_count, const idx_t allocation_size,
                                 const BlockPointer &block_pointer_p, FixedSizeBufferPin pin)
    : FixedSizeBuffer(block_manager, segment_count, allocation_size, pin) {
	D_ASSERT(block_pointer_p.IsValid());
	block_handle = block_manager.RegisterBlock(block_pointer_p.block_id, MemoryTag::BASE_TABLE);
	D_ASSERT(block_handle->BlockId() < MAXIMUM_BLOCK);
	block_pointer = block_pointer_p;
}

FixedSizeBuffer::~FixedSizeBuffer() {
	if (idle_pin_registry) {
		// The registry must not reach the buffer anymore.
		idle_pin_registry->Unregister(*this);
	}
	lock_guard<mutex> l(lock);
	D_ASSERT(readers == 0);

	if (IsPinned()) {
		// we can have multiple readers on a pinned block, and unpinning the buffer handle
		// decrements the reader count on the underlying block handle (Destroy() unpins)
		buffer_handle.Destroy();
	}
	if (OnDisk()) {
		// marking a block as modified decreases the reference count of multi-use blocks
		// this must not throw out of a destructor, e.g., if the block ids of a corrupt file overlap
		try {
			block_manager.MarkBlockAsModified(block_pointer.block_id);
		} catch (...) { // NOLINT
		}
	}
}

data_ptr_t FixedSizeBuffer::GetDeprecated(const bool dirty_p) {
	lock_guard<mutex> l(lock);
	if (idle_pin_registry) {
		throw InternalException("FixedSizeAllocator::Get requires buffers with a permanent pin, use segment handles");
	}
	if (!IsPinned()) {
		Pin();
	}
	if (dirty_p) {
		dirty = dirty_p;
	}
	return buffer_handle.GetDataMutable();
}

void FixedSizeBuffer::Pin() {
	D_ASSERT(!IsPinned());
	// Pinning can make the registry try-lock registered buffers, and the caller holds the lock of this one.
	D_ASSERT(!idle_pin_registry || !idle_pin_registry->IsRegistered(*this));
	if (idle_pin_registry && idle_pin_registry->ShouldFailPin()) {
		throw IOException("Failed to pin an index buffer (debug_fail_index_buffer_pin)");
	}
	if (!loaded) {
		LoadFromDisk();
	} else {
		// The buffer released its pin: pin the transient block again, reading it back, if it was evicted.
		buffer_handle = block_manager.buffer_manager.Pin(block_handle);
		D_ASSERT(buffer_handle.IsValid());
	}
	RegisterPin();
}

void FixedSizeBuffer::RegisterPin() {
	if (idle_pin_registry) {
		idle_pin_registry->Register(*this);
	}
}

bool FixedSizeBuffer::ReleaseIdlePin() {
	if (!idle_pin_registry || readers != 0 || !IsPinned()) {
		return false;
	}
	// Without a temporary directory the block cannot be evicted: it would only slow its eviction queue down.
	if (!block_manager.buffer_manager.HasTemporaryDirectory()) {
		return false;
	}
	D_ASSERT(loaded);
	buffer_handle.Destroy();
	return true;
}

bool FixedSizeBuffer::TryReleaseIdlePin() {
	// A segment handle that is pinning the buffer holds the lock: the buffer is in use.
	unique_lock<mutex> l(lock, std::try_to_lock);
	if (!l.owns_lock()) {
		return false;
	}
	return ReleaseIdlePin();
}

void FixedSizeBuffer::DisownBlock() {
	lock_guard<mutex> l(lock);
	block_pointer = BlockPointer();
}

void FixedSizeBuffer::Finalize(shared_ptr<BlockHandle> block_handle_p, uint32_t offset) {
	D_ASSERT(readers == 0);
	D_ASSERT(!buffer_handle.IsValid());
	D_ASSERT(block_handle_p);
	D_ASSERT(block_handle_p->BlockId() < MAXIMUM_BLOCK);
	D_ASSERT(!OnDisk() || block_pointer.block_id == block_handle_p->BlockId());
	D_ASSERT(!OnDisk() || block_pointer.offset == offset);

	block_pointer = BlockPointer(block_handle_p->BlockId(), offset);
	block_handle = std::move(block_handle_p);
	dirty = false;
}

shared_ptr<FixedSizeBuffer> FixedSizeBuffer::Persist(PartialBlockManager &partial_block_manager,
                                                     const idx_t available_segments, const idx_t segment_size,
                                                     const idx_t bitmask_offset) {
	D_ASSERT(readers == 0);
	D_ASSERT(RequiresPersist());
	D_ASSERT(segment_count != 0);
	D_ASSERT(&partial_block_manager.GetBlockManager() == &block_manager);

	// We cannot persist a buffer which is not loaded.
	if (!IsLoaded()) {
		throw InternalException("invalid or missing buffer in FixedSizeAllocator");
	}

	// The write allocates, which can release the buffer's own pin: keep the block pinned for the whole write.
	shared_ptr<BlockHandle> transient_block;
	{
		lock_guard<mutex> l(lock);
		transient_block = block_handle;
	}
	auto pinned_block = block_manager.buffer_manager.Pin(transient_block);

	const auto new_allocation_size = GetNewAllocationSize(available_segments, segment_size, bitmask_offset);
	const auto pin = idle_pin_registry ? FixedSizeBufferPin::RELEASABLE : FixedSizeBufferPin::PERMANENT;
	auto result = make_shared_ptr<FixedSizeBuffer>(block_manager, segment_count, new_allocation_size, pin);
	// Index::Checkpoint has no context, so the blocks are written with the database-wide one
	auto &context = block_manager.buffer_manager.GetDatabase().GetContext();
	auto new_block_pointer =
	    partial_block_manager.Write(context, *result, pinned_block, NumericCast<uint32_t>(new_allocation_size));
	if (!new_block_pointer) {
		throw InternalException("failed to write FixedSizeBuffer to a partial block");
	}
	// Checkpoint metadata is collected before shared partial blocks are flushed.
	result->block_pointer = *new_block_pointer;
	result->block_handle = block_manager.RegisterBlock(new_block_pointer->block_id, MemoryTag::BASE_TABLE);
	return result;
}

void FixedSizeBuffer::LoadFromDisk() {
	D_ASSERT(block_pointer.IsValid());
	D_ASSERT(block_handle && block_handle->BlockId() < MAXIMUM_BLOCK);
	D_ASSERT(!dirty);

	// Pin the partial block.
	auto &buffer_manager = block_manager.buffer_manager;
	auto pinned_buffer_handle = buffer_manager.Pin(block_handle);

	// block_pointer.offset and allocation_size come straight from the index's on-disk metadata - verify the read
	// stays within the (fixed-size) source and destination blocks before copying out of either of them.
	auto block_size = block_manager.GetBlockSize();
	if (allocation_size > block_size || block_pointer.offset > block_size - allocation_size) {
		throw DataCorruptionException("Corrupted index buffer: offset %llu with allocation size %llu exceeds the "
		                              "block size %llu",
		                              block_pointer.offset, allocation_size, block_size);
	}

	// Copy the (partial) data into a new (not yet disk-backed) buffer handle.
	shared_ptr<BlockHandle> new_block_handle;
	auto new_buffer_handle = buffer_manager.Allocate(MemoryTag::ART_INDEX, &block_manager, false);
	new_block_handle = new_buffer_handle.GetBlockHandle();
	memcpy(new_buffer_handle.GetDataMutable(), pinned_buffer_handle.Ptr() + block_pointer.offset, allocation_size);
	memset(new_buffer_handle.GetDataMutable() + allocation_size, 0, block_size - allocation_size);

	buffer_handle = std::move(new_buffer_handle);
	block_handle = std::move(new_block_handle);
	loaded = true;
}

uint32_t FixedSizeBuffer::AllocateSegment(const idx_t bitmask_count, const idx_t available_segments) {
	D_ASSERT(segment_count < available_segments);

	// Get a handle to the buffer's validity mask (offset 0).
	SegmentHandle handle(*this, 0);
	handle.MarkModified();
	const auto bitmask_ptr = handle.GetPtr<validity_t>();

	ValidityMask mask(bitmask_ptr, available_segments);
	const auto data = mask.GetData();

	// fills up a buffer sequentially before searching for free bits
	if (mask.RowIsValid(segment_count)) {
		const auto offset = segment_count;
		mask.SetInvalid(offset);
		segment_count++;
		return UnsafeNumericCast<uint32_t>(offset);
	}

	for (idx_t entry_idx = 0; entry_idx < bitmask_count; entry_idx++) {
		// get an entry with free bits
		if (data[entry_idx] == 0) {
			continue;
		}

		// find the position of the free bit
		auto entry = data[entry_idx];
		idx_t first_valid_bit = 0;

		// this loop finds the position of the rightmost set bit in entry and stores it
		// in first_valid_bit
		for (idx_t i = 0; i < 6; i++) {
			// set the left half of the bits of this level to zero and test if the entry is still not zero
			if (entry & BASE[i]) {
				// first valid bit is in the rightmost s[i] bits
				// permanently set the left half of the bits to zero
				entry &= BASE[i];
			} else {
				// first valid bit is in the leftmost s[i] bits
				// shift by s[i] for the next iteration and add s[i] to the position of the rightmost set bit
				entry >>= SHIFT[i];
				first_valid_bit += SHIFT[i];
			}
		}
		D_ASSERT(entry);

		const auto offset = entry_idx * sizeof(validity_t) * 8 + first_valid_bit;
		D_ASSERT(mask.RowIsValid(offset));
		mask.SetInvalid(offset);
		segment_count++;
		return UnsafeNumericCast<uint32_t>(offset);
	}

	throw InternalException("Invalid bitmask for FixedSizeAllocator");
}

void FixedSizeBuffer::FreeSegment(const idx_t offset, const idx_t available_segments) {
	D_ASSERT(segment_count > 0);
	D_ASSERT(offset < available_segments);

	SegmentHandle handle(*this, 0);
	handle.MarkModified();
	const auto bitmask_ptr = handle.GetPtr<validity_t>();

	ValidityMask mask(bitmask_ptr, available_segments);
	D_ASSERT(!mask.RowIsValid(offset));
	mask.SetValid(offset);

	segment_count--;
}

void FixedSizeBuffer::SetAllocationSize(const idx_t available_segments, const idx_t segment_size,
                                        const idx_t bitmask_offset) {
	if (!dirty) {
		return;
	}

	allocation_size = GetNewAllocationSize(available_segments, segment_size, bitmask_offset);
}

idx_t FixedSizeBuffer::GetNewAllocationSize(const idx_t available_segments, const idx_t segment_size,
                                            const idx_t bitmask_offset) {
	// We traverse from the back. A binary search would be faster.
	// However, buffers are often (almost) full, so the overhead is acceptable.

	// Get a handle to the buffer's validity mask (offset 0).
	SegmentHandle handle(*this, 0);
	const auto bitmask_ptr = handle.GetPtr<validity_t>();
	const ValidityMask mask(bitmask_ptr, available_segments);

	auto max_offset = available_segments;
	for (idx_t i = available_segments; i > 0; i--) {
		if (!mask.RowIsValid(i - 1)) {
			max_offset = i;
			break;
		}
	}
	return max_offset * segment_size + bitmask_offset;
}

SegmentHandle::SegmentHandle(FixedSizeBuffer &buffer_p, const idx_t offset) : buffer_ptr(buffer_p) {
	// Pinning and counting the reader under the lock keeps the pin until this handle is gone.
	lock_guard<mutex> l(buffer_ptr->lock);
	if (!buffer_ptr->IsPinned()) {
		buffer_ptr->Pin();
	}
	ptr = buffer_ptr->buffer_handle.GetDataMutable() + offset;
	buffer_ptr->readers++;
}

} // namespace duckdb
