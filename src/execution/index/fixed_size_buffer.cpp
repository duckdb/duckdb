#include "duckdb/execution/index/fixed_size_buffer.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/bit_utils.hpp"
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

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, idx_t segment_count, idx_t allocation_size)
    : block_manager(block_manager), segment_count(segment_count), allocation_size(allocation_size),
      first_free_word_hint(0), dirty(false), vacuum(false), loaded(false), block_pointer(), in_memory_ptr(nullptr),
      block_handle(nullptr) {
}

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, MemoryTag memory_tag)
    : FixedSizeBuffer(block_manager, 0, 0) {
	auto &buffer_manager = block_manager.buffer_manager;
	buffer_handle = buffer_manager.Allocate(memory_tag, &block_manager, false);
	block_handle = buffer_handle.GetBlockHandle();

	// Zero-initialize the buffer as it might get serialized to storage.
	auto block_size = block_manager.GetBlockSize();
	auto data_ptr = buffer_handle.GetDataMutable();
	memset(data_ptr, 0, block_size);
	in_memory_ptr.store(data_ptr, std::memory_order_release);
}

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, const idx_t segment_count, const idx_t allocation_size,
                                 shared_ptr<BlockHandle> block_handle_p)
    : block_manager(block_manager), segment_count(segment_count), allocation_size(allocation_size),
      first_free_word_hint(0), dirty(false), vacuum(false), loaded(false), block_pointer(), in_memory_ptr(nullptr),
      block_handle(std::move(block_handle_p)) {
	D_ASSERT(block_handle);
	buffer_handle = block_manager.buffer_manager.Pin(block_handle);
	D_ASSERT(buffer_handle.IsValid());
	in_memory_ptr.store(buffer_handle.GetDataMutable(), std::memory_order_release);
}

FixedSizeBuffer::FixedSizeBuffer(BlockManager &block_manager, const idx_t segment_count, const idx_t allocation_size,
                                 const BlockPointer &block_pointer)
    : block_manager(block_manager), segment_count(segment_count), allocation_size(allocation_size),
      first_free_word_hint(0), dirty(false), vacuum(false), loaded(false), block_pointer(block_pointer),
      in_memory_ptr(nullptr) {
	D_ASSERT(block_pointer.IsValid());
	block_handle = block_manager.RegisterBlock(block_pointer.block_id, MemoryTag::BASE_TABLE);
	D_ASSERT(block_handle->BlockId() < MAXIMUM_BLOCK);
}

FixedSizeBuffer::~FixedSizeBuffer() {
	lock_guard<mutex> l(lock);
	AssertNoReaders();

	if (InMemory()) {
		// we can have multiple readers on a pinned block, and unpinning the buffer handle
		// decrements the reader count on the underlying block handle (Destroy() unpins)
		in_memory_ptr.store(nullptr, std::memory_order_relaxed);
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

void FixedSizeBuffer::DisownBlock() {
	lock_guard<mutex> l(lock);
	block_pointer = BlockPointer();
}

void FixedSizeBuffer::Finalize(shared_ptr<BlockHandle> block_handle_p, uint32_t offset) {
	AssertNoReaders();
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
	AssertNoReaders();
	D_ASSERT(RequiresPersist());
	D_ASSERT(segment_count != 0);
	D_ASSERT(&partial_block_manager.GetBlockManager() == &block_manager);

	// We cannot persist a buffer which is not in memory.
	if (!InMemory()) {
		throw InternalException("invalid or missing buffer in FixedSizeAllocator");
	}

	const auto new_allocation_size = GetNewAllocationSize(available_segments, segment_size, bitmask_offset);
	auto result = make_shared_ptr<FixedSizeBuffer>(block_manager, segment_count, new_allocation_size);
	// Index::Checkpoint has no context, so the blocks are written with the database-wide one
	auto &context = block_manager.buffer_manager.GetDatabase().GetContext();
	auto new_block_pointer =
	    partial_block_manager.Write(context, result, buffer_handle, NumericCast<uint32_t>(new_allocation_size));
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
	auto data_ptr = new_buffer_handle.GetDataMutable();
	memcpy(data_ptr, pinned_buffer_handle.Ptr() + block_pointer.offset, allocation_size);
	memset(data_ptr + allocation_size, 0, block_size - allocation_size);

	buffer_handle = std::move(new_buffer_handle);
	block_handle = std::move(new_block_handle);
	in_memory_ptr.store(data_ptr, std::memory_order_release);
}

uint32_t FixedSizeBuffer::AllocateSegment(const idx_t bitmask_count, const idx_t available_segments) {
	D_ASSERT(segment_count < available_segments);

	// Get a handle to the buffer's validity mask (offset 0).
	SegmentHandle handle(*this, 0);
	handle.MarkModified();
	const auto data = handle.GetPtr<validity_t>();

	for (idx_t entry_idx = first_free_word_hint; entry_idx < bitmask_count; entry_idx++) {
		const auto entry = data[entry_idx];
		if (entry == 0) {
			continue;
		}

		const auto first_valid_bit = CountZeros<validity_t>::Trailing(entry);
		const auto offset = entry_idx * ValidityMask::BITS_PER_VALUE + first_valid_bit;
		if (offset >= available_segments) {
			break;
		}
		const auto remaining = entry & (entry - 1);
		data[entry_idx] = remaining;
		segment_count++;
		first_free_word_hint = remaining != 0 ? entry_idx : entry_idx + 1;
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
	mask.SetValidUnsafe(offset);

	segment_count--;
	const auto entry_idx = offset / ValidityMask::BITS_PER_VALUE;
	first_free_word_hint = MinValue(first_free_word_hint, entry_idx);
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

void SegmentHandle::InitSlow(const idx_t offset) {
	lock_guard<mutex> l(buffer_ptr->lock);

	if (!buffer_ptr->InMemory() && !buffer_ptr->loaded) {
		buffer_ptr->LoadFromDisk();
	}
	if (!buffer_ptr->InMemory() && buffer_ptr->loaded) {
		buffer_ptr->buffer_handle = buffer_ptr->block_manager.buffer_manager.Pin(buffer_ptr->block_handle);
		buffer_ptr->in_memory_ptr.store(buffer_ptr->buffer_handle.GetDataMutable(), std::memory_order_release);
	}

	D_ASSERT(buffer_ptr->InMemory());
	ptr = buffer_ptr->buffer_handle.GetDataMutable() + offset;
	buffer_ptr->IncrementReaders();
}

} // namespace duckdb
