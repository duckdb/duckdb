//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/fixed_size_buffer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/block_packable.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/buffer/buffer_handle.hpp"
#include "duckdb/storage/buffer/idle_pin_registry.hpp"
#include "duckdb/storage/block_manager.hpp"

namespace duckdb {

class FixedSizeAllocator;
class PartialBlockManager;

//! How long a FixedSizeBuffer keeps the pin on its memory.
enum class FixedSizeBufferPin : uint8_t {
	//! Until the buffer is destroyed.
	PERMANENT,
	//! While segment handles use the buffer; otherwise the pin is idle, and the buffer pool's idle pin registry
	//! decides when the buffer releases it. The buffer manager can evict the memory of a released buffer.
	RELEASABLE
};

//! A fixed-size buffer holds fixed-size segments of data. It lazily deserializes a buffer, if on-disk and not
//! in memory, and it only serializes dirty and non-written buffers to disk during serialization.
//! A buffer is either not loaded (its data is in its on-disk block), or loaded into a transient block, which it
//! holds pinned or, with FixedSizeBufferPin::RELEASABLE, has released until the next segment handle pins it again.
class FixedSizeBuffer : public BlockPackable, public IdlePinHolder {
	friend class FixedSizeAllocator;
	friend class SegmentHandle;

public:
	//! Constants for fast offset calculations in the bitmask
	static constexpr idx_t BASE[] = {0x00000000FFFFFFFF, 0x0000FFFF, 0x00FF, 0x0F, 0x3, 0x1};
	static constexpr uint8_t SHIFT[] = {32, 16, 8, 4, 2, 1};

public:
	//! Constructor for checkpoint metadata awaiting its packed backing buffer
	FixedSizeBuffer(BlockManager &block_manager, idx_t segment_count, idx_t allocation_size, FixedSizeBufferPin pin);
	//! Constructor for a new in-memory buffer
	FixedSizeBuffer(BlockManager &block_manager, MemoryTag memory_tag, FixedSizeBufferPin pin);
	//! Constructor for a buffer that is already loaded into a transient block
	FixedSizeBuffer(BlockManager &block_manager, const idx_t segment_count, const idx_t allocation_size,
	                shared_ptr<BlockHandle> block_handle, FixedSizeBufferPin pin);
	//! Constructor for deserializing buffer metadata from disk
	FixedSizeBuffer(BlockManager &block_manager, const idx_t segment_count, const idx_t allocation_size,
	                const BlockPointer &block_pointer, FixedSizeBufferPin pin);

	~FixedSizeBuffer() override;

public:
	void Finalize(shared_ptr<BlockHandle> block_handle_p, uint32_t offset) override;
	//! Drops the reference to the on-disk block without marking it as modified, i.e., without freeing it.
	//! The block stays owned by the storage information this buffer was created from.
	void DisownBlock();

public:
	bool IsEmpty() const {
		return segment_count == 0;
	}

private:
	//! Returns a pointer to the buffer in memory, and calls Deserialize, if the buffer is not in memory.
	//! The pointer has no handle keeping it valid, so the buffer must have a permanent pin.
	//! DEPRECATED. Use segment handles.
	data_ptr_t GetDeprecated(const bool dirty_p);

	//! Returns true, if the buffer holds the pin on its memory
	bool IsPinned() const {
		return buffer_handle.IsValid();
	}
	//! Returns true, if the buffer is loaded into a transient block, pinned or not
	bool IsLoaded() const {
		return loaded;
	}
	//! Pins the memory of the buffer, loading it from disk first, if it is not loaded. Requires the lock.
	void Pin();
	//! Releases the pin, if it is releasable and no segment handle uses the buffer, and returns whether it did.
	//! Requires the lock.
	bool ReleaseIdlePin();
	//! Releases the idle pin for the buffer pool, unless the buffer is in use.
	bool TryReleaseIdlePin() override;
	//! Registers the pin with the idle pin registry, if the pin is releasable.
	void RegisterPin();
	//! Removes a segment handle from the readers, and releases the pin, if that left it idle and due for release.
	void RemoveReader() noexcept {
		if (--readers != 0 || !idle_pin_registry) {
			return;
		}
		if (idle_pin_registry->GetReleaseMode() != IdlePinRelease::WHEN_IDLE) {
			return;
		}
		lock_guard<mutex> l(lock);
		if (ReleaseIdlePin()) {
			idle_pin_registry->Unregister(*this);
		}
	}

	//! Returns true, if the block is on-disk
	bool OnDisk() const {
		return block_pointer.IsValid();
	}

	//! Returns true, if the block is modified or does not exist on-disk
	bool RequiresPersist() const {
		return dirty || !OnDisk();
	}

	//! Constructs a new FixedSizeBuffer based on the live FixedSizeBuffer, which is prepared for
	//! serialization without affecting the in-memory buffer.
	shared_ptr<FixedSizeBuffer> Persist(PartialBlockManager &partial_block_manager, const idx_t available_segments,
	                                    const idx_t segment_size, const idx_t bitmask_offset);

	//! Load a buffer from disk, if not in memory.
	void LoadFromDisk();
	//! Reserves a free slot in the buffer and returns the corresponding offset, marks the buffer as modified.
	uint32_t AllocateSegment(const idx_t bitmask_count, const idx_t available_segments);
	//! Frees the slot at the given offset in the current buffer.
	void FreeSegment(const idx_t offset, const idx_t available_segments);
	//! Sets the allocation size, if dirty
	void SetAllocationSize(const idx_t available_segments, const idx_t segment_size, const idx_t bitmask_offset);
	idx_t GetNewAllocationSize(const idx_t available_segments, const idx_t segment_size, const idx_t bitmask_offset);

private:
	//! Block manager of the database instance
	BlockManager &block_manager;

	//! The number of active segments.
	atomic<idx_t> readers;

	//! The number of allocated segments
	idx_t segment_count;
	//! The size of allocated memory in this buffer (necessary for copying while pinning)
	idx_t allocation_size;

	//! True: the in-memory buffer is no longer consistent with its optional copy on disk.
	bool dirty;
	//! True: can be vacuumed after the vacuum operation.
	bool vacuum;
	//! True: the buffer has a transient block, which holds its data until the buffer is destroyed.
	bool loaded;
	//! Decides when the buffer releases its idle pin. Not set, if the pin is permanent.
	optional_ptr<IdlePinRegistry> idle_pin_registry;

	//! Partial block id and offset
	BlockPointer block_pointer;
	//! The pin on the transient block
	BufferHandle buffer_handle;
	//! The transient block, if loaded, else the on-disk block
	shared_ptr<BlockHandle> block_handle;
	//! The lock for this fixed size buffer handle
	mutex lock;
};

class SegmentHandle {
public:
	SegmentHandle() = delete;
	SegmentHandle(FixedSizeBuffer &buffer_p, const idx_t offset);

	~SegmentHandle() {
		Reset();
	}

	SegmentHandle(const SegmentHandle &) = delete;
	SegmentHandle &operator=(const SegmentHandle &) = delete;

	SegmentHandle(SegmentHandle &&other) noexcept : buffer_ptr(other.buffer_ptr), ptr(other.ptr) {
		other.buffer_ptr = nullptr;
		other.ptr = nullptr;
	}
	SegmentHandle &operator=(SegmentHandle &&other) noexcept {
		if (this != &other) {
			Reset();
			buffer_ptr = other.buffer_ptr;
			ptr = other.ptr;
			other.buffer_ptr = nullptr;
			other.ptr = nullptr;
		}
		return *this;
	}

public:
	template <class T>
	const T &GetRef() const {
		return *reinterpret_cast<const T *>(ptr);
	}

	template <class T>
	T &GetRef() {
		return *reinterpret_cast<T *>(ptr);
	}

	template <class T = data_t>
	T *GetPtr() {
		return reinterpret_cast<T *>(ptr);
	}

	template <class T = data_t>
	const T *GetPtr() const {
		return reinterpret_cast<const T *>(ptr);
	}

	void MarkModified() {
		lock_guard<mutex> l(buffer_ptr->lock);
		buffer_ptr->dirty = true;
	}

private:
	void Reset() noexcept {
		if (!buffer_ptr) {
			return;
		}
		buffer_ptr->RemoveReader();
		buffer_ptr = nullptr;
		ptr = nullptr;
	}

private:
	optional_ptr<FixedSizeBuffer> buffer_ptr;
	data_ptr_t ptr;
};

} // namespace duckdb
