//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/block_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/memory_tag.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/storage/block.hpp"
#include "duckdb/storage/storage_info.hpp"

namespace duckdb {

class BlockHandle;
class BufferHandle;
class BufferManager;
class DatabaseInstance;
class MetadataManager;

enum class ConvertToPersistentMode { DESTRUCTIVE, THREAD_SAFE };

//! Lifetime state shared between a block manager and its block handles. A handle's destructor
//! holds the lock while calling back into the manager, and the manager's destructors take the
//! lock to clear alive: a manager can neither be destroyed during such a callback nor receive
//! one afterwards.
struct BlockManagerLifetime {
	//! The lock guarding alive, held across destructor callbacks into the manager.
	mutex lock;
	//! Whether the block manager still accepts callbacks. Guarded by the lock.
	bool alive = true;
};

//! BlockManager is an abstract representation to manage blocks. When writing or reading blocks, the
//! BlockManager creates and accesses them. The concrete types implement specific block storage strategies.
class BlockManager {
public:
	BlockManager() = delete;
	BlockManager(BufferManager &buffer_manager, const optional_idx block_alloc_size_p,
	             const optional_idx block_header_size_p);
	virtual ~BlockManager();

	//! The buffer manager
	BufferManager &buffer_manager;

public:
	BufferManager &GetBufferManager() const {
		return buffer_manager;
	}
	//! Creates a new block inside the block manager
	virtual unique_ptr<Block> ConvertBlock(block_id_t block_id, FileBuffer &source_buffer) = 0;
	virtual unique_ptr<Block> CreateBlock(block_id_t block_id, FileBuffer *source_buffer) = 0;
	//! Return the next free block id
	virtual block_id_t GetFreeBlockId() = 0;
	//! Returns the next free block id and immediately include it in the checkpoint
	// Equivalent to calling GetFreeBlockId() followed by MarkBlockAsCheckpointed
	virtual block_id_t GetFreeBlockIdForCheckpoint() = 0;

	//! Returns whether or not a specified block is the root block
	virtual bool IsRootBlock(MetaBlockPointer root) = 0;
	//! Mark a block as included in the next checkpoint
	virtual void MarkBlockAsCheckpointed(block_id_t block_id) = 0;
	//! Mark a newly used block as part of a commit: checkpoints whose bound is past the commit include it
	virtual void MarkBlockAsCommitted(block_id_t block_id, transaction_t commit_id) {
		MarkBlockAsCheckpointed(block_id);
	}
	//! Mark a block as "used"; either the block is removed from the free list, or the reference count is incremented
	virtual void MarkBlockAsUsed(block_id_t block_id) = 0;
	//! Mark a block as "modified"; modified blocks are added to the free list after a checkpoint (i.e. their data is
	//! assumed to be rewritten)
	virtual void MarkBlockAsModified(block_id_t block_id) = 0;
	//! Increase the reference count of a block. The block should hold at least one reference before this method is
	//! called.
	virtual void IncreaseBlockReferenceCount(block_id_t block_id) = 0;
	//! Get the first meta block id
	virtual idx_t GetMetaBlock() = 0;
	//! Read the content of the block from disk
	virtual void Read(Context &context, Block &block) = 0;

	//! Read the content of the block from disk
	virtual void ReadBlocks(Context &context, FileBuffer &buffer, block_id_t start_block, idx_t block_count) = 0;
	//! Writes the block to disk.
	virtual void Write(FileBuffer &block, block_id_t block_id) = 0;
	virtual void Write(Context &context, FileBuffer &block, block_id_t block_id);
	//! Writes the block to disk.
	void Write(Block &block) {
		Write(block, block.id);
	}
	//! Write the header of a checkpoint with the given bound; should be the final step of a checkpoint
	//! What the header frees waits for the transactions that started before read_stamp, if any are active
	virtual void WriteHeader(Context &context, DatabaseHeader header, VisibilityBound bound, transaction_t read_stamp,
	                         transaction_t lowest_active_start) = 0;
	//! Lets the blocks be reused that headers freed before every active transaction started
	virtual void ReuseFreedBlocks(transaction_t lowest_active_start) {
	}

	//! Returns the number of total blocks
	virtual idx_t TotalBlocks() = 0;
	//! Returns the number of free blocks
	virtual idx_t FreeBlocks() = 0;
	//! Whether or not the attached database is a remote file (e.g. attached over s3/https)
	virtual bool IsRemote() {
		return false;
	}
	//! Whether or not the attached database is in-memory
	virtual bool InMemory() = 0;
	//! Whether or not to prefetch
	virtual bool Prefetch() {
		return false;
	}

	//! Sync changes made to the block manager
	virtual void FileSync() = 0;
	//! Truncate the underlying database file after a checkpoint
	virtual void Truncate();

	//! Register a block with the given block id in the base file, an already registered block must have the same tag
	shared_ptr<BlockHandle> RegisterBlock(block_id_t block_id, MemoryTag tag = MemoryTag::BASE_TABLE);
	//! Convert an existing in-memory buffer into a persistent disk-backed block
	//! If mode is set to destructive (default) - the old_block will be destroyed as part of this method
	//! This can only be safely used when there is no other (lingering) usage of old_block
	//! If there is concurrent usage of the block elsewhere - use the THREAD_SAFE mode which creates an extra copy
	//! Unless a tag is given, keep old_block's tag, except IN_MEMORY_TABLE becomes BASE_TABLE.
	shared_ptr<BlockHandle> ConvertToPersistent(Context &context, block_id_t block_id,
	                                            shared_ptr<BlockHandle> old_block, BufferHandle old_handle,
	                                            ConvertToPersistentMode mode = ConvertToPersistentMode::DESTRUCTIVE,
	                                            optional<MemoryTag> tag = nullopt);
	shared_ptr<BlockHandle> ConvertToPersistent(Context &context, block_id_t block_id,
	                                            shared_ptr<BlockHandle> old_block,
	                                            ConvertToPersistentMode mode = ConvertToPersistentMode::DESTRUCTIVE,
	                                            optional<MemoryTag> tag = nullopt);

	void UnregisterPersistentBlock(BlockHandle &block);
	//! Returns the lifetime state shared between this block manager and its block handles.
	const shared_ptr<BlockManagerLifetime> &GetLifetime() const {
		return lifetime;
	}
	//! Unregister the block id if no live handle is registered for it. Used when destroying a
	//! handle: a newer handle may have been registered for the same block id in the meantime
	//! and must not be unregistered by a stale handle.
	//! Returns true if the block id is no longer registered.
	virtual bool UnregisterExpiredBlock(block_id_t id);

	//! Returns a reference to the metadata manager of this block manager.
	MetadataManager &GetMetadataManager();

	//! Returns the block allocation size of this block manager.
	idx_t GetBlockAllocSize() const {
		return block_alloc_size.GetIndex();
	}
	//! Returns the possibly invalid block allocation size of this block manager.
	inline optional_idx GetOptionalBlockAllocSize() const {
		return block_alloc_size;
	}
	//! Returns the possibly invalid block header size of this block manager.
	inline optional_idx GetOptionalBlockHeaderSize() const {
		return block_header_size;
	}
	//! Returns the block header size including the 8-byte checksum of this block manager.
	idx_t GetBlockHeaderSize() const {
		if (!block_header_size.IsValid()) {
			return Storage::DEFAULT_BLOCK_HEADER_SIZE;
		}
		return block_header_size.GetIndex();
	}
	//! Returns the size of the block that is available for usage.
	idx_t GetBlockSize() const {
		return block_alloc_size.GetIndex() - block_header_size.GetIndex();
	}
	//! Sets the block allocation size. This should only happen when initializing an existing database.
	//! When initializing an existing database, we construct the block manager before reading the file header,
	//! which contains the file's actual block allocation size.
	void SetBlockAllocSize(const optional_idx block_alloc_size_p) {
		if (block_alloc_size.IsValid()) {
			throw InternalException("the block allocation size must be set once");
		}
		block_alloc_size = block_alloc_size_p.GetIndex();
	}
	//! Sets the block header size. Idem as above.
	//! This is only set once upon initialization of the database
	//! For now this method is unused
	void SetBlockHeaderSize(const optional_idx block_header_size_p) {
		if (block_header_size.IsValid()) {
			throw InternalException("block header size already set, must be set once");
		}
		block_header_size = block_header_size_p.GetIndex();
	}
	//! Verify the block usage count
	virtual void VerifyBlocks(const unordered_map<block_id_t, idx_t> &block_usage_count) {
	}

protected:
	bool BlockIsRegistered(block_id_t block_id);
	shared_ptr<BlockHandle> TryGetBlock(block_id_t block_id);

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	//! Stops destructor callbacks from block handles. The base destructor calls this; a subclass
	//! destructor whose members are used by UnregisterExpiredBlock must call it first.
	void EndLifetime();

private:
	//! The lifetime state shared with the block handles, ended by the destructors.
	shared_ptr<BlockManagerLifetime> lifetime;
	//! The lock for the set of blocks
	mutex blocks_lock;
	//! A mapping of block id -> BlockHandle
	unordered_map<block_id_t, weak_ptr<BlockHandle>> blocks;
	//! The metadata manager
	unique_ptr<MetadataManager> metadata_manager;
	//! The allocation size of blocks managed by this block manager. Defaults to DEFAULT_BLOCK_ALLOC_SIZE
	//! for in-memory block managers. Default to default_block_alloc_size for file-backed block managers.
	//! This is NOT the actual memory available on a block (block_size).
	optional_idx block_alloc_size;
	//! The size of the block headers (including checksum) in this block manager.
	//! Defaults to DEFAULT_BLOCK_HEADER_SIZE for in-memory block managers.
	//! Defaults to default_block_header_size for file-backed block managers.
	optional_idx block_header_size;
};

struct BlockIdVisitor {
	virtual ~BlockIdVisitor() = default;

	virtual void Visit(block_id_t block_id) = 0;
};

} // namespace duckdb
