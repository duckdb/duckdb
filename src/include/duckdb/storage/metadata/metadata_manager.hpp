//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/metadata/metadata_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/storage/block.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/storage/buffer/buffer_handle.hpp"

namespace duckdb {
class DatabaseInstance;
struct MetadataBlockInfo;

//! Which writers a metadata block serves, kept in memory only and derived again when the database loads
enum class MetadataPool : uint8_t {
	//! row group metadata and everything else
	DEFAULT,
	//! what loading the database reads: the catalog, the table statistics and the free list
	ATTACH
};
static constexpr idx_t METADATA_POOL_COUNT = 2;

struct MetadataBlock {
	MetadataBlock();
	// disable copy constructors
	MetadataBlock(const MetadataBlock &other) = delete;
	MetadataBlock &operator=(const MetadataBlock &) = delete;
	//! enable move constructors
	DUCKDB_API MetadataBlock(MetadataBlock &&other) noexcept;
	DUCKDB_API MetadataBlock &operator=(MetadataBlock &&) noexcept;

	shared_ptr<BlockHandle> block;
	block_id_t block_id;
	vector<uint8_t> free_blocks;
	//! The blocks that are free on disk but cannot be reused yet, as a mask
	idx_t pending_reuse;
	atomic<bool> dirty;
	MetadataPool pool;
	//! Whether a writer fills the block by itself, which keeps it out of the free space of its pool
	bool owned;

	void Write(WriteStream &sink);
	static MetadataBlock Read(ReadStream &source);

	idx_t FreeBlocksToInteger();
	void FreeBlocksFromInteger(idx_t blocks);
	static vector<uint8_t> BlocksFromInteger(idx_t free_list);

	string ToString() const;
};

struct MetadataPointer {
	idx_t block_index : 56;
	uint8_t index : 8;
};

struct MetadataHandle {
	MetadataPointer pointer;
	BufferHandle handle;
};

class MetadataManager {
public:
	//! The amount of metadata blocks per storage block
	static constexpr const idx_t METADATA_BLOCK_COUNT = 64;

public:
	MetadataManager(BlockManager &block_manager, BufferManager &buffer_manager);
	DatabaseInstance &GetDatabase();
	~MetadataManager();

	BufferManager &GetBufferManager() const {
		return buffer_manager;
	}

	//! Allocates a sub-block, only from blocks of the pool once there are a few metadata blocks
	MetadataHandle AllocateHandle(MetadataPool pool = MetadataPool::DEFAULT);
	//! Allocates the next sub-block of the block the caller owns, or of a new block that it then owns
	MetadataHandle AllocateOwnedHandle(block_id_t &owned_block);
	//! Returns the free sub-blocks of an owned block to its pool
	void ReleaseOwnedBlock(block_id_t block_id);
	//! Remembers sub-blocks that loading the database read
	void AddAttachPointers(const vector<MetaBlockPointer> &pointers);
	//! Puts the blocks whose contents loading the database mostly read into the attach pool
	void ClassifyAttachBlocks();
	//! Whether the pools use blocks of their own, which they do once there are a few metadata blocks
	bool SeparatesPools();
	//! Whether the block of a pointer belongs to the attach pool
	bool InAttachPool(MetaBlockPointer pointer);
	MetadataHandle Pin(const MetadataPointer &pointer);

	MetadataHandle Pin(Context &context, const MetadataPointer &pointer);

	MetaBlockPointer GetDiskPointer(const MetadataPointer &pointer, uint32_t offset = 0);
	MetadataPointer FromDiskPointer(MetaBlockPointer pointer);
	MetadataPointer RegisterDiskPointer(MetaBlockPointer pointer);

	static BlockPointer ToBlockPointer(MetaBlockPointer meta_pointer, const idx_t metadata_block_size);
	static MetaBlockPointer FromBlockPointer(BlockPointer block_pointer, const idx_t metadata_block_size);

	//! Flush all blocks to disk
	void Flush(Context &context);

	bool BlockIsModified(const MetaBlockPointer &ptr);
	bool BlockHasBeenCleared(const MetaBlockPointer &ptr);

	//! Frees the blocks the checkpoint no longer uses. With readers, returns them instead, for ReuseFreedBlocks
	unordered_map<block_id_t, idx_t> MarkBlocksAsModified(bool has_readers);
	//! Lets blocks that MarkBlocksAsModified returned be reused
	void ReuseFreedBlocks(const unordered_map<block_id_t, idx_t> &freed_blocks);
	void ClearModifiedBlocks(const vector<MetaBlockPointer> &pointers);
	//! Sets the storage version of the file, which decides whether keeping a block also keeps its next block
	void SetStorageVersion(StorageVersion storage_version);
	//! The block that the next pointer of a block in use refers to, invalid at the end of its chain
	MetaBlockPointer GetNextBlock(MetaBlockPointer pointer);

	vector<MetadataBlockInfo> GetMetadataInfo() const;
	vector<shared_ptr<BlockHandle>> GetBlocks() const;
	idx_t BlockCount();

	void Write(WriteStream &sink);
	void Read(ReadStream &source);

	idx_t GetMetadataBlockSize() const;

protected:
	BlockManager &block_manager;
	BufferManager &buffer_manager;
	mutable mutex block_lock;
	unordered_map<block_id_t, MetadataBlock> blocks;
	unordered_map<block_id_t, idx_t> modified_blocks;
	//! The blocks of each pool that have free sub-blocks, so that allocation can take the lowest one
	set<block_id_t> blocks_with_free_space[METADATA_POOL_COUNT];
	//! Sub-blocks read while the database loaded, until ClassifyAttachBlocks
	vector<MetaBlockPointer> attach_pointers;
	//! Readers before v1.4.2 resolve the next pointer of a block when they enter it, so for files they can open the
	//! block a kept block points to must stay a metadata block
	bool keep_next_blocks = false;

protected:
	block_id_t AllocateNewBlock(unique_lock<mutex> &block_lock, MetadataPool pool, bool owned = false);
	//! Takes the next free sub-block of a block and pins it
	MetadataHandle AllocateFromBlock(unique_lock<mutex> &block_lock, block_id_t block_id);
	//! Updates blocks_with_free_space after the free sub-blocks of a block changed
	void UpdateFreeSpace(const MetadataBlock &block);
	//! Removes a block from blocks_with_free_space
	void RemoveFreeSpace(const MetadataBlock &block);
	//! Whether blocks_with_free_space matches the blocks, for assertions
	bool FreeSpaceIsConsistent() const;
	block_id_t PeekNextBlockId() const;
	block_id_t GetNextBlockId() const;

	void AddBlock(unique_lock<mutex> &block_lock, MetadataBlock new_block, bool if_exists = false);
	void AddAndRegisterBlock(unique_lock<mutex> &block_lock, MetadataBlock block);
	void ConvertToTransient(unique_lock<mutex> &block_lock, MetadataBlock &block);
	MetadataPointer FromDiskPointerInternal(unique_lock<mutex> &block_lock, MetaBlockPointer pointer);
};

} // namespace duckdb
