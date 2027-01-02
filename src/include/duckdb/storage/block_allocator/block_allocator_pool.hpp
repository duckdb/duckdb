//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/block_allocator/block_allocator_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/array.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/storage/block_allocator/allocator_cache_retention.hpp"

namespace duckdb {

struct BlockQueue;

//! A lazy virtual reservation divided into immutable, equal-size allocation slots and ownership shards.
//! The fixed-block TLS cache and larger size classes share its mapping, accounting and reclamation policies.
class BlockAllocatorPool {
	friend class BlockAllocator;
	friend class BlockAllocatorThreadLocalState;
	friend class BlockAllocatorTestHelper;
	friend class AllocationCache;

public:
	enum class ReclaimMode { FORCE, DECAY };
	enum class BackingPolicy { FULL_SLOT, SPARSE };

	BlockAllocatorPool(idx_t block_size, idx_t pool_size, idx_t shard_count, BackingPolicy backing_policy,
	                   bool fixed_block_pool = false);
	~BlockAllocatorPool();

private:
	enum class PoolState { UNINITIALIZED, READY, UNAVAILABLE };

	bool TryInitialize() const DUCKDB_EXCLUDES(pool_init_lock);
	bool InitializePool() const DUCKDB_EXCLUDES(pool_init_lock);
	bool ProtectPoolGuards(data_ptr_t pointer) const;
	bool IsInitialized() const;
	bool IsInPool(const_data_ptr_t pointer) const;
	bool IsGuardBlock(uint32_t block_id) const;
	idx_t GetGuardBlockCount() const;
	idx_t GetUsableBlockCount() const;
	idx_t GetShardCount() const;
	optional_idx GetAllocationShard(const_data_ptr_t pointer) const;
	bool TryReserveFreshBlocks(idx_t shard, uint32_t *block_ids, idx_t &count) const;
	void MarkBlockAllocated(uint32_t block_id) const;
	void MarkBlockFreed(uint32_t block_id) const;
	void RetryPendingWindowDiscards() const;

	idx_t ModuloBlockSize(idx_t n) const;
	idx_t DivBlockSize(idx_t n) const;
	uint32_t GetBlockID(data_ptr_t pointer) const;
	data_ptr_t GetPointer(uint32_t block_id) const;
	void VerifyBlockID(uint32_t block_id) const;

	//! Shared-queue allocation for size classes without a TLS cache. Never first-touch another shard's slots.
	data_ptr_t TryAllocate(idx_t size) const;
	idx_t GetBackingSize(idx_t size) const;
	bool TrimBacking(data_ptr_t pointer, idx_t size) const;
	void Free(data_ptr_t pointer, idx_t cache_slot = 0) const;
	void UpdateCachedBlocks(int64_t count, idx_t slot) const;
	idx_t GetCachedPoolMemory() const;
	idx_t GetFreeBlockCount() const DUCKDB_REQUIRES(flush_lock);
	idx_t GetReclaimableBlockCount(ReclaimMode mode, optional_idx cache_limit = optional_idx()) const
	    DUCKDB_REQUIRES(flush_lock);
	//! Return the unprocessed portion of the initial free-block budget; optionally count successful discards.
	idx_t FreeInternal(optional_idx block_limit, optional_idx task_limit, ReclaimMode mode,
	                   optional_idx cache_limit = optional_idx(), idx_t *freed_blocks = nullptr) const
	    DUCKDB_EXCLUDES(flush_lock);
	template <class GET_CACHE_LIMIT>
	idx_t FreeBatches(optional_idx block_limit, optional_idx task_limit, ReclaimMode mode,
	                  const GET_CACHE_LIMIT &get_cache_limit, idx_t *freed_blocks = nullptr) const
	    DUCKDB_EXCLUDES(flush_lock);
	bool FreeContiguousBlocks(uint32_t block_id_start, uint32_t block_id_end_including) const;

private:
	const idx_t block_size;
	const idx_t block_size_div_shift;
	//! Base-page backing for supported sparse pools; otherwise the entire slot.
	const idx_t backing_granularity;
	//! Huge-page geometry and policies apply only to the primary fixed-block pool.
	const idx_t huge_page_size;
	const bool use_pool_huge_pages;
	const bool use_pool_align;
	const bool use_pool_fresh;
	const bool use_pool_window_discard;
	//! Includes guard slots, rounded down to whole blocks; zero on 32-bit.
	const idx_t pool_size;
	const idx_t pool_window_count;
	mutable atomic<PoolState> pool_state;
	mutable annotated_mutex pool_init_lock;
	//! Immutable after publication through pool_state.
	mutable data_ptr_t pool_base = nullptr;
	mutable unsafe_unique_ptr<BlockQueue> untouched;
	unsafe_unique_ptr<BlockQueue> touched;
	mutable unique_array<atomic<idx_t>> fresh_cursors;

	struct PoolWindowState {
		annotated_mutex lock;
		idx_t live_blocks DUCKDB_GUARDED_BY(lock) = 0;
		atomic<bool> pending {false};
	};
	mutable unique_array<PoolWindowState> pool_window_states;

	struct alignas(64) CachedBlockCount {
		//! Cross-thread reuse can make individual balances negative.
		atomic<int64_t> count {0};
	};
	mutable array<CachedBlockCount, 64> cached_blocks;
	mutable atomic<idx_t> next_cache_slot {0};
	mutable AllocatorCacheRetention retention;
	mutable annotated_mutex flush_lock;
	mutable idx_t reclaim_shard DUCKDB_GUARDED_BY(flush_lock) = 0;
	//! Still charged to cached_blocks until discard succeeds.
	mutable idx_t reclaiming_blocks DUCKDB_GUARDED_BY(flush_lock) = 0;
};

} // namespace duckdb
