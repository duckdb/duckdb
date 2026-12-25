//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/block_allocator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/hugeint.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/storage/block_allocator/block_allocator_pool.hpp"

namespace duckdb {

class Allocator;
class AllocationCache;
class AttachedDatabase;
class BufferPool;
class DatabaseInstance;
class TaskScheduler;
struct ProducerToken;
struct BlockAllocatorLifetimeState;
class BlockAllocator;
class BlockAllocatorThreadLocalState;

//! Headroom available to a synchronous cache trim. A pool-backed budget reads the pool's current reservations.
class CacheTrimBudget {
public:
	static CacheTrimBudget ForPool(const BufferPool &pool, idx_t effective_limit) {
		return CacheTrimBudget(pool, effective_limit);
	}
	static CacheTrimBudget FixedHeadroom(idx_t bytes) {
		return CacheTrimBudget(nullptr, bytes);
	}
	idx_t Headroom() const;

private:
	CacheTrimBudget(optional_ptr<const BufferPool> pool, idx_t limit) : pool(pool), limit(limit) {
	}
	optional_ptr<const BufferPool> pool;
	idx_t limit;
};

//! The block cache of a worker thread. While it is initialized, the thread allocates through it instead of through the
//! thread_local cache, whose first use registers a destructor that glibc cannot fail to allocate without ending the
//! process
class BlockAllocatorWorkerState {
public:
	BlockAllocatorWorkerState();
	~BlockAllocatorWorkerState();
	BlockAllocatorWorkerState(const BlockAllocatorWorkerState &) = delete;
	BlockAllocatorWorkerState &operator=(const BlockAllocatorWorkerState &) = delete;
	BlockAllocatorWorkerState(BlockAllocatorWorkerState &&) = delete;
	BlockAllocatorWorkerState &operator=(BlockAllocatorWorkerState &&) = delete;

public:
	bool IsInitialized() const;
	//! Create the cache, this allocates
	void Initialize(const BlockAllocator &block_allocator);

private:
	unique_ptr<BlockAllocatorThreadLocalState> state;
	//! The state the thread allocated through before, restored when this one goes away
	optional_ptr<BlockAllocatorThreadLocalState> previous;
};

class BlockAllocator {
	friend class BlockAllocatorThreadLocalState;
	friend class BlockAllocatorFlushTask;
	friend class BlockAllocatorTestHelper;
	friend class BufferAllocator;
	friend class DatabaseInstance;
	friend class TaskScheduler;
	friend class BlockAllocatorQueryActivity;

public:
	BlockAllocator(Allocator &allocator, idx_t block_size, idx_t pool_size);
	~BlockAllocator();

public:
	static BlockAllocator &Get(DatabaseInstance &db);
	static BlockAllocator &Get(AttachedDatabase &db);

	//! Control new pool allocations without changing ownership of existing blocks.
	void SetEnabled(bool enabled);
	bool IsEnabled() const;

	//! File buffers require sector alignment. Use the same alignment when resizing or freeing.
	data_ptr_t AllocateData(idx_t size, bool sector_aligned = false) const;
	void FreeData(data_ptr_t pointer, idx_t size, bool sector_aligned = false) const;
	data_ptr_t ReallocateData(data_ptr_t pointer, idx_t old_size, idx_t new_size, bool sector_aligned = false) const;

	//! Free backing retained in global queues, thread-local caches, and ongoing reclamation.
	idx_t GetCachedMemory() const;
	//! Free backing retained for reuse by large allocations.
	idx_t GetLargeCachedMemory() const;

	//! Approximate locality of fixed-pool backing, unknown for other allocations
	optional_idx GetAllocationShard(const_data_ptr_t pointer) const;
	//! Common-domain locality of an owned allocation base; unknown for fallback allocator backing.
	optional_idx GetAllocationShard(const_data_ptr_t pointer, idx_t size) const;
	idx_t GetPoolShardCount() const;
	idx_t GetLocalPoolShard() const;
	idx_t GetFallbackShardCount() const;
	//! Approximate cache locality by grouping adjacent CPUs in fours, wrapping at shard_count.
	static idx_t GetLocalShard(idx_t shard_count);
	static idx_t GetShardGroup(idx_t shard, idx_t shard_count);
	static idx_t GetLocalShardGroup(idx_t shard_count);

	//! Flush outstanding allocations
	bool SupportsFlush() const;
	optional_idx DecayDelay() const;
	void ThreadFlush(bool allocator_background_threads, idx_t threshold, idx_t thread_count) const;
	//! Apply idle decay through the bound scheduler; standalone allocators reclaim synchronously.
	void ThreadIdle() const DUCKDB_EXCLUDES(flush_lock);
	//! Return local blocks without scheduling or discarding pool backing.
	void ThreadExit() const;
	//! Best-effort reclamation of all cached backing and fallback allocations.
	void FlushAll() const noexcept DUCKDB_EXCLUDES(flush_lock);
	//! Leave pool backing for unmapping and release cached fallback allocations.
	void FlushOnShutdown() const noexcept DUCKDB_EXCLUDES(flush_lock);
	//! Trim cached backing to the budget, then purge accumulated fallback frees.
	void FlushForAllocation(idx_t extra_memory, const CacheTrimBudget &budget) const noexcept
	    DUCKDB_EXCLUDES(flush_lock);
	//! Trim cached backing, then purge accumulated fallback frees that do not fit in the headroom.
	bool TryFlushDeallocated(idx_t threshold, const CacheTrimBudget &budget) const noexcept DUCKDB_EXCLUDES(flush_lock);

private:
	//! Explicit pool geometry for tests; production construction uses the CPU-count heuristic.
	BlockAllocator(Allocator &allocator, idx_t block_size, idx_t pool_size, idx_t shard_count);

	//! Allocate ordinary backing and advise huge pages where supported.
	data_ptr_t AllocateHugeData(idx_t size) const;
	void FreeFallbackData(data_ptr_t pointer, idx_t size, bool sector_aligned) const;

	enum class FlushState : uint8_t { IDLE, SCHEDULED, RESCHEDULE_REQUESTED };
	using ReclaimMode = BlockAllocatorPool::ReclaimMode;

	void ReturnThreadLocalBlocks() const;
	void FlushFallbackAllocator(idx_t deallocated) const noexcept;
	//! Purge the fallback allocator if frees are waiting for it. Idle threads do this without pressure.
	void FlushDeallocated() const noexcept DUCKDB_REQUIRES(query_activity_lock);
	bool CanPurgeIdleMemory() const noexcept;
	//! Trim cached backing to the headroom. Bytes released to the fallback allocator join the unflushed estimate.
	void TrimCachedMemory(const CacheTrimBudget &budget, optional_idx pool_block_limit = optional_idx()) const noexcept
	    DUCKDB_EXCLUDES(flush_lock);
	idx_t FlushAllocationCache(idx_t byte_limit, ReclaimMode mode = ReclaimMode::FORCE) const noexcept
	    DUCKDB_EXCLUDES(flush_lock);
	bool HasReclaimableMemory() const DUCKDB_REQUIRES(flush_lock);

	void SetScheduler(TaskScheduler &scheduler);
	void ClearScheduler();
	//! Bind the selected database pool before workers start, adopting any existing live padding.
	void SetBufferPool(shared_ptr<BufferPool> buffer_pool);

	bool TryScheduleFlush(TaskScheduler &scheduler) const DUCKDB_EXCLUDES(flush_lock);
	//! Return the unprocessed portion of the initial free-block budget.
	idx_t FlushPool(optional_idx block_limit = optional_idx(), optional_idx task_limit = optional_idx(),
	                ReclaimMode mode = ReclaimMode::FORCE) const noexcept DUCKDB_EXCLUDES(flush_lock);

private:
	//! Identifier
	const hugeint_t uuid;
	//! Fallback allocator
	Allocator &allocator;
	//! Shared pool implementation for fixed blocks and larger size classes.
	unique_ptr<BlockAllocatorPool> pool;
	const idx_t block_size;
	//! Larger pools and the existing whole-allocation fallback cache.
	unique_ptr<AllocationCache> allocation_cache;
	//! Allocation permission is independent of the lifetime of all mappings.
	atomic<bool> enabled {true};

	//! Synchronizes returning cached blocks with allocator destruction.
	shared_ptr<BlockAllocatorLifetimeState> lifetime_state;

	//! Protect maintenance decisions and background scheduling.
	mutable annotated_mutex flush_lock;
	//! An idle worker must not purge memory reused by queries on other workers.
	mutable annotated_mutex query_activity_lock;
	atomic<idx_t> active_queries {0};
	atomic<idx_t> last_query_end_ms {0};
	//! Scheduler queue destruction invalidates this token before allocator destruction.
	mutable unique_ptr<ProducerToken> flush_producer DUCKDB_GUARDED_BY(flush_lock);
	mutable FlushState flush_state DUCKDB_GUARDED_BY(flush_lock) = FlushState::IDLE;
	//! Bound before workers start and cleared after they join; never owns the scheduler.
	optional_ptr<TaskScheduler> scheduler;

	//! Estimated memory freed but still held by the fallback allocator, separate from pooled allocations.
	alignas(64) mutable atomic<idx_t> estimated_unflushed_memory {0};
};

} // namespace duckdb
