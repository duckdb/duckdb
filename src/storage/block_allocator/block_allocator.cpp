#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/block_allocator/query_activity.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/storage/block_allocator/sharded_allocator_queue.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/thread.hpp"

#include <new>
#include <cstring>
#include <cstdlib>

#if defined(__linux__) && INTPTR_MAX == INT64_MAX
#include <cinttypes>
#include <cstdio>
#include <unistd.h>
#endif
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/concurrentqueue.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/chrono.hpp"

#if defined(_WIN32)
#include "duckdb/common/windows.hpp"
#else
#include <sys/mman.h>
#endif
#ifdef __MVS__
#include <zos-tls.h>
#endif

namespace duckdb {

#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
static idx_t GetHugePageSize();
#endif
static void AdviseHugePages(data_ptr_t pointer, idx_t size);

template <class FUNC>
static data_ptr_t RetryAfterReclaiming(const BlockAllocator &block_allocator, FUNC &&allocate) {
	try {
		return allocate();
	} catch (const std::bad_alloc &) {
	} catch (const OutOfMemoryException &) {
	}
	// Cached backing must not cause an otherwise avoidable allocation failure.
	block_allocator.FlushAll();
	return allocate();
}

struct BlockAllocatorConfig {
	//! Blocks transferred between thread-local caches and global queues.
	static constexpr idx_t BATCH_SIZE = 16;
	//! Cached freed blocks that trigger a transfer to the global queue.
	static constexpr idx_t FREE_THRESHOLD = BATCH_SIZE * 2;
	//! Idle decay delay in seconds when the fallback allocator supplies none.
	static constexpr idx_t DEFAULT_DECAY_DELAY = 1;
	//! Maximum blocks sorted and coalesced in one reclamation batch.
	static constexpr idx_t RECLAIM_BATCH_SIZE = 1024;
	//! Maximum blocks reclaimed by one background task.
	static constexpr idx_t MAX_FLUSH_BLOCKS = 64;
};

static idx_t RetentionTimeMillis() noexcept {
	const auto now = duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
	return now < 0 ? 0 : static_cast<idx_t>(now);
}

BlockAllocatorQueryActivity::BlockAllocatorQueryActivity(BlockAllocator &allocator_p) : allocator(allocator_p) {
	// Let bounded reclamation yield before this query waits for its activity lock.
	allocator.active_queries.fetch_add(1, std::memory_order_release);
	try {
		annotated_lock_guard<annotated_mutex> guard(allocator.query_activity_lock);
	} catch (...) {
		allocator.active_queries.fetch_sub(1, std::memory_order_release);
		throw;
	}
}

BlockAllocatorQueryActivity::~BlockAllocatorQueryActivity() {
	annotated_lock_guard<annotated_mutex> guard(allocator.query_activity_lock);
	D_ASSERT(allocator.active_queries.load(std::memory_order_relaxed) > 0);
	allocator.last_query_end_ms.store(RetentionTimeMillis(), std::memory_order_relaxed);
	allocator.active_queries.fetch_sub(1, std::memory_order_release);
}

static uint64_t PackRetentionBucket(const uint32_t epoch, const uint32_t count) {
	return (uint64_t(epoch) << 32) | count;
}

static uint32_t RetentionBucketEpoch(const uint64_t bucket) {
	return static_cast<uint32_t>(bucket >> 32);
}

static uint32_t RetentionBucketCount(const uint64_t bucket) {
	return static_cast<uint32_t>(bucket);
}

void AllocatorCacheRetention::Reset(const idx_t now_ms) {
	const auto epoch = now_ms / INTERVAL_MS;
	for (idx_t age = 0; age < buckets.size(); age++) {
		auto &bucket = buckets[(epoch % buckets.size() + buckets.size() - age) % buckets.size()];
		bucket.store(PackRetentionBucket(static_cast<uint32_t>(epoch - age), 0), std::memory_order_relaxed);
	}
}

void AllocatorCacheRetention::Return(const idx_t count, const idx_t capacity, const idx_t now_ms) {
	const auto epoch = now_ms / INTERVAL_MS;
	auto &bucket = buckets[epoch % buckets.size()];
	auto current = bucket.load(std::memory_order_relaxed);
	do {
		const auto elapsed = static_cast<uint32_t>(epoch - RetentionBucketEpoch(current));
		// Modular ordering assumes generations are less than half the epoch range apart.
		if (elapsed >= (uint32_t(1) << 31)) {
			return;
		}
		const idx_t retained = elapsed == 0 ? RetentionBucketCount(current) : 0;
		const auto updated = PackRetentionBucket(
		    static_cast<uint32_t>(epoch),
		    NumericCast<uint32_t>(retained + MinValue(count, capacity - MinValue(capacity, retained))));
		if (updated == current || bucket.compare_exchange_weak(current, updated, std::memory_order_relaxed)) {
			return;
		}
	} while (true);
}

void AllocatorCacheRetention::Reuse(idx_t count, const idx_t now_ms) {
	const auto epoch = now_ms / INTERVAL_MS;
	for (idx_t age = 0; age < buckets.size() && count > 0; age++) {
		auto &bucket = buckets[(epoch % buckets.size() + buckets.size() - age) % buckets.size()];
		auto current = bucket.load(std::memory_order_relaxed);
		while (RetentionBucketEpoch(current) == static_cast<uint32_t>(epoch - age) &&
		       RetentionBucketCount(current) > 0) {
			const auto reused = MinValue<idx_t>(count, RetentionBucketCount(current));
			const auto updated = PackRetentionBucket(RetentionBucketEpoch(current),
			                                         RetentionBucketCount(current) - NumericCast<uint32_t>(reused));
			if (bucket.compare_exchange_weak(current, updated, std::memory_order_relaxed)) {
				count -= reused;
				break;
			}
		}
	}
}

idx_t AllocatorCacheRetention::Target(const idx_t now_ms) const {
	const auto epoch = now_ms / INTERVAL_MS;
	idx_t weighted = 0;
	const auto offset = now_ms % INTERVAL_MS;
	for (auto &bucket : buckets) {
		const auto current = bucket.load(std::memory_order_relaxed);
		const auto age = static_cast<uint32_t>(epoch - RetentionBucketEpoch(current));
		if (age >= buckets.size()) {
			continue;
		}
		const auto age_ms = age == 0 ? 0 : (age - 1) * INTERVAL_MS + offset;
		const auto remaining_ms = DECAY_MS - age_ms;
		weighted += RetentionBucketCount(current) * remaining_ms;
	}
	return weighted / DECAY_MS;
}

//===--------------------------------------------------------------------===//
// Memory Helpers
//===--------------------------------------------------------------------===//
static data_ptr_t AllocateVirtualMemory(const idx_t size, const idx_t alignment = 0) {
#if INTPTR_MAX == INT32_MAX
	// Disable on 32-bit
	return nullptr;
#endif

#if defined(_WIN32)
	(void)alignment;
	// This returns nullptr on failure
	return data_ptr_t(VirtualAlloc(nullptr, size, MEM_RESERVE, PAGE_NOACCESS));
#else
	if (alignment != 0 && size > NumericLimits<idx_t>::Maximum() - alignment) {
		return nullptr;
	}
	const auto map_size = size + alignment;
	auto flags = MAP_PRIVATE | MAP_ANONYMOUS;
#if defined(__linux__)
	// Reserve address space without charging the entire pool against the commit limit.
	flags |= MAP_NORESERVE;
#endif
	const auto ptr = mmap(nullptr, map_size, PROT_READ | PROT_WRITE, flags, -1, 0);
	if (ptr == MAP_FAILED) {
		return nullptr;
	}
	if (alignment == 0) {
		return data_ptr_cast(ptr);
	}
	const auto base = reinterpret_cast<uintptr_t>(ptr);
	if (base > NumericLimits<uintptr_t>::Maximum() - (alignment - 1)) {
		munmap(ptr, map_size);
		return nullptr;
	}
	const auto aligned = (base + alignment - 1) & ~(alignment - 1);
	const auto head = aligned - base;
	const auto tail = map_size - head - size;
	if (head != 0 && munmap(reinterpret_cast<void *>(base), head) != 0) {
		munmap(ptr, map_size);
		return nullptr;
	}
	if (tail != 0 && munmap(reinterpret_cast<void *>(aligned + size), tail) != 0) {
		munmap(reinterpret_cast<void *>(aligned), map_size - head);
		return nullptr;
	}
	return data_ptr_cast(reinterpret_cast<void *>(aligned));
#endif
}

static void FreeVirtualMemory(const data_ptr_t pointer, const idx_t size) {
	bool success;
#if defined(_WIN32)
	success = VirtualFree(pointer, 0, MEM_RELEASE);
#else
	success = munmap(pointer, size) == 0;
#endif
	if (!success) {
		throw InternalException("FreeVirtualMemory failed");
	}
}

static bool ProtectVirtualMemory(const data_ptr_t pointer, const idx_t size) {
#if defined(_WIN32)
	MEMORY_BASIC_INFORMATION info;
	if (!VirtualQuery(pointer, &info, sizeof(info))) {
		return false;
	}
	if (info.State == MEM_RESERVE) {
		// Uncommitted reservations are already inaccessible; keep the guards unbacked.
		const auto offset = uintptr_t(pointer) - uintptr_t(info.BaseAddress);
		return offset <= info.RegionSize && size <= info.RegionSize - offset;
	}
	DWORD old_protection;
	return VirtualProtect(pointer, size, PAGE_NOACCESS, &old_protection) != 0;
#else
	return mprotect(pointer, size, PROT_NONE) == 0;
#endif
}

static void OnFirstAllocation(const data_ptr_t pointer, const idx_t size) {
	bool success = true;
#if defined(_WIN32)
	success = VirtualAlloc(pointer, size, MEM_COMMIT, PAGE_READWRITE);
#elif defined(__APPLE__)
	// Reclaimed pages remain reusable until explicitly claimed again.
	success = madvise(pointer, size, MADV_FREE_REUSE) == 0;
#endif
	if (!success) {
		throw InternalException("OnFirstAllocation failed");
	}
}

static bool OnDeallocation(const data_ptr_t pointer, const idx_t size) {
#if defined(_WIN32)
	return VirtualFree(pointer, size, MEM_DECOMMIT);
#elif defined(__APPLE__)
	return madvise(pointer, size, MADV_FREE_REUSABLE) == 0;
#elif defined(__MVS__)
	// the madvice functionality is not available on z/OS in any form
	return false;
#else
	return madvise(pointer, size, MADV_DONTNEED) == 0;
#endif
}

static idx_t BackingGranularity(idx_t block_size, BlockAllocatorPool::BackingPolicy backing_policy) {
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_NOHUGEPAGE)
	if (backing_policy == BlockAllocatorPool::BackingPolicy::SPARSE) {
		const auto page_size = sysconf(_SC_PAGESIZE);
		if (page_size > 0 && IsPowerOfTwo(idx_t(page_size)) && block_size % idx_t(page_size) == 0) {
			return idx_t(page_size);
		}
	}
#endif
	return block_size;
}

static bool DisableHugePages(data_ptr_t pointer, idx_t size) {
#if defined(__linux__) && defined(MADV_NOHUGEPAGE)
	// Huge-page promotion could populate discarded tails beyond the charged prefix.
	return madvise(pointer, size, MADV_NOHUGEPAGE) == 0;
#else
	return false;
#endif
}

static idx_t PoolHugePageSize() {
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
	static const auto size = GetHugePageSize();
	return size;
#else
	return 0;
#endif
}

static bool PoolThpRequested() {
#ifdef DUCKDB_HUGE_PAGES
	return true;
#else
	static const bool enabled = [] {
		const auto *value = std::getenv("DUCKDB_POOL_THP");
		return value && value[0] == '1' && value[1] == '\0';
	}();
	return enabled;
#endif
}

static bool PoolAlignmentRequested() {
	static const bool enabled = [] {
		const auto *value = std::getenv("DUCKDB_POOL_ALIGN");
		return value && value[0] == '1' && value[1] == '\0';
	}();
	return enabled;
}

static bool PoolFreshRequested() {
	static const bool enabled = [] {
		const auto *value = std::getenv("DUCKDB_POOL_FRESH");
		return value && value[0] == '1' && value[1] == '\0';
	}();
	return enabled;
}

static bool PoolWindowDiscardRequested() {
	static const bool enabled = [] {
		const auto *value = std::getenv("DUCKDB_POOL_WINDOW_DISCARD");
		return value && value[0] == '1' && value[1] == '\0';
	}();
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_DONTNEED)
	return enabled;
#else
	return false;
#endif
}

static bool PoolAlignmentSupported(const bool fixed_block_pool, const idx_t block_size, const idx_t pool_size,
                                   const idx_t shard_count, const idx_t huge_page_size) {
#if defined(__linux__) && INTPTR_MAX == INT64_MAX
	if (!fixed_block_pool || !PoolAlignmentRequested() || block_size == 0 || huge_page_size == 0 ||
	    block_size > huge_page_size || huge_page_size % block_size != 0 || shard_count == 0) {
		return false;
	}
	const auto blocks_per_window = huge_page_size / block_size;
	if (blocks_per_window > BlockAllocatorConfig::BATCH_SIZE) {
		return false;
	}
	const auto blocks_per_shard = (pool_size / block_size) / shard_count;
	return blocks_per_shard >= blocks_per_window * 2;
#else
	(void)fixed_block_pool;
	(void)block_size;
	(void)pool_size;
	(void)shard_count;
	(void)huge_page_size;
	return false;
#endif
}

static idx_t AdjustPoolSize(const idx_t requested_size, const idx_t block_size, const idx_t shard_count,
                            const idx_t huge_page_size, const bool align_pool) {
	if (block_size == 0) {
		return 0;
	}
	const auto block_aligned_size = requested_size - requested_size % block_size;
	if (!align_pool || shard_count == 0 || huge_page_size == 0 || huge_page_size % block_size != 0) {
		return block_aligned_size;
	}
	const auto blocks_per_window = huge_page_size / block_size;
	auto blocks_per_shard = (block_aligned_size / block_size) / shard_count;
	blocks_per_shard -= blocks_per_shard % blocks_per_window;
	return blocks_per_shard * shard_count * block_size;
}

//===--------------------------------------------------------------------===//
// BlockAllocatorThreadLocalState
//===--------------------------------------------------------------------===//
static idx_t AllocatorShardCount() {
#ifndef DUCKDB_NO_THREADS
	const idx_t cpus = std::thread::hardware_concurrency();
	return MaxValue<idx_t>(1, MinValue<idx_t>(256, (cpus + 3) / 4));
#else
	return 1;
#endif
}

struct BlockQueue {
	BlockQueue(idx_t blocks, idx_t shards)
	    : blocks_per_shard(MaxValue<idx_t>(1, blocks / shards + (blocks % shards != 0))),
	      queues(MaxValue<idx_t>(1, blocks / blocks_per_shard + (blocks % blocks_per_shard != 0)),
	             blocks > blocks_per_shard) {
	}

	void ReserveOverflow(idx_t blocks) {
		for (idx_t shard = 0; shard < queues.Count(); shard++) {
			queues.Get(shard).ReserveOverflow(MinValue(blocks_per_shard, blocks - shard * blocks_per_shard));
		}
	}
	void ReleaseOverflow() {
		for (idx_t shard = 0; shard < queues.Count(); shard++) {
			queues.Get(shard).ReserveOverflow(0);
		}
	}
	idx_t Home(uint32_t block) const {
		return block / blocks_per_shard;
	}
	bool Enqueue(uint32_t block) {
		return queues.Get(Home(block)).EnqueueBulk(&block, 1);
	}
	template <class ITERATOR>
	bool EnqueueBulk(ITERATOR begin, idx_t count) {
		if (queues.Count() == 1) {
			return queues.Get(0).EnqueueBulk(begin, count);
		}
		while (count > 0) {
			const auto shard = Home(*begin);
			idx_t next = 1;
			while (next < count && Home(begin[next]) == shard) {
				next++;
			}
			if (!queues.Get(shard).EnqueueBulk(begin, next)) {
				return false;
			}
			begin += next;
			count -= next;
		}
		return true;
	}
	idx_t SizeApprox() const {
		return queues.SizeApprox();
	}

	const idx_t blocks_per_shard;
	ShardedAllocatorQueue<uint32_t> queues;
};

struct BlockAllocatorLifetimeState {
	annotated_mutex lock;
	bool alive DUCKDB_GUARDED_BY(lock) = true;
};

class BlockAllocatorThreadLocalState {
public:
	explicit BlockAllocatorThreadLocalState(const BlockAllocator &block_allocator_p) {
		Initialize(block_allocator_p);
	}
	~BlockAllocatorThreadLocalState() {
		Clear();
	}

public:
	void TryInitialize(const BlockAllocator &block_allocator_p) {
		// Local state can be invalidated if DB closes but thread stays alive
		if (cached_uuid != block_allocator_p.uuid) {
			Initialize(block_allocator_p);
		}
	}

	data_ptr_t Allocate() {
		const auto shard = block_allocator->GetLocalPoolShard();
		if (shard != preferred_shard && TryClear()) {
			preferred_shard = shard;
		}
		auto pointer = TryAllocateFromLocal();
		if (pointer) {
			return pointer;
		}

		// We have run out of local blocks
		if (TryGetBatch(touched, *block_allocator->pool->touched) ||
		    TryGetBatch(untouched, *block_allocator->pool->untouched)) {
			// We have refilled local blocks
			pointer = TryAllocateFromLocal();
			D_ASSERT(pointer);
			return pointer;
		}

		// Borrow individual blocks so a remote batch cannot occupy this thread's local cache.
		for (auto queue : {block_allocator->pool->touched.get(), block_allocator->pool->untouched.get()}) {
			for (idx_t offset = 1; offset < queue->queues.Count(); offset++) {
				uint32_t block;
				if (!queue->queues.Get((preferred_shard + offset) % queue->queues.Count()).TryDequeueBulk(&block, 1)) {
					continue;
				}
				pointer = block_allocator->pool->GetPointer(block);
				if (queue == block_allocator->pool->touched.get()) {
					block_allocator->pool->UpdateCachedBlocks(-1, cache_slot);
					OnSharedReuse(1);
				} else {
					try {
						OnFirstAllocation(pointer, block_allocator->block_size);
					} catch (...) {
						// Retain ownership without allocating queue metadata while memory is exhausted.
						D_ASSERT(untouched.empty());
						D_ASSERT(untouched.capacity() >= BlockAllocatorConfig::BATCH_SIZE);
						untouched.push_back(block);
						throw;
					}
				}
				block_allocator->pool->MarkBlockAllocated(block);
				return pointer;
			}
		}

		// We have also run out of global blocks, use fallback allocator
		return block_allocator->AllocateFallbackData(block_allocator->block_size);
	}

	void Free(const data_ptr_t pointer) {
		const auto block_id = block_allocator->pool->GetBlockID(pointer);
		touched.push_back(block_id);
		block_allocator->pool->MarkBlockFreed(block_id);
		block_allocator->pool->UpdateCachedBlocks(1, cache_slot);
		if (touched.size() < BlockAllocatorConfig::FREE_THRESHOLD) {
			return;
		}

		// Upon reaching the threshold, we return a local batch to global
		ReturnTouched(BlockAllocatorConfig::BATCH_SIZE);
	}

	void Clear() DUCKDB_EXCLUDES(lifetime_state->lock) {
		TryClear();
		touched.clear();
		untouched.clear();
	}

private:
	bool TryClear() DUCKDB_EXCLUDES(lifetime_state->lock) {
		if (touched.empty() && untouched.empty()) {
			// nothing to return, and the queues may not exist: a worker creates its state before the pool is ready
			return true;
		}
		if (lifetime_state) {
			annotated_lock_guard<annotated_mutex> guard(lifetime_state->lock);
			if (lifetime_state->alive) {
				// local blocks only come out of a ready pool, whose queues stay published until the allocator dies
				D_ASSERT(block_allocator->pool->IsInitialized());
				TryReturnTouched(touched.size());
				TryReturnBlocks(untouched, *block_allocator->pool->untouched, untouched.size());
				return touched.empty() && untouched.empty();
			}
		}
		touched.clear();
		untouched.clear();
		return true;
	}

	static idx_t TryReturnBlocks(vector<uint32_t> &blocks, BlockQueue &queue, const idx_t count) {
		D_ASSERT(count <= blocks.size());
		const auto initial_size = blocks.size();
		const auto remaining_size = initial_size - count;
		if (queue.queues.Count() == 1) {
			if (count > 0 && queue.queues.Get(0).EnqueueBulk(blocks.data() + remaining_size, count)) {
				blocks.resize(remaining_size);
			}
			return initial_size - blocks.size();
		}
		while (blocks.size() > remaining_size) {
			const auto home = queue.Home(blocks.back());
			auto begin = blocks.size() - 1;
			while (begin > remaining_size && queue.Home(blocks[begin - 1]) == home) {
				begin--;
			}
			if (!queue.queues.Get(home).EnqueueBulk(blocks.data() + begin, blocks.size() - begin)) {
				break;
			}
			blocks.resize(begin);
		}
		return initial_size - blocks.size();
	}

	bool TryReturnTouched(const idx_t count) {
		if (count == 0) {
			return true;
		}
		block_allocator->pool->retention.Return(count, block_allocator->pool->GetUsableBlockCount(),
		                                        RetentionTimeMillis());
		if (count < touched.size() || block_allocator->pool->touched->queues.Count() > 1) {
			std::sort(touched.begin(), touched.end());
		}
		const auto returned = TryReturnBlocks(touched, *block_allocator->pool->touched, count);
		if (returned < count) {
			block_allocator->pool->retention.Reuse(count - returned, RetentionTimeMillis());
		}
		return returned == count;
	}

	void ReturnTouched(const idx_t count) {
		const auto remaining_size = touched.size() - count;
		TryReturnTouched(count);
		touched.resize(remaining_size);
	}

	void Initialize(const BlockAllocator &block_allocator_p) {
		Clear();
		cached_uuid = block_allocator_p.uuid;
		block_allocator = block_allocator_p;
		lifetime_state = block_allocator_p.lifetime_state;
		cache_slot = block_allocator_p.pool->next_cache_slot.fetch_add(1, std::memory_order_relaxed) %
		             block_allocator_p.pool->cached_blocks.size();
		preferred_shard = block_allocator_p.GetLocalPoolShard();
		untouched.reserve(BlockAllocatorConfig::BATCH_SIZE);
		touched.reserve(BlockAllocatorConfig::FREE_THRESHOLD);
	}

	data_ptr_t TryAllocateFromLocal() {
		if (!touched.empty() && block_allocator->pool->touched->queues.Count() > 1 &&
		    block_allocator->pool->touched->Home(touched.back()) != preferred_shard) {
			// Prefer returning foreign frees, but keep them reusable if queue metadata allocation fails.
			TryReturnTouched(touched.size());
			// The returned batch may also contain local blocks; prefer those to untouched backing.
			if (touched.empty()) {
				TryGetBatch(touched, *block_allocator->pool->touched);
			}
		}
		if (!touched.empty()) {
			const auto block_id = touched.back();
			const auto pointer = block_allocator->pool->GetPointer(touched.back());
			touched.pop_back();
			block_allocator->pool->UpdateCachedBlocks(-1, cache_slot);
			block_allocator->pool->MarkBlockAllocated(block_id);
			return pointer;
		}
		if (!untouched.empty()) {
			const auto block_id = untouched.back();
			const auto pointer = block_allocator->pool->GetPointer(untouched.back());
			OnFirstAllocation(pointer, block_allocator->block_size);
			block_allocator->pool->MarkBlockAllocated(block_id);
			untouched.pop_back();
			return pointer;
		}
		return nullptr;
	}

	void OnSharedReuse(idx_t count) {
		block_allocator->pool->retention.Reuse(count, RetentionTimeMillis());
	}

	bool TryGetBatch(vector<uint32_t> &local, BlockQueue &global) {
		D_ASSERT(local.empty());
		local.resize(BlockAllocatorConfig::BATCH_SIZE);
		auto size = global.queues.Get(preferred_shard).TryDequeueBulk(local.begin(), BlockAllocatorConfig::BATCH_SIZE);
		if (size == 0 && RefersToSameObject(global, *block_allocator->pool->untouched) &&
		    block_allocator->pool->use_pool_fresh) {
			while (size < BlockAllocatorConfig::BATCH_SIZE) {
				idx_t fresh_count = 0;
				if (!block_allocator->pool->TryReserveFreshBlocks(preferred_shard, local.data() + size, fresh_count)) {
					break;
				}
				size += fresh_count;
			}
		}
		local.resize(size);
		if (size > 0 && RefersToSameObject(global, *block_allocator->pool->touched)) {
			OnSharedReuse(size);
		}
		std::sort(local.begin(), local.end());
		return !local.empty();
	}

private:
	hugeint_t cached_uuid;
	optional_ptr<const BlockAllocator> block_allocator;
	shared_ptr<BlockAllocatorLifetimeState> lifetime_state;
	idx_t cache_slot = 0;
	idx_t preferred_shard = 0;

	vector<uint32_t> untouched;
	vector<uint32_t> touched;
};

#ifndef __MVS__
//! Whether this thread created its state. A bool needs no thread_local destructor, so reading it allocates nothing
static thread_local bool thread_local_state_created = false; // NOLINT
//! The state of the worker thread running on this thread, if any. A pointer needs no thread_local destructor either
static thread_local BlockAllocatorThreadLocalState *worker_local_state = nullptr; // NOLINT

//! Clears thread_local_state_created when the state is destroyed, e.g. before static destructors run at exit
struct BlockAllocatorThreadLocalStateHolder {
	explicit BlockAllocatorThreadLocalStateHolder(const BlockAllocator &block_allocator) : state(block_allocator) {
		thread_local_state_created = true;
	}
	~BlockAllocatorThreadLocalStateHolder() {
		thread_local_state_created = false;
	}

	BlockAllocatorThreadLocalState state;
};
#endif

BlockAllocatorWorkerState::BlockAllocatorWorkerState() {
}

BlockAllocatorWorkerState::~BlockAllocatorWorkerState() {
#ifndef __MVS__
	if (state) {
		worker_local_state = previous.get();
	}
#endif
}

bool BlockAllocatorWorkerState::IsInitialized() const {
	return state != nullptr;
}

void BlockAllocatorWorkerState::Initialize(const BlockAllocator &block_allocator) {
	state = make_uniq<BlockAllocatorThreadLocalState>(block_allocator);
#ifndef __MVS__
	previous = worker_local_state;
	worker_local_state = state.get();
#endif
}

BlockAllocatorThreadLocalState &GetBlockAllocatorThreadLocalState(const BlockAllocator &block_allocator) {
#ifdef __MVS__
	auto allocator_state = BlockAllocatorThreadLocalState(block_allocator);
	static __tlssim<BlockAllocatorThreadLocalState> local_state_impl(allocator_state);
	auto *local_state = local_state_impl.access();
	(*local_state).TryInitialize(block_allocator);
	return *local_state;
#else
	if (worker_local_state) {
		worker_local_state->TryInitialize(block_allocator);
		return *worker_local_state;
	}
	// the destructor gives the thread's blocks back when the thread exits
	DUCKDB_ALLOW_STATIC_LIFETIME_BEGIN
	thread_local BlockAllocatorThreadLocalStateHolder local_state(block_allocator);
	DUCKDB_ALLOW_STATIC_LIFETIME_END
	local_state.state.TryInitialize(block_allocator);
	return local_state.state;
#endif
}

//! A thread that never created its state has no blocks to give back. Creating it registers a thread_local
//! destructor, which glibc cannot fail to allocate without ending the process
static bool ThreadHasLocalState() {
#ifdef __MVS__
	return true;
#else
	return worker_local_state || thread_local_state_created;
#endif
}

//===--------------------------------------------------------------------===//
// BlockAllocator
//===--------------------------------------------------------------------===//
class AllocationCache {
	using ReclaimMode = BlockAllocatorPool::ReclaimMode;
	static constexpr idx_t MIN_SHIFT = 19;
	static constexpr idx_t MAX_SHIFT = 32;
	static constexpr idx_t MAX_LOCAL_SPARES = 16;
	// Rounded size classes share one eighth of the fixed pool's reservation budget.
	static constexpr idx_t POOL_BUDGET_DIVISOR = 8;
	static constexpr idx_t MAX_EXACT_POOL_SHIFT = 28;
	// Retain at most 1 GiB per size class, or one larger allocation.
	static constexpr idx_t MAX_CACHED_BYTES_PER_BUCKET = 1024ULL * 1024 * 1024;

	struct alignas(64) Bucket {
		explicit Bucket(idx_t shard_count) : queues(shard_count) {
		}

		ShardedAllocatorQueue<data_ptr_t> queues;
		atomic<idx_t> last_return_ms {0};
		// Keep queue metadata and the infrequently updated timestamp off the admission counter's cache line.
		alignas(64) atomic<idx_t> count {0};
	};

public:
	AllocationCache(Allocator &allocator, idx_t block_size, idx_t pool_size)
	    : allocator(allocator), block_size(block_size), first_pool_shift(CountZeros<idx_t>::Trailing(block_size) + 1),
	      shard_count(AllocatorShardCount()) {
		for (auto &bucket : buckets) {
			bucket = make_uniq<Bucket>(shard_count);
		}
		const auto budget = pool_size / POOL_BUDGET_DIVISOR;
		idx_t class_count = 0;
		for (auto shift = first_pool_shift; shift <= MAX_SHIFT; shift++) {
			const auto size = idx_t(1) << shift;
			// Each equal share must hold two usable slots plus a guard per shard, even in the largest class.
			if (budget / (class_count + 1) / size / shard_count < 3) {
				break;
			}
			class_count++;
		}
		try {
			pools.reserve(class_count);
			for (idx_t i = 0; i < class_count; i++) {
				const auto size = idx_t(1) << (first_pool_shift + i);
				const auto blocks_per_shard = budget / class_count / size / shard_count;
				pools.push_back(make_uniq<BlockAllocatorPool>(size, blocks_per_shard * shard_count * size, shard_count,
				                                              BlockAllocatorPool::BackingPolicy::SPARSE));
				// Shared size classes spread counter updates by ownership shard instead of by TLS cache.
				pools.back()->next_cache_slot.store(MinValue<idx_t>(shard_count, pools.back()->cached_blocks.size()),
				                                    std::memory_order_relaxed);
			}
		} catch (const std::bad_alloc &) {
			// Size-class metadata is optional, like the mappings themselves.
			pools.clear();
		}
		rounded_pool_count = pools.size();
		if (pools.empty()) {
			return;
		}
		// Larger exact-size allocations need only a few addressable slots per shard, without rounding
		// partial requests up to these capacities. Keep the rounded classes and their capacities intact.
		try {
			for (auto shift = first_pool_shift + pools.size(); shift <= MAX_EXACT_POOL_SHIFT; shift++) {
				const auto size = idx_t(1) << shift;
				pools.push_back(make_uniq<BlockAllocatorPool>(size, 3 * shard_count * size, shard_count,
				                                              BlockAllocatorPool::BackingPolicy::FULL_SLOT));
				pools.back()->next_cache_slot.store(MinValue<idx_t>(shard_count, pools.back()->cached_blocks.size()),
				                                    std::memory_order_relaxed);
			}
		} catch (const std::bad_alloc &) {
			// A missing optional larger class must not disable the already constructed pools.
		}
	}
	~AllocationCache() {
		// Mapped pools release their backing by unmapping, without first discarding every cached slot.
		pools.clear();
		UpdatePadding(-live_padding.load(std::memory_order_relaxed));
		Flush(NumericLimits<idx_t>::Maximum());
	}

	void SetBufferPool(shared_ptr<BufferPool> buffer_pool_p, bool cache_mapped_blocks_p) {
		D_ASSERT(!buffer_pool);
		buffer_pool = std::move(buffer_pool_p);
		cache_mapped_blocks = cache_mapped_blocks_p;
		// A caller-supplied allocator can already own slots when it is attached to a database.
		buffer_pool->UpdateUsedMemory(MemoryTag::ALLOCATOR, live_padding.load(std::memory_order_relaxed));
	}

	idx_t GetPressureCacheAllowance() const {
		// Allow a small reusable cache beyond the live-memory budget during pressure trimming.
		return buffer_pool ? MinValue<idx_t>(buffer_pool->GetMaxMemory() / 64, 256ULL * 1024 * 1024) : 0;
	}
	bool SupportsSize(idx_t size) const {
		return size >= (static_cast<idx_t>(1) << MIN_SHIFT) && size <= (static_cast<idx_t>(1) << MAX_SHIFT) &&
		       IsPowerOfTwo(size);
	}
	idx_t GetShardCount() const {
		return shard_count;
	}
	optional_idx GetAllocationShard(const_data_ptr_t pointer, idx_t size) const {
		auto pool = GetPool(size);
		return pool ? pool->GetAllocationShard(pointer) : optional_idx();
	}
	bool IsInPool(const_data_ptr_t pointer, idx_t size) const {
		auto pool = GetPool(size);
		return pool && pool->IsInPool(pointer);
	}
	bool TryResizeInPlace(const_data_ptr_t pointer, idx_t old_size, idx_t size) {
		auto pool = GetPool(old_size);
		if (!pool || pool.get() != GetPool(size).get() || !pool->IsInPool(pointer)) {
			return false;
		}
		// Growing a foreign slot could first-touch its unused tail on a different node.
		if (size > old_size && pool->GetAllocationShard(pointer).GetIndex() != LocalShard()) {
			return false;
		}
		const auto backing = pool->GetBackingSize(size);
		const auto old_backing = pool->GetBackingSize(old_size);
		if (backing < old_backing) {
			// Discard can partially succeed before failing. Replace on page-releasing shrink so a failed
			// reallocation cannot destroy bytes in the still-live original allocation.
			return false;
		}
		const auto padding_delta = int64_t(backing - size) - int64_t(old_backing - old_size);
		if (size > old_size && padding_delta > 0) {
			// Growth may need another page of optional backing; shrink only transfers an existing charge.
			return ReservePadding(idx_t(padding_delta), 0, nullptr);
		}
		UpdatePadding(padding_delta);
		return true;
	}
	data_ptr_t TryAllocatePool(idx_t size, optional_ptr<TaskScheduler> scheduler) {
		auto pool = cache_mapped_blocks ? GetPool(size) : nullptr;
		if (!pool) {
			return nullptr;
		}
		const auto padding = pool->GetBackingSize(size) - size;
		if (!ReservePadding(padding, pool->backing_granularity < pool->block_size ? 0 : pool->block_size, scheduler)) {
			return nullptr;
		}
		try {
			if (auto pointer = pool->TryAllocate(size)) {
				return pointer;
			}
		} catch (...) {
			UpdatePadding(-int64_t(padding));
			throw;
		}
		UpdatePadding(-int64_t(padding));
		return nullptr;
	}
	data_ptr_t Allocate(idx_t size, bool use_pools, optional_ptr<TaskScheduler> scheduler) {
		if (use_pools) {
			if (auto pointer = TryAllocatePool(size, scheduler)) {
				return pointer;
			}
		}
		if (SupportsSize(size)) {
			if (auto pointer = TryAllocate(size)) {
				return pointer;
			}
		}
		return allocator.AllocateData(size);
	}
	data_ptr_t Reallocate(data_ptr_t pointer, idx_t old_size, idx_t size) {
		D_ASSERT(!IsInPool(pointer, old_size));
		return allocator.ReallocateData(pointer, old_size, size);
	}
	void Free(data_ptr_t pointer, idx_t size) {
		D_ASSERT(!IsInPool(pointer, size));
		allocator.FreeData(pointer, size);
	}
	data_ptr_t TryAllocate(idx_t size) {
		D_ASSERT(SupportsSize(size));
		const auto shard = LocalShard();
		auto &bucket = *buckets[CountZeros<idx_t>::Trailing(size) - MIN_SHIFT];
		data_ptr_t pointer;
		if (bucket.queues.Get(shard).TryDequeue(pointer)) {
			bucket.count.fetch_sub(1, std::memory_order_relaxed);
			return pointer;
		}
		// Share surplus buffers, leaving a few local spares without reserving the entire budget.
		const auto reserve = MinValue<idx_t>(MAX_LOCAL_SPARES, MAX_CACHED_BYTES_PER_BUCKET / size / (2 * shard_count));
		// Prefer neighbours in the same coarse half before borrowing from the other half.
		const auto group = BlockAllocator::GetShardGroup(shard, shard_count);
		for (idx_t pass = 0; pass < 2; pass++) {
			for (idx_t offset = 1; offset < shard_count; offset++) {
				const auto peer = (shard + offset) % shard_count;
				if ((BlockAllocator::GetShardGroup(peer, shard_count) == group) != (pass == 0)) {
					continue;
				}
				auto &queue = bucket.queues.Get(peer);
				if ((reserve == 0 || queue.SizeApprox() > reserve) && queue.TryDequeue(pointer)) {
					bucket.count.fetch_sub(1, std::memory_order_relaxed);
					return pointer;
				}
			}
		}
		return nullptr;
	}
	bool TryFree(data_ptr_t pointer, idx_t size) {
		if (!pointer) {
			return false;
		}
		auto pool = GetPool(size);
		if (pool && pool->IsInPool(pointer)) {
			const auto shard = pool->GetAllocationShard(pointer).GetIndex();
			bool trim_exact_cache = false;
			if (pool->block_size >= (idx_t(1) << (first_pool_shift + rounded_pool_count))) {
				// Serialize large returns with the cache-limit observation so concurrent frees cannot
				// each miss the other's return. Reclamation takes this lock again after it is released.
				annotated_lock_guard<annotated_mutex> guard(pool->flush_lock);
				pool->Free(pointer, shard % pool->cached_blocks.size());
				trim_exact_cache = pool->GetCachedPoolMemory() > MAX_CACHED_BYTES_PER_BUCKET;
			} else {
				pool->Free(pointer, shard % pool->cached_blocks.size());
			}
			UpdatePadding(-int64_t(pool->GetBackingSize(size) - size));
			if (!cache_mapped_blocks) {
				// A supplied BufferPool may reclaim another allocator. Do not retain our pre-binding slots.
				try {
					pool->FreeInternal(optional_idx(), optional_idx(), ReclaimMode::FORCE);
				} catch (...) {
					// Ownership has transferred; failed reclamation must not make free or replacement throw.
				}
			} else if (trim_exact_cache) {
				try {
					pool->FreeInternal(optional_idx(), optional_idx(), ReclaimMode::FORCE,
					                   MAX_CACHED_BYTES_PER_BUCKET / pool->block_size);
				} catch (...) {
					// Free retains ownership on failed discard; ordinary pressure/decay can retry.
				}
			}
			return true;
		}
		if (!SupportsSize(size)) {
			return false;
		}
		// Fallback reuse remains available, but its physical placement is unknown.
		const auto shard = LocalShard();
		auto &bucket = *buckets[CountZeros<idx_t>::Trailing(size) - MIN_SHIFT];
		const auto capacity = MaxValue<idx_t>(MAX_CACHED_BYTES_PER_BUCKET / size, 1);
		if (bucket.count.fetch_add(1, std::memory_order_relaxed) < capacity) {
			try {
				const auto now = RetentionTimeMillis();
				auto last_return = bucket.last_return_ms.load(std::memory_order_relaxed);
				while (last_return < now &&
				       !bucket.last_return_ms.compare_exchange_weak(last_return, now, std::memory_order_relaxed)) {
				}
				if (bucket.queues.Get(shard).Enqueue(pointer)) {
					return true;
				}
			} catch (...) {
				// Failed admission leaves ownership with the caller.
			}
		}
		bucket.count.fetch_sub(1, std::memory_order_relaxed);
		return false;
	}

	idx_t GetCachedMemory(optional_idx idle_before = optional_idx()) const {
		idx_t bytes = 0;
		for (auto &pool : pools) {
			if (idle_before.IsValid()) {
				annotated_lock_guard<annotated_mutex> guard(pool->flush_lock);
				bytes += pool->GetReclaimableBlockCount(ReclaimMode::DECAY) * pool->block_size;
			} else {
				// Charge entire slots, including rounding slack and in-flight discards.
				bytes += pool->GetCachedPoolMemory();
			}
		}
		for (idx_t i = 0; i < buckets.size(); i++) {
			bytes += Reclaimable(*buckets[i], idle_before) * (static_cast<idx_t>(1) << (MIN_SHIFT + i));
		}
		return bytes;
	}

	// Maintenance is serialized by BlockAllocator; allocation and return never take that lock.
	idx_t Flush(idx_t byte_limit, optional_idx idle_before = optional_idx(), idx_t *fallback_freed = nullptr,
	            ReclaimMode mode = ReclaimMode::FORCE) {
		idx_t freed = 0;
		for (idx_t i = pools.size(); i > 0 && freed < byte_limit; i--) {
			auto &pool = *pools[i - 1];
			const auto bytes = byte_limit - freed;
			const auto blocks = bytes / pool.block_size + (bytes % pool.block_size != 0);
			idx_t discarded = 0;
			try {
				pool.FreeInternal(blocks, optional_idx(), mode, optional_idx(), &discarded);
			} catch (...) {
				// Reclamation is best effort; undiscarded slots remain reusable.
			}
			freed += discarded * pool.block_size;
		}
		for (idx_t i = buckets.size(); i > 0 && freed < byte_limit; i--) {
			auto &bucket = *buckets[i - 1];
			const auto size = (static_cast<idx_t>(1) << (MIN_SHIFT + i - 1));
			// A snapshot bounds the work even if producers continue returning buffers.
			auto remaining = Reclaimable(bucket, idle_before);
			for (idx_t shard = 0; shard < bucket.queues.Count(); shard++) {
				auto &queue = bucket.queues.Get(shard);
				data_ptr_t pointer;
				while (remaining > 0 && freed < byte_limit && Reclaimable(bucket, idle_before) > 0) {
					if (!queue.TryDequeue(pointer)) {
						break;
					}
					Free(pointer, size);
					bucket.count.fetch_sub(1, std::memory_order_relaxed);
					freed += size;
					if (fallback_freed) {
						*fallback_freed += size;
					}
					remaining--;
				}
			}
		}
		return freed;
	}

private:
	bool ReservePadding(idx_t size, idx_t capacity, optional_ptr<TaskScheduler> scheduler) {
		if (size == 0) {
			return true;
		}
		if (buffer_pool) {
			const auto workers =
			    scheduler ? MaxValue<idx_t>(1, scheduler->NumberOfThreads() + scheduler->NumberOfAsyncThreads()) : 1;
			// Like uncached read buffers, optional backing must leave room for two more buffers per worker.
			// Check before multiplying so an oversized class cannot overflow the headroom calculation.
			if (capacity > buffer_pool->GetMaxMemory() / workers / 2 ||
			    !buffer_pool->TryReserveMemory(MemoryTag::ALLOCATOR, size, capacity * workers * 2)) {
				return false;
			}
			live_padding.fetch_add(int64_t(size), std::memory_order_relaxed);
		} else {
			UpdatePadding(int64_t(size));
		}
		return true;
	}

	void UpdatePadding(int64_t size) {
		if (size == 0) {
			return;
		}
		live_padding.fetch_add(size, std::memory_order_relaxed);
		if (buffer_pool) {
			buffer_pool->UpdateUsedMemory(MemoryTag::ALLOCATOR, size);
		}
	}

	static idx_t Reclaimable(const Bucket &bucket, optional_idx idle_before) {
		if (idle_before.IsValid() && bucket.last_return_ms.load(std::memory_order_relaxed) > idle_before.GetIndex()) {
			return 0;
		}
		return bucket.count.load(std::memory_order_relaxed);
	}

private:
	optional_ptr<BlockAllocatorPool> GetPool(idx_t size) const {
		if (size <= block_size) {
			return nullptr;
		}
		const auto shift = 64 - CountZeros<uint64_t>::Leading(size - 1);
		const auto index = shift - first_pool_shift;
		if (index >= rounded_pool_count && !IsPowerOfTwo(size)) {
			return nullptr;
		}
		return index < pools.size() ? pools[index].get() : nullptr;
	}
	idx_t LocalShard() const {
		return BlockAllocator::GetLocalShard(shard_count);
	}

	Allocator &allocator;
	const idx_t block_size;
	const idx_t first_pool_shift;
	const idx_t shard_count;
	//! Keep the accounting owner alive until all mappings and their padding charges are released.
	shared_ptr<BufferPool> buffer_pool;
	//! A supplied pool that reclaims a different allocator cannot manage these mappings' free backing.
	bool cache_mapped_blocks = true;
	//! Also tracks standalone allocations, for adoption at binding and cleanup at destruction.
	atomic<int64_t> live_padding {0};
	idx_t rounded_pool_count = 0;
	vector<unique_ptr<BlockAllocatorPool>> pools;
	array<unique_ptr<Bucket>, MAX_SHIFT - MIN_SHIFT + 1> buckets;
};

idx_t BlockAllocatorPool::GetGuardBlockCount() const {
	// Power-of-two blocks of at least 64 KiB align to all supported OS page sizes.
	if (touched->blocks_per_shard > 1 && block_size >= 64ULL * 1024) {
		return touched->queues.Count() - 1;
	}
	return 0;
}

idx_t BlockAllocatorPool::GetUsableBlockCount() const {
	return DivBlockSize(pool_size) - GetGuardBlockCount();
}

bool BlockAllocatorPool::TryReserveFreshBlocks(const idx_t shard, uint32_t *block_ids, idx_t &count) const {
	count = 0;
	if (!use_pool_fresh || !fresh_cursors || shard >= GetShardCount()) {
		return false;
	}
	const auto blocks_per_window = huge_page_size / block_size;
	const auto total_blocks = DivBlockSize(pool_size);
	const auto shard_start = shard * touched->blocks_per_shard;
	auto shard_end = MinValue(total_blocks, shard_start + touched->blocks_per_shard);
	if (shard < GetGuardBlockCount()) {
		// Keep the shard's protected guard block out of every fresh allocation window.
		shard_end--;
	}
	const auto shard_usable_blocks = shard_end - shard_start;
	const auto offset = fresh_cursors[shard].fetch_add(blocks_per_window, std::memory_order_relaxed);
	if (offset >= shard_usable_blocks) {
		return false;
	}
	count = MinValue(blocks_per_window, shard_usable_blocks - offset);
	for (idx_t i = 0; i < count; i++) {
		block_ids[i] = NumericCast<uint32_t>(shard_start + offset + i);
	}
	return true;
}

void BlockAllocatorPool::MarkBlockAllocated(const uint32_t block_id) const {
	if (!use_pool_window_discard || !pool_window_states) {
		return;
	}
	const auto blocks_per_window = huge_page_size / block_size;
	const auto window_id = block_id / blocks_per_window;
	D_ASSERT(window_id < pool_window_count);
	auto &window = pool_window_states[window_id];
	annotated_lock_guard<annotated_mutex> guard(window.lock);
	window.live_blocks++;
	window.pending.store(false, std::memory_order_relaxed);
}

void BlockAllocatorPool::MarkBlockFreed(const uint32_t block_id) const {
	if (!use_pool_window_discard || !pool_window_states) {
		return;
	}
	const auto blocks_per_window = huge_page_size / block_size;
	const auto window_id = block_id / blocks_per_window;
	D_ASSERT(window_id < pool_window_count);
	auto &window = pool_window_states[window_id];
	annotated_lock_guard<annotated_mutex> guard(window.lock);
	if (window.live_blocks == 0) {
		D_ASSERT(window.live_blocks != 0);
		return;
	}
	window.live_blocks--;
	window.pending.store(window.live_blocks == 0, std::memory_order_relaxed);
}

void BlockAllocatorPool::RetryPendingWindowDiscards() const {
	if (!use_pool_window_discard || !pool_window_states) {
		return;
	}
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_DONTNEED)
	for (idx_t window_id = 0; window_id < pool_window_count; window_id++) {
		auto &window = pool_window_states[window_id];
		if (!window.pending.load(std::memory_order_relaxed)) {
			continue;
		}
		annotated_lock_guard<annotated_mutex> guard(window.lock);
		if (!window.pending.load(std::memory_order_relaxed) || window.live_blocks != 0) {
			continue;
		}
		const auto address = reinterpret_cast<uintptr_t>(pool_base) + window_id * huge_page_size;
		const auto advice_failed = madvise(reinterpret_cast<void *>(address), huge_page_size, MADV_DONTNEED) != 0;
		window.pending.store(advice_failed, std::memory_order_relaxed);
	}
#endif
}

BlockAllocator::BlockAllocator(Allocator &allocator_p, const idx_t block_size_p, const idx_t pool_size_p)
    : BlockAllocator(allocator_p, block_size_p, pool_size_p, AllocatorShardCount()) {
}

BlockAllocator::BlockAllocator(Allocator &allocator_p, const idx_t block_size_p, const idx_t pool_size_p,
                               const idx_t shard_count)
    : uuid(UUID::GenerateRandomUUID()), allocator(allocator_p),
      pool(make_uniq<BlockAllocatorPool>(block_size_p, pool_size_p, shard_count,
                                         BlockAllocatorPool::BackingPolicy::FULL_SLOT, true)),
      block_size(block_size_p),
      allocation_cache(make_uniq<AllocationCache>(allocator, block_size,
                                                  pool->pool_state.load(std::memory_order_relaxed) ==
                                                          BlockAllocatorPool::PoolState::UNAVAILABLE
                                                      ? 0
                                                      : pool->pool_size)),
      lifetime_state(make_shared_ptr<BlockAllocatorLifetimeState>()) {
}

BlockAllocatorPool::BlockAllocatorPool(const idx_t block_size_p, const idx_t pool_size_p, const idx_t shard_count,
                                       const BackingPolicy backing_policy, const bool fixed_block_pool)
    : block_size(block_size_p), block_size_div_shift(CountZeros<idx_t>::Trailing(block_size)),
      backing_granularity(BackingGranularity(block_size, backing_policy)),
      huge_page_size(fixed_block_pool ? PoolHugePageSize() : 0),
      use_pool_huge_pages(fixed_block_pool && PoolThpRequested()),
      use_pool_align(PoolAlignmentSupported(fixed_block_pool, block_size_p, pool_size_p, shard_count, huge_page_size)),
      use_pool_fresh(fixed_block_pool && use_pool_align && PoolFreshRequested()),
      use_pool_window_discard(fixed_block_pool && use_pool_align && PoolWindowDiscardRequested()),
      pool_size(sizeof(void *) == 8
                    ? AdjustPoolSize(pool_size_p, block_size_p, shard_count, huge_page_size, use_pool_align)
                    : 0),
      pool_window_count(use_pool_window_discard ? pool_size / huge_page_size : 0),
      pool_state(pool_size != 0 && DivBlockSize(pool_size) <= NumericLimits<uint32_t>::Maximum()
                     ? PoolState::UNINITIALIZED
                     : PoolState::UNAVAILABLE),
      touched(make_unsafe_uniq<BlockQueue>(DivBlockSize(pool_size), shard_count)) {
	D_ASSERT(IsPowerOfTwo(block_size));
	retention.Reset(RetentionTimeMillis());
}

BlockAllocatorPool::~BlockAllocatorPool() {
	if (IsInitialized()) {
		try {
			FreeVirtualMemory(pool_base, pool_size);
		} catch (...) {
			// Not allowed to throw in destructor!
		}
	}
}

BlockAllocator::~BlockAllocator() {
	{
		annotated_lock_guard<annotated_mutex> guard(lifetime_state->lock);
		lifetime_state->alive = false;
	}
	// creating the state of a thread that has none, or re-initializing it for this allocator, allocates
	if (ThreadHasLocalState()) {
		try {
			GetBlockAllocatorThreadLocalState(*this).Clear();
		} catch (...) {
			// Not allowed to throw in destructor!
		}
	}
}

BlockAllocator &BlockAllocator::Get(DatabaseInstance &db) {
	return *db.config.block_allocator;
}

BlockAllocator &BlockAllocator::Get(AttachedDatabase &db) {
	return Get(db.GetDatabase());
}

void BlockAllocator::SetEnabled(bool enabled_p) {
	enabled.store(enabled_p, std::memory_order_relaxed);
}

bool BlockAllocator::IsEnabled() const {
	return enabled.load(std::memory_order_relaxed);
}

bool BlockAllocatorPool::TryInitialize() const {
	const auto state = pool_state.load(std::memory_order_acquire);
	if (state != PoolState::UNINITIALIZED) {
		return state == PoolState::READY;
	}
	return InitializePool();
}

bool BlockAllocatorPool::InitializePool() const {
	annotated_lock_guard<annotated_mutex> guard(pool_init_lock);
	const auto state = pool_state.load(std::memory_order_relaxed);
	if (state != PoolState::UNINITIALIZED) {
		return state == PoolState::READY;
	}

	unsafe_unique_ptr<BlockQueue> queue;
	try {
		queue = make_unsafe_uniq<BlockQueue>(DivBlockSize(pool_size), touched->queues.Count());
		queue->ReserveOverflow(DivBlockSize(pool_size));
		touched->ReserveOverflow(DivBlockSize(pool_size));
		if (use_pool_fresh) {
			fresh_cursors = unique_array<atomic<idx_t>>(new atomic<idx_t>[queue->queues.Count()]);
			for (idx_t shard = 0; shard < queue->queues.Count(); shard++) {
				fresh_cursors[shard].store(0, std::memory_order_relaxed);
			}
		}
		if (use_pool_window_discard) {
			pool_window_states = unique_array<PoolWindowState>(new PoolWindowState[pool_window_count]);
		}
		uint32_t block_ids[STANDARD_VECTOR_SIZE];
		const auto count = DivBlockSize(pool_size);
		const auto guard_block_count = GetGuardBlockCount();
		if (!use_pool_fresh) {
			for (idx_t shard = 0; shard < queue->queues.Count(); shard++) {
				const auto start = shard * queue->blocks_per_shard;
				auto end = MinValue(count, start + queue->blocks_per_shard);
				if (shard < guard_block_count) {
					// Skip the last slot: ProtectPoolGuards uses it to separate adjacent shard mappings.
					end--;
				}
				for (idx_t block_id = start; block_id < end; block_id += STANDARD_VECTOR_SIZE) {
					const auto next = MinValue<idx_t>(end - block_id, STANDARD_VECTOR_SIZE);
					for (idx_t i = 0; i < next; i++) {
						block_ids[i] = NumericCast<uint32_t>(block_id + i);
					}
					if (!queue->queues.Get(shard).EnqueueBulk(block_ids, next)) {
						touched->ReleaseOverflow();
						pool_state.store(PoolState::UNAVAILABLE, std::memory_order_release);
						return false;
					}
				}
			}
		}
	} catch (const std::bad_alloc &) {
		touched->ReleaseOverflow();
		pool_state.store(PoolState::UNAVAILABLE, std::memory_order_release);
		return false;
	}

	const auto pointer = AllocateVirtualMemory(pool_size, use_pool_align ? huge_page_size : 0);
	if (!pointer || (backing_granularity < block_size && !DisableHugePages(pointer, pool_size))) {
		touched->ReleaseOverflow();
		pool_state.store(PoolState::UNAVAILABLE, std::memory_order_release);
		if (pointer) {
			FreeVirtualMemory(pointer, pool_size);
		}
		return false;
	}
	if (use_pool_huge_pages) {
		AdviseHugePages(pointer, pool_size);
	}
	if (!ProtectPoolGuards(pointer)) {
		touched->ReleaseOverflow();
		pool_state.store(PoolState::UNAVAILABLE, std::memory_order_release);
		FreeVirtualMemory(pointer, pool_size);
		return false;
	}
	untouched = std::move(queue);
	pool_base = pointer;
	pool_state.store(PoolState::READY, std::memory_order_release);
	return true;
}

bool BlockAllocatorPool::ProtectPoolGuards(data_ptr_t pointer) const {
	// Separate writable VMAs reduce contention on Linux's VMA reference counter during page faults.
	// That contention can bottleneck first-touch faults and skew NUMA placement toward one node.
	const auto guard_block_count = GetGuardBlockCount();
	for (idx_t shard = 0; shard < guard_block_count; shard++) {
		const auto guard_block_id = (shard + 1) * touched->blocks_per_shard - 1;
		if (!ProtectVirtualMemory(pointer + guard_block_id * block_size, block_size)) {
			return false;
		}
	}
	return true;
}

bool BlockAllocatorPool::IsInitialized() const {
	return pool_state.load(std::memory_order_acquire) == PoolState::READY;
}

bool BlockAllocatorPool::IsInPool(const_data_ptr_t pointer) const {
	if (!IsInitialized()) {
		return false;
	}
	const auto address = reinterpret_cast<uintptr_t>(pointer);
	const auto base = reinterpret_cast<uintptr_t>(pool_base);
	return address >= base && address - base < pool_size;
}

idx_t BlockAllocatorPool::ModuloBlockSize(const idx_t n) const {
	return n & (block_size - 1);
}

idx_t BlockAllocatorPool::DivBlockSize(const idx_t n) const {
	return n >> block_size_div_shift;
}

idx_t BlockAllocator::GetLocalShard(idx_t shard_count) {
	D_ASSERT(shard_count > 0);
	return shard_count == 1 ? 0 : (TaskScheduler::GetEstimatedCPUId() / 4) % shard_count;
}

idx_t BlockAllocator::GetShardGroup(idx_t shard, idx_t shard_count) {
	D_ASSERT(shard < shard_count);
	// Coarse halves share the allocator's CPU-order heuristic, not discovered NUMA nodes.
	return shard * 2 / shard_count;
}

idx_t BlockAllocator::GetLocalShardGroup(idx_t shard_count) {
	return GetShardGroup(GetLocalShard(shard_count), shard_count);
}

idx_t BlockAllocator::GetLocalPoolShard() const {
	return GetLocalShard(GetPoolShardCount());
}

idx_t BlockAllocator::GetPoolShardCount() const {
	return pool->GetShardCount();
}

idx_t BlockAllocatorPool::GetShardCount() const {
	return touched->queues.Count();
}

idx_t BlockAllocator::GetFallbackShardCount() const {
	return allocation_cache->GetShardCount();
}

optional_idx BlockAllocator::GetAllocationShard(const_data_ptr_t pointer) const {
	return pool->GetAllocationShard(pointer);
}

optional_idx BlockAllocatorPool::GetAllocationShard(const_data_ptr_t pointer) const {
	if (!IsInitialized()) {
		return optional_idx();
	}
	const auto address = reinterpret_cast<uintptr_t>(pointer);
	const auto base = reinterpret_cast<uintptr_t>(pool_base);
	if (address < base || address - base >= pool_size) {
		return optional_idx();
	}
	const auto block_id = NumericCast<uint32_t>(DivBlockSize(address - base));
	if (IsGuardBlock(block_id)) {
		return optional_idx();
	}
	return touched->Home(block_id);
}

optional_idx BlockAllocator::GetAllocationShard(const_data_ptr_t pointer, idx_t size) const {
	const auto pool_shard = GetAllocationShard(pointer);
	if (pool_shard.IsValid()) {
		// Different modulo domains do not preserve the allocating CPU's shard.
		return GetPoolShardCount() == GetFallbackShardCount() ? pool_shard : optional_idx();
	}
	return allocation_cache->GetAllocationShard(pointer, size);
}

uint32_t BlockAllocatorPool::GetBlockID(const data_ptr_t pointer) const {
	D_ASSERT(IsInPool(pointer));
	const auto offset = NumericCast<idx_t>(pointer - pool_base);
	D_ASSERT(ModuloBlockSize(offset) == 0);
	const auto block_id = NumericCast<uint32_t>(DivBlockSize(offset));
	VerifyBlockID(block_id);
	return block_id;
}

void BlockAllocatorPool::VerifyBlockID(const uint32_t block_id) const {
	D_ASSERT(block_id < DivBlockSize(pool_size));
	D_ASSERT(!IsGuardBlock(block_id));
}

bool BlockAllocatorPool::IsGuardBlock(const uint32_t block_id) const {
	const auto home = touched->Home(block_id);
	return home < GetGuardBlockCount() && idx_t(block_id) + 1 == (home + 1) * touched->blocks_per_shard;
}

data_ptr_t BlockAllocatorPool::GetPointer(const uint32_t block_id) const {
	VerifyBlockID(block_id);
	return pool_base + NumericCast<idx_t>(block_id) * block_size;
}

data_ptr_t BlockAllocator::AllocateData(const idx_t size) const {
	if (size != block_size || !IsEnabled() || !pool->TryInitialize()) {
		return AllocateFallbackData(size);
	}
	return GetBlockAllocatorThreadLocalState(*this).Allocate();
}

data_ptr_t BlockAllocator::AllocateFallbackData(const idx_t size) const {
	return RetryAfterReclaiming(*this, [&] { return allocation_cache->Allocate(size, IsEnabled(), scheduler); });
}

idx_t BlockAllocator::GetCachedMemory() const {
	return pool->GetCachedPoolMemory() + allocation_cache->GetCachedMemory();
}

idx_t BlockAllocatorPool::GetBackingSize(idx_t size) const {
	D_ASSERT(size > 0 && size <= block_size);
	return AlignValue(size, backing_granularity);
}

bool BlockAllocatorPool::TrimBacking(data_ptr_t pointer, idx_t size) const {
	const auto retained = GetBackingSize(size);
	if (retained == block_size) {
		return true;
	}
	// A previous huge allocation may have advised pages that the smaller prefix no longer owns.
	if (!DisableHugePages(pointer, block_size)) {
		return false;
	}
	return OnDeallocation(pointer + retained, block_size - retained);
}

data_ptr_t BlockAllocatorPool::TryAllocate(idx_t size) const {
	if (!TryInitialize()) {
		return nullptr;
	}
	const auto shard = BlockAllocator::GetLocalShard(GetShardCount());
	uint32_t block;
	if (touched->queues.Get(shard).TryDequeueBulk(&block, 1)) {
		auto pointer = GetPointer(block);
		if (!TrimBacking(pointer, size)) {
			// Still charged as a full cached slot; failed trimming cannot expose undercharged backing.
			touched->Enqueue(block);
			return nullptr;
		}
		UpdateCachedBlocks(-1, shard % cached_blocks.size());
		retention.Reuse(1, RetentionTimeMillis());
		return pointer;
	}
	// A foreign untouched slot would acquire backing on the wrong node. Fall back when this shard is full.
	if (!untouched->queues.Get(shard).TryDequeueBulk(&block, 1)) {
		return nullptr;
	}
	auto pointer = GetPointer(block);
	try {
		OnFirstAllocation(pointer, GetBackingSize(size));
	} catch (...) {
		untouched->Enqueue(block);
		throw;
	}
	return pointer;
}

void BlockAllocatorPool::Free(data_ptr_t pointer, idx_t cache_slot) const {
	const auto block_id = GetBlockID(pointer);
	MarkBlockFreed(block_id);
	UpdateCachedBlocks(1, cache_slot);
	retention.Return(1, GetUsableBlockCount(), RetentionTimeMillis());
	touched->Enqueue(block_id);
}

idx_t BlockAllocatorPool::GetCachedPoolMemory() const {
	if (!IsInitialized()) {
		return 0;
	}
	int64_t count = 0;
	const auto slots =
	    MaxValue<idx_t>(1, MinValue<idx_t>(next_cache_slot.load(std::memory_order_relaxed), cached_blocks.size()));
	for (idx_t i = 0; i < slots; i++) {
		count += cached_blocks[i].count.load(std::memory_order_relaxed);
	}
	return count > 0 ? idx_t(count) * block_size : 0;
}

void BlockAllocatorPool::UpdateCachedBlocks(const int64_t count, const idx_t slot) const {
	cached_blocks[slot].count.fetch_add(count, std::memory_order_relaxed);
}

void BlockAllocator::FreeData(const data_ptr_t pointer, const idx_t size) const {
	if (!pointer) {
		return;
	}
	if (!pool->IsInPool(pointer)) {
		FreeFallbackData(pointer, size);
		return;
	}
	D_ASSERT(size == block_size);
	if (!ThreadHasLocalState()) {
		// creating the state of a thread that only frees allocates and registers a thread_local destructor, which
		// glibc aborts on when memory is exhausted: hand the block to the global pool directly
		pool->Free(pointer);
		return;
	}
	GetBlockAllocatorThreadLocalState(*this).Free(pointer);
}

void BlockAllocator::FreeFallbackData(data_ptr_t pointer, idx_t size) const {
	if (allocation_cache->TryFree(pointer, size)) {
		return;
	}
	allocation_cache->Free(pointer, size);
	estimated_unflushed_memory.fetch_add(size, std::memory_order_relaxed);
}

data_ptr_t BlockAllocator::ReallocateData(const data_ptr_t pointer, const idx_t old_size, const idx_t new_size) const {
	if (old_size == new_size) {
		return pointer;
	}

	const bool old_in_pool = pool->IsInPool(pointer) || allocation_cache->IsInPool(pointer, old_size);
	if (allocation_cache->TryResizeInPlace(pointer, old_size, new_size)) {
		return pointer;
	}
	data_ptr_t new_pointer = nullptr;
	const bool new_fixed_pool = IsEnabled() && new_size == block_size && pool->TryInitialize();
	if (!old_in_pool && !new_fixed_pool) {
		if (IsEnabled()) {
			new_pointer =
			    RetryAfterReclaiming(*this, [&] { return allocation_cache->TryAllocatePool(new_size, scheduler); });
		}
		if (!new_pointer) {
			return RetryAfterReclaiming(*this,
			                            [&] { return allocation_cache->Reallocate(pointer, old_size, new_size); });
		}
	} else {
		new_pointer = AllocateData(new_size);
	}

	// Pool allocations must retain their matching allocation/release paths.
	memcpy(new_pointer, pointer, MinValue(old_size, new_size));
	FreeData(pointer, old_size);
	return new_pointer;
}

#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
static idx_t GetHugePageSize() {
	auto file = fopen("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size", "r");
	if (!file) {
		return 0;
	}
	int64_t huge_page_size = 0;
	char trailing;
	auto fields = fscanf(file, "%" SCNd64 " %c", &huge_page_size, &trailing);
	fclose(file);
	auto page_size = sysconf(_SC_PAGESIZE);
	if (fields != 1 || page_size <= 0 || huge_page_size < page_size || (huge_page_size & (huge_page_size - 1)) != 0 ||
	    huge_page_size % page_size != 0) {
		return 0;
	}
	return NumericCast<idx_t>(huge_page_size);
}
#endif

static void AdviseHugePages(data_ptr_t pointer, idx_t size) {
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_HUGEPAGE)
	static constexpr idx_t MIN_ADVISE_SIZE = 8ULL * 1024 * 1024;
	if (size >= MIN_ADVISE_SIZE) {
		static const idx_t huge_page_size = GetHugePageSize();
		if (huge_page_size != 0 && size / huge_page_size >= 4) {
			const auto base = reinterpret_cast<uintptr_t>(pointer);
			const auto offset = (huge_page_size - base % huge_page_size) % huge_page_size;
			const auto length = ((size - offset) / huge_page_size) * huge_page_size;
			// Only advise complete huge pages contained in this allocation.
			madvise(pointer + offset, length, MADV_HUGEPAGE);
		}
	}
#endif
}

data_ptr_t BlockAllocator::AllocateHugeData(const idx_t size) const {
	auto pointer = AllocateData(size);
	AdviseHugePages(pointer, size);
	return pointer;
}

bool BlockAllocator::SupportsFlush() const {
	return true;
}

optional_idx BlockAllocator::DecayDelay() const {
	auto delay = Allocator::DecayDelay();
	if (!delay.IsValid()) {
		return optional_idx(BlockAllocatorConfig::DEFAULT_DECAY_DELAY);
	}
	return delay;
}

void BlockAllocator::ReturnThreadLocalBlocks() const {
	if (pool->IsInitialized() && ThreadHasLocalState()) {
		GetBlockAllocatorThreadLocalState(*this).Clear();
	}
}

void BlockAllocator::ThreadFlush(bool allocator_background_threads, idx_t threshold, idx_t thread_count) const {
	ReturnThreadLocalBlocks();
	if (Allocator::SupportsFlush()) {
		Allocator::ThreadFlush(allocator_background_threads, threshold, thread_count);
	}
}

class BlockAllocatorFlushTask : public Task {
public:
	BlockAllocatorFlushTask(TaskScheduler &scheduler, const BlockAllocator &allocator,
	                        optional_idx remaining_blocks = optional_idx())
	    : scheduler(scheduler), allocator(allocator), remaining_blocks(remaining_blocks) {
	}

	TaskExecutionResult Execute(TaskExecutionMode mode) override {
		using FlushState = BlockAllocator::FlushState;
		annotated_lock_guard<annotated_mutex> activity_guard(allocator.query_activity_lock);
		{
			annotated_lock_guard<annotated_mutex> guard(allocator.flush_lock);
			D_ASSERT(allocator.flush_state == FlushState::SCHEDULED ||
			         allocator.flush_state == FlushState::RESCHEDULE_REQUESTED);
			if (!allocator.CanPurgeIdleMemory()) {
				allocator.flush_state = FlushState::IDLE;
				return TaskExecutionResult::TASK_FINISHED;
			}
			if (!remaining_blocks.IsValid()) {
				allocator.flush_state = FlushState::SCHEDULED;
			}
		}
		const auto remaining = allocator.FlushPool(remaining_blocks, BlockAllocatorConfig::MAX_FLUSH_BLOCKS,
		                                           BlockAllocator::ReclaimMode::DECAY);
		const auto cache_freed = allocator.FlushAllocationCache(
		    BlockAllocatorConfig::MAX_FLUSH_BLOCKS * allocator.block_size, BlockAllocator::ReclaimMode::DECAY);
		allocator.FlushDeallocated();
		annotated_lock_guard<annotated_mutex> guard(allocator.flush_lock);
		const bool reschedule = allocator.flush_state == FlushState::RESCHEDULE_REQUESTED;
		allocator.flush_state = FlushState::IDLE;
		// Failed or unavailable work waits for another idle request; successful work can continue in bounded tasks.
		if ((remaining > 0 || cache_freed > 0 || reschedule) && scheduler.GetNumberOfTasks() == 0 &&
		    scheduler.NumberOfAsyncThreads() > 0 && allocator.HasReclaimableMemory()) {
			try {
				scheduler.ScheduleTask(
				    *allocator.flush_producer,
				    make_shared_ptr<BlockAllocatorFlushTask>(scheduler, allocator,
				                                             remaining > 0 ? optional_idx(remaining) : optional_idx()),
				    TaskSchedulerType::ASYNC);
				allocator.flush_state =
				    remaining > 0 && reschedule ? FlushState::RESCHEDULE_REQUESTED : FlushState::SCHEDULED;
			} catch (...) {
				// A later idle request can retry failed submission.
			}
		}
		return TaskExecutionResult::TASK_FINISHED;
	}

	bool IsMaintenanceTask() const override {
		return true;
	}

private:
	TaskScheduler &scheduler;
	const BlockAllocator &allocator;
	const optional_idx remaining_blocks;
};

bool BlockAllocator::TryScheduleFlush(TaskScheduler &scheduler) const {
	annotated_lock_guard<annotated_mutex> guard(flush_lock);
	if (scheduler.NumberOfAsyncThreads() == 0) {
		return false;
	}
	if (flush_state != FlushState::IDLE) {
		flush_state = FlushState::RESCHEDULE_REQUESTED;
		return true;
	}
	if (!HasReclaimableMemory()) {
		return true;
	}
	try {
		if (!flush_producer) {
			flush_producer = scheduler.CreateProducer();
		}
		scheduler.ScheduleTask(*flush_producer, make_shared_ptr<BlockAllocatorFlushTask>(scheduler, *this),
		                       TaskSchedulerType::ASYNC);
		flush_state = FlushState::SCHEDULED;
		return true;
	} catch (...) {
		return false;
	}
}

void BlockAllocator::SetScheduler(TaskScheduler &scheduler_p) {
	D_ASSERT(!scheduler);
	scheduler = scheduler_p;
}

void BlockAllocator::ClearScheduler() {
	scheduler = nullptr;
}

void BlockAllocator::SetBufferPool(shared_ptr<BufferPool> buffer_pool) {
	const bool owns_reclamation = &buffer_pool->block_allocator == this;
	if (!owns_reclamation) {
		FlushAll();
	}
	allocation_cache->SetBufferPool(std::move(buffer_pool), owns_reclamation);
}

void BlockAllocator::ThreadIdle() const {
	auto scheduler_ref = scheduler;
	try {
		ReturnThreadLocalBlocks();
		annotated_lock_guard<annotated_mutex> activity_guard(query_activity_lock);
		if (!CanPurgeIdleMemory()) {
			return;
		}
		if (!scheduler_ref || !TryScheduleFlush(*scheduler_ref)) {
			const auto mode = scheduler_ref ? ReclaimMode::DECAY : ReclaimMode::FORCE;
			FlushPool(optional_idx(), optional_idx(), mode);
			FlushAllocationCache(NumericLimits<idx_t>::Maximum(), mode);
			FlushDeallocated();
		}
	} catch (...) {
		// Reclamation is best effort on scheduler threads.
	}
	Allocator::ThreadIdle();
}

void BlockAllocator::ThreadExit() const {
	try {
		ReturnThreadLocalBlocks();
	} catch (...) {
		// Returning cached blocks is best effort on exiting threads.
	}
	Allocator::ThreadIdle();
}

idx_t BlockAllocatorPool::GetFreeBlockCount() const {
	return touched->SizeApprox();
}

idx_t BlockAllocatorPool::GetReclaimableBlockCount(const ReclaimMode mode, const optional_idx cache_limit) const {
	auto available = GetFreeBlockCount();
	if (cache_limit.IsValid()) {
		const auto cached = DivBlockSize(GetCachedPoolMemory());
		const auto remaining = cached - MinValue(cached, reclaiming_blocks);
		available = MinValue(available, remaining - MinValue(remaining, cache_limit.GetIndex()));
	}
	if (mode == ReclaimMode::FORCE) {
		return available;
	}
	return available - MinValue(available, retention.Target(RetentionTimeMillis()));
}

idx_t BlockAllocator::FlushPool(const optional_idx block_limit, const optional_idx task_limit,
                                const ReclaimMode mode) const noexcept {
	try {
		ReturnThreadLocalBlocks();
		return pool->FreeInternal(block_limit, task_limit, mode);
	} catch (...) {
		// Failed reclamation leaves blocks available for reuse.
		return 0;
	}
}

static idx_t AllocationCacheIdleCutoff() {
	const auto now = RetentionTimeMillis();
	return now - MinValue(now, AllocatorCacheRetention::DECAY_MS);
}

bool BlockAllocator::HasReclaimableMemory() const {
	if (!CanPurgeIdleMemory()) {
		return false;
	}
	annotated_lock_guard<annotated_mutex> guard(pool->flush_lock);
	return pool->GetReclaimableBlockCount(ReclaimMode::DECAY) > 0 ||
	       allocation_cache->GetCachedMemory(AllocationCacheIdleCutoff()) > 0 ||
	       estimated_unflushed_memory.load(std::memory_order_relaxed) > 0;
}

bool BlockAllocator::CanPurgeIdleMemory() const noexcept {
	if (active_queries.load(std::memory_order_acquire) != 0) {
		return false;
	}
	const auto last_end = last_query_end_ms.load(std::memory_order_relaxed);
	const auto now = RetentionTimeMillis();
	return last_end == 0 || (now >= last_end && now - last_end >= AllocatorCacheRetention::DECAY_MS);
}

idx_t BlockAllocator::FlushAllocationCache(idx_t byte_limit, ReclaimMode mode) const noexcept {
	annotated_lock_guard<annotated_mutex> guard(flush_lock);
	idx_t fallback_freed = 0;
	const auto freed = allocation_cache->Flush(
	    byte_limit, mode != ReclaimMode::FORCE ? optional_idx(AllocationCacheIdleCutoff()) : optional_idx(),
	    &fallback_freed, mode);
	estimated_unflushed_memory.fetch_add(fallback_freed, std::memory_order_relaxed);
	return freed;
}

idx_t BlockAllocator::GetLargeCachedMemory() const {
	return allocation_cache->GetCachedMemory();
}

idx_t CacheTrimBudget::Headroom() const {
	const auto used = pool ? pool->GetUsedMemory(false) : 0;
	return limit - MinValue(limit, used);
}

void BlockAllocator::TrimCachedMemory(const CacheTrimBudget &budget, optional_idx pool_block_limit) const noexcept {
	const auto allowance = allocation_cache->GetPressureCacheAllowance();
	const auto get_headroom = [&]() {
		const auto headroom = budget.Headroom();
		return headroom + MinValue(allowance, NumericLimits<idx_t>::Maximum() - headroom);
	};
	const auto cached = allocation_cache->GetCachedMemory();
	const auto memory_headroom = get_headroom();
	// Avoid reading the fixed pool's per-thread counters when even its capacity fits.
	if (cached <= memory_headroom && (pool->GetUsableBlockCount() * block_size <= memory_headroom - cached ||
	                                  pool->GetCachedPoolMemory() <= memory_headroom - cached)) {
		return;
	}
	{
		annotated_lock_guard<annotated_mutex> guard(flush_lock);
		const auto total = GetCachedMemory();
		const auto headroom = get_headroom();
		if (total <= headroom) {
			return;
		}
		idx_t fallback_freed = 0;
		allocation_cache->Flush(total - headroom, optional_idx(), &fallback_freed);
		estimated_unflushed_memory.fetch_add(fallback_freed, std::memory_order_relaxed);
	}
	// Released reservations can leave room for more cached backing. Recheck
	// the budget before each batch claim.
	const auto get_pool_limit = [&]() -> optional_idx {
		const auto large_cached = allocation_cache->GetCachedMemory();
		const auto headroom = get_headroom();
		return pool->DivBlockSize(headroom - MinValue(headroom, large_cached));
	};
	try {
		ReturnThreadLocalBlocks();
		pool->FreeBatches(pool_block_limit, optional_idx(), ReclaimMode::FORCE, get_pool_limit);
		pool->RetryPendingWindowDiscards();
	} catch (...) {
		// Failed reclamation leaves blocks available for reuse.
	}
}

void BlockAllocator::FlushAll() const noexcept {
	FlushPool();
	FlushAllocationCache(NumericLimits<idx_t>::Maximum());
	FlushFallbackAllocator(estimated_unflushed_memory.exchange(0, std::memory_order_relaxed));
}

void BlockAllocator::FlushOnShutdown() const noexcept {
	FlushAllocationCache(NumericLimits<idx_t>::Maximum());
	FlushFallbackAllocator(estimated_unflushed_memory.exchange(0, std::memory_order_relaxed));
}

void BlockAllocator::FlushForAllocation(const idx_t extra_memory, const CacheTrimBudget &budget) const noexcept {
	TrimCachedMemory(budget, pool->DivBlockSize(extra_memory));
	FlushFallbackAllocator(estimated_unflushed_memory.exchange(0, std::memory_order_relaxed));
}

bool BlockAllocator::TryFlushDeallocated(const idx_t threshold, const CacheTrimBudget &budget) const noexcept {
	// Pool pages are discarded directly; only fallback frees wait for the allocator purge.
	TrimCachedMemory(budget);
	auto deallocated = estimated_unflushed_memory.load(std::memory_order_relaxed);
	idx_t memory_headroom;
	do {
		if (deallocated == 0 || deallocated < threshold || !Allocator::SupportsFlush()) {
			return false;
		}
		memory_headroom = budget.Headroom();
		if (deallocated <= memory_headroom && GetCachedMemory() <= memory_headroom - deallocated) {
			return false;
		}
		// A failed claim reloads the estimate: frees added meanwhile do not cancel the purge, a claim by another
		// thread does.
	} while (!estimated_unflushed_memory.compare_exchange_weak(deallocated, 0, std::memory_order_relaxed));
	// Allocator statistics can only defer the purge when the room next to the cached memory holds a threshold.
	const auto room = memory_headroom - MinValue(memory_headroom, GetCachedMemory());
	const auto mapped_memory = room >= threshold ? allocator.GetMappedMemory() : optional_idx();
	if (mapped_memory.IsValid()) {
		// Repeated frees of reused memory cannot retain more than the fallback allocator's mapped footprint.
		const auto unflushed = MinValue(deallocated, mapped_memory.GetIndex());
		if (unflushed <= memory_headroom && GetCachedMemory() <= memory_headroom - unflushed) {
			// Preserve the bound and any frees made while checking allocator statistics.
			estimated_unflushed_memory.fetch_add(unflushed, std::memory_order_relaxed);
			return false;
		}
	}
	FlushFallbackAllocator(deallocated);
	return true;
}

void BlockAllocator::FlushDeallocated() const noexcept {
	if (!CanPurgeIdleMemory()) {
		return;
	}
	const auto deallocated = estimated_unflushed_memory.exchange(0, std::memory_order_relaxed);
	if (deallocated > 0) {
		FlushFallbackAllocator(deallocated);
	}
}

void BlockAllocator::FlushFallbackAllocator(const idx_t deallocated) const noexcept {
	try {
		if (Allocator::SupportsFlush()) {
			Allocator::FlushAll();
		}
	} catch (...) {
		// Keep failed purges eligible for retry without losing concurrent frees.
		estimated_unflushed_memory.fetch_add(deallocated, std::memory_order_relaxed);
	}
}

idx_t BlockAllocatorPool::FreeInternal(const optional_idx block_limit, const optional_idx task_limit,
                                       const ReclaimMode mode, const optional_idx cache_limit,
                                       idx_t *freed_blocks) const {
	const auto remaining = FreeBatches(
	    block_limit, task_limit, mode, [&]() { return cache_limit; }, freed_blocks);
	RetryPendingWindowDiscards();
	return remaining;
}

template <class GET_CACHE_LIMIT>
idx_t BlockAllocatorPool::FreeBatches(const optional_idx block_limit, const optional_idx task_limit,
                                      const ReclaimMode mode, const GET_CACHE_LIMIT &get_cache_limit,
                                      idx_t *freed_blocks) const {
	if (!IsInitialized()) {
		return 0;
	}
	// Bound this flush even when other threads keep freeing blocks.
	idx_t remaining;
	{
		annotated_lock_guard<annotated_mutex> guard(flush_lock);
		remaining = GetReclaimableBlockCount(mode, get_cache_limit());
	}
	if (block_limit.IsValid()) {
		remaining = MinValue(remaining, block_limit.GetIndex());
	}
	auto task_remaining = task_limit.IsValid() ? MinValue(remaining, task_limit.GetIndex()) : remaining;
	const auto batch_size =
	    mode == ReclaimMode::FORCE ? BlockAllocatorConfig::RECLAIM_BATCH_SIZE : BlockAllocatorConfig::MAX_FLUSH_BLOCKS;
	unsafe_vector<uint32_t> to_free_buffer;
	to_free_buffer.resize(MinValue(task_remaining, batch_size));
	while (task_remaining > 0) {
		idx_t count;
		{
			annotated_lock_guard<annotated_mutex> guard(flush_lock);
			const auto eligible = MinValue(task_remaining, GetReclaimableBlockCount(mode, get_cache_limit()));
			if (eligible == 0) {
				return 0;
			}
			count = 0;
			for (idx_t attempt = 0; attempt < touched->queues.Count(); attempt++) {
				auto &queue = touched->queues.Get(reclaim_shard);
				reclaim_shard = (reclaim_shard + 1) % touched->queues.Count();
				count = queue.TryDequeueBulk(to_free_buffer.begin(), MinValue(eligible, batch_size));
				if (count > 0) {
					break;
				}
			}
			reclaiming_blocks += count;
		}
		if (count == 0) {
			return 0;
		}
		remaining -= count;
		task_remaining -= count;
		std::sort(to_free_buffer.begin(),
		          to_free_buffer.begin() + NumericCast<unsafe_vector<uint32_t>::difference_type>(count));

		idx_t start = 0;
		while (start < count) {
			auto end = start + 1;
			while (end < count && to_free_buffer[end] == to_free_buffer[end - 1] + 1) {
				end++;
			}
			if (!FreeContiguousBlocks(to_free_buffer[start], to_free_buffer[end - 1])) {
				annotated_lock_guard<annotated_mutex> guard(flush_lock);
				reclaiming_blocks -= count - start;
				touched->EnqueueBulk(to_free_buffer.begin() +
				                         NumericCast<unsafe_vector<uint32_t>::difference_type>(start),
				                     count - start);
				return 0;
			}
			{
				annotated_lock_guard<annotated_mutex> guard(flush_lock);
				UpdateCachedBlocks(-NumericCast<int64_t>(end - start), 0);
				reclaiming_blocks -= end - start;
				if (freed_blocks) {
					*freed_blocks += end - start;
				}
			}
			untouched->EnqueueBulk(
			    to_free_buffer.begin() + NumericCast<unsafe_vector<uint32_t>::difference_type>(start), end - start);
			start = end;
		}
	}
	return remaining;
}

bool BlockAllocatorPool::FreeContiguousBlocks(const uint32_t block_id_start,
                                              const uint32_t block_id_end_including) const {
	VerifyBlockID(block_id_end_including);
	D_ASSERT(touched->Home(block_id_start) == touched->Home(block_id_end_including));
	const auto pointer = GetPointer(block_id_start);
	const auto num_blocks = block_id_end_including - block_id_start + 1;
	const auto size = num_blocks * block_size;
	if (backing_granularity < block_size && !DisableHugePages(pointer, size)) {
		return false;
	}
	return OnDeallocation(pointer, size);
}

} // namespace duckdb
