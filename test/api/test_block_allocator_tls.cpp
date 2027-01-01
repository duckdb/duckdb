#include "duckdb/function/table_function_input.hpp"
#include "catch.hpp"
#include "test_helpers.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/block_allocator/query_activity.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/set_scope.hpp"
#include "duckdb/common/arena_containers/arena_vector.hpp"
#include "duckdb/common/file_buffer.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/table/native_scan_job.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings/execution.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/storage_info.hpp"

#include <chrono>
#include <cerrno>
#include <cinttypes>
#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>
#include <new>
#include <thread>
#include <unordered_set>

#if defined(__linux__)
#include <sys/mman.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <mach/mach_vm.h>
#elif defined(_WIN32)
#include "duckdb/common/windows.hpp"
#include "duckdb/common/windows_undefs.hpp"
#endif

using namespace duckdb;

namespace duckdb {
class BlockAllocatorTestHelper {
public:
	static BlockAllocator CreateWithShards(Allocator &allocator, idx_t block_size, idx_t pool_size, idx_t shard_count) {
		return BlockAllocator(allocator, block_size, pool_size, shard_count);
	}

	static idx_t UsableBlocks(const BlockAllocator &allocator) {
		return allocator.pool->GetUsableBlockCount();
	}
	static idx_t GuardBlocks(const BlockAllocator &allocator) {
		return allocator.pool->GetGuardBlockCount();
	}
	static data_ptr_t Slot(const BlockAllocator &allocator, idx_t block_id) {
		return allocator.pool->pool_base + block_id * allocator.block_size;
	}
	static idx_t LocalShard(const BlockAllocator &allocator) {
		return allocator.GetLocalPoolShard();
	}

	explicit BlockAllocatorTestHelper(const BlockAllocator &allocator, idx_t now_ms = 0) : allocator(allocator) {
		allocator.pool->retention.Reset(now_ms);
	}
	void Add(idx_t count, idx_t now_ms) {
		allocator.pool->retention.Return(count, allocator.pool->GetUsableBlockCount(), now_ms);
	}
	void Reuse(idx_t count, idx_t now_ms) {
		allocator.pool->retention.Reuse(count, now_ms);
	}
	idx_t Target(idx_t now_ms) {
		return allocator.pool->retention.Target(now_ms);
	}
	bool IsLockFree() const {
		for (auto &bucket : allocator.pool->retention.buckets) {
			if (!bucket.is_lock_free()) {
				return false;
			}
		}
		return true;
	}
	annotated_mutex &MaintenanceLock() {
		return allocator.pool->flush_lock;
	}
	static void Expire(const BlockAllocator &allocator) {
		allocator.ThreadFlush(false, 0, 1);
		annotated_lock_guard<annotated_mutex> guard(allocator.pool->flush_lock);
		allocator.pool->retention.Reset(Now());
	}
	static idx_t FreeBlocks(const BlockAllocator &allocator) {
		annotated_lock_guard<annotated_mutex> guard(allocator.pool->flush_lock);
		return allocator.pool->GetFreeBlockCount();
	}
	static idx_t RetainedBlocks(const BlockAllocator &allocator) {
		annotated_lock_guard<annotated_mutex> guard(allocator.pool->flush_lock);
		return allocator.pool->retention.Target(Now());
	}
	static bool Drained(const BlockAllocator &allocator) {
		annotated_lock_guard<annotated_mutex> guard(allocator.flush_lock);
		annotated_lock_guard<annotated_mutex> pool_guard(allocator.pool->flush_lock);
		return allocator.pool->GetFreeBlockCount() == 0 && allocator.flush_state == BlockAllocator::FlushState::IDLE;
	}
	static void FlushBytes(const BlockAllocator &allocator, idx_t bytes) {
		allocator.FlushPool(allocator.pool->DivBlockSize(bytes));
	}
	static idx_t Deallocated(const BlockAllocator &allocator) {
		return allocator.estimated_unflushed_memory.load(std::memory_order_relaxed);
	}
	static annotated_mutex &QueryActivityLock(BlockAllocator &allocator) {
		return allocator.query_activity_lock;
	}
	static idx_t AnnouncedQueries(const BlockAllocator &allocator) {
		return allocator.active_queries.load(std::memory_order_acquire);
	}
	static idx_t ActiveQueries(const BlockAllocator &allocator) {
		annotated_lock_guard<annotated_mutex> guard(allocator.query_activity_lock);
		return allocator.active_queries;
	}
	static void SetQueryEndTime(BlockAllocator &allocator, idx_t last_end_ms = 0) {
		annotated_lock_guard<annotated_mutex> guard(allocator.query_activity_lock);
		allocator.last_query_end_ms = last_end_ms;
	}
	static bool IsInPool(const BlockAllocator &allocator, data_ptr_t pointer) {
		return allocator.pool->IsInPool(pointer);
	}
	static bool IsInitialized(const BlockAllocator &allocator) {
		return allocator.pool->IsInitialized();
	}
	static data_ptr_t AllocateHuge(const BlockAllocator &allocator, idx_t size) {
		return allocator.AllocateHugeData(size);
	}
	static void FreeHuge(const BlockAllocator &allocator, data_ptr_t pointer, idx_t size) {
		allocator.FreeData(pointer, size);
	}

private:
	static idx_t Now() {
		return NumericCast<idx_t>(
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
		        .count());
	}

	const BlockAllocator &allocator;
};
} // namespace duckdb

TEST_CASE("BlockAllocator initializes only for eligible allocations and falls back without a pool",
          "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	const auto pool_size = GENERATE_COPY(idx_t(0), NumericLimits<idx_t>::Maximum(), 3 * BLOCK_SIZE + 1);
	const bool available = sizeof(void *) == 8 && pool_size == 3 * BLOCK_SIZE + 1;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, pool_size);
	CHECK(allocator.IsEnabled());
	CHECK_FALSE(allocator.GetAllocationShard(nullptr).IsValid());
	auto small = allocator.AllocateData(1024);
	CHECK_FALSE(allocator.GetAllocationShard(small).IsValid());
	small = allocator.ReallocateData(small, 1024, 2048);
	allocator.FreeData(small, 2048);
	auto huge = BlockAllocatorTestHelper::AllocateHuge(allocator, 2 * BLOCK_SIZE);
	BlockAllocatorTestHelper::FreeHuge(allocator, huge, 2 * BLOCK_SIZE);
	allocator.ThreadExit();
	allocator.ThreadIdle();
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
	CHECK_FALSE(BlockAllocatorTestHelper::IsInitialized(allocator));

	data_ptr_t block = nullptr;
	bool huge_allocation = false;
	SECTION("Ordinary allocation") {
		block = allocator.AllocateData(BLOCK_SIZE);
	}
	SECTION("Huge allocation") {
		block = BlockAllocatorTestHelper::AllocateHuge(allocator, BLOCK_SIZE);
		huge_allocation = true;
	}
	SECTION("Reallocation into the pool") {
		block = allocator.AllocateData(1024);
		memset(block, 42, 1024);
		block = allocator.ReallocateData(block, 1024, BLOCK_SIZE);
		for (idx_t i = 0; i < 1024; i++) {
			CHECK(block[i] == 42);
		}
	}
	CHECK(BlockAllocatorTestHelper::IsInitialized(allocator) == available);
	CHECK(BlockAllocatorTestHelper::IsInPool(allocator, block) == available);
	auto home = allocator.GetAllocationShard(block);
	CHECK(home.IsValid() == available);
	if (available) {
		CHECK(home.GetIndex() < allocator.GetPoolShardCount());
		CHECK(allocator.GetAllocationShard(block + BLOCK_SIZE - 1) == home);
	}
	const auto fallback_home = allocator.GetAllocationShard(block, BLOCK_SIZE);
	if (allocator.GetPoolShardCount() == allocator.GetFallbackShardCount()) {
		CHECK(fallback_home == home);
	} else {
		CHECK_FALSE(fallback_home.IsValid());
	}
	auto second = allocator.AllocateData(BLOCK_SIZE);
	auto third = allocator.AllocateData(BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::IsInPool(allocator, second) == available);
	CHECK(BlockAllocatorTestHelper::IsInPool(allocator, third) ==
	      (available && BlockAllocatorTestHelper::UsableBlocks(allocator) >= 3));
	auto overflow = allocator.AllocateData(BLOCK_SIZE);
	CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, overflow));
	CHECK_FALSE(allocator.GetAllocationShard(overflow).IsValid());
	allocator.SetEnabled(false);
	CHECK(allocator.GetAllocationShard(block) == home);
	allocator.FreeData(overflow, BLOCK_SIZE);
	allocator.FreeData(third, BLOCK_SIZE);
	allocator.FreeData(second, BLOCK_SIZE);
	if (huge_allocation) {
		BlockAllocatorTestHelper::FreeHuge(allocator, block, BLOCK_SIZE);
	} else {
		allocator.FreeData(block, BLOCK_SIZE);
	}
}

namespace {
#if INTPTR_MAX == INT64_MAX
static idx_t SizeClassBacking(idx_t size, idx_t capacity) {
#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_NOHUGEPAGE)
	const auto page_size = idx_t(sysconf(_SC_PAGESIZE));
	return (size + page_size - 1) / page_size * page_size;
#else
	return capacity;
#endif
}
#endif

#if defined(__linux__)
class AllocationCacheTestAffinity {
public:
	AllocationCacheTestAffinity() {
		valid = sched_getaffinity(0, sizeof(original), &original) == 0;
	}
	~AllocationCacheTestAffinity() {
		if (valid) {
			sched_setaffinity(0, sizeof(original), &original);
		}
	}
	vector<idx_t> CPUs() const {
		vector<idx_t> result;
		if (valid) {
			for (idx_t cpu = 0; cpu < CPU_SETSIZE; cpu++) {
				if (CPU_ISSET(cpu, &original)) {
					result.push_back(cpu);
				}
			}
		}
		return result;
	}
	bool Pin(idx_t cpu) {
		cpu_set_t mask;
		CPU_ZERO(&mask);
		CPU_SET(cpu, &mask);
		return sched_setaffinity(0, sizeof(mask), &mask) == 0;
	}

private:
	cpu_set_t original;
	bool valid;
};
#endif

#if defined(__linux__) && INTPTR_MAX == INT64_MAX && defined(MADV_NOHUGEPAGE)
static idx_t HugePageAdviceBytes(std::istream &maps, uintptr_t begin, uintptr_t end) {
	std::string line;
	uintptr_t start = 0, stop = 0;
	idx_t bytes = 0;
	while (std::getline(maps, line)) {
		uintptr_t parsed_start, parsed_stop;
		if (sscanf(line.c_str(), "%" SCNxPTR "-%" SCNxPTR, &parsed_start, &parsed_stop) == 2) {
			start = parsed_start;
			stop = parsed_stop;
			continue;
		}
		if (line.find("VmFlags:") == 0 && line.find(" hg") != std::string::npos) {
			const auto low = MaxValue(start, begin);
			const auto high = MinValue(stop, end);
			bytes += high > low ? high - low : 0;
		}
	}
	return bytes;
}

static idx_t ExpectedHugePageAdvice(data_ptr_t pointer, idx_t size) {
	idx_t huge_page_size = 0;
	std::ifstream huge_pages("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size");
	huge_pages >> huge_page_size;
	if (size < 8ULL * 1024 * 1024 || huge_page_size == 0 || size / huge_page_size < 4) {
		return 0;
	}
	const auto offset = (huge_page_size - reinterpret_cast<uintptr_t>(pointer) % huge_page_size) % huge_page_size;
	return (size - offset) / huge_page_size * huge_page_size;
}
#endif

struct AllocationCacheTestData : PrivateAllocatorData {
	explicit AllocationCacheTestData(atomic<idx_t> &live_bytes) : live_bytes(live_bytes) {
	}
	atomic<idx_t> &live_bytes;
	bool fail_allocate = false;
	bool fail_reallocate = false;
	idx_t memory_limit = NumericLimits<idx_t>::Maximum();
	idx_t failed_requests = 0;
	bool throw_bad_alloc = false;

	bool CanAllocate(idx_t size, idx_t old_size = 0) {
		const auto remaining = live_bytes.load() - old_size;
		if (remaining <= memory_limit && size <= memory_limit - remaining) {
			return true;
		}
		failed_requests++;
		if (throw_bad_alloc) {
			throw std::bad_alloc();
		}
		return false;
	}
};

data_ptr_t CacheTestAllocate(PrivateAllocatorData *data, idx_t size) {
	auto &state = data->Cast<AllocationCacheTestData>();
	if (state.fail_allocate || !state.CanAllocate(size)) {
		return nullptr;
	}
	auto pointer = Allocator::DefaultAllocate(data, size);
	data->Cast<AllocationCacheTestData>().live_bytes += size;
	return pointer;
}

void CacheTestFree(PrivateAllocatorData *data, data_ptr_t pointer, idx_t size) {
	data->Cast<AllocationCacheTestData>().live_bytes -= size;
	Allocator::DefaultFree(data, pointer, size);
}

data_ptr_t CacheTestReallocate(PrivateAllocatorData *data, data_ptr_t pointer, idx_t old_size, idx_t size) {
	auto &state = data->Cast<AllocationCacheTestData>();
	if (state.fail_reallocate || !state.CanAllocate(size, old_size)) {
		return nullptr;
	}
	auto result = Allocator::DefaultReallocate(data, pointer, old_size, size);
	if (result) {
		state.live_bytes += size - old_size;
	}
	return result;
}

// Return a pointer 64 bytes past a sector boundary, even on systems with naturally aligned allocations.
struct MisalignedFileBufferAllocator : PrivateAllocatorData {
	static constexpr idx_t OFFSET = 64;
	static constexpr auto ALIGNMENT = std::align_val_t(Storage::SECTOR_SIZE);
	bool fail_allocate = false;
	idx_t live_bytes = 0;

	static data_ptr_t Allocate(PrivateAllocatorData *data, idx_t size) {
		auto &state = data->Cast<MisalignedFileBufferAllocator>();
		if (state.fail_allocate) {
			return nullptr;
		}
		auto base = data_ptr_cast(::operator new(NumericCast<size_t>(size + OFFSET), ALIGNMENT));
		state.live_bytes += size;
		return base + OFFSET;
	}
	static void Free(PrivateAllocatorData *data, data_ptr_t pointer, idx_t size) {
		data->Cast<MisalignedFileBufferAllocator>().live_bytes -= size;
		::operator delete(pointer - OFFSET, ALIGNMENT);
	}
	static data_ptr_t Reallocate(PrivateAllocatorData *data, data_ptr_t pointer, idx_t old_size, idx_t size) {
		auto result = Allocate(data, size);
		if (result) {
			memcpy(result, pointer, MinValue(old_size, size));
			Free(data, pointer, old_size);
		}
		return result;
	}
};
} // namespace

TEST_CASE("File buffers retain sector alignment across fallback allocations and resizes", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = DEFAULT_BLOCK_ALLOC_SIZE;
	constexpr idx_t HEADER_SIZE = Storage::DEFAULT_BLOCK_HEADER_SIZE;
	const bool custom = GENERATE(false, true);
	Allocator fallback(MisalignedFileBufferAllocator::Allocate, MisalignedFileBufferAllocator::Free,
	                   MisalignedFileBufferAllocator::Reallocate, make_uniq<MisalignedFileBufferAllocator>());
	auto &control = fallback.GetPrivateData()->Cast<MisalignedFileBufferAllocator>();
	BlockAllocator allocator(custom ? fallback : Allocator::DefaultAllocator(), BLOCK_SIZE, 4 * BLOCK_SIZE);
	{
		FileBuffer buffer(allocator, FileBufferType::MANAGED_BUFFER, BLOCK_SIZE / 2 - HEADER_SIZE, HEADER_SIZE);
		CHECK(AlignPointer<Storage::SECTOR_SIZE>(buffer.InternalBuffer()) == buffer.InternalBuffer());
		buffer.GetDataMutable()[0] = 42;
		buffer.GetDataMutable()[buffer.Size() - 1] = 84;
		if (custom) {
			control.fail_allocate = true;
			REQUIRE_THROWS_MATCHES(buffer.Resize(BLOCK_SIZE / 4 - HEADER_SIZE, HEADER_SIZE), std::exception,
			                       ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("allocate")));
			control.fail_allocate = false;
			REQUIRE(buffer.AllocSize() == BLOCK_SIZE / 2);
		}
		for (auto size : {BLOCK_SIZE, 2 * BLOCK_SIZE, BLOCK_SIZE / 2}) {
			buffer.Resize(size - HEADER_SIZE, HEADER_SIZE);
			CHECK(buffer.AllocSize() == size);
			CHECK(AlignPointer<Storage::SECTOR_SIZE>(buffer.InternalBuffer()) == buffer.InternalBuffer());
			CHECK(buffer.GetData()[0] == 42);
			CHECK(buffer.GetData()[BLOCK_SIZE / 2 - HEADER_SIZE - 1] == 84);
		}
	}
	allocator.FlushAll();
	CHECK(control.live_bytes == 0);
}

#if INTPTR_MAX == INT64_MAX
TEST_CASE("Exact size classes preserve ownership through resize and reclamation", "[api][allocation_cache]") {
	constexpr idx_t SIZE = 1024 * 1024;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	{
		const auto shards = BlockAllocator(fallback, SIZE / 4, 0).GetFallbackShardCount();
		// Leave room for only the 512 KiB rounded class, independently of the host's shard count.
		BlockAllocator allocator(fallback, SIZE / 4, 8 * 3 * (SIZE / 2) * shards);
		idx_t size = SIZE;
		auto free_live = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, size);
		};
		unique_ptr<data_t, decltype(free_live)> owned(allocator.AllocateData(size), free_live);
		auto pointer = owned.get();
		REQUIRE(allocator.GetAllocationShard(pointer, size).IsValid());
		pointer[0] = 42;
		pointer[SIZE - 1] = 84;
		for (auto next : {SIZE + 1, 2 * SIZE}) {
			pointer = allocator.ReallocateData(owned.get(), size, next);
			owned.release();
			owned.reset(pointer);
			size = next;
			CHECK(allocator.GetAllocationShard(pointer, size).IsValid() == (size == 2 * SIZE));
			CHECK(pointer[0] == 42);
			CHECK(pointer[SIZE - 1] == 84);
		}
		CHECK(live_bytes.load() == 0);
		REQUIRE(allocator.GetCachedMemory() == SIZE);
		allocator.FlushForAllocation(0, CacheTrimBudget::FixedHeadroom(SIZE));
		CHECK(allocator.GetCachedMemory() == SIZE);
		allocator.FlushForAllocation(0, CacheTrimBudget::FixedHeadroom(0));
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(pointer[0] == 42);
		CHECK(pointer[SIZE - 1] == 84);
		owned.reset();
		allocator.FlushAll();
		CHECK(allocator.GetCachedMemory() == 0);
	}
	CHECK(live_bytes.load() == 0);
}

TEST_CASE("Buffer admission reclaims cached exact size classes", "[api][allocation_cache]") {
	constexpr idx_t SIZE = 1024 * 1024;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	const auto shards = BlockAllocator(fallback, SIZE / 4, 0).GetFallbackShardCount();
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(fallback, SIZE / 4, 8 * 3 * (SIZE / 2) * shards);
	DuckDB db(nullptr, &config);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &allocator = manager.GetBufferAllocator();
	auto &blocks = BlockAllocator::Get(*db.instance);
	const auto initial_memory = manager.GetUsedMemory();
	manager.SetMemoryLimit(initial_memory + 2 * SIZE);
	const auto initial_fallback = live_bytes.load();
	REQUIRE((initial_memory + 2 * SIZE) / 64 + 1 < SIZE);
	auto live = allocator.AllocateHuge(SIZE);
	auto cached = allocator.AllocateHuge(SIZE);
	REQUIRE(live.GetAllocationShard().IsValid());
	REQUIRE(cached.GetAllocationShard().IsValid());
	live.get()[0] = 42;
	live.get()[SIZE - 1] = 84;
	CHECK(manager.GetUsedMemory() == initial_memory + 2 * SIZE);
	CHECK_THROWS_MATCHES(allocator.Allocate(SIZE - 1), std::exception,
	                     ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("allocate")));
	cached.Reset();
	REQUIRE(blocks.GetCachedMemory() == SIZE);
	CHECK(manager.GetUsedMemory() == initial_memory + SIZE);
	// A partial request uses the fallback and leaves insufficient headroom to retain the cached slot.
	auto partial = allocator.Allocate(SIZE - 1);
	CHECK_FALSE(blocks.GetAllocationShard(partial.get(), SIZE - 1).IsValid());
	CHECK(blocks.GetCachedMemory() == 0);
	CHECK(live_bytes.load() == initial_fallback + SIZE - 1);
	CHECK(manager.GetUsedMemory() == initial_memory + 2 * SIZE - 1);
	CHECK(live.get()[0] == 42);
	CHECK(live.get()[SIZE - 1] == 84);
	partial.Reset();
	live.Reset();
	blocks.FlushAll();
	CHECK(manager.GetUsedMemory() == initial_memory);
	CHECK(live_bytes.load() == initial_fallback);
}

TEST_CASE("BlockAllocator derives size-class ownership through resize, cross-thread free and reclamation",
          "[api][allocation_cache]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t SIZE = 2 * BLOCK_SIZE + 4096;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	auto &control = fallback.GetPrivateData()->Cast<AllocationCacheTestData>();
	{
		// Virtual space only: enough for these classes even with the maximum number of shards.
		BlockAllocator allocator(fallback, BLOCK_SIZE, 16ULL * 1024 * 1024 * 1024);
		bool pinned = false;
#if defined(__linux__)
		AllocationCacheTestAffinity affinity;
		auto cpus = affinity.CPUs();
		pinned = !cpus.empty() && affinity.Pin(cpus.front());
#endif
		auto pointer = allocator.AllocateData(SIZE);
		const auto home = allocator.GetAllocationShard(pointer, SIZE);
		REQUIRE(home.IsValid());
		if (pinned) {
			CHECK(home.GetIndex() == BlockAllocator::GetLocalShard(allocator.GetFallbackShardCount()));
		}
		CHECK(live_bytes.load() == 0);
		memset(pointer, 42, SIZE);
		auto grown = allocator.ReallocateData(pointer, SIZE, SIZE + 1);
		const auto grown_home = allocator.GetAllocationShard(grown, SIZE + 1);
		REQUIRE(grown_home.IsValid());
		if (pinned) {
			CHECK(grown == pointer);
			CHECK(grown_home == home);
		}
		pointer = grown;
		control.fail_allocate = true;
		// A valid request beyond the mapped classes reaches the failing fallback allocator.
		CHECK_THROWS_MATCHES(allocator.ReallocateData(pointer, SIZE + 1, 8ULL * 1024 * 1024 * 1024), std::exception,
		                     ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("allocate")));
		CHECK(pointer[SIZE - 1] == 42);
		CHECK(allocator.GetAllocationShard(pointer, SIZE + 1) == grown_home);
		control.fail_allocate = false;
		idx_t size = SIZE + 1;
		for (auto next : {4 * BLOCK_SIZE + 1, BLOCK_SIZE / 2, SIZE}) {
			pointer = allocator.ReallocateData(pointer, size, next);
			size = next;
			CHECK(pointer[0] == 42);
			CHECK(allocator.GetAllocationShard(pointer, size).IsValid() == (size > BLOCK_SIZE));
		}
#if defined(__linux__)
		const auto resized_home = allocator.GetAllocationShard(pointer, size);
#endif
#ifndef DUCKDB_NO_THREADS
		std::thread release([&] {
#if defined(__linux__)
			AllocationCacheTestAffinity receiver_affinity;
			if (!cpus.empty()) {
				receiver_affinity.Pin(cpus.back());
			}
#endif
			allocator.FreeData(pointer, size);
		});
		release.join();
#else
		allocator.FreeData(pointer, size);
#endif
		auto reused = allocator.AllocateData(size);
		CHECK(allocator.GetAllocationShard(reused, size).IsValid());
#if defined(__linux__)
		if (pinned) {
			CHECK(reused == pointer);
			CHECK(allocator.GetAllocationShard(reused, size) == resized_home);
		}
#endif
		reused[0] = 84;
		allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(reused[0] == 84);
		allocator.SetEnabled(false);
		auto unpooled = allocator.AllocateData(size);
		CHECK_FALSE(allocator.GetAllocationShard(unpooled, size).IsValid());
		CHECK(live_bytes.load() == size);
		allocator.FreeData(unpooled, size);
		CHECK(allocator.GetAllocationShard(reused, size).IsValid());
		allocator.FreeData(reused, size);
		CHECK(allocator.GetCachedMemory() == 4 * BLOCK_SIZE);
		allocator.ThreadIdle();
		CHECK(allocator.GetCachedMemory() == 0);
	}
	CHECK(live_bytes.load() == 0);
}
#endif

TEST_CASE("BlockAllocator reclaims cached backing before retrying native allocation failures",
          "[api][block_allocator][allocation_cache]") {
	enum class Operation { ALLOCATE, REALLOCATE, HUGE_ALLOCATION, EXHAUSTED_POOL };
	const auto operation =
	    GENERATE(Operation::ALLOCATE, Operation::REALLOCATE, Operation::HUGE_ALLOCATION, Operation::EXHAUSTED_POOL);
	const bool throw_bad_alloc = GENERATE(false, true);
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t SIZE = 512 * 1024;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	auto &control = fallback.GetPrivateData()->Cast<AllocationCacheTestData>();
	control.throw_bad_alloc = throw_bad_alloc;
	{
		BlockAllocator allocator(fallback, BLOCK_SIZE, 2 * BLOCK_SIZE);
		const auto free_pool = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, BLOCK_SIZE);
		};
		vector<unique_ptr<data_t, decltype(free_pool)>> pooled;
		if (operation == Operation::EXHAUSTED_POOL) {
			for (idx_t i = 0; i < 2; i++) {
				pooled.emplace_back(allocator.AllocateData(BLOCK_SIZE), free_pool);
			}
		}
		const auto free_live = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, SIZE);
		};
		unique_ptr<data_t, decltype(free_live)> live(allocator.AllocateData(SIZE), free_live);
		live.get()[0] = 42;
		live.get()[SIZE - 1] = 84;
		auto cached = allocator.AllocateData(2 * SIZE);
		allocator.FreeData(cached, 2 * SIZE);
		REQUIRE(allocator.GetCachedMemory() == 2 * SIZE);
		control.memory_limit = live_bytes.load();
		const auto request_size = operation == Operation::REALLOCATE       ? 2 * SIZE
		                          : operation == Operation::EXHAUSTED_POOL ? BLOCK_SIZE
		                                                                   : SIZE;
		const auto free_result = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, request_size);
		};
		unique_ptr<data_t, decltype(free_result)> result(nullptr, free_result);
		CHECK_NOTHROW([&] {
			if (operation == Operation::REALLOCATE) {
				auto pointer = allocator.ReallocateData(live.get(), SIZE, request_size);
				live.release();
				result.reset(pointer);
			} else if (operation == Operation::HUGE_ALLOCATION) {
				result.reset(BlockAllocatorTestHelper::AllocateHuge(allocator, request_size));
			} else {
				result.reset(allocator.AllocateData(request_size));
			}
		}());
		CHECK(result.get() != nullptr);
		CHECK(control.failed_requests == 1);
		CHECK(allocator.GetCachedMemory() == 0);
		auto original = live ? live.get() : result.get();
		if (original) {
			CHECK(original[0] == 42);
			CHECK(original[SIZE - 1] == 84);
		}
		if (result) {
			result.get()[0] = 21;
			control.memory_limit = 0;
			const auto failures = control.failed_requests;
			CHECK_THROWS(allocator.ReallocateData(result.get(), request_size, 2 * request_size));
			CHECK(control.failed_requests == failures + 2);
			CHECK(result.get()[0] == 21);
		}
	}
	CHECK(live_bytes.load() == 0);
}

#if INTPTR_MAX == INT64_MAX
#ifndef DUCKDB_NO_THREADS
TEST_CASE("BlockAllocator publishes the complete pool to concurrent first allocations", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t WORKERS = 4;
	constexpr idx_t BLOCKS_PER_WORKER = 16;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	BlockAllocator allocator(fallback, BLOCK_SIZE, 2 * WORKERS * BLOCKS_PER_WORKER * BLOCK_SIZE);
	atomic<idx_t> ready {0};
	atomic<bool> start {false};
	array<array<data_ptr_t, BLOCKS_PER_WORKER>, WORKERS> blocks;
	vector<std::thread> workers;
	for (idx_t t = 0; t < WORKERS; t++) {
		workers.emplace_back([&, t] {
			ready++;
			while (!start.load()) {
				std::this_thread::yield();
			}
			for (auto &block : blocks[t]) {
				block = allocator.AllocateData(BLOCK_SIZE);
				memset(block, static_cast<uint8_t>(t), BLOCK_SIZE);
			}
		});
	}
	while (ready.load() < WORKERS) {
		std::this_thread::yield();
	}
	start = true;
	for (auto &worker : workers) {
		worker.join();
	}
	std::unordered_set<data_ptr_t> allocated;
	for (idx_t t = 0; t < WORKERS; t++) {
		for (auto block : blocks[t]) {
			CHECK(allocated.insert(block).second);
			CHECK(BlockAllocatorTestHelper::IsInPool(allocator, block));
			CHECK(block[0] == t);
			CHECK(block[BLOCK_SIZE - 1] == t);
		}
	}
	CHECK(live_bytes.load() == 0);
	for (auto block : allocated) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
}
#endif

TEST_CASE("BlockAllocator toggles allocation permission without changing pool ownership", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	const bool huge = GENERATE(false, true);
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.SetOptionByName("enable_block_allocator", Value::BOOLEAN(false));
	config.block_allocator = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, 2 * BLOCK_SIZE);
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	auto &db_config = DBConfig::GetConfig(*db.instance);
	const auto baseline_live_bytes = live_bytes.load();
	const auto option = DBConfig::GetOptionByName("enable_block_allocator");
	REQUIRE(option);
	auto allocate = [&] {
		return huge ? BlockAllocatorTestHelper::AllocateHuge(allocator, BLOCK_SIZE)
		            : allocator.AllocateData(BLOCK_SIZE);
	};
	auto free = [&](data_ptr_t pointer) {
		if (huge) {
			BlockAllocatorTestHelper::FreeHuge(allocator, pointer, BLOCK_SIZE);
		} else {
			allocator.FreeData(pointer, BLOCK_SIZE);
		}
	};
	CHECK_FALSE(allocator.IsEnabled());
	auto before_initialization = allocate();
	if (!huge) {
		before_initialization[0] = 42;
		before_initialization = allocator.ReallocateData(before_initialization, BLOCK_SIZE, BLOCK_SIZE / 2);
		before_initialization = allocator.ReallocateData(before_initialization, BLOCK_SIZE / 2, BLOCK_SIZE);
		CHECK(before_initialization[0] == 42);
	}
	CHECK_FALSE(BlockAllocatorTestHelper::IsInitialized(allocator));
	CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, before_initialization));
	db_config.SetOption(db.instance.get(), *option, Value::BOOLEAN(true));
	CHECK(allocator.IsEnabled());
	CHECK_FALSE(BlockAllocatorTestHelper::IsInitialized(allocator));
	auto pooled = allocate();
	pooled[0] = 42;
	pooled[BLOCK_SIZE - 1] = 84;
	REQUIRE(BlockAllocatorTestHelper::IsInPool(allocator, pooled));
	free(before_initialization);
	CHECK(live_bytes.load() == baseline_live_bytes);
	auto spare = allocate();
	free(spare);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);

	db_config.SetOption(db.instance.get(), *option, Value::BOOLEAN(false));
	CHECK_FALSE(allocator.IsEnabled());
	auto disabled = allocate();
	CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, disabled));
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	CHECK(pooled[0] == 42);
	CHECK(pooled[BLOCK_SIZE - 1] == 84);
	if (huge) {
		free(pooled);
	} else {
		auto resized = allocator.ReallocateData(pooled, BLOCK_SIZE, 2 * BLOCK_SIZE);
		CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, resized));
		CHECK(resized[0] == 42);
		CHECK(resized[BLOCK_SIZE - 1] == 84);
		resized = allocator.ReallocateData(resized, 2 * BLOCK_SIZE, BLOCK_SIZE);
		CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, resized));
		CHECK(resized[0] == 42);
		CHECK(resized[BLOCK_SIZE - 1] == 84);
		allocator.FreeData(resized, BLOCK_SIZE);
	}
	CHECK(allocator.GetCachedMemory() == 2 * BLOCK_SIZE);
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
	CHECK(BlockAllocatorTestHelper::IsInitialized(allocator));
	CHECK(live_bytes.load() == baseline_live_bytes + BLOCK_SIZE);

	db_config.ResetOption(db.instance.get(), *option);
	CHECK(allocator.IsEnabled() == DBConfigOptions().enable_block_allocator);
	db_config.SetOption(db.instance.get(), *option, Value::BOOLEAN(true));
	free(disabled);
	CHECK(live_bytes.load() == baseline_live_bytes);
	auto reused = allocate();
	CHECK((reused == pooled || reused == spare));
	CHECK(BlockAllocatorTestHelper::IsInPool(allocator, reused));
	free(reused);
}

TEST_CASE("Aligned file buffers reuse only compatible cached allocations", "[api][allocation_cache]") {
	constexpr idx_t SIZE = 512 * 1024;
	const bool custom = GENERATE(false, true);
	Allocator fallback(MisalignedFileBufferAllocator::Allocate, MisalignedFileBufferAllocator::Free,
	                   MisalignedFileBufferAllocator::Reallocate, make_uniq<MisalignedFileBufferAllocator>());
	BlockAllocator allocator(custom ? fallback : Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE, 0);
	data_ptr_t first;
	{
		FileBuffer buffer(allocator, FileBufferType::MANAGED_BUFFER, SIZE, 0);
		first = buffer.InternalBuffer();
	}
	REQUIRE(allocator.GetCachedMemory() == SIZE);

	auto ordinary = allocator.AllocateData(SIZE);
	CHECK(ordinary != first);
	allocator.FreeData(ordinary, SIZE);
	REQUIRE(allocator.GetCachedMemory() == 2 * SIZE);
	{
		FileBuffer buffer(allocator, FileBufferType::MANAGED_BUFFER, SIZE, 0);
		CHECK(buffer.InternalBuffer() == first);
		CHECK(allocator.GetCachedMemory() == SIZE);
	}
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
	CHECK(fallback.GetPrivateData()->Cast<MisalignedFileBufferAllocator>().live_bytes == 0);
}

TEST_CASE("A loadable extension can flush aligned buffers allocated by the host", "[api][allocation_cache]") {
	auto &fs = TestLocalFileSystem();
	auto demo = fs.JoinPath(TestBuildDirectory(), "test/extension/loadable_extension_demo.duckdb_extension");
	if (!fs.FileExists(demo)) {
		return;
	}
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", true);
	config.options.enable_block_allocator = false;
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query(StringUtil::Format("LOAD '%s'", demo)));

	auto &allocator = BlockAllocator::Get(*db.instance);
	auto &backend = Allocator::Get(*db.instance);
	allocator.FlushAll();
	constexpr idx_t SIZE = 64 * 1024 * 1024;
	{
		FileBuffer buffer(allocator, FileBufferType::MANAGED_BUFFER, SIZE, 0);
		CHECK(buffer.InternalBuffer() != nullptr);
	}
	REQUIRE(allocator.GetLargeCachedMemory() >= SIZE);
	const auto mapped = backend.GetMappedMemory();
	REQUIRE_NO_FAIL(con.Query("PRAGMA test_flush_block_allocator"));
	CHECK(allocator.GetLargeCachedMemory() == 0);
	if (mapped.IsValid()) {
		// Purge the host's arenas to distinguish a released buffer from a leaked one removed from the cache.
		allocator.FlushAll();
		const auto after = backend.GetMappedMemory();
		REQUIRE(after.IsValid());
		CHECK(after.GetIndex() + SIZE / 2 < mapped.GetIndex());
	}
}

TEST_CASE("Allocation cache reuses compatible allocations and releases retained backing", "[api][allocation_cache]") {
	bool pinned = false;
#if defined(__linux__)
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	pinned = !cpus.empty() && affinity.Pin(cpus[0]);
#endif
	constexpr idx_t SIZE = 512 * 1024;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	{
		BlockAllocator allocator(fallback, 256 * 1024, 0);
		auto uncached = allocator.AllocateData(SIZE + 4096);
		allocator.FreeData(uncached, SIZE + 4096);
		REQUIRE(live_bytes.load() == 0);
		auto first = allocator.AllocateData(SIZE);
		first[0] = 42;
		first[SIZE - 1] = 84;
		allocator.FreeData(first, SIZE);
		REQUIRE(live_bytes.load() == SIZE);

		auto reused = allocator.AllocateData(SIZE);
		if (pinned) {
			REQUIRE(reused == first);
			REQUIRE(reused[0] == 42);
			REQUIRE(reused[SIZE - 1] == 84);
		}
		reused[0] = 42;
		reused[SIZE - 1] = 84;
		auto second = allocator.AllocateData(SIZE);
		REQUIRE(second != reused);
		const auto backing_before = live_bytes.load();
		// A cached allocation must still be compatible with fallback reallocation.
		reused = allocator.ReallocateData(reused, SIZE, 2 * SIZE);
		REQUIRE(reused[0] == 42);
		REQUIRE(reused[SIZE - 1] == 84);
		allocator.FreeData(reused, 2 * SIZE);
		allocator.FreeData(second, SIZE);
		REQUIRE(live_bytes.load() == backing_before + SIZE);
		allocator.ThreadExit();
		allocator.ThreadFlush(false, 0, 1);
		CHECK(allocator.GetCachedMemory() == live_bytes.load());
		CHECK(allocator.SupportsFlush());
		CHECK(allocator.DecayDelay().IsValid());
		SECTION("Owner destruction releases retained allocations") {
		}
		SECTION("Explicit reclamation works without a fixed pool") {
			allocator.FlushAll();
			CHECK(allocator.GetCachedMemory() == 0);
			CHECK(live_bytes.load() == 0);
		}
		SECTION("Standalone idle maintenance releases retained allocations") {
			allocator.ThreadIdle();
			CHECK(live_bytes.load() == 0);
		}
		SECTION("Shutdown releases retained allocations") {
			allocator.FlushOnShutdown();
			CHECK(live_bytes.load() == 0);
		}
	}
	REQUIRE(live_bytes.load() == 0);
}

TEST_CASE("Huge allocation retention shares cache ownership and pressure reclamation", "[api][allocation_cache]") {
	const auto size = GENERATE(idx_t(8 * 1024 * 1024), idx_t(128 * 1024 * 1024));
	bool pinned = false;
#if defined(__linux__)
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	pinned = !cpus.empty() && affinity.Pin(cpus[0]);
#endif
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	{
		BlockAllocator allocator(fallback, 256 * 1024, 0);
		auto first = BlockAllocatorTestHelper::AllocateHuge(allocator, size);
		first[0] = 42;
		first[size - 1] = 84;
		BlockAllocatorTestHelper::FreeHuge(allocator, first, size);
		REQUIRE(allocator.GetCachedMemory() == size);
		REQUIRE(live_bytes.load() == size);

		auto live = BlockAllocatorTestHelper::AllocateHuge(allocator, size);
		if (pinned) {
			REQUIRE(live == first);
			REQUIRE(live[0] == 42);
			REQUIRE(live[size - 1] == 84);
		}
		live[0] = 99;
		live[size - 1] = 77;
		auto spare = BlockAllocatorTestHelper::AllocateHuge(allocator, size);
		BlockAllocatorTestHelper::FreeHuge(allocator, spare, size);
		REQUIRE(allocator.GetCachedMemory() >= size);
		allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(live_bytes.load() == size);
		CHECK(live[0] == 99);
		CHECK(live[size - 1] == 77);
		BlockAllocatorTestHelper::FreeHuge(allocator, live, size);
		CHECK(allocator.GetCachedMemory() == size);
	}
	CHECK(live_bytes.load() == 0);
}

TEST_CASE("Allocation cache can reuse arena storage without container destruction", "[api][allocation_cache]") {
	constexpr idx_t SIZE = 512 * 1024;
	bool pinned = true;
#if defined(__linux__)
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	pinned = !cpus.empty() && affinity.Pin(cpus[0]);
#endif
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.block_allocator = make_uniq<BlockAllocator>(Allocator::DefaultAllocator(), 256 * 1024, 0);
	DuckDB db(nullptr, &config);
	auto &allocator = BufferManager::GetBufferManager(*db.instance).GetBufferAllocator();
	data_ptr_t retired;
	{
		ArenaAllocator arena(allocator, SIZE / 2);
		auto &values = *arena.Make<arena_vector<uint64_t>>(arena);
		values.reserve(1024);
		values.push_back(42);
		retired = arena.GetHead()->data.get();
	}
	auto data = allocator.Allocate(SIZE);
	if (pinned) {
		REQUIRE(data.get() == retired);
	}
	// Reusing the entire chunk must not inherit the vector's poisoned spare capacity.
	memset(data.get(), 42, SIZE);
	REQUIRE(data.get()[0] == 42);
	REQUIRE(data.get()[SIZE - 1] == 42);
}

#if defined(__linux__)
// Compute shards and construct the cache before pinning: musl's CPU count follows affinity.
static idx_t AllocationCacheTestShard(idx_t cpu) {
#ifndef DUCKDB_NO_THREADS
	const auto count = MaxValue<idx_t>(1, MinValue<idx_t>(256, (std::thread::hardware_concurrency() + 3) / 4));
	return (cpu / 4) % count;
#else
	return 0;
#endif
}

TEST_CASE("Allocation cache bounds retained bytes and shares surplus across CPU groups", "[api][allocation_cache]") {
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	{
		BlockAllocator allocator(fallback, 256 * 1024, 0);
		SECTION("A size class cannot retain more than its global byte limit") {
			constexpr idx_t SIZE = 64 * 1024 * 1024;
			vector<data_ptr_t> pointers;
			for (idx_t i = 0; i < 17; i++) {
				pointers.push_back(allocator.AllocateData(SIZE));
			}
			for (auto pointer : pointers) {
				allocator.FreeData(pointer, SIZE);
			}
			CHECK(live_bytes.load() == 16 * SIZE);
		}
		SECTION("Another CPU group borrows surplus but leaves local spares") {
			AllocationCacheTestAffinity affinity;
			const auto cpus = affinity.CPUs();
			if (cpus.empty()) {
				return;
			}
			auto other_cpu = cpus[0];
			for (auto cpu : cpus) {
				if (AllocationCacheTestShard(cpu) != AllocationCacheTestShard(cpus[0])) {
					other_cpu = cpu;
					break;
				}
			}
			if (other_cpu == cpus[0] || !affinity.Pin(cpus[0])) {
				return;
			}
			constexpr idx_t SIZE = 512 * 1024;
			constexpr idx_t COUNT = 64;
			std::unordered_set<data_ptr_t> original;
			for (idx_t i = 0; i < COUNT; i++) {
				original.insert(allocator.AllocateData(SIZE));
			}
			for (auto pointer : original) {
				allocator.FreeData(pointer, SIZE);
			}
			REQUIRE(affinity.Pin(other_cpu));
			vector<data_ptr_t> borrowed;
			idx_t reused = 0;
			for (idx_t i = 0; i <= COUNT; i++) {
				auto pointer = allocator.AllocateData(SIZE);
				reused += original.count(pointer);
				borrowed.push_back(pointer);
			}
			CHECK(reused > 0);
			CHECK(reused < COUNT);
			for (auto pointer : borrowed) {
				allocator.FreeData(pointer, SIZE);
			}
			REQUIRE(affinity.Pin(cpus[0]));
			auto local = allocator.AllocateData(SIZE);
			CHECK(original.count(local) == 1);
			allocator.FreeData(local, SIZE);
		}
	}
	CHECK(live_bytes.load() == 0);
}
#endif

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Block and allocation caches preserve ownership during concurrent reuse and reclamation",
          "[api][block_allocator][allocation_cache]") {
	const bool fixed_pool = GENERATE(false, true);
	bool toggle_pool = false;
	if (fixed_pool) {
		SECTION("Reclamation with the pool enabled") {
		}
		SECTION("Reclamation while the pool is disabled and re-enabled") {
			toggle_pool = true;
		}
	}
	const idx_t size = fixed_pool ? 65536 : 512 * 1024;
	constexpr idx_t WORKERS = 4;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	{
		BlockAllocator allocator(fallback, size, fixed_pool ? 128 * size : 0);
		mutex active_lock;
		std::unordered_set<data_ptr_t> active;
		atomic<bool> correct {true};
		atomic<bool> running {true};
		atomic<idx_t> ready {0};
		array<data_ptr_t, WORKERS> handed_off;
		auto live = allocator.AllocateData(size);
		memset(live, 84, size);
		active.insert(live);
		auto allocate = [&](idx_t id) {
			auto pointer = allocator.AllocateData(size);
			lock_guard<mutex> guard(active_lock);
			if (!active.insert(pointer).second) {
				correct = false;
				return data_ptr_t(nullptr);
			}
			if (fixed_pool && !toggle_pool && !BlockAllocatorTestHelper::IsInPool(allocator, pointer)) {
				correct = false;
			}
			pointer[0] = pointer[size - 1] = static_cast<uint8_t>(id);
			return pointer;
		};
		auto release = [&](data_ptr_t pointer, idx_t id) {
			if (!pointer) {
				return;
			}
			if (pointer[0] != id || pointer[size - 1] != id) {
				correct = false;
			}
			{
				lock_guard<mutex> guard(active_lock);
				if (active.erase(pointer) != 1) {
					correct = false;
				}
			}
			allocator.FreeData(pointer, size);
		};
		std::thread maintenance([&] {
			while (running.load()) {
				if (toggle_pool) {
					allocator.SetEnabled(false);
				}
				allocator.TryFlushDeallocated(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(size));
				allocator.FlushAll();
				if (toggle_pool) {
					allocator.SetEnabled(true);
				}
				std::this_thread::yield();
			}
		});
		vector<std::thread> workers;
		for (idx_t id = 0; id < WORKERS; id++) {
			workers.emplace_back([&, id] {
				handed_off[id] = allocate(id);
				ready++;
				while (ready.load() != WORKERS) {
					std::this_thread::yield();
				}
				const auto other = (id + 1) % WORKERS;
				release(handed_off[other], other);
				for (idx_t i = 0; i < 64; i++) {
					auto pointer = allocate(id);
					std::this_thread::yield();
					release(pointer, id);
				}
			});
		}
		for (auto &worker : workers) {
			worker.join();
		}
		running = false;
		maintenance.join();
		CHECK(correct.load());
		CHECK(active.size() == 1);
		CHECK(live[0] == 84);
		CHECK(live[size - 1] == 84);
		allocator.FreeData(live, size);
	}
	CHECK(live_bytes.load() == 0);
}

#endif

TEST_CASE("Allocation cache pressure accounts for fixed backing and preserves live allocations",
          "[api][allocation_cache]") {
	constexpr idx_t BLOCK_SIZE = 256 * 1024;
	constexpr idx_t SIZE = 2 * BLOCK_SIZE;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	BlockAllocator allocator(fallback, BLOCK_SIZE, 4 * BLOCK_SIZE);
	auto pooled = allocator.AllocateData(BLOCK_SIZE);
	auto small = allocator.AllocateData(SIZE);
	auto large = allocator.AllocateData(2 * SIZE);
	auto live = allocator.AllocateData(4 * SIZE);
	live[0] = 42;
	live[4 * SIZE - 1] = 84;
	allocator.FreeData(pooled, BLOCK_SIZE);
	allocator.FreeData(small, SIZE);
	allocator.FreeData(large, 2 * SIZE);
	REQUIRE(allocator.GetCachedMemory() == BLOCK_SIZE + 3 * SIZE);
	REQUIRE(BlockAllocatorTestHelper::Deallocated(allocator) == 0);

	CHECK_FALSE(allocator.TryFlushDeallocated(1, CacheTrimBudget::FixedHeadroom(BLOCK_SIZE + 3 * SIZE)));
	// Trimmed allocations wait for the purge threshold like the other fallback frees.
	CHECK_FALSE(allocator.TryFlushDeallocated(NumericLimits<idx_t>::Maximum(),
	                                          CacheTrimBudget::FixedHeadroom(BLOCK_SIZE + SIZE)));
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE + SIZE);
	CHECK(live_bytes.load() == 5 * SIZE);
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * SIZE);
	CHECK(allocator.TryFlushDeallocated(2 * SIZE, CacheTrimBudget::FixedHeadroom(BLOCK_SIZE + SIZE)) ==
	      Allocator::SupportsFlush());
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == (Allocator::SupportsFlush() ? 0 : 2 * SIZE));
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE + SIZE);
	CHECK(live_bytes.load() == 5 * SIZE);
	CHECK(live[0] == 42);
	CHECK(live[4 * SIZE - 1] == 84);
	allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
	CHECK(allocator.GetCachedMemory() == 0);
	CHECK(live_bytes.load() == 4 * SIZE);
	CHECK(live[0] == 42);
	CHECK(live[4 * SIZE - 1] == 84);
	allocator.FreeData(live, 4 * SIZE);
	allocator.FlushAll();
	CHECK(live_bytes.load() == 0);
}

TEST_CASE("BufferPool reclaims retained backing on small reservations and memory limit changes",
          "[api][block_allocator][allocation_cache]") {
	class TestBufferPool : public BufferPool {
	public:
		using BufferPool::BufferPool;
		using BufferPool::EvictBlocks;
	};
	constexpr idx_t MEMORY_LIMIT = 16 * 1024 * 1024;
	const bool cached = GENERATE(false, true);
	const idx_t freed_size = cached ? 512 * 1024 : MEMORY_LIMIT / 16 + 4096;
	Allocator fallback;
	BlockAllocator allocator(fallback, 65536, 0);
	TestBufferPool pool(allocator, MEMORY_LIMIT, false, MEMORY_LIMIT);
	DuckDB buffer_pool_db(nullptr);
	auto &services = buffer_pool_db.instance->GetContext();
	auto pointer = allocator.AllocateData(freed_size);
	allocator.FreeData(pointer, freed_size);
	CHECK(allocator.GetCachedMemory() == (cached ? freed_size : 0));
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == (cached ? 0 : freed_size));
	pool.UpdateUsedMemory(MemoryTag::ALLOCATOR, MEMORY_LIMIT - freed_size);
	SECTION("A small reservation consumes retained backing's headroom") {
		auto result = pool.EvictBlocks(services, MemoryTag::ALLOCATOR, 65536, MEMORY_LIMIT);
		CHECK(result.success);
		CHECK(allocator.GetCachedMemory() == 0);
		// A trimmed allocation of less than a sixteenth of the limit is not purged yet, the larger uncached free is.
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) ==
		      (cached || !Allocator::SupportsFlush() ? freed_size : 0));
		if (cached) {
			pointer = allocator.AllocateData(freed_size);
			allocator.FreeData(pointer, freed_size);
			CHECK(allocator.GetCachedMemory() == freed_size);
			// With the second one the trimmed allocations reach the threshold.
			auto second_result = pool.EvictBlocks(services, MemoryTag::ALLOCATOR, 65536, MEMORY_LIMIT);
			CHECK(second_result.success);
			CHECK(allocator.GetCachedMemory() == 0);
			CHECK(BlockAllocatorTestHelper::Deallocated(allocator) ==
			      (Allocator::SupportsFlush() ? 0 : 2 * freed_size));
		}
	}
	SECTION("Lowering the limit releases retained backing") {
		pool.SetLimit(services, MEMORY_LIMIT - freed_size, "");
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 0);
	}
	pool.UpdateUsedMemory(MemoryTag::ALLOCATOR, -static_cast<int64_t>(MEMORY_LIMIT - freed_size));
	CHECK(pool.GetUsedMemory() == 0);
}

TEST_CASE("BlockAllocator purges trimmed allocations below the threshold when idle", "[api][block_allocator]") {
	constexpr idx_t SIZE = 1024 * 1024;
	Allocator fallback;
	BlockAllocator allocator(fallback, 65536, 0);
	auto pointer = allocator.AllocateData(SIZE);
	allocator.FreeData(pointer, SIZE);
	REQUIRE(allocator.GetCachedMemory() == SIZE);
	// No headroom trims the cache, and the trimmed allocation is far below the threshold.
	CHECK_FALSE(allocator.TryFlushDeallocated(64 * SIZE, CacheTrimBudget::FixedHeadroom(0)));
	REQUIRE(allocator.GetCachedMemory() == 0);
	REQUIRE(BlockAllocatorTestHelper::Deallocated(allocator) == SIZE);
	// The cache is empty, so only the estimate tells an idle thread that there is something to purge.
	allocator.ThreadIdle();
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 0);
}

TEST_CASE("BlockAllocator idle purges wait for query activity to decay", "[api][block_allocator]") {
	constexpr idx_t SIZE = 1024 * 1024;
	Allocator fallback;
	BlockAllocator allocator(fallback, 65536, 0);
	auto pointer = allocator.AllocateData(SIZE);
	allocator.FreeData(pointer, SIZE);
	CHECK_FALSE(allocator.TryFlushDeallocated(64 * SIZE, CacheTrimBudget::FixedHeadroom(0)));
	REQUIRE(BlockAllocatorTestHelper::Deallocated(allocator) == SIZE);
	{
		BlockAllocatorQueryActivity activity(allocator);
		allocator.ThreadIdle();
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == SIZE);
	}
	allocator.ThreadIdle();
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == SIZE);
	BlockAllocatorTestHelper::SetQueryEndTime(allocator, NumericLimits<idx_t>::Maximum());
	allocator.ThreadIdle();
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == SIZE);
	BlockAllocatorTestHelper::SetQueryEndTime(allocator);
	allocator.ThreadIdle();
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 0);
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("A starting query announces itself while reclamation holds the activity lock", "[api][block_allocator]") {
	Allocator fallback;
	BlockAllocator allocator(fallback, 256 * 1024, 0);
	std::thread query;
	bool announced = false;
	{
		annotated_lock_guard<annotated_mutex> guard(BlockAllocatorTestHelper::QueryActivityLock(allocator));
		query = std::thread([&] { BlockAllocatorQueryActivity activity(allocator); });
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (!announced && std::chrono::steady_clock::now() < deadline) {
			announced = BlockAllocatorTestHelper::AnnouncedQueries(allocator) == 1;
			std::this_thread::yield();
		}
	}
	query.join();
	CHECK(announced);
	CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 0);
}
#endif

TEST_CASE("BlockAllocator query activity follows result lifetime and errors", "[api][block_allocator]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &allocator = BlockAllocator::Get(*db.instance);
	REQUIRE_NO_FAIL(con.Query("SELECT 42"));
	CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 0);
	auto failed = con.Query("SELECT error('expected failure')");
	REQUIRE(failed->HasError());
	CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 0);
	{
		auto result = con.Submit("SELECT i FROM range(100000) t(i)");
		REQUIRE_NO_FAIL(*result);
		CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 1);
		Connection other(db);
		REQUIRE_NO_FAIL(other.Query("SELECT 1"));
		CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 1);
		result->Close();
		CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 0);
	}
	CHECK(BlockAllocatorTestHelper::ActiveQueries(allocator) == 0);
}

TEST_CASE("Active query caches remain available until pressure or idle decay", "[api][block_allocator]") {
	constexpr idx_t SIZE = 1024 * 1024;
	Allocator fallback;
	BlockAllocator allocator(fallback, 65536, 0);
	{
		BlockAllocatorQueryActivity activity(allocator);
		auto pointer = allocator.AllocateData(SIZE);
		memset(pointer, 42, SIZE);
		allocator.FreeData(pointer, SIZE);
		allocator.ThreadIdle();
		CHECK(allocator.GetCachedMemory() == SIZE);
		auto reused = allocator.AllocateData(SIZE);
		REQUIRE(reused == pointer);
		CHECK(reused[SIZE - 1] == 42);
		allocator.FreeData(reused, SIZE);
		allocator.FlushForAllocation(SIZE, CacheTrimBudget::FixedHeadroom(0));
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 0);
		pointer = allocator.AllocateData(SIZE);
		allocator.FreeData(pointer, SIZE);
	}
	allocator.ThreadIdle();
	CHECK(allocator.GetCachedMemory() == SIZE);
	BlockAllocatorTestHelper::SetQueryEndTime(allocator);
	allocator.ThreadIdle();
	CHECK(allocator.GetCachedMemory() == 0);
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("BlockAllocator purges trimmed allocations while other threads free", "[api][block_allocator]") {
	constexpr idx_t SIZE = 2 * 1024 * 1024;
	// Neither cached nor pooled, so every free adds to the estimate of unflushed memory.
	constexpr idx_t UNCACHED_SIZE = 4097;
	atomic<idx_t> live_bytes {0};
	// Without mapped statistics nothing but the threshold and the headroom decides.
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	BlockAllocator allocator(fallback, 65536, 0);
	atomic<bool> stop {false};
	std::thread freeing([&] {
		while (!stop.load()) {
			auto pointer = allocator.AllocateData(UNCACHED_SIZE);
			allocator.FreeData(pointer, UNCACHED_SIZE);
		}
	});
	idx_t purges = 0;
	constexpr idx_t ROUNDS = 20000;
	for (idx_t i = 0; i < ROUNDS; i++) {
		auto first = allocator.AllocateData(SIZE);
		auto second = allocator.AllocateData(SIZE);
		allocator.FreeData(first, SIZE);
		allocator.FreeData(second, SIZE);
		// One cached allocation has to go: it exceeds the threshold, and does not fit next to the other one.
		purges += allocator.TryFlushDeallocated(SIZE / 4, CacheTrimBudget::FixedHeadroom(SIZE + SIZE / 2));
		allocator.FlushAll();
	}
	stop = true;
	freeing.join();
	CHECK(purges == (Allocator::SupportsFlush() ? ROUNDS : 0));
}
#endif

TEST_CASE("BlockAllocator fallback pressure shares headroom with cached blocks", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, BLOCK_SIZE);
	auto pooled = allocator.AllocateData(BLOCK_SIZE);
	pooled[0] = 42;
	allocator.FreeData(pooled, BLOCK_SIZE);
	auto other = allocator.AllocateData(2 * BLOCK_SIZE);
	allocator.FreeData(other, 2 * BLOCK_SIZE);

	SECTION("The free threshold is independent of headroom") {
		CHECK_FALSE(allocator.TryFlushDeallocated(2 * BLOCK_SIZE + 1, CacheTrimBudget::FixedHeadroom(BLOCK_SIZE)));
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * BLOCK_SIZE);
	}
	SECTION("Combined cached and fallback memory fits") {
		CHECK_FALSE(allocator.TryFlushDeallocated(2 * BLOCK_SIZE, CacheTrimBudget::FixedHeadroom(3 * BLOCK_SIZE)));
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * BLOCK_SIZE);
	}
	SECTION("Fallback purge preserves pooled backing that still fits") {
		CHECK(allocator.TryFlushDeallocated(2 * BLOCK_SIZE, CacheTrimBudget::FixedHeadroom(3 * BLOCK_SIZE - 1)) ==
		      Allocator::SupportsFlush());
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == (Allocator::SupportsFlush() ? 0 : 2 * BLOCK_SIZE));
		CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
		auto reused = allocator.AllocateData(BLOCK_SIZE);
		CHECK(reused == pooled);
		CHECK(reused[0] == 42);
		allocator.FreeData(reused, BLOCK_SIZE);
	}
	SECTION("Pool-only reclamation does not reset fallback pressure") {
		BlockAllocatorTestHelper::FlushBytes(allocator, BLOCK_SIZE);
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * BLOCK_SIZE);
	}
}

TEST_CASE("BlockAllocator bounds fallback pressure using available footprint statistics", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	// Keep this test on jemalloc rather than the power-of-two allocation cache.
	constexpr idx_t FALLBACK_SIZE = 1024 * 1024 + 4096;
	const bool mapped_statistics = GENERATE(false, true);
	allocate_function_ptr_t allocate = [](PrivateAllocatorData *data, idx_t size) {
		return Allocator::DefaultAllocate(data, size);
	};
	Allocator fallback(mapped_statistics ? Allocator::DefaultAllocate : allocate, Allocator::DefaultFree,
	                   Allocator::DefaultReallocate, nullptr);
	if (!mapped_statistics) {
		CHECK_FALSE(fallback.GetMappedMemory().IsValid());
		BlockAllocator allocator(fallback, BLOCK_SIZE, 0);
		for (idx_t i = 0; i < 4; i++) {
			auto pointer = allocator.AllocateData(BLOCK_SIZE);
			allocator.FreeData(pointer, BLOCK_SIZE);
		}
		CHECK(allocator.TryFlushDeallocated(BLOCK_SIZE, CacheTrimBudget::FixedHeadroom(3 * BLOCK_SIZE)) ==
		      Allocator::SupportsFlush());
		CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == (Allocator::SupportsFlush() ? 0 : 4 * BLOCK_SIZE));
		return;
	}
	if (!fallback.GetMappedMemory().IsValid()) {
		return;
	}
	BlockAllocator allocator(fallback, BLOCK_SIZE, BLOCK_SIZE);
	auto pooled = allocator.AllocateData(BLOCK_SIZE);
	pooled[0] = 42;
	allocator.FreeData(pooled, BLOCK_SIZE);
	// Allow room for arena initialization while repeatedly reusing the same small allocation.
	const auto headroom = 2 * fallback.GetMappedMemory().GetIndex() + 64 * FALLBACK_SIZE;
	for (idx_t freed = 0; freed <= headroom; freed += FALLBACK_SIZE) {
		auto pointer = allocator.AllocateData(FALLBACK_SIZE);
		pointer[0] = 42;
		allocator.FreeData(pointer, FALLBACK_SIZE);
	}
	REQUIRE(BlockAllocatorTestHelper::Deallocated(allocator) > headroom);
	CHECK_FALSE(allocator.TryFlushDeallocated(FALLBACK_SIZE, CacheTrimBudget::FixedHeadroom(headroom)));
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) >= FALLBACK_SIZE);
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) <= headroom - allocator.GetCachedMemory());

#ifndef DUCKDB_NO_THREADS
	atomic<bool> start {false};
	vector<std::thread> workers;
	for (idx_t t = 0; t < 4; t++) {
		workers.emplace_back([&] {
			while (!start.load()) {
				std::this_thread::yield();
			}
			for (idx_t i = 0; i < 16; i++) {
				auto pointer = allocator.AllocateData(FALLBACK_SIZE);
				allocator.FreeData(pointer, FALLBACK_SIZE);
			}
		});
	}
	start = true;
	for (idx_t i = 0; i < 16; i++) {
		CHECK_FALSE(allocator.TryFlushDeallocated(FALLBACK_SIZE, CacheTrimBudget::FixedHeadroom(headroom)));
	}
	for (auto &worker : workers) {
		worker.join();
	}
	CHECK_FALSE(allocator.TryFlushDeallocated(FALLBACK_SIZE, CacheTrimBudget::FixedHeadroom(headroom)));
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) >= FALLBACK_SIZE);
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) <= headroom - allocator.GetCachedMemory());
#endif
	// Headroom occupied by pooled backing cannot also cover the fallback's retained memory.
	CHECK(allocator.TryFlushDeallocated(FALLBACK_SIZE, CacheTrimBudget::FixedHeadroom(BLOCK_SIZE)));
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 0);
	pooled = allocator.AllocateData(BLOCK_SIZE);
	CHECK(pooled[0] == 42);
	allocator.FreeData(pooled, BLOCK_SIZE);
}

TEST_CASE("HugeAllocation moves retain the originating buffer manager", "[api][huge_route]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	DuckDB first_db(nullptr, &config);
	DuckDB second_db(nullptr, &config);
	Connection connection(first_db);
	auto &first_manager = BufferManager::GetBufferManager(*first_db.instance);
	auto &second_manager = BufferManager::GetBufferManager(*second_db.instance);
	auto &client_manager = BufferManager::GetBufferManager(*connection.context);
	const auto first_memory = first_manager.GetUsedMemory();
	const auto second_memory = second_manager.GetUsedMemory();
	constexpr idx_t SIZE = 512 * 1024;
	HugeAllocation empty;
	CHECK_FALSE(empty.IsSet());
	CHECK_FALSE(empty.GetAllocationShard().IsValid());
	CHECK(empty.GetSize() == 0);
	empty.Reset();
	{
		auto first = client_manager.GetBufferAllocator().AllocateHuge(SIZE);
		auto second = second_manager.GetBufferAllocator().AllocateHuge(2 * SIZE);
		const auto first_home = first.GetAllocationShard();
		const auto second_home = second.GetAllocationShard();
		CHECK(first_manager.GetUsedMemory() == first_memory + SIZE);
		CHECK(second_manager.GetUsedMemory() == second_memory + 2 * SIZE);
		first.get()[0] = 42;
		first.get()[SIZE - 1] = 84;
		HugeAllocation moved(std::move(first));
		CHECK_FALSE(first.IsSet());
		CHECK(first.GetSize() == 0);
		CHECK_FALSE(first.GetAllocationShard().IsValid());
		CHECK(moved.GetAllocationShard() == first_home);
		second = std::move(moved);
		CHECK(second.GetSize() == SIZE);
		CHECK(second.GetAllocationShard() == first_home);
		CHECK(moved.GetAllocationShard() == second_home);
		// Swap an empty descriptor with a live allocation.
		empty = std::move(second);
		CHECK(empty.GetAllocationShard() == first_home);
		CHECK_FALSE(second.GetAllocationShard().IsValid());
		second = std::move(empty);
		CHECK(second.GetAllocationShard() == first_home);
		CHECK_FALSE(empty.GetAllocationShard().IsValid());
		CHECK(second.get()[0] == 42);
		CHECK(second.get()[SIZE - 1] == 84);
		second.Reset();
		CHECK_FALSE(second.IsSet());
		CHECK(second.GetSize() == 0);
		CHECK_FALSE(second.GetAllocationShard().IsValid());
		second.Reset();
		CHECK(first_manager.GetUsedMemory() == first_memory);
		// Move assignment swaps ownership; moved still owns the second manager's allocation.
		CHECK(second_manager.GetUsedMemory() == second_memory + 2 * SIZE);
	}
	CHECK(second_manager.GetUsedMemory() == second_memory);
#ifndef DUCKDB_NO_THREADS
#if defined(__linux__)
	AllocationCacheTestAffinity affinity;
	auto cpus = affinity.CPUs();
	const bool pinned = !cpus.empty() && affinity.Pin(cpus[0]);
#else
	const bool pinned = false;
#endif
	auto cross_thread = client_manager.GetBufferAllocator().AllocateHuge(SIZE);
	const auto home = cross_thread.GetAllocationShard();
	const auto pointer = cross_thread.get();
	optional_idx other_cpu;
#if defined(__linux__)
	const auto shard_count = BlockAllocator::Get(*first_db.instance).GetFallbackShardCount();
	for (auto cpu : cpus) {
		if (home.IsValid() && (idx_t(cpu) / 4) % shard_count != home.GetIndex()) {
			other_cpu = idx_t(cpu);
			break;
		}
	}
#endif
	bool receiver_pinned = false;
	std::thread receiver([&, owned = std::move(cross_thread)]() mutable {
#if defined(__linux__)
		AllocationCacheTestAffinity receiver_affinity;
		if (other_cpu.IsValid()) {
			receiver_pinned = receiver_affinity.Pin(NumericCast<int>(other_cpu.GetIndex()));
		}
#endif
		owned.Reset();
	});
	receiver.join();
	CHECK_FALSE(cross_thread.IsSet());
	CHECK(first_manager.GetUsedMemory() == first_memory);
	auto reused = client_manager.GetBufferAllocator().AllocateHuge(SIZE);
	if (pinned) {
		if (other_cpu.IsValid()) {
			CHECK(receiver_pinned);
		}
		CHECK(reused.get() == pointer);
		CHECK(reused.GetAllocationShard() == home);
	}
#endif
}

TEST_CASE("BufferAllocator accounts for ordinary and huge backing operations", "[api][huge_route]") {
	constexpr idx_t SIZE = 8 * 1024 * 1024 + 4096;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	auto &control = fallback.GetPrivateData()->Cast<AllocationCacheTestData>();
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.block_allocator = make_uniq<BlockAllocator>(fallback, 256 * 1024, 0);
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &allocator = manager.GetBufferAllocator();
	const auto initial_memory = manager.GetUsedMemory();

	SECTION("Ordinary reallocation") {
		control.fail_allocate = true;
		REQUIRE_THROWS_WITH(allocator.Allocate(SIZE), Catch::Matchers::Contains("Failed to allocate block"));
		REQUIRE(manager.GetUsedMemory() == initial_memory);
		control.fail_allocate = false;
		auto owned = allocator.Allocate(SIZE);
		auto pointer = owned.get();
		auto &owner = *owned.GetAllocator();
		pointer[0] = 42;
		pointer[SIZE - 1] = 84;
		control.fail_reallocate = true;
		for (auto new_size : {SIZE / 2, SIZE * 2}) {
			REQUIRE_THROWS_WITH(owner.ReallocateData(pointer, SIZE, new_size),
			                    Catch::Matchers::Contains("Failed to re-allocate block"));
			REQUIRE(manager.GetUsedMemory() == initial_memory + SIZE);
			REQUIRE(owned.get() == pointer);
			REQUIRE(owned.GetAllocator().get() == &owner);
			REQUIRE(pointer[0] == 42);
			REQUIRE(pointer[SIZE - 1] == 84);
		}
		control.fail_reallocate = false;
		owned.Reset();
		REQUIRE(manager.GetUsedMemory() == initial_memory);
	}
	SECTION("Ordinary reallocation can grow and shrink above the memory limit") {
		REQUIRE_NO_FAIL(connection.Query("SET memory_limit='12MiB'"));
		auto current_size = SIZE;
		auto free_allocation = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, current_size);
		};
		unique_ptr<data_t, decltype(free_allocation)> owned(allocator.AllocateData(SIZE), free_allocation);
		owned.get()[0] = 42;
		owned.get()[SIZE / 2 - 1] = 84;
		for (auto new_size : {SIZE * 2, SIZE + SIZE / 2, SIZE / 2}) {
			auto pointer = allocator.ReallocateData(owned.get(), current_size, new_size);
			owned.release();
			owned.reset(pointer);
			current_size = new_size;
			CHECK(manager.GetUsedMemory() == initial_memory + current_size);
			CHECK(live_bytes.load() == current_size);
			CHECK(owned.get()[0] == 42);
			CHECK(owned.get()[SIZE / 2 - 1] == 84);
		}
		owned.reset();
		REQUIRE(manager.GetUsedMemory() == initial_memory);
		REQUIRE(live_bytes.load() == 0);
		REQUIRE_NO_FAIL(connection.Query("RESET memory_limit"));
	}
	SECTION("Huge replacement") {
		control.fail_allocate = true;
		REQUIRE_THROWS_WITH(allocator.AllocateHuge(SIZE), Catch::Matchers::Contains("Failed to allocate block"));
		REQUIRE(manager.GetUsedMemory() == initial_memory);
		REQUIRE(live_bytes.load() == 0);
		control.fail_allocate = false;
		auto owned = allocator.AllocateHuge(SIZE);
		auto pointer = owned.get();
		const auto home = owned.GetAllocationShard();
		REQUIRE_FALSE(home.IsValid());
		pointer[0] = 42;
		pointer[SIZE - 1] = 84;
		control.fail_allocate = true;
		for (auto new_size : {SIZE / 2, SIZE * 2}) {
			REQUIRE_THROWS_WITH(owned = allocator.AllocateHuge(new_size),
			                    Catch::Matchers::Contains("Failed to allocate block"));
			REQUIRE(manager.GetUsedMemory() == initial_memory + SIZE);
			REQUIRE(live_bytes.load() == SIZE);
			REQUIRE(owned.GetSize() == SIZE);
			REQUIRE(owned.get() == pointer);
			REQUIRE(owned.GetAllocationShard() == home);
			REQUIRE(pointer[0] == 42);
			REQUIRE(pointer[SIZE - 1] == 84);
		}
		control.fail_allocate = false;
		REQUIRE_NO_FAIL(connection.Query("SET memory_limit='12MiB'"));
		REQUIRE_THROWS_WITH(owned = allocator.AllocateHuge(2 * SIZE),
		                    Catch::Matchers::Contains("failed to allocate data"));
		REQUIRE(manager.GetUsedMemory() == initial_memory + SIZE);
		REQUIRE(live_bytes.load() == SIZE);
		REQUIRE(owned.get() == pointer);
		REQUIRE(owned.GetAllocationShard() == home);
		REQUIRE(pointer[0] == 42);
		REQUIRE_NO_FAIL(connection.Query("RESET memory_limit"));
		owned = allocator.AllocateHuge(2 * SIZE);
		REQUIRE(owned.GetSize() == 2 * SIZE);
		REQUIRE(manager.GetUsedMemory() == initial_memory + 2 * SIZE);
		REQUIRE(live_bytes.load() == 2 * SIZE);
		owned.Reset();
		REQUIRE(manager.GetUsedMemory() == initial_memory);
		REQUIRE(live_bytes.load() == 0);
	}
}

#if INTPTR_MAX == INT64_MAX
TEST_CASE("Size-class buffer allocations account for their retained backing", "[api][allocation_cache][huge_route]") {
	constexpr idx_t CAPACITY = 1024 * 1024;
	constexpr idx_t SIZE = CAPACITY / 2 + 4096;
	const auto BACKING = SizeClassBacking(SIZE, CAPACITY);
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	auto &control = fallback.GetPrivateData()->Cast<AllocationCacheTestData>();
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(fallback, DEFAULT_BLOCK_ALLOC_SIZE, 16ULL * 1024 * 1024 * 1024);
	DuckDB db(nullptr, &config);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &allocator = manager.GetBufferAllocator();
	auto &blocks = BlockAllocator::Get(*db.instance);
	const auto initial_memory = manager.GetUsedMemory();

	SECTION("Ordinary resize preserves data and rolls back failures") {
		idx_t size = CAPACITY;
		auto free_allocation = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, size);
		};
		unique_ptr<data_t, decltype(free_allocation)> owned(allocator.AllocateData(size), free_allocation);
		REQUIRE(blocks.GetAllocationShard(owned.get(), size).IsValid());
		memset(owned.get(), 42, size);
		auto pointer = allocator.ReallocateData(owned.get(), size, SIZE);
		owned.release();
		owned.reset(pointer);
		size = SIZE;
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING);
		CHECK(pointer[SIZE - 1] == 42);
		control.fail_allocate = true;
		// Legal allocator input beyond every mapped class, so both native allocation attempts must fail.
		CHECK_THROWS(allocator.ReallocateData(pointer, size, 4ULL * 1024 * 1024 * 1024 + 4096));
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING);
		CHECK(pointer[SIZE - 1] == 42);
		control.fail_allocate = false;
		for (auto next : {CAPACITY / 2, idx_t(4096), SIZE}) {
			pointer = allocator.ReallocateData(owned.get(), size, next);
			owned.release();
			owned.reset(pointer);
			size = next;
			CHECK(pointer[0] == 42);
			CHECK(manager.GetUsedMemory() == initial_memory + (next == SIZE ? BACKING : next));
		}
		owned.reset();
		CHECK(manager.GetUsedMemory() == initial_memory);
	}
	SECTION("Retained backing controls admission for ordinary and huge allocations") {
		manager.SetMemoryLimit(initial_memory + 3 * CAPACITY);
		auto owned = allocator.Allocate(SIZE);
		REQUIRE(blocks.GetAllocationShard(owned.get(), SIZE).IsValid());
		CHECK(owned.GetSize() == SIZE);
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING);
		manager.SetMemoryLimit(initial_memory + BACKING + SIZE);
		// Sparse backing needs no extra budget when the request is page-aligned.
		auto second = allocator.Allocate(SIZE);
		CHECK(blocks.GetAllocationShard(second.get(), SIZE).IsValid() == (BACKING == SIZE));
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING + SIZE);
		CHECK_THROWS_MATCHES(allocator.Allocate(SIZE), std::exception,
		                     ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("allocate")));
		CHECK_THROWS_MATCHES(allocator.AllocateHuge(SIZE), std::exception,
		                     ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("allocate")));
		second.Reset();
		auto fallback_huge = allocator.AllocateHuge(SIZE);
		CHECK(fallback_huge.GetAllocationShard().IsValid() == (BACKING == SIZE));
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING + SIZE);
		fallback_huge.Reset();
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING);
		owned.Reset();
		manager.SetMemoryLimit(initial_memory + 3 * CAPACITY);
		auto huge = allocator.AllocateHuge(SIZE);
		REQUIRE(huge.GetAllocationShard().IsValid());
		CHECK(huge.GetSize() == SIZE);
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING);
#ifndef DUCKDB_NO_THREADS
		std::thread freer([owned = std::move(huge)]() mutable { owned.Reset(); });
		freer.join();
#else
		huge.Reset();
#endif
		CHECK(manager.GetUsedMemory() == initial_memory);
	}
	SECTION("Disabled pooling preserves native reallocation under pressure") {
		blocks.SetEnabled(false);
		manager.SetMemoryLimit(initial_memory + SIZE);
		idx_t size = 4096;
		auto free_allocation = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, size);
		};
		unique_ptr<data_t, decltype(free_allocation)> owned(allocator.AllocateData(size), free_allocation);
		memset(owned.get(), 42, size);
		for (auto next : {SIZE, SIZE + 4096, SIZE - 2048}) {
			// Native resize fits, but allocate-copy-free would exceed the fallback allocator's limit.
			control.memory_limit = live_bytes.load() - size + MaxValue(size, next);
			auto pointer = allocator.ReallocateData(owned.get(), size, next);
			owned.release();
			owned.reset(pointer);
			size = next;
			CHECK_FALSE(blocks.GetAllocationShard(pointer, size).IsValid());
			CHECK(manager.GetUsedMemory() == initial_memory + size);
			CHECK(pointer[4095] == 42);
			CHECK(control.failed_requests == 0);
		}
	}
	SECTION("Fallback backing retains the requested charge") {
		blocks.SetEnabled(false);
		manager.SetMemoryLimit(initial_memory + SIZE);
		auto owned = allocator.Allocate(SIZE);
		CHECK_FALSE(blocks.GetAllocationShard(owned.get(), SIZE).IsValid());
		CHECK(live_bytes.load() == SIZE);
		CHECK(manager.GetUsedMemory() == initial_memory + SIZE);
		owned.Reset();
		CHECK(manager.GetUsedMemory() == initial_memory);
		CHECK(live_bytes.load() == 0);
	}
	SECTION("Page padding respects small charges in memory counter caches") {
		constexpr idx_t near_boundary = CAPACITY - 1;
		manager.SetMemoryLimit(initial_memory + CAPACITY + 4095);
		auto small = allocator.Allocate(4096);
		auto owned = allocator.Allocate(near_boundary);
		CHECK_FALSE(blocks.GetAllocationShard(owned.get(), near_boundary).IsValid());
		CHECK(manager.GetUsedMemory() == initial_memory + CAPACITY + 4095);
	}
#if defined(__linux__) && defined(MADV_NOHUGEPAGE)
	SECTION("Sparse growth admits new page padding before resizing in place") {
		AllocationCacheTestAffinity affinity;
		const auto cpus = affinity.CPUs();
		REQUIRE_FALSE(cpus.empty());
		REQUIRE(affinity.Pin(cpus.front()));
		const auto page_size = idx_t(sysconf(_SC_PAGESIZE));
		const auto original_size = AlignValue<idx_t>(600 * 1024, page_size);
		const bool admit_padding = GENERATE(false, true);
		manager.SetMemoryLimit(initial_memory + 3 * CAPACITY);
		idx_t size = original_size;
		auto free_allocation = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, size);
		};
		unique_ptr<data_t, decltype(free_allocation)> owned(allocator.AllocateData(size), free_allocation);
		const auto original = owned.get();
		REQUIRE(blocks.GetAllocationShard(original, size).IsValid());
		memset(original, 42, size);
		manager.SetMemoryLimit(initial_memory + original_size + (admit_padding ? page_size : 1));
		if (!admit_padding) {
			control.fail_allocate = true;
			CHECK_THROWS(allocator.ReallocateData(original, size, original_size + 1));
			CHECK(manager.GetUsedMemory() == initial_memory + original_size);
			CHECK(original[original_size - 1] == 42);
			control.fail_allocate = false;
		}
		auto pointer = allocator.ReallocateData(original, size, original_size + 1);
		owned.release();
		size = original_size + 1;
		owned.reset(pointer);
		CHECK((pointer == original) == admit_padding);
		CHECK(blocks.GetAllocationShard(pointer, size).IsValid() == admit_padding);
		CHECK(pointer[0] == 42);
		CHECK(pointer[original_size - 1] == 42);
		CHECK(manager.GetUsedMemory() == initial_memory + original_size + (admit_padding ? page_size : 1));
		owned.reset();
		CHECK(manager.GetUsedMemory() == initial_memory);
	}
#endif
	SECTION("Pressure trimming retains a bounded freed cache") {
		manager.SetMemoryLimit(64 * CAPACITY);
		vector<HugeAllocation> buffers;
		for (idx_t i = 0; i < 3; i++) {
			buffers.push_back(allocator.AllocateHuge(CAPACITY));
			REQUIRE(buffers.back().GetAllocationShard().IsValid());
		}
		buffers.clear();
		REQUIRE(blocks.GetCachedMemory() == 3 * CAPACITY);
		blocks.FlushForAllocation(0, CacheTrimBudget::FixedHeadroom(CAPACITY));
		CHECK(blocks.GetCachedMemory() == 2 * CAPACITY);
		blocks.FlushForAllocation(0, CacheTrimBudget::FixedHeadroom(0));
		CHECK(blocks.GetCachedMemory() == CAPACITY);
		blocks.FlushAll();
		CHECK(blocks.GetCachedMemory() == 0);
		CHECK(manager.GetUsedMemory() == initial_memory);
	}
	SECTION("Disabling pooling preserves existing padding charges") {
		auto owned = allocator.Allocate(SIZE);
		REQUIRE(blocks.GetAllocationShard(owned.get(), SIZE).IsValid());
		blocks.SetEnabled(false);
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING);
		auto second = allocator.Allocate(SIZE);
		CHECK_FALSE(blocks.GetAllocationShard(second.get(), SIZE).IsValid());
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING + SIZE);
		owned.Reset();
		CHECK(manager.GetUsedMemory() == initial_memory + SIZE);
		blocks.SetEnabled(true);
		second.Reset();
		CHECK(manager.GetUsedMemory() == initial_memory);
	}
	blocks.FlushAll();
	CHECK(blocks.GetCachedMemory() == 0);
	CHECK(manager.GetUsedMemory() == initial_memory);
}

#if defined(__linux__) && defined(MADV_NOHUGEPAGE)
TEST_CASE("Huge-page advice parsing preserves mapping bounds across smaps counters",
          "[api][allocation_cache][sparse_backing]") {
	std::istringstream maps("1000-9000 rw-p 00000000 00:00 0\n"
	                        "Anonymous:             16 kB\n"
	                        "AnonHugePages:          0 kB\n"
	                        "FilePmdMapped:          0 kB\n"
	                        "VmFlags: rd wr mr mw me ac hg\n"
	                        "b000-f000 rw-p 00000000 00:00 0\n"
	                        "Anonymous:             16 kB\n"
	                        "AnonHugePages:          0 kB\n"
	                        "FilePmdMapped:          0 kB\n"
	                        "VmFlags: rd wr mr mw me ac hg\n");
	CHECK(HugePageAdviceBytes(maps, 0x3000, 0x7000) == 0x4000);
}

TEST_CASE("Sparse size-class backing discards reused tails without discarding the prefix",
          "[api][allocation_cache][sparse_backing]") {
	const auto capacity = GENERATE(idx_t(512 * 1024), idx_t(16 * 1024 * 1024));
	const auto page_size = idx_t(sysconf(_SC_PAGESIZE));
	const auto size = capacity / 2 + page_size + 17;
	const auto backing = SizeClassBacking(size, capacity);
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	REQUIRE_FALSE(cpus.empty());
	const auto last_cpu = GENERATE(false, true);
	REQUIRE(affinity.Pin(last_cpu ? cpus.back() : cpus.front()));
	atomic<idx_t> fallback_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(fallback_bytes));
	auto &control = fallback.GetPrivateData()->Cast<AllocationCacheTestData>();
	const auto shards = BlockAllocator(fallback, DEFAULT_BLOCK_ALLOC_SIZE, 0).GetFallbackShardCount();
	const idx_t classes = capacity == 512 * 1024 ? 1 : 6;
	// Reserve at least two usable slots per shard in the requested class.
	BlockAllocator allocator(fallback, DEFAULT_BLOCK_ALLOC_SIZE, 8 * classes * 3 * capacity * shards);
	idx_t current_size = capacity;
	auto release = [&](data_ptr_t pointer) {
		allocator.FreeData(pointer, current_size);
	};
	unique_ptr<data_t, decltype(release)> owned(BlockAllocatorTestHelper::AllocateHuge(allocator, capacity), release);
	REQUIRE(allocator.GetAllocationShard(owned.get(), capacity).IsValid());
	memset(owned.get(), 42, capacity);
	const auto first = owned.get();
	const auto advised = [&](idx_t begin, idx_t end) {
		std::ifstream maps("/proc/self/smaps");
		const auto base = reinterpret_cast<uintptr_t>(first);
		return HugePageAdviceBytes(maps, base + begin, base + end);
	};
	const auto resident = [&](data_ptr_t pointer) {
		vector<unsigned char> pages(capacity / page_size);
		REQUIRE(mincore(pointer, capacity, pages.data()) == 0);
		idx_t bytes = 0;
		for (auto page : pages) {
			bytes += (page & 1) ? page_size : 0;
		}
		return bytes;
	};
	REQUIRE(resident(first) == capacity);
	REQUIRE(advised(0, capacity) == ExpectedHugePageAdvice(first, capacity));
	SECTION("Reuse preserves the prefix and drops only whole tail pages") {
		owned.reset();
		REQUIRE(allocator.GetCachedMemory() == capacity);
		current_size = size;
		owned.reset(BlockAllocatorTestHelper::AllocateHuge(allocator, size));
		REQUIRE(owned.get() == first);
		CHECK(resident(owned.get()) == backing);
		CHECK(owned.get()[0] == 42);
		CHECK(owned.get()[size - 1] == 42);
		// The page containing the requested end must not be discarded.
		CHECK(owned.get()[backing - 1] == 42);
		CHECK(advised(0, backing) == ExpectedHugePageAdvice(first, size));
		CHECK(advised(backing, capacity) == 0);
	}
	SECTION("Ordinary reuse clears advice before discarding the former huge allocation's tail") {
		owned.reset();
		current_size = size;
		owned.reset(allocator.AllocateData(size));
		REQUIRE(owned.get() == first);
		CHECK(advised(0, capacity) == 0);
		CHECK(resident(first) == backing);
		CHECK(first[size - 1] == 42);
	}
	SECTION("Reclaimed slots clear advice before smaller allocations reuse them") {
		auto release_other = [&](data_ptr_t pointer) {
			allocator.FreeData(pointer, capacity);
		};
		const auto home = allocator.GetAllocationShard(first, capacity);
		// The final shard has no guard slot.
		const idx_t local_slots = home.GetIndex() + 1 == shards ? 3 : 2;
		vector<unique_ptr<data_t, decltype(release_other)>> others;
		for (idx_t i = 1; i < local_slots; i++) {
			others.emplace_back(allocator.AllocateData(capacity), release_other);
			REQUIRE(allocator.GetAllocationShard(others.back().get(), capacity) == home);
		}
		owned.reset();
		allocator.FlushAll();
		REQUIRE(allocator.GetCachedMemory() == 0);
		CHECK(advised(0, capacity) == 0);
		CHECK(resident(first) == 0);
		current_size = size;
		bool huge = false;
		SECTION("Ordinary allocation") {
			owned.reset(allocator.AllocateData(size));
		}
		SECTION("Huge allocation") {
			owned.reset(BlockAllocatorTestHelper::AllocateHuge(allocator, size));
			huge = true;
		}
		REQUIRE(owned.get() == first);
		memset(owned.get(), 84, size);
		CHECK(resident(first) == backing);
		CHECK(advised(backing, capacity) == 0);
		CHECK(advised(0, backing) == (huge ? ExpectedHugePageAdvice(first, size) : 0));
	}
	SECTION("Failed reclamation retains cached ownership and accounting") {
		owned.reset();
		auto locked = first + backing;
		if (syscall(SYS_mlock, locked, page_size) != 0) {
			WARN("Cannot lock a page to inject a discard failure");
			return;
		}
		auto unlock = [&](data_ptr_t pointer) {
			syscall(SYS_munlock, pointer, page_size);
		};
		unique_ptr<data_t, decltype(unlock)> lock(locked, unlock);
		allocator.FlushAll();
		CHECK(allocator.GetCachedMemory() == capacity);
		CHECK(resident(first) >= page_size);
		CHECK(locked[0] == 42);
		lock.reset();
		allocator.FlushAll();
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(resident(first) == 0);
		CHECK(advised(0, capacity) == 0);
	}
	SECTION("Failed trimming retains cached ownership and accounting") {
		owned.reset();
		REQUIRE(allocator.GetCachedMemory() == capacity);
		auto locked = first + backing;
		// Sanitizers replace mlock with a no-op, so exercise the kernel directly.
		if (syscall(SYS_mlock, locked, page_size) != 0) {
			WARN("Cannot lock a page to inject a discard failure");
			return;
		}
		auto unlock = [&](data_ptr_t pointer) {
			syscall(SYS_munlock, pointer, page_size);
		};
		unique_ptr<data_t, decltype(unlock)> lock(locked, unlock);
		current_size = size;
		owned.reset(allocator.AllocateData(size));
		CHECK_FALSE(allocator.GetAllocationShard(owned.get(), size).IsValid());
		CHECK(allocator.GetCachedMemory() == capacity);
		owned.reset();
		lock.reset();
		owned.reset(allocator.AllocateData(size));
		REQUIRE(owned.get() == first);
		CHECK(resident(owned.get()) <= backing);
		CHECK(allocator.GetCachedMemory() == 0);
	}
	SECTION("Live shrink releases tail backing") {
		auto pointer = allocator.ReallocateData(owned.get(), capacity, size);
		owned.release();
		current_size = size;
		owned.reset(pointer);
		REQUIRE(allocator.GetAllocationShard(pointer, size).IsValid());
		CHECK(resident(pointer) == backing);
		CHECK(pointer[0] == 42);
		CHECK(pointer[size - 1] == 42);
	}
	SECTION("Failed shrink preserves the original requested tail") {
		allocator.SetEnabled(false);
		control.fail_allocate = true;
		CHECK_THROWS_MATCHES(allocator.ReallocateData(owned.get(), capacity, size), std::exception,
		                     ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("allocate")));
		CHECK(resident(owned.get()) == capacity);
		CHECK(owned.get()[0] == 42);
		CHECK(owned.get()[capacity - 1] == 42);
	}
}
#endif

TEST_CASE("Rounded FileBuffer capacity does not change spill lengths", "[api][allocation_cache][buffer_pool]") {
	constexpr idx_t CAPACITY = 1024 * 1024;
	constexpr idx_t IO_SIZE = CAPACITY / 2 + 4096;
	const auto BACKING = SizeClassBacking(IO_SIZE, CAPACITY);
	constexpr idx_t SIZE = IO_SIZE - Storage::DEFAULT_BLOCK_HEADER_SIZE;
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator =
	    make_uniq<BlockAllocator>(Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE, 16ULL * 1024 * 1024 * 1024);
	DuckDB db(nullptr, &config);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &allocator = BlockAllocator::Get(*db.instance);
	manager.SetTemporaryDirectory(TestCreatePath("rounded_capacity_spill"));
	const auto initial_memory = manager.GetUsedMemory();
	auto pin = manager.Allocate(MemoryTag::EXTENSION, SIZE, false);
	auto block = pin.GetBlockHandle();
	REQUIRE(allocator.GetAllocationShard(pin.GetFileBuffer().InternalBuffer(), IO_SIZE).IsValid());
	REQUIRE(pin.GetFileBuffer().AllocSize() == IO_SIZE);
	REQUIRE(block->GetMemory().GetMemoryUsage() == IO_SIZE);
	REQUIRE(manager.GetUsedMemory() == initial_memory + BACKING);
	memset(pin.GetDataMutable(), 42, SIZE);
	pin.Destroy();
	SECTION("Optional rounding does not spill another buffer") {
		manager.SetMemoryLimit(initial_memory + BACKING + IO_SIZE);
		manager.SetSwapLimit(optional_idx(0));
		auto second = manager.Allocate(MemoryTag::EXTENSION, SIZE, false);
		CHECK_FALSE(block->GetMemory().IsUnloaded());
		CHECK(allocator.GetAllocationShard(second.GetFileBuffer().InternalBuffer(), IO_SIZE).IsValid() ==
		      (BACKING == IO_SIZE));
		CHECK(manager.GetUsedMemory() == initial_memory + BACKING + IO_SIZE);
		CHECK(manager.GetUsedSwap() == 0);
		return;
	}
	SECTION("Spill and reload preserve lengths across backing transitions") {
		// Force eviction below even the requested size.
		manager.SetMemoryLimit(initial_memory + IO_SIZE - 1);
		REQUIRE(block->GetMemory().IsUnloaded());
		REQUIRE(manager.GetUsedMemory() == initial_memory);
		REQUIRE(manager.GetUsedSwap() == IO_SIZE + 2 * sizeof(idx_t));
		for (const auto &info : manager.GetMemoryUsageInfo()) {
			if (info.tag == MemoryTag::EXTENSION) {
				CHECK(info.evicted_data == IO_SIZE);
			}
		}
		// Both directions can change backing capacity while reloading the same file.
		for (idx_t round = 0; round < 3; round++) {
			const bool enabled = round != 0;
			// First reload disabled, then with pooling enabled but no room to round, then with room for a slot.
			manager.SetMemoryLimit(initial_memory + (round == 2 ? 3 * CAPACITY : IO_SIZE));
			allocator.SetEnabled(enabled);
			pin = manager.Pin(block);
			CHECK(pin.GetFileBuffer().AllocSize() == IO_SIZE);
			CHECK(block->GetMemory().GetMemoryUsage() == IO_SIZE);
			CHECK(manager.GetUsedMemory() == initial_memory + (round == 2 ? BACKING : IO_SIZE));
			CHECK(manager.GetUsedSwap() == 0);
			for (const auto &info : manager.GetMemoryUsageInfo()) {
				CHECK(info.evicted_data == 0);
			}
			idx_t mismatches = 0;
			for (idx_t i = 0; i < SIZE; i++) {
				mismatches += pin.GetDataMutable()[i] != 42;
			}
			CHECK(mismatches == 0);
			pin.Destroy();
			auto lock = block->GetMemory().GetLock();
			block->GetMemory().Unload(lock);
		}
		block.reset();
		CHECK(manager.GetUsedSwap() == 0);
		CHECK(manager.GetTemporaryFiles().empty());
		CHECK(manager.GetUsedMemory() == initial_memory);
		for (const auto &info : manager.GetMemoryUsageInfo()) {
			CHECK(info.evicted_data == 0);
		}
	}
}

TEST_CASE("BlockAllocator padding follows the selected shared BufferPool lifetime",
          "[api][allocation_cache][buffer_pool]") {
	constexpr idx_t CAPACITY = 1024 * 1024;
	constexpr idx_t SIZE = CAPACITY / 2 + 4097;
	const auto BACKING = SizeClassBacking(SIZE, CAPACITY);
	Allocator fallback;
	BlockAllocator pool_allocator(fallback, DEFAULT_BLOCK_ALLOC_SIZE, 0);
	auto shared_pool = make_shared_ptr<BufferPool>(pool_allocator, 64 * CAPACITY, false, 0);
	{
		DBConfig config;
		Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
		Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
		config.options.enable_block_allocator = true;
		config.block_allocator =
		    make_uniq<BlockAllocator>(fallback, DEFAULT_BLOCK_ALLOC_SIZE, 16ULL * 1024 * 1024 * 1024);
		auto pointer = config.block_allocator->AllocateData(SIZE);
		REQUIRE(config.block_allocator->GetAllocationShard(pointer, SIZE).IsValid());
		CHECK(shared_pool->GetUsedMemory() == 0);
		config.buffer_pool = shared_pool;
		DuckDB db(nullptr, &config);
		auto &blocks = BlockAllocator::Get(*db.instance);
		auto &manager = BufferManager::GetBufferManager(*db.instance);
		REQUIRE(&manager.GetBufferPool() == shared_pool.get());
		const auto initial_memory = shared_pool->GetUsedMemory();
		REQUIRE(initial_memory >= BACKING - SIZE);
		SECTION("Freeing a pre-existing slot balances its adopted padding") {
			blocks.FreeData(pointer, SIZE);
			CHECK(shared_pool->GetUsedMemory() == initial_memory - (BACKING - SIZE));
			CHECK(blocks.GetCachedMemory() == 0);
			shared_pool->SetLimit(db.instance->GetContext(), shared_pool->GetUsedMemory(), "test");
			CHECK(blocks.GetCachedMemory() == 0);
		}
		SECTION("Unmapping a remaining slot releases its padding") {
			// Raw allocator backing is reclaimed when the database destroys the supplied allocator.
			pointer[0] = 42;
		}
		SECTION("A new slot uses the selected shared pool's memory limit") {
			shared_pool->SetLimit(db.instance->GetContext(), initial_memory + SIZE, "test");
			auto owned = manager.GetBufferAllocator().Allocate(SIZE);
			CHECK_FALSE(blocks.GetAllocationShard(owned.get(), SIZE).IsValid());
			CHECK(shared_pool->GetUsedMemory() == initial_memory + SIZE);
			owned.Reset();
			blocks.FreeData(pointer, SIZE);
		}
	}
	CHECK(shared_pool->GetUsedMemory() == 0);
}
#endif

TEST_CASE("BufferAllocator routes allocation transitions through BlockAllocator",
          "[api][block_allocator][huge_route]") {
	bool pinned = false;
#if defined(__linux__)
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	pinned = !cpus.empty() && affinity.Pin(cpus[0]);
#endif
	constexpr idx_t BLOCK_SIZE = 65536;
	Allocator fallback;
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, BLOCK_SIZE);
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto &buffer_allocator = manager.GetBufferAllocator();
	allocator.FlushAll();
	const auto initial_memory = manager.GetUsedMemory();

	auto pointer = buffer_allocator.AllocateData(BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::IsInPool(allocator, pointer));
	CHECK(manager.GetUsedMemory() == initial_memory + BLOCK_SIZE);
	pointer[0] = 42;

	pointer = buffer_allocator.ReallocateData(pointer, BLOCK_SIZE, 2 * BLOCK_SIZE);
	CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, pointer));
	CHECK(pointer[0] == 42);
	CHECK(manager.GetUsedMemory() == initial_memory + 2 * BLOCK_SIZE);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);

	pointer = buffer_allocator.ReallocateData(pointer, 2 * BLOCK_SIZE, BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::IsInPool(allocator, pointer));
	CHECK(pointer[0] == 42);
	CHECK(manager.GetUsedMemory() == initial_memory + BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * BLOCK_SIZE);
	buffer_allocator.FreeData(pointer, BLOCK_SIZE);
	CHECK(manager.GetUsedMemory() == initial_memory);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);

	auto huge_pooled = buffer_allocator.AllocateHuge(BLOCK_SIZE);
	CHECK(huge_pooled.get() == pointer);
	huge_pooled.Reset();
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * BLOCK_SIZE);
	constexpr idx_t CACHE_SIZE = 512 * 1024;
	auto cached = buffer_allocator.AllocateData(CACHE_SIZE);
	const auto cached_home = allocator.GetAllocationShard(cached, CACHE_SIZE);
	cached[0] = 42;
	buffer_allocator.FreeData(cached, CACHE_SIZE);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE + CACHE_SIZE);
	auto huge = buffer_allocator.AllocateHuge(CACHE_SIZE);
	if (pinned) {
		CHECK(huge.get() == cached);
		CHECK(huge.GetAllocationShard() == cached_home);
		CHECK(huge.get()[0] == 42);
	}
	const auto retained = huge.get() == cached ? BLOCK_SIZE : BLOCK_SIZE + CACHE_SIZE;
	CHECK(allocator.GetCachedMemory() == retained);
	CHECK(manager.GetUsedMemory() == initial_memory + CACHE_SIZE);
	HugeAllocation moved(std::move(huge));
	CHECK_FALSE(huge.GetAllocationShard().IsValid());
	if (moved.get() == cached) {
		CHECK(moved.GetAllocationShard() == cached_home);
	}
	moved.Reset();
	CHECK(allocator.GetCachedMemory() == retained + CACHE_SIZE);
	CHECK(BlockAllocatorTestHelper::Deallocated(allocator) == 2 * BLOCK_SIZE);
	auto ordinary = buffer_allocator.AllocateData(CACHE_SIZE);
	if (pinned) {
		CHECK(ordinary == cached);
		CHECK(ordinary[0] == 42);
		CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	}
	CHECK(manager.GetUsedMemory() == initial_memory + CACHE_SIZE);
	buffer_allocator.FreeData(ordinary, CACHE_SIZE);
	CHECK(manager.GetUsedMemory() == initial_memory);
}

TEST_CASE("BlockAllocator retention ages free volume", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 4096;
	constexpr idx_t POOL_BLOCKS = 4096;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, BLOCK_SIZE * POOL_BLOCKS);
	const auto CAPACITY = BlockAllocatorTestHelper::UsableBlocks(allocator);
	BlockAllocatorTestHelper retention(allocator);
	CHECK(retention.IsLockFree());
	CHECK(allocator.DecayDelay().GetIndex() == 1);
	retention.Add(1024, 1);

	SECTION("One-second linear decay starts at the bucket ending boundary") {
		CHECK(retention.Target(500) == 1024);
		CHECK(retention.Target(501) == 1022);
		CHECK(retention.Target(1000) == 512);
		CHECK(retention.Target(1500) == 0);
	}
	SECTION("A return just before a boundary gets the full decay interval") {
		retention.Add(1024, 499);
		CHECK(retention.Target(500) == 2048);
		CHECK(retention.Target(501) == 2045);
		CHECK(retention.Target(1499) == 2);
		CHECK(retention.Target(1500) == 0);
	}
	SECTION("A full-pool burst decays without a percentage cutoff") {
		retention.Add(CAPACITY, 200);
		CHECK(retention.Target(500) == CAPACITY);
		CHECK(retention.Target(501) == CAPACITY * 999 / 1000);
		CHECK(retention.Target(1000) == CAPACITY / 2);
		CHECK(retention.Target(1500) == 0);
	}
	SECTION("A small new burst does not refresh the old allowance") {
		retention.Add(16, 500);
		CHECK(retention.Target(750) == 768 + 16);
		CHECK(retention.Target(1500) == 8);
		CHECK(retention.Target(2000) == 0);
	}
	SECTION("Reuse consumes the youngest allowance first") {
		retention.Add(16, 500);
		retention.Reuse(16, 500);
		CHECK(retention.Target(750) == 768);
		CHECK(retention.Target(1500) == 0);
	}
	SECTION("Repeated small reuse cannot accumulate allowance") {
		retention.Add(16, 500);
		for (idx_t now = 600; now <= 3000; now += 100) {
			retention.Reuse(16, now);
			retention.Add(16, now);
		}
		CHECK(retention.Target(3000) == 16);
		CHECK(retention.Target(4500) == 0);
	}
	SECTION("A complete refill consumes the allowance including unused TLS blocks") {
		retention.Reuse(CAPACITY, 1);
		CHECK(retention.Target(200) == 0);
	}
	SECTION("Long gaps expire the whole ring without repeated advancement") {
		CHECK(retention.Target(1000000000) == 0);
		retention.Add(16, 1000000001);
		CHECK(retention.Target(1000000001) == 16);
		CHECK(retention.Target(1000001500) == 0);
	}
	SECTION("Historical purged volume cannot reject a new burst") {
		retention.Add(CAPACITY, 500);
		retention.Add(CAPACITY, 501);
		CHECK(retention.Target(501) == 1022 + CAPACITY);
		retention.Reuse(CAPACITY, 501);
		CHECK(retention.Target(750) == 768);
	}
	SECTION("Rollover rejects stale updates without reviving consumed generations") {
		constexpr idx_t ROLLOVER = (idx_t(1) << 32) * 500;
		BlockAllocatorTestHelper rollover(allocator, ROLLOVER - 500);
		rollover.Add(32, ROLLOVER - 499);
		rollover.Add(16, ROLLOVER);
		CHECK(rollover.Target(ROLLOVER) == 48);
		CHECK(rollover.Target(ROLLOVER + 500) == 32);
		CHECK(rollover.Target(ROLLOVER + 1000) == 8);
		CHECK(rollover.Target(ROLLOVER + 1500) == 0);
		rollover.Add(64, ROLLOVER + 1000);
		rollover.Add(CAPACITY, ROLLOVER - 500);
		CHECK(rollover.Target(ROLLOVER + 1000) == 72);
		rollover.Reuse(CAPACITY, ROLLOVER - 500);
		CHECK(rollover.Target(ROLLOVER + 1000) == 72);
		rollover.Reuse(64, ROLLOVER + 1000);
		rollover.Add(CAPACITY, ROLLOVER - 500);
		CHECK(rollover.Target(ROLLOVER + 1000) == 8);
		rollover.Add(32, ROLLOVER + 1000);
		CHECK(rollover.Target(ROLLOVER + 1000) == 40);
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("BlockAllocator retention accounts concurrent batches", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t CAPACITY = 2048;
	constexpr idx_t WORKERS = 4;
	constexpr idx_t ITERATIONS = 16;
	constexpr idx_t BATCH = 16;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, BLOCK_SIZE * CAPACITY);
	BlockAllocatorTestHelper retention(allocator);
	vector<std::thread> workers;
	for (idx_t i = 0; i < WORKERS; i++) {
		workers.emplace_back([&]() {
			for (idx_t batch = 0; batch < ITERATIONS; batch++) {
				retention.Add(BATCH, 1);
			}
		});
	}
	for (auto &worker : workers) {
		worker.join();
	}
	CHECK(retention.Target(1) == WORKERS * ITERATIONS * BATCH);
	workers.clear();
	for (idx_t i = 0; i < WORKERS; i++) {
		workers.emplace_back([&]() {
			for (idx_t batch = 0; batch < ITERATIONS; batch++) {
				retention.Reuse(BATCH, 1);
				retention.Add(BATCH, 1);
			}
		});
	}
	for (auto &worker : workers) {
		worker.join();
	}
	CHECK(retention.Target(1) == WORKERS * ITERATIONS * BATCH);
	retention.Reuse(CAPACITY, 1);
	CHECK(retention.Target(1) == 0);
}
#endif

namespace {
struct BlockAllocatorFallbackData : public PrivateAllocatorData {
	atomic<idx_t> allocation_count {0};

	static data_ptr_t Allocate(PrivateAllocatorData *private_data, idx_t size) {
		private_data->Cast<BlockAllocatorFallbackData>().allocation_count++;
		return Allocator::DefaultAllocate(private_data, size);
	}
};
} // namespace

#ifndef DUCKDB_NO_THREADS
TEST_CASE("BlockAllocator concurrent trimming preserves the cache target", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 256;
	constexpr idx_t TARGET_BLOCKS = 32;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, POOL_BLOCKS * BLOCK_SIZE);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BLOCK_COUNT; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		block[0] = 42;
		blocks.push_back(block);
	}
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
	allocator.ThreadFlush(false, 0, 1);
	CHECK(allocator.GetCachedMemory() == BLOCK_COUNT * BLOCK_SIZE);
	atomic<idx_t> ready {0};
	atomic<bool> start {false};
	vector<std::thread> workers;
	for (idx_t t = 0; t < 4; t++) {
		workers.emplace_back([&]() {
			ready++;
			while (!start) {
				std::this_thread::yield();
			}
			allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(),
			                             CacheTrimBudget::FixedHeadroom(TARGET_BLOCKS * BLOCK_SIZE));
		});
	}
	while (ready != workers.size()) {
		std::this_thread::yield();
	}
	start = true;
	for (auto &worker : workers) {
		worker.join();
	}
	CHECK(allocator.GetCachedMemory() == TARGET_BLOCKS * BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == TARGET_BLOCKS);
	allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
	CHECK(allocator.GetCachedMemory() == 0);
}

TEST_CASE("BlockAllocator accounts for cached backing through reuse and discard", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, BLOCK_SIZE);
	CHECK(allocator.GetCachedMemory() == 0);
	auto block = allocator.AllocateData(BLOCK_SIZE);
	block[0] = 42;
	CHECK(allocator.GetCachedMemory() == 0);
	allocator.FreeData(block, BLOCK_SIZE);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == 0);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	auto reused = allocator.AllocateData(BLOCK_SIZE);
	REQUIRE(reused == block);
	CHECK(reused[0] == 42);
	CHECK(allocator.GetCachedMemory() == 0);
	allocator.FreeData(reused, BLOCK_SIZE);
	allocator.ThreadFlush(false, 0, 1);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == 1);
	allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(BLOCK_SIZE));
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
	CHECK(allocator.GetCachedMemory() == 0);
}

TEST_CASE("BlockAllocator accounts for cached backing through thread exit", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t THREADS = 2;
	constexpr idx_t BLOCKS_PER_THREAD = 8;
	Allocator fallback;
	BlockAllocator allocator(fallback, BLOCK_SIZE, 64 * BLOCK_SIZE);
	mutex gate;
	std::condition_variable cv;
	idx_t ready = 0;
	bool release = false;
	vector<std::thread> workers;
	for (idx_t t = 0; t < THREADS; t++) {
		workers.emplace_back([&]() {
			vector<data_ptr_t> blocks;
			for (idx_t b = 0; b < BLOCKS_PER_THREAD; b++) {
				blocks.push_back(allocator.AllocateData(BLOCK_SIZE));
			}
			for (auto block : blocks) {
				allocator.FreeData(block, BLOCK_SIZE);
			}
			unique_lock<mutex> guard(gate);
			ready++;
			cv.notify_all();
			cv.wait(guard, [&]() { return release; });
		});
	}
	{
		unique_lock<mutex> guard(gate);
		CHECK(cv.wait_for(guard, std::chrono::seconds(10), [&]() { return ready == THREADS; }));
	}
	CHECK(allocator.GetCachedMemory() == THREADS * BLOCKS_PER_THREAD * BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == 0);
	allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
	CHECK(allocator.GetCachedMemory() == THREADS * BLOCKS_PER_THREAD * BLOCK_SIZE);
	{
		lock_guard<mutex> guard(gate);
		release = true;
	}
	cv.notify_all();
	for (auto &worker : workers) {
		worker.join();
	}
	CHECK(allocator.GetCachedMemory() == THREADS * BLOCKS_PER_THREAD * BLOCK_SIZE);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == THREADS * BLOCKS_PER_THREAD);
	allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(0));
	CHECK(allocator.GetCachedMemory() == 0);
}

TEST_CASE("BlockAllocator allocation preserves backing and does not wait for maintenance", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 256 + 255; // Keep at least 256 usable slots for bounded reclamation.
	auto private_data = make_uniq<BlockAllocatorFallbackData>();
	auto &fallback_data = *private_data;
	Allocator fallback(BlockAllocatorFallbackData::Allocate, Allocator::DefaultFree, Allocator::DefaultReallocate,
	                   std::move(private_data));
	BlockAllocator allocator(fallback, BLOCK_SIZE, BLOCK_SIZE * POOL_BLOCKS);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
	auto live = allocator.AllocateData(BLOCK_SIZE);
	live[0] = 84;
	live[BLOCK_SIZE - 1] = 84;
	vector<data_ptr_t> blocks;
	for (idx_t i = 1; i < BLOCK_COUNT; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		block[0] = 42;
		block[BLOCK_SIZE - 1] = 42;
		blocks.push_back(block);
	}
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
	BlockAllocatorTestHelper helper(allocator);
	SECTION("Allocation reuses expired backing without reclaiming it") {
		blocks.clear();
		BlockAllocatorTestHelper::Expire(allocator);
		blocks.push_back(allocator.AllocateData(BLOCK_SIZE));
		CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) > BLOCK_COUNT / 2);
		for (idx_t i = 2; i < BLOCK_COUNT; i++) {
			blocks.push_back(allocator.AllocateData(BLOCK_SIZE));
		}
		std::unordered_set<data_ptr_t> allocated {live};
		for (auto block : blocks) {
			CHECK(allocated.insert(block).second);
			CHECK(block[0] == 42);
			CHECK(block[BLOCK_SIZE - 1] == 42);
		}
		for (auto block : blocks) {
			allocator.FreeData(block, BLOCK_SIZE);
		}
	}
	SECTION("Batch transfers continue while maintenance holds its lock") {
		BlockAllocatorTestHelper::Expire(allocator);
		mutex gate;
		std::condition_variable cv;
		bool finished = false;
		bool preserved = true;
		bool progressed;
		std::thread worker;
		{
			annotated_lock_guard<annotated_mutex> maintenance_guard(helper.MaintenanceLock());
			worker = std::thread([&] {
				for (idx_t round = 0; round < 2; round++) {
					vector<data_ptr_t> reused;
					for (idx_t i = 1; i < BLOCK_COUNT; i++) {
						auto block = allocator.AllocateData(BLOCK_SIZE);
						preserved &= block[0] == 42 && block[BLOCK_SIZE - 1] == 42;
						reused.push_back(block);
					}
					for (auto block : reused) {
						allocator.FreeData(block, BLOCK_SIZE);
					}
				}
				lock_guard<mutex> guard(gate);
				finished = true;
				cv.notify_all();
			});
			unique_lock<mutex> guard(gate);
			progressed = cv.wait_for(guard, std::chrono::seconds(10), [&] { return finished; });
		}
		// Release maintenance before joining, including if a transfer blocked.
		worker.join();
		CHECK(progressed);
		CHECK(preserved);
		CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == BLOCK_COUNT - 1);
	}
	CHECK(live[0] == 84);
	CHECK(live[BLOCK_SIZE - 1] == 84);
	CHECK(fallback_data.allocation_count == 0);
	allocator.FreeData(live, BLOCK_SIZE);
}
#endif

#if defined(__APPLE__)
TEST_CASE("BlockAllocator marks reused macOS pages as live", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 33;
	constexpr idx_t POOL_SIZE = BLOCK_SIZE * POOL_BLOCKS;
	auto private_data = make_uniq<BlockAllocatorFallbackData>();
	auto &fallback_data = *private_data;
	Allocator fallback(BlockAllocatorFallbackData::Allocate, Allocator::DefaultFree, Allocator::DefaultReallocate,
	                   std::move(private_data));
	BlockAllocator allocator(fallback, BLOCK_SIZE, POOL_SIZE);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
	vector<data_ptr_t> blocks;
	for (idx_t iteration = 0; iteration < 2; iteration++) {
		const auto value = uint8_t(iteration + 1);
		for (idx_t i = 0; i < BLOCK_COUNT; i++) {
			auto block = allocator.AllocateData(BLOCK_SIZE);
			memset(block, value, BLOCK_SIZE);
			blocks.push_back(block);
		}
		for (auto block : blocks) {
			for (idx_t offset = 0; offset < BLOCK_SIZE; offset += vm_page_size) {
				int32_t disposition;
				int32_t reference_count;
				REQUIRE(mach_vm_page_query(mach_task_self(), reinterpret_cast<mach_vm_address_t>(block + offset),
				                           &disposition, &reference_count) == KERN_SUCCESS);
				CHECK((disposition & VM_PAGE_QUERY_PAGE_REUSABLE) == 0);
				CHECK(block[offset] == value);
			}
			allocator.FreeData(block, BLOCK_SIZE);
		}
		blocks.clear();
		allocator.FlushAll();
		CHECK(fallback_data.allocation_count == 0);
	}
}
#endif

TEST_CASE("BlockAllocator preserves cached blocks across allocator switches", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 4096;
	constexpr idx_t POOL_BLOCKS = 16;
	constexpr idx_t POOL_SIZE = BLOCK_SIZE * POOL_BLOCKS;

	auto private_data = make_uniq<BlockAllocatorFallbackData>();
	auto &fallback_data = *private_data;
	Allocator fallback(BlockAllocatorFallbackData::Allocate, Allocator::DefaultFree, Allocator::DefaultReallocate,
	                   std::move(private_data));
	BlockAllocator first(fallback, BLOCK_SIZE, POOL_SIZE);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(first);

	SECTION("Switch allocations and frees between live allocators") {
		BlockAllocator second(fallback, BLOCK_SIZE, POOL_SIZE);
		for (idx_t iteration = 0; iteration < 2; iteration++) {
			vector<data_ptr_t> first_blocks;
			vector<data_ptr_t> second_blocks;
			for (idx_t i = 0; i < BLOCK_COUNT; i++) {
				first_blocks.push_back(first.AllocateData(BLOCK_SIZE));
				second_blocks.push_back(second.AllocateData(BLOCK_SIZE));
				first_blocks.back()[0] = uint8_t(i + 1);
				second_blocks.back()[0] = uint8_t(i + BLOCK_COUNT + 1);
			}
			for (idx_t i = 0; i < BLOCK_COUNT; i++) {
				CHECK(first_blocks[i][0] == i + 1);
				CHECK(second_blocks[i][0] == i + BLOCK_COUNT + 1);
				first.FreeData(first_blocks[i], BLOCK_SIZE);
				second.FreeData(second_blocks[i], BLOCK_SIZE);
			}
			CHECK(fallback_data.allocation_count == 0);
		}
	}

	SECTION("Destroy another allocator while the first has cached blocks") {
		auto pointer = first.AllocateData(BLOCK_SIZE);
		first.FreeData(pointer, BLOCK_SIZE);
		{ BlockAllocator second(fallback, BLOCK_SIZE, POOL_SIZE); }
		vector<data_ptr_t> blocks;
		for (idx_t i = 0; i < BLOCK_COUNT; i++) {
			blocks.push_back(first.AllocateData(BLOCK_SIZE));
		}
		for (auto block : blocks) {
			first.FreeData(block, BLOCK_SIZE);
		}
		CHECK(fallback_data.allocation_count == 0);
	}
}

TEST_CASE("BlockAllocator reclaims only free blocks and preserves pool capacity", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 1103 + 255; // Room for every possible shard guard.
	constexpr idx_t POOL_SIZE = BLOCK_SIZE * POOL_BLOCKS;
	auto private_data = make_uniq<BlockAllocatorFallbackData>();
	auto &fallback_data = *private_data;
	Allocator fallback(BlockAllocatorFallbackData::Allocate, Allocator::DefaultFree, Allocator::DefaultReallocate,
	                   std::move(private_data));
	BlockAllocator allocator(fallback, BLOCK_SIZE, POOL_SIZE);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BLOCK_COUNT; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		block[0] = 42;
		block[BLOCK_SIZE - 1] = 42;
		blocks.push_back(block);
	}
	auto live_first = blocks[3];
	auto live_second = blocks[1030];
	for (auto block : blocks) {
		if (block != live_first && block != live_second) {
			allocator.FreeData(block, BLOCK_SIZE);
		}
	}

	allocator.ThreadFlush(false, 0, 1);
	CHECK(allocator.GetCachedMemory() == (BLOCK_COUNT - 2) * BLOCK_SIZE);
	BlockAllocatorTestHelper::FlushBytes(allocator, 0);
	BlockAllocatorTestHelper::FlushBytes(allocator, BLOCK_SIZE - 1);
	allocator.FlushForAllocation(BLOCK_SIZE - 1, CacheTrimBudget::FixedHeadroom(0));
	allocator.FlushForAllocation(POOL_SIZE, CacheTrimBudget::FixedHeadroom(POOL_SIZE));
	CHECK(allocator.GetCachedMemory() == (BLOCK_COUNT - 2) * BLOCK_SIZE);

	idx_t expected_reclaimed = 0;
	SECTION("Byte-limited flush rounds down to whole blocks") {
		expected_reclaimed = 17;
		BlockAllocatorTestHelper::FlushBytes(allocator, expected_reclaimed * BLOCK_SIZE + BLOCK_SIZE / 2);
	}
	SECTION("Allocation reclaims only backing exceeding headroom") {
		expected_reclaimed = 17;
		allocator.FlushForAllocation(
		    POOL_SIZE,
		    CacheTrimBudget::FixedHeadroom((BLOCK_COUNT - 2 - expected_reclaimed) * BLOCK_SIZE + BLOCK_SIZE / 2));
	}
	SECTION("Allocation reclamation is bounded by the requested size") {
		expected_reclaimed = 17;
		allocator.FlushForAllocation(expected_reclaimed * BLOCK_SIZE + BLOCK_SIZE / 2,
		                             CacheTrimBudget::FixedHeadroom(0));
	}
	SECTION("A target smaller than a block releases all free backing") {
		expected_reclaimed = BLOCK_COUNT - 2;
		allocator.FlushForAllocation(NumericLimits<idx_t>::Maximum(), CacheTrimBudget::FixedHeadroom(BLOCK_SIZE - 1));
	}
	SECTION("A complete flush spans reclamation batches") {
		expected_reclaimed = BLOCK_COUNT - 2;
		allocator.FlushAll();
	}
	SECTION("Discard does not consume partially decayed retention history") {
		BlockAllocatorTestHelper retention(allocator);
		retention.Add(BLOCK_COUNT - 2, 1);
		const auto target = retention.Target(1000);
		expected_reclaimed = BLOCK_COUNT - 2 - target;
		BlockAllocatorTestHelper::FlushBytes(allocator, expected_reclaimed * BLOCK_SIZE);
		CHECK(retention.Target(1000) == target);
		CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == target);
		CHECK(allocator.GetCachedMemory() == target * BLOCK_SIZE);
		allocator.FreeData(live_first, BLOCK_SIZE);
		allocator.FreeData(live_second, BLOCK_SIZE);
		return;
	}
	CHECK(allocator.GetCachedMemory() == (BLOCK_COUNT - 2 - expected_reclaimed) * BLOCK_SIZE);

	std::unordered_set<data_ptr_t> allocated {live_first, live_second};
	blocks.clear();
	idx_t reclaimed = 0;
	for (idx_t i = 0; i < BLOCK_COUNT - 2; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		CHECK(allocated.insert(block).second);
		if (block[0] == 0 && block[BLOCK_SIZE - 1] == 0) {
			reclaimed++;
		}
		blocks.push_back(block);
	}
#if defined(__linux__) || defined(_WIN32)
	CHECK(reclaimed == expected_reclaimed);
#else
	CHECK(reclaimed <= expected_reclaimed);
#endif
	CHECK(live_first[0] == 42);
	CHECK(live_first[BLOCK_SIZE - 1] == 42);
	CHECK(live_second[0] == 42);
	CHECK(live_second[BLOCK_SIZE - 1] == 42);
	CHECK(fallback_data.allocation_count == 0);
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
	allocator.FreeData(live_first, BLOCK_SIZE);
	allocator.FreeData(live_second, BLOCK_SIZE);
}

#ifndef DUCKDB_NO_THREADS

namespace {
class BlockAllocatorAsyncGate {
public:
	explicit BlockAllocatorAsyncGate(TaskScheduler &scheduler) : executor(scheduler, TaskSchedulerType::ASYNC) {
		executor.ScheduleTask(make_uniq<GateTask>(executor, *this));
	}
	~BlockAllocatorAsyncGate() {
		Release();
		executor.CancelAndDrain();
	}

	bool WaitUntilBlocked() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(10), [&]() { return blocked; });
	}
	void Release() {
		lock_guard<mutex> guard(lock);
		released = true;
		cv.notify_all();
	}

private:
	class GateTask : public BaseExecutorTask {
	public:
		GateTask(TaskExecutor &executor, BlockAllocatorAsyncGate &gate) : BaseExecutorTask(executor), gate(gate) {
		}
		void ExecuteTask() override {
			unique_lock<mutex> guard(gate.lock);
			gate.blocked = true;
			gate.cv.notify_all();
			gate.cv.wait(guard, [&]() { return gate.released; });
		}

	private:
		BlockAllocatorAsyncGate &gate;
	};

	TaskExecutor executor;
	mutex lock;
	std::condition_variable cv;
	bool blocked = false;
	bool released = false;
};
} // namespace

TEST_CASE("Allocation cache idle decay uses bounded tasks and preserves active size classes",
          "[api][allocation_cache][.]") {
	constexpr idx_t SIZE = 512 * 1024;
	constexpr idx_t COUNT = 40;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	config.block_allocator = make_uniq<BlockAllocator>(fallback, 256 * 1024, 0);
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	SECTION("The idle worker revisits a return after its last task") {
		auto pointer = allocator.AllocateData(SIZE);
		{
			BlockAllocatorAsyncGate gate(scheduler);
			REQUIRE(gate.WaitUntilBlocked());
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(650));
		allocator.FreeData(pointer, SIZE);
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
		while (allocator.GetCachedMemory() != 0 && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		CHECK(allocator.GetCachedMemory() == 0);
	}
	SECTION("Controlled execution bounds reclamation and protects refreshed size classes") {
		BlockAllocatorAsyncGate gate(scheduler);
		REQUIRE(gate.WaitUntilBlocked());

		vector<data_ptr_t> blocks;
		for (idx_t i = 0; i < COUNT; i++) {
			blocks.push_back(allocator.AllocateData(SIZE));
		}
		for (auto block : blocks) {
			allocator.FreeData(block, SIZE);
		}
		REQUIRE(allocator.GetCachedMemory() == COUNT * SIZE);
		allocator.ThreadIdle();
		CHECK(scheduler.GetNumberOfTasks() == 0);
		std::this_thread::sleep_for(std::chrono::milliseconds(1100));
		allocator.ThreadIdle();
		REQUIRE(scheduler.GetNumberOfTasks() == 1);
		atomic<bool> execute {true};
		REQUIRE(scheduler.ExecuteTasks(&execute, 1) == 1);
		const auto remaining = allocator.GetCachedMemory();
		CHECK(remaining > 0);
		CHECK(remaining < COUNT * SIZE);
		REQUIRE(scheduler.GetNumberOfTasks() == 1);
		SECTION("Continuations drain expired backing") {
			CHECK(scheduler.ExecuteTasks(&execute, COUNT) > 0);
			CHECK(allocator.GetCachedMemory() == 0);
		}
		SECTION("A new return keeps its size class available") {
			auto pointer = allocator.AllocateData(SIZE);
			allocator.FreeData(pointer, SIZE);
			const auto refreshed = allocator.GetCachedMemory();
			CHECK(scheduler.ExecuteTasks(&execute, COUNT) == 1);
			CHECK(allocator.GetCachedMemory() == refreshed);
			allocator.FlushAll();
		}
		CHECK(scheduler.GetNumberOfTasks() == 0);
		CHECK(live_bytes.load() == 0);
	}
}

TEST_CASE("BlockAllocator coalesces idle requests and yields between bounded async tasks", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 257;
	constexpr idx_t POOL_SIZE = BLOCK_SIZE * POOL_BLOCKS;
	Allocator fallback;
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, POOL_SIZE);
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	BlockAllocatorAsyncGate gate(scheduler);
	REQUIRE(gate.WaitUntilBlocked());

	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BLOCK_COUNT; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		block[0] = 42;
		block[BLOCK_SIZE - 1] = 42;
		blocks.push_back(block);
	}
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
	blocks.clear();
	auto other_producer = scheduler.CreateProducer();
	BlockAllocatorTestHelper::Expire(allocator);
	allocator.ThreadExit();
	CHECK(scheduler.GetNumberOfTasks() == 0);
	for (idx_t i = 0; i < 4; i++) {
		allocator.ThreadIdle();
	}
	CHECK(scheduler.GetNumberOfTasks() == 1);
	scheduler.RelaunchThreads();
	allocator.ThreadIdle();
	CHECK(scheduler.GetNumberOfTasks() == 1);
	atomic<bool> execute {true};
	REQUIRE(scheduler.ExecuteTasks(&execute, 1) == 1);
	CHECK(scheduler.GetNumberOfTasks() == 1);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) > 0);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) < BLOCK_COUNT);

	SECTION("One task leaves warm blocks available for reuse") {
		idx_t reclaimed = 0;
		for (idx_t i = 0; i < BLOCK_COUNT; i++) {
			auto block = allocator.AllocateData(BLOCK_SIZE);
			if (block[0] == 0 && block[BLOCK_SIZE - 1] == 0) {
				reclaimed++;
			}
			blocks.push_back(block);
		}
#if defined(__linux__) || defined(_WIN32)
		CHECK(reclaimed > 0);
#endif
		CHECK(reclaimed < BLOCK_COUNT);
		// The continuation must not discard blocks that have since been allocated.
		for (auto block : blocks) {
			block[0] = 84;
		}
		CHECK(scheduler.ExecuteTasks(&execute, BLOCK_COUNT) == 1);
		for (auto block : blocks) {
			CHECK(block[0] == 84);
		}
	}
	SECTION("Continuations finish the backlog without another idle request") {
		CHECK(scheduler.ExecuteTasks(&execute, BLOCK_COUNT) > 0);
		CHECK(scheduler.GetNumberOfTasks() == 0);
		CHECK(BlockAllocatorTestHelper::Drained(allocator));
	}
	SECTION("A fresh burst limits the stale continuation budget") {
		for (idx_t i = 0; i < BLOCK_COUNT; i++) {
			auto block = allocator.AllocateData(BLOCK_SIZE);
			block[0] = 84;
			blocks.push_back(block);
		}
		for (auto block : blocks) {
			allocator.FreeData(block, BLOCK_SIZE);
		}
		blocks.clear();
		allocator.ThreadFlush(false, 0, 1);
		CHECK(scheduler.ExecuteTasks(&execute, BLOCK_COUNT) > 0);
		CHECK(scheduler.GetNumberOfTasks() == 0);
		const auto retained = BlockAllocatorTestHelper::RetainedBlocks(allocator);
		REQUIRE(retained > 0);
		CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) >= retained);
	}
	SECTION("Pending work stops the continuation chain") {
		class OtherTask : public Task {
		public:
			explicit OtherTask(bool &executed) : executed(executed) {
			}
			TaskExecutionResult Execute(TaskExecutionMode) override {
				executed = true;
				return TaskExecutionResult::TASK_FINISHED;
			}

		private:
			bool &executed;
		};
		bool executed = false;
		scheduler.ScheduleTask(*other_producer, make_shared_ptr<OtherTask>(executed), TaskSchedulerType::ASYNC);
		// Either queue order is valid; at most the current drain precedes other work.
		CHECK(scheduler.ExecuteTasks(&execute, 2) == 2);
		CHECK(executed);
		// After contention, an idle request can resume any deferred reclamation.
		allocator.ThreadIdle();
		scheduler.ExecuteTasks(&execute, BLOCK_COUNT);
		CHECK(scheduler.GetNumberOfTasks() == 0);
	}
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
}

TEST_CASE("BlockAllocator queued reclamation survives worker reconfiguration and shutdown", "[api][block_allocator]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE,
	                                                   128 * DEFAULT_BLOCK_ALLOC_SIZE);
	auto db = make_uniq<DuckDB>(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db->instance);
	auto &scheduler = TaskScheduler::GetScheduler(*db->instance);
	{
		BlockAllocatorAsyncGate gate(scheduler);
		REQUIRE(gate.WaitUntilBlocked());
		vector<data_ptr_t> blocks;
		for (idx_t i = 0; i < BlockAllocatorTestHelper::UsableBlocks(allocator); i++) {
			blocks.push_back(allocator.AllocateData(DEFAULT_BLOCK_ALLOC_SIZE));
		}
		for (auto block : blocks) {
			allocator.FreeData(block, DEFAULT_BLOCK_ALLOC_SIZE);
		}
		BlockAllocatorTestHelper::Expire(allocator);
		allocator.ThreadIdle();
		CHECK(scheduler.GetNumberOfTasks() == 1);
		gate.Release();
		SECTION("Queued work remains executable after removing the worker") {
			scheduler.SetAsyncThreads(0);
			scheduler.RelaunchThreads();
			CHECK(scheduler.NumberOfAsyncThreads() == 0);
			atomic<bool> execute {true};
			scheduler.ExecuteTasks(&execute, 128);
			allocator.ThreadIdle();
			CHECK(BlockAllocatorTestHelper::Drained(allocator));
			scheduler.SetAsyncThreads(1);
			scheduler.RelaunchThreads();
			CHECK(scheduler.NumberOfAsyncThreads() == 1);
		}
		SECTION("Shutdown can race with the released reclamation work") {
		}
	}
	CHECK_NOTHROW(db.reset());
}

TEST_CASE("BlockAllocator idle workers wait for fresh backing to expire", "[api][block_allocator][.]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE,
	                                                   128 * DEFAULT_BLOCK_ALLOC_SIZE);
	SECTION("A regular worker performs synchronous idle maintenance") {
	}
	SECTION("An async worker performs bounded idle maintenance") {
		Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
		Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	}
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	BlockAllocatorAsyncGate gate(scheduler);
	REQUIRE(gate.WaitUntilBlocked());
	auto activity = make_uniq<BlockAllocatorQueryActivity>(allocator);
	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BlockAllocatorTestHelper::UsableBlocks(allocator); i++) {
		auto block = allocator.AllocateData(DEFAULT_BLOCK_ALLOC_SIZE);
		block[0] = 42;
		blocks.push_back(block);
	}
	for (auto block : blocks) {
		allocator.FreeData(block, DEFAULT_BLOCK_ALLOC_SIZE);
	}
	allocator.ThreadFlush(false, 0, 1);
	CHECK(scheduler.GetNumberOfTasks() == 0);
	CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == BlockAllocatorTestHelper::UsableBlocks(allocator));
	gate.Release();
	std::this_thread::sleep_for(std::chrono::milliseconds(1500));
	CHECK_FALSE(BlockAllocatorTestHelper::Drained(allocator));
	activity.reset();
	BlockAllocatorTestHelper::SetQueryEndTime(allocator);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (!BlockAllocatorTestHelper::Drained(allocator) && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
	CHECK(BlockAllocatorTestHelper::Drained(allocator));
	allocator.ThreadIdle();
	CHECK(scheduler.GetNumberOfTasks() == 0);
}

TEST_CASE("BlockAllocator idle workers reclaim late returns", "[api][block_allocator][.]") {
	if (sizeof(void *) != 8) {
		return;
	}
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(2));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE,
	                                                   128 * DEFAULT_BLOCK_ALLOC_SIZE);
	SECTION("A regular worker revisits an empty cache") {
	}
	SECTION("An async worker revisits an empty cache") {
		Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
		Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	}
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	auto block = allocator.AllocateData(DEFAULT_BLOCK_ALLOC_SIZE);
	REQUIRE(BlockAllocatorTestHelper::IsInPool(allocator, block));
	block[0] = 42;
	allocator.ThreadExit();
	{
		BlockAllocatorAsyncGate gate(TaskScheduler::GetScheduler(*db.instance));
		REQUIRE(gate.WaitUntilBlocked());
	}
	REQUIRE(allocator.GetCachedMemory() == 0);
	// Let the worker finish its initial idle maintenance while no backing is reclaimable.
	std::this_thread::sleep_for(std::chrono::seconds(3));
	std::thread freer([&] { allocator.FreeData(block, DEFAULT_BLOCK_ALLOC_SIZE); });
	freer.join();
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (allocator.GetCachedMemory() != 0 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
	CHECK(allocator.GetCachedMemory() == 0);
}

#endif

#if defined(__linux__)
TEST_CASE("BlockAllocator preserves failed discards without spinning and can retry", "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 16;
	constexpr idx_t POOL_SIZE = BLOCK_SIZE * POOL_BLOCKS;
	Allocator fallback;
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
#ifndef DUCKDB_NO_THREADS
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
#endif
	config.block_allocator = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, POOL_SIZE);
	DuckDB db(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db.instance);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
#ifndef DUCKDB_NO_THREADS
	auto &scheduler = TaskScheduler::GetScheduler(*db.instance);
	BlockAllocatorAsyncGate gate(scheduler);
	REQUIRE(gate.WaitUntilBlocked());
#endif
	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BLOCK_COUNT; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		REQUIRE(BlockAllocatorTestHelper::IsInPool(allocator, block));
		memset(block, 42, BLOCK_SIZE);
		blocks.push_back(block);
	}
	std::sort(blocks.begin(), blocks.end());
	auto live_first = blocks[BLOCK_COUNT / 4];
	auto live_second = blocks[3 * BLOCK_COUNT / 4];
	auto locked = blocks[BLOCK_COUNT / 2];
	// Linux rejects MADV_DONTNEED for locked pages, leaving the mapping accessible.
	// Sanitizers replace mlock/munlock with no-ops, so call the kernel directly.
	if (syscall(SYS_mlock, locked, 1) != 0) {
		WARN("Cannot lock a page to exercise discard failure");
		for (auto block : blocks) {
			allocator.FreeData(block, BLOCK_SIZE);
		}
		return;
	}
	for (auto block : blocks) {
		if (block != live_first && block != live_second) {
			allocator.FreeData(block, BLOCK_SIZE);
		}
	}
	STATIC_REQUIRE(noexcept(allocator.FlushAll()));
	CHECK(allocator.GetCachedMemory() == (BLOCK_COUNT - 2) * BLOCK_SIZE);
	CHECK_NOTHROW(BlockAllocatorTestHelper::FlushBytes(allocator, POOL_SIZE));
	// The first contiguous range succeeds; rotation can also reclaim other shards on retry.
	const auto after_first = allocator.GetCachedMemory();
	CHECK(after_first >= BLOCK_SIZE);
	CHECK(after_first <= (BLOCK_COUNT - 2 - BLOCK_COUNT / 4) * BLOCK_SIZE);
	CHECK(after_first == BlockAllocatorTestHelper::FreeBlocks(allocator) * BLOCK_SIZE);
	CHECK_NOTHROW(allocator.FlushAll());
	const auto after_retry = allocator.GetCachedMemory();
	CHECK(after_retry >= BLOCK_SIZE);
	CHECK(after_retry <= after_first);
	CHECK(after_retry == BlockAllocatorTestHelper::FreeBlocks(allocator) * BLOCK_SIZE);
#ifndef DUCKDB_NO_THREADS
	BlockAllocatorTestHelper::Expire(allocator);
	allocator.ThreadIdle();
	atomic<bool> execute {true};
	CHECK(scheduler.ExecuteTasks(&execute, 32) == 1);
	CHECK(scheduler.GetNumberOfTasks() == 0);
	CHECK(allocator.GetCachedMemory() == after_retry);
	CHECK(allocator.GetCachedMemory() == BlockAllocatorTestHelper::FreeBlocks(allocator) * BLOCK_SIZE);
	CHECK(locked[0] == 42);
#endif
	CHECK(syscall(SYS_munlock, locked, 1) == 0);
#ifndef DUCKDB_NO_THREADS
	allocator.ThreadIdle();
	CHECK(scheduler.ExecuteTasks(&execute, 32) == 1);
	CHECK(scheduler.GetNumberOfTasks() == 0);
#else
	allocator.FlushAll();
#endif
	CHECK(allocator.GetCachedMemory() == 0);
	std::unordered_set<data_ptr_t> allocated {live_first, live_second};
	blocks.clear();
	for (idx_t i = 0; i < BLOCK_COUNT - 2; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		CHECK(BlockAllocatorTestHelper::IsInPool(allocator, block));
		CHECK(allocated.insert(block).second);
		CHECK(block[0] == 0);
		CHECK(block[BLOCK_SIZE - 1] == 0);
		blocks.push_back(block);
	}
	CHECK(live_first[0] == 42);
	CHECK(live_second[0] == 42);
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
	allocator.FreeData(live_first, BLOCK_SIZE);
	allocator.FreeData(live_second, BLOCK_SIZE);
}

//! The process's locked memory (VmLck) in KiB
static idx_t LockedMemoryKiB() {
	std::ifstream status("/proc/self/status");
	std::string line;
	while (std::getline(status, line)) {
		unsigned long long locked;
		if (std::sscanf(line.c_str(), "VmLck: %llu kB", &locked) == 1) {
			return idx_t(locked);
		}
	}
	FAIL("VmLck missing from /proc/self/status");
	return 0;
}

TEST_CASE("BlockAllocator database shutdown unmaps locked pool pages", "[api][block_allocator]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	config.options.enable_block_allocator = true;
	config.block_allocator = make_uniq<BlockAllocator>(Allocator::DefaultAllocator(), DEFAULT_BLOCK_ALLOC_SIZE,
	                                                   4 * DEFAULT_BLOCK_ALLOC_SIZE);
	auto db = make_uniq<DuckDB>(nullptr, &config);
	auto &allocator = BlockAllocator::Get(*db->instance);
	auto block = allocator.AllocateData(DEFAULT_BLOCK_ALLOC_SIZE);
	block[0] = 42;
	const auto locked_before = LockedMemoryKiB();
	if (syscall(SYS_mlock, block, 1) != 0) {
		WARN("Cannot lock a page to exercise unmapping during shutdown");
		allocator.FreeData(block, DEFAULT_BLOCK_ALLOC_SIZE);
		return;
	}
	CHECK(LockedMemoryKiB() > locked_before);
	allocator.FreeData(block, DEFAULT_BLOCK_ALLOC_SIZE);
	// Unmapping the pool releases the lock; the address itself may be reused by a later mapping (e.g. ASan's)
	CHECK_NOTHROW(db.reset());
	CHECK(LockedMemoryKiB() == locked_before);
}
#endif
#endif

#ifndef DUCKDB_NO_THREADS
TEST_CASE("BlockAllocator destruction is safe before thread exit and during allocator switching",
          "[api][block_allocator]") {
	constexpr idx_t BLOCK_SIZE = 4096;
	constexpr idx_t POOL_SIZE = BLOCK_SIZE * 16;
	const bool switch_concurrently = GENERATE(false, true);
	Allocator fallback;
	BlockAllocator next(fallback, BLOCK_SIZE, POOL_SIZE);
	for (idx_t iteration = 0; iteration < 8; iteration++) {
		auto previous = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, POOL_SIZE);
		atomic<bool> ready {false};
		atomic<bool> proceed {false};
		std::thread worker([&] {
			auto pointer = previous->AllocateData(BLOCK_SIZE);
			previous->FreeData(pointer, BLOCK_SIZE);
			ready = true;
			while (!proceed.load()) {
				std::this_thread::yield();
			}
			if (switch_concurrently) {
				pointer = next.AllocateData(BLOCK_SIZE);
				next.FreeData(pointer, BLOCK_SIZE);
			}
		});
		while (!ready.load()) {
			std::this_thread::yield();
		}
		if (switch_concurrently) {
			proceed = true;
			previous.reset();
		} else {
			previous.reset();
			proceed = true;
		}
		worker.join();
	}
}
#endif

TEST_CASE("Active pool reuse preserves cached allocation classes until flush", "[api][allocation_cache][.]") {
	if (sizeof(void *) != 8) {
		return;
	}
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 32;
	constexpr idx_t OLD_SIZE = 512 * 1024;
	constexpr idx_t FRESH_SIZE = 1024 * 1024;
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	BlockAllocator allocator(fallback, BLOCK_SIZE, POOL_BLOCKS * BLOCK_SIZE);
	const auto BLOCK_COUNT = BlockAllocatorTestHelper::UsableBlocks(allocator);
	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BLOCK_COUNT; i++) {
		auto block = allocator.AllocateData(BLOCK_SIZE);
		block[0] = 42;
		blocks.push_back(block);
	}
	for (auto block : blocks) {
		allocator.FreeData(block, BLOCK_SIZE);
	}
	allocator.ThreadFlush(false, 0, 1);
	blocks.clear();
	for (idx_t i = 0; i < 4; i++) {
		blocks.push_back(allocator.AllocateData(OLD_SIZE));
	}
	for (auto block : blocks) {
		allocator.FreeData(block, OLD_SIZE);
	}
	REQUIRE(live_bytes.load() == 4 * OLD_SIZE);
	std::this_thread::sleep_for(std::chrono::milliseconds(1100));
	auto fresh = allocator.AllocateData(FRESH_SIZE);
	allocator.FreeData(fresh, FRESH_SIZE);
	REQUIRE(live_bytes.load() == 4 * OLD_SIZE + FRESH_SIZE);
	auto reused = allocator.AllocateData(BLOCK_SIZE);
	CHECK(reused[0] == 42);
	CHECK(live_bytes.load() == 4 * OLD_SIZE + FRESH_SIZE);
	allocator.FreeData(reused, BLOCK_SIZE);
	allocator.FlushAll();
	CHECK(live_bytes.load() == 0);
}

#if INTPTR_MAX == INT64_MAX && !defined(DUCKDB_NO_THREADS)
TEST_CASE("BlockAllocator charges blocks returned by a free-only thread",
          "[api][block_allocator][allocator_locality]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	Allocator fallback;
	auto owned = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, BLOCK_SIZE);
	auto &allocator = *owned;
	auto pointer = allocator.AllocateData(BLOCK_SIZE);
	allocator.ThreadExit();
	std::thread freer([&] { allocator.FreeData(pointer, BLOCK_SIZE); });
	freer.join();
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	auto reused = allocator.AllocateData(BLOCK_SIZE);
	CHECK(reused == pointer);
	CHECK(allocator.GetCachedMemory() == 0);
	allocator.FreeData(reused, BLOCK_SIZE);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
}
#endif

#if defined(__linux__) && INTPTR_MAX == INT64_MAX && !defined(DUCKDB_NO_THREADS)
TEST_CASE("BlockAllocator prefers local touched backing after mixed frees",
          "[api][block_allocator][allocator_locality]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	const bool foreign_last = GENERATE(false, true);
	Allocator fallback;
	auto owned = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, 257 * BLOCK_SIZE);
	auto &allocator = *owned;
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	if (cpus.empty() || !affinity.Pin(cpus.front())) {
		return;
	}
	const auto first_shard = BlockAllocatorTestHelper::LocalShard(allocator);
	idx_t other_cpu = cpus.front();
	for (auto cpu : cpus) {
		if (affinity.Pin(cpu) && BlockAllocatorTestHelper::LocalShard(allocator) != first_shard) {
			other_cpu = cpu;
			break;
		}
	}
	if (other_cpu == cpus.front()) {
		return;
	}
	REQUIRE(affinity.Pin(cpus.front()));
	auto local = allocator.AllocateData(BLOCK_SIZE);
	local[0] = 42;
	data_ptr_t foreign = nullptr;
	std::thread worker([&] {
		if (affinity.Pin(other_cpu)) {
			foreign = allocator.AllocateData(BLOCK_SIZE);
		}
	});
	worker.join();
	REQUIRE(foreign);
	allocator.FreeData(foreign_last ? local : foreign, BLOCK_SIZE);
	allocator.FreeData(foreign_last ? foreign : local, BLOCK_SIZE);
	auto reused = allocator.AllocateData(BLOCK_SIZE);
	CHECK(reused == local);
	CHECK(reused[0] == 42);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	allocator.FreeData(reused, BLOCK_SIZE);
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
}

TEST_CASE("BlockAllocator peer reuse preserves cached allocation classes",
          "[api][block_allocator][allocator_locality][.]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 257;
	constexpr idx_t OLD_SIZE = 512 * 1024;
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	if (cpus.empty() || !affinity.Pin(cpus.front()) || std::thread::hardware_concurrency() <= 4) {
		return;
	}
	atomic<idx_t> live_bytes {0};
	Allocator fallback(CacheTestAllocate, CacheTestFree, CacheTestReallocate,
	                   make_uniq<AllocationCacheTestData>(live_bytes));
	auto owned = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, POOL_BLOCKS * BLOCK_SIZE);
	auto &allocator = *owned;
	const auto BLOCKS = BlockAllocatorTestHelper::UsableBlocks(allocator);
	vector<data_ptr_t> blocks;
	for (idx_t i = 0; i < BLOCKS; i++) {
		auto pointer = allocator.AllocateData(BLOCK_SIZE);
		REQUIRE(BlockAllocatorTestHelper::IsInPool(allocator, pointer));
		blocks.push_back(pointer);
	}
	// Local capacity is still live: the only reusable block came from a peer range.
	auto peer = blocks.back();
	blocks.pop_back();
	allocator.FreeData(peer, BLOCK_SIZE);
	allocator.ThreadExit();
	// Seed the fallback cache even if this host has a mapped size class for OLD_SIZE.
	allocator.SetEnabled(false);
	auto old = allocator.AllocateData(OLD_SIZE);
	allocator.SetEnabled(true);
	allocator.FreeData(old, OLD_SIZE);
	REQUIRE(live_bytes.load() == OLD_SIZE);
	std::this_thread::sleep_for(std::chrono::milliseconds(1100));
	auto reused = allocator.AllocateData(BLOCK_SIZE);
	CHECK(reused == peer);
	CHECK(live_bytes.load() == OLD_SIZE);
	allocator.FreeData(reused, BLOCK_SIZE);
	for (auto pointer : blocks) {
		allocator.FreeData(pointer, BLOCK_SIZE);
	}
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
}

TEST_CASE("BlockAllocator migration and foreign frees preserve the original home",
          "[api][block_allocator][allocator_locality]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	Allocator fallback;
	auto owned = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, 257 * BLOCK_SIZE);
	auto &allocator = *owned;
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	if (cpus.empty() || !affinity.Pin(cpus.front())) {
		return;
	}
	const auto first_shard = BlockAllocatorTestHelper::LocalShard(allocator);
	idx_t other_cpu = cpus.front();
	for (auto cpu : cpus) {
		if (affinity.Pin(cpu) && BlockAllocatorTestHelper::LocalShard(allocator) != first_shard) {
			other_cpu = cpu;
			break;
		}
	}
	if (other_cpu == cpus.front()) {
		return;
	}
	REQUIRE(affinity.Pin(cpus.front()));
	auto first = allocator.AllocateData(BLOCK_SIZE);
	allocator.FreeData(first, BLOCK_SIZE);
	REQUIRE(affinity.Pin(other_cpu));
	auto other = allocator.AllocateData(BLOCK_SIZE);
	CHECK(other != first);
	CHECK(allocator.GetCachedMemory() == BLOCK_SIZE);
	std::thread freer([&] { allocator.FreeData(other, BLOCK_SIZE); });
	freer.join();
	CHECK(allocator.GetCachedMemory() == 2 * BLOCK_SIZE);
	REQUIRE(affinity.Pin(cpus.front()));
	auto first_reused = allocator.AllocateData(BLOCK_SIZE);
	CHECK(first_reused == first);
	REQUIRE(affinity.Pin(other_cpu));
	auto other_reused = allocator.AllocateData(BLOCK_SIZE);
	CHECK(other_reused == other);
	CHECK(allocator.GetCachedMemory() == 0);
	allocator.FreeData(first_reused, BLOCK_SIZE);
	allocator.FreeData(other_reused, BLOCK_SIZE);
	allocator.FlushAll();
	CHECK(allocator.GetCachedMemory() == 0);
}

TEST_CASE("BlockAllocator can borrow the whole pool and reclaim all ranges",
          "[api][block_allocator][allocator_locality]") {
	constexpr idx_t BLOCK_SIZE = 65536;
	constexpr idx_t POOL_BLOCKS = 257;
	Allocator fallback;
	auto owned = make_uniq<BlockAllocator>(fallback, BLOCK_SIZE, POOL_BLOCKS * BLOCK_SIZE);
	auto &allocator = *owned;
	const auto BLOCKS = BlockAllocatorTestHelper::UsableBlocks(allocator);
	AllocationCacheTestAffinity affinity;
	const auto cpus = affinity.CPUs();
	if (!cpus.empty()) {
		REQUIRE(affinity.Pin(cpus.front()));
	}
	for (idx_t round = 0; round < 3; round++) {
		vector<data_ptr_t> blocks;
		std::unordered_set<data_ptr_t> unique;
		for (idx_t i = 0; i < BLOCKS; i++) {
			auto pointer = allocator.AllocateData(BLOCK_SIZE);
			REQUIRE(BlockAllocatorTestHelper::IsInPool(allocator, pointer));
			CHECK(reinterpret_cast<uintptr_t>(pointer) % 4096 == 0);
			CHECK(unique.insert(pointer).second);
			pointer[0] = 42;
			blocks.push_back(pointer);
		}
		auto overflow = allocator.AllocateData(BLOCK_SIZE);
		CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, overflow));
		allocator.FreeData(overflow, BLOCK_SIZE);
		for (auto pointer : blocks) {
			allocator.FreeData(pointer, BLOCK_SIZE);
		}
		CHECK(allocator.GetCachedMemory() == BLOCKS * BLOCK_SIZE);
		allocator.FlushAll();
		CHECK(allocator.GetCachedMemory() == 0);
		CHECK(BlockAllocatorTestHelper::FreeBlocks(allocator) == 0);
	}
}
#endif

#if (defined(__linux__) || defined(__APPLE__) || defined(_WIN32)) && INTPTR_MAX == INT64_MAX
TEST_CASE("BlockAllocator guard slots separate writable shard mappings", "[api][block_allocator][allocator_locality]") {
	const auto block_size = GENERATE(idx_t(16384), idx_t(32768), idx_t(65536), idx_t(262144));
	// Prime-sized pools also exercise a partial final shard.
	const auto slots = GENERATE(idx_t(1), idx_t(2), idx_t(257), idx_t(513));
	const auto requested_shards = GENERATE(idx_t(1), idx_t(2), idx_t(4));
	Allocator fallback;
	auto allocator =
	    BlockAllocatorTestHelper::CreateWithShards(fallback, block_size, slots * block_size, requested_shards);
	const auto stride = (slots + requested_shards - 1) / requested_shards;
	const auto shards = (slots + stride - 1) / stride;
	const idx_t expected_guards = stride > 1 && block_size >= 65536 ? shards - 1 : 0;
	CHECK(allocator.GetPoolShardCount() == shards);
	CHECK(BlockAllocatorTestHelper::GuardBlocks(allocator) == expected_guards);
	REQUIRE(BlockAllocatorTestHelper::UsableBlocks(allocator) == slots - expected_guards);
	vector<data_ptr_t> blocks;
	std::unordered_set<data_ptr_t> allocated;
	for (idx_t i = 0; i < slots - expected_guards; i++) {
		auto pointer = allocator.AllocateData(block_size);
		REQUIRE(BlockAllocatorTestHelper::IsInPool(allocator, pointer));
		REQUIRE(allocated.insert(pointer).second);
		pointer[0] = pointer[block_size - 1] = 42;
		blocks.push_back(pointer);
	}
	auto overflow = allocator.AllocateData(block_size);
	CHECK_FALSE(BlockAllocatorTestHelper::IsInPool(allocator, overflow));
	allocator.FreeData(overflow, block_size);
#if defined(__linux__)
	struct Mapping {
		uintptr_t start, end;
		std::string permissions;
	};
	vector<Mapping> mappings;
	std::ifstream maps("/proc/self/maps");
	REQUIRE(maps.good());
	std::string line;
	while (std::getline(maps, line)) {
		unsigned long long start, end;
		char permissions[5];
		if (std::sscanf(line.c_str(), "%llx-%llx %4s", &start, &end, permissions) == 3) {
			mappings.push_back({uintptr_t(start), uintptr_t(end), permissions});
		}
	}
#endif
	for (idx_t i = 0; i < slots; i++) {
		auto pointer = BlockAllocatorTestHelper::Slot(allocator, i);
		const bool guard = i / stride < expected_guards && (i + 1) % stride == 0;
		CHECK(allocated.count(pointer) == (guard ? 0 : 1));
		for (auto offset : {idx_t(0), block_size - 1}) {
			auto home = allocator.GetAllocationShard(pointer + offset);
			REQUIRE(home.IsValid() == !guard);
			if (!guard) {
				CHECK(home.GetIndex() == i / stride);
			}
		}
		const auto address = reinterpret_cast<uintptr_t>(pointer);
#if defined(__linux__)
		bool found = false;
		for (auto &mapping : mappings) {
			if (address < mapping.start || address >= mapping.end) {
				continue;
			}
			found = true;
			CHECK(mapping.end >= address + block_size);
			CHECK(mapping.permissions == (guard ? "---p" : "rw-p"));
			if (guard) {
				CHECK(mapping.start == address);
				CHECK(mapping.end == address + block_size);
			}
			break;
		}
		CHECK(found);
#elif defined(_WIN32)
		MEMORY_BASIC_INFORMATION info;
		REQUIRE(VirtualQuery(pointer, &info, sizeof(info)) != 0);
		CHECK(uintptr_t(info.BaseAddress) + info.RegionSize >= address + block_size);
		CHECK(info.State == (guard ? MEM_RESERVE : MEM_COMMIT));
		if (guard) {
			CHECK(uintptr_t(info.BaseAddress) == address);
			CHECK(info.RegionSize == block_size);
		} else {
			CHECK(info.Protect == PAGE_READWRITE);
		}
#elif defined(__APPLE__)
		mach_vm_address_t region_address = address;
		mach_vm_size_t region_size = 0;
		vm_region_basic_info_data_64_t info;
		mach_msg_type_number_t info_count = VM_REGION_BASIC_INFO_COUNT_64;
		mach_port_t object = MACH_PORT_NULL;
		REQUIRE(mach_vm_region(mach_task_self(), &region_address, &region_size, VM_REGION_BASIC_INFO_64,
		                       reinterpret_cast<vm_region_info_t>(&info), &info_count, &object) == KERN_SUCCESS);
		if (object != MACH_PORT_NULL) {
			mach_port_deallocate(mach_task_self(), object);
		}
		CHECK(region_address <= address);
		CHECK(region_address + region_size >= address + block_size);
		CHECK(info.protection == (guard ? VM_PROT_NONE : VM_PROT_READ | VM_PROT_WRITE));
		if (guard) {
			CHECK(region_address == address);
			CHECK(region_size == block_size);
		}
#endif
	}
	for (auto pointer : blocks) {
		allocator.FreeData(pointer, block_size);
	}
	allocator.FlushAll();
	if (block_size >= 65536) {
		CHECK(allocator.GetCachedMemory() == 0);
	}
	for (idx_t i = 0; i < slots - expected_guards; i++) {
		auto pointer = allocator.AllocateData(block_size);
		REQUIRE(allocated.erase(pointer) == 1);
#if !defined(__APPLE__)
		if (block_size >= 65536) {
			CHECK(pointer[0] == 0);
			CHECK(pointer[block_size - 1] == 0);
		}
#endif
		blocks[i] = pointer;
	}
	CHECK(allocated.empty());
	for (auto pointer : blocks) {
		allocator.FreeData(pointer, block_size);
	}
}

TEST_CASE("Native scan affinity routes jobs by distinct loaded pool blocks", "[api][block_allocator][storage]") {
	DuckDB db(nullptr);
	Connection con(db);
	Allocator fallback;
	const idx_t block_size = 65536;
	auto allocator = BlockAllocatorTestHelper::CreateWithShards(fallback, block_size, 16 * block_size, 2);
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
	auto &block_manager = buffer_manager.GetTemporaryBlockManager();
	vector<vector<shared_ptr<BlockHandle>>> shards(2);
	shared_ptr<BlockHandle> outside_pool;
	block_id_t next_id = MAXIMUM_BLOCK;
	const auto pool_blocks = BlockAllocatorTestHelper::UsableBlocks(allocator);
	for (idx_t i = 0; i <= pool_blocks; i++) {
		auto buffer = make_uniq<FileBuffer>(allocator, FileBufferType::BLOCK, block_size - 8, 8);
		auto shard = allocator.GetAllocationShard(buffer->InternalBuffer());
		TempBufferPoolReservation reservation(MemoryTag::BASE_TABLE, buffer_manager.GetBufferPool(), block_size);
		auto block = make_shared_ptr<BlockHandle>(block_manager, next_id++, MemoryTag::BASE_TABLE, std::move(buffer),
		                                          DestroyBufferUpon::BLOCK, block_size, std::move(reservation));
		if (i < pool_blocks) {
			REQUIRE(shard.IsValid());
			REQUIRE(shard.GetIndex() < shards.size());
			shards[shard.GetIndex()].push_back(std::move(block));
		} else {
			REQUIRE_FALSE(shard.IsValid());
			outside_pool = std::move(block);
		}
	}
	REQUIRE(shards[0].size() >= 2);
	REQUIRE(shards[1].size() >= 2);
	auto unloaded = make_shared_ptr<BlockHandle>(block_manager, next_id++, MemoryTag::BASE_TABLE);
	PrefetchState unknown;
	unknown.blocks = {unloaded, outside_pool};
	REQUIRE_FALSE(unknown.GetCachedShard(allocator).IsValid());
	PrefetchState cached;
	cached.blocks = {shards[0][0], shards[0][0], shards[0][0], shards[1][0], shards[1][1], unloaded, outside_pool};
	REQUIRE(cached.GetCachedShard(allocator) == optional_idx(1));

	auto scan = ScanReadAhead::Create(*con.context, ScanReadAheadPolicy::AFFINITY, false, 2);
	idx_t produced = 0;
	auto produce = [&](AsyncResult &) -> unique_ptr<ScanReadAheadJob> {
		if (produced == 3) {
			return nullptr;
		}
		auto job = make_uniq<NativeScanJob>(allocator);
		job->batch_index = produced++;
		if (job->batch_index == 0) {
			job->blocks.blocks = unknown.blocks;
		} else if (job->batch_index == 1) {
			job->blocks.blocks = {shards[0][0]};
		} else {
			job->blocks.blocks = cached.blocks;
		}
		return std::move(job);
	};
	TableFunctionInput input(nullptr, nullptr, nullptr);
	unique_ptr<ScanReadAheadJob> job;
	REQUIRE(scan->AcquireReadyJob(*con.context, input, produce, job, 1) == ScanReadAheadAcquire::ACQUIRED);
	REQUIRE(job->batch_index == 2);
	REQUIRE(static_cast<NativeScanJob &>(*job).blocks.blocks.empty());
	job.reset();
	REQUIRE(scan->AcquireReadyJob(*con.context, input, produce, job, 0) == ScanReadAheadAcquire::ACQUIRED);
	REQUIRE(job->batch_index == 1);
	job.reset();
	REQUIRE(scan->AcquireReadyJob(*con.context, input, produce, job, 0) == ScanReadAheadAcquire::ACQUIRED);
	REQUIRE(job->batch_index == 0);
	job.reset();
	REQUIRE(scan->AcquireReadyJob(*con.context, input, produce, job, 0) == ScanReadAheadAcquire::EXHAUSTED);
}
#endif
