#include "catch.hpp"
#include "test_helpers.hpp"
#include "../common/caching_test_utils.hpp"
#include "bound_file_system.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "thrift_tools.hpp"

using namespace duckdb;

TEST_CASE("Parquet read-head affinity inspects owned backing without materializing it",
          "[api][parquet][scan_affinity]") {
	auto db = MakeCacheLocalFilesDB();
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET external_file_cache_local_max_block_size=1048576"));
	const idx_t block_size = 1048576;
	const string content(3 * block_size, 'x');
	CachingTestFileGuard file("read_head_affinity.bin", content);
	SimpleTrackingFileSystem tracking;
	BoundFileSystem bound(tracking, db.instance->GetContext());
	CachingFileSystem fs(bound, *db.instance);
	auto handle = fs.OpenFile(db.instance->GetContext(), OpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);
	auto warm = handle->Read(content.size(), 0);
	tracking.TakeReads();

	auto &allocator = BlockAllocator::Get(*db.instance);
	const FileRange range {137, block_size + 503};
	auto pinned = handle->TryReadResident(range.length, range.offset);
	REQUIRE(pinned);
	REQUIRE(pinned->GetHandles().size() == 2);
	REQUIRE(pinned->GetHandles()[0].start_offset != 0);
	REQUIRE(pinned->GetHandles()[0].length != pinned->GetHandles()[1].length);
	vector<idx_t> expected(allocator.GetFallbackShardCount(), 0);
	for (auto &entry : pinned->GetHandles()) {
		auto &buffer = entry.handle.GetFileBuffer();
		auto shard = allocator.GetAllocationShard(buffer.InternalBuffer(), buffer.AllocSize());
		if (!shard.IsValid()) {
			SKIP_TEST("requires mapped allocation pools");
			return;
		}
		expected[shard.GetIndex()] += entry.length;
	}

	ReadHead head(range.offset, range.length);
	REQUIRE(head.TryPinResident(*handle));
	REQUIRE_FALSE(head.IsMaterialized());
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	const auto memory_before = manager.GetUsedMemory();
	vector<idx_t> weights(expected.size(), 0);
	head.AccumulateScanAffinity(allocator, weights);
	CHECK(weights == expected);
	CHECK_FALSE(head.IsMaterialized());
	CHECK(manager.GetUsedMemory() == memory_before);
	CHECK(tracking.TakeReads().empty());

	// Borrowing a pointer into a known allocation must not confer ownership.
	ReadHead borrowed(range.offset, 17, pinned->GetHandles()[0].handle.Ptr());
	ReadHead unfetched(range.offset, range.length);
	vector<idx_t> unknown(expected.size(), 0);
	borrowed.AccumulateScanAffinity(allocator, unknown);
	unfetched.AccumulateScanAffinity(allocator, unknown);
	CHECK(unknown == vector<idx_t>(expected.size(), 0));

	head.Fetch(*handle);
	REQUIRE(head.IsMaterialized());
	auto shard = allocator.GetAllocationShard(head.GetData(), range.length);
	weights.assign(weights.size(), 0);
	head.AccumulateScanAffinity(allocator, weights);
	expected.assign(expected.size(), 0);
	if (shard.IsValid()) {
		expected[shard.GetIndex()] = range.length;
	}
	CHECK(weights == expected);
	CHECK(tracking.TakeReads().empty());
	CHECK(memcmp(head.GetData(), content.data() + range.offset, range.length) == 0);
}

TEST_CASE("Parquet read-head affinity leaves small fallback allocations unknown", "[api][parquet][scan_affinity]") {
	auto db = MakeCacheLocalFilesDB();
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET external_file_cache_local_max_block_size=4096"));
	CachingTestFileGuard file("read_head_unknown_affinity.bin", string(16384, 'x'));
	SimpleTrackingFileSystem tracking;
	BoundFileSystem bound(tracking, db.instance->GetContext());
	CachingFileSystem fs(bound, *db.instance);
	auto handle = fs.OpenFile(db.instance->GetContext(), OpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);
	auto warm = handle->Read(8192, 0);
	tracking.TakeReads();

	ReadHead head(137, 5003);
	REQUIRE(head.TryPinResident(*handle));
	REQUIRE_FALSE(head.IsMaterialized());
	auto &allocator = BlockAllocator::Get(*db.instance);
	vector<idx_t> weights(allocator.GetFallbackShardCount(), 0);
	head.AccumulateScanAffinity(allocator, weights);
	CHECK(weights == vector<idx_t>(weights.size(), 0));
	CHECK_FALSE(head.IsMaterialized());
	CHECK(tracking.TakeReads().empty());
}
