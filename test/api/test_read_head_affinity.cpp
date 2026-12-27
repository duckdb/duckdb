#include "catch.hpp"
#include "test_helpers.hpp"
#include "../common/caching_test_utils.hpp"
#include "bound_file_system.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/parallel/scan_read_ahead.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "thrift_tools.hpp"

// Thrift's Windows headers define macros that collide with DuckDB identifiers.
#include "duckdb/common/windows_undefs.hpp"
#include "duckdb/function/table_function_input.hpp"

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

TEST_CASE("Parquet scan jobs preserve resident placement through the multi-file reader",
          "[api][parquet][scan_affinity]") {
	auto db = MakeCacheLocalFilesDB();
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET external_file_cache_local_max_block_size=8388608"));
	const auto path = TestCreatePath("parquet_job_affinity.parquet");
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT hash(i) AS i FROM range(262144) t(i)) TO '" + path +
	                          "' (ROW_GROUP_SIZE 65536, COMPRESSION uncompressed)"));

	// Retain one known allocation for the file. Every prepared row group must inherit that placement.
	auto fs = CachingFileSystem::Get(*con.context);
	auto flags = FileFlags::FILE_FLAGS_READ;
	flags.SetRequestSizing(RequestSizing::BY_READER);
	auto handle = fs.OpenFile(con.context->GetContext(), OpenFileInfo(path), flags);
	auto warm = handle->Read(handle->GetFileSize(), 0);
	REQUIRE(warm.GetHandles().size() == 1);
	auto &buffer = warm.GetHandles()[0].handle.GetFileBuffer();
	auto &allocator = BlockAllocator::Get(*db.instance);
	const auto expected = allocator.GetAllocationShard(buffer.InternalBuffer(), buffer.AllocSize());
	if (!expected.IsValid()) {
		SKIP_TEST("requires mapped allocation pools");
		return;
	}

	con.BeginTransaction();
	auto plan = TestExtractPlan(con, "SELECT i FROM read_parquet('" + path + "')");
	auto op = plan.get();
	while (op->type != LogicalOperatorType::LOGICAL_GET) {
		REQUIRE(op->children.size() == 1);
		op = op->children[0].get();
	}
	auto &bind_data = op->Cast<LogicalGet>().bind_data.write().Cast<MultiFileBindData>();
	auto reader = bind_data.initial_reader;
	REQUIRE(reader);
	reader->column_ids.emplace_back(0);
	reader->column_indexes.emplace_back(0);
	MultiFileGlobalState file_state(*bind_data.file_list);
	auto global_state = bind_data.interface->InitializeGlobalState(*con.context, bind_data, file_state);
	reader->PrepareReadAhead(*con.context, *global_state);

	vector<unique_ptr<ScanReadAheadJob>> jobs;
	for (idx_t i = 0; i < 2; i++) {
		auto job = make_uniq<MultiFileScanJob>();
		job->reader = reader;
		job->batch_index = i;
		job->scan_state = bind_data.interface->InitializeLocalState(*con.context, *global_state);
		REQUIRE(reader->TryInitializeScan(*con.context, *global_state, *job->scan_state));
		reader->PrepareScan(*con.context, *global_state, *job->scan_state);
		if (i == 0) {
			// A state with no retained read heads has unknown placement even when the file is cached.
			REQUIRE_FALSE(job->ResolveAffinity().IsValid());
		} else {
			auto io = reader->ScheduleIO(*con.context, *global_state, *job->scan_state);
			REQUIRE_FALSE(io.HasTasks());
			REQUIRE(io.GetPreparedIOSize() > 0);
			REQUIRE(job->ResolveAffinity() == expected);
		}
		jobs.push_back(std::move(job));
	}

	// Queue the unknown job first: losing the Parquet hint must not silently fall back to FIFO claims.
	auto scan =
	    ScanReadAhead::Create(*con.context, ScanReadAheadPolicy::AFFINITY, false, allocator.GetFallbackShardCount());
	idx_t produced = 0;
	auto produce = [&](AsyncResult &) -> unique_ptr<ScanReadAheadJob> {
		return produced < jobs.size() ? std::move(jobs[produced++]) : nullptr;
	};
	TableFunctionInput input(nullptr, nullptr, nullptr);
	for (const auto expected_job : {idx_t(1), idx_t(0)}) {
		unique_ptr<ScanReadAheadJob> job;
		REQUIRE(scan->AcquireReadyJob(*con.context, input, produce, job, expected.GetIndex()) ==
		        ScanReadAheadAcquire::ACQUIRED);
		REQUIRE(job->batch_index == expected_job);
	}
	unique_ptr<ScanReadAheadJob> job;
	REQUIRE(scan->AcquireReadyJob(*con.context, input, produce, job, expected.GetIndex()) ==
	        ScanReadAheadAcquire::EXHAUSTED);
	con.Rollback();
}
