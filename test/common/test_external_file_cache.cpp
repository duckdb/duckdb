#include "test_helpers.hpp"
#include "catch.hpp"
#include "bound_file_system.hpp"
#include "duckdb/common/file_system.hpp"
#include "caching_test_utils.hpp"
#include "duckdb/common/algorithm.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/checksum.hpp"
#include "duckdb/common/compression/compressed_file_handle.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer/buffer_pool.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <chrono>
#include <condition_variable>
#include <future>
#include <thread>
#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace duckdb {

namespace {

using EFCTestFileGuard = CachingTestFileGuard;
using EFCTrackingFileSystem = SimpleTrackingFileSystem;
using EFCNoMetadataFileSystem = NoValidationMetadataFileSystem;

class CachePolicyFileSystem : public SimpleTrackingFileSystem {
public:
	FileMetadata Stats(FileHandle &handle) override {
		stats_count++;
		auto metadata = SimpleTrackingFileSystem::Stats(handle);
		metadata.version_tag = version_tag;
		metadata.cache_valid_until = cache_valid_until;
		if (last_modified) {
			metadata.last_modification_time = *last_modified;
		}
		return metadata;
	}

	optional<timestamp_t> GetCacheValidUntil(FileHandle &handle) override {
		return cache_valid_until;
	}

	string version_tag = "v1";
	//! Reported instead of the last modified time of the file, if set
	optional<timestamp_t> last_modified;
	timestamp_t cache_valid_until = timestamp_t::infinity();
	atomic<idx_t> stats_count {0};
};

//! File system whose positional reads can be held back, to control the timing of in-flight block fetches.
class BlockingCachePolicyFileSystem : public CachePolicyFileSystem {
public:
	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		{
			annotated_unique_lock<annotated_mutex> guard(lock);
			read_count++;
			read_started.notify_all();
			read_released.wait(guard, [&]() DUCKDB_REQUIRES(lock) { return !block_reads; });
		}
		CachePolicyFileSystem::Read(handle, buffer, nr_bytes, location);
	}

	void BlockReads() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		block_reads = true;
	}

	void WaitForReadCount(idx_t count) {
		annotated_unique_lock<annotated_mutex> guard(lock);
		read_started.wait(guard, [&]() DUCKDB_REQUIRES(lock) { return read_count >= count; });
	}

	//! Returns false if that many reads did not start within a minute, so that a test fails instead of waiting forever
	bool TryWaitForReadCount(idx_t count) {
		annotated_unique_lock<annotated_mutex> guard(lock);
		return read_started.wait_for(guard, std::chrono::seconds(60),
		                             [&]() DUCKDB_REQUIRES(lock) { return read_count >= count; });
	}

	void ReleaseReads() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		block_reads = false;
		read_released.notify_all();
	}

	idx_t GetReadCount() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		return read_count;
	}

private:
	annotated_mutex lock;
	std::condition_variable read_started DUCKDB_GUARDED_BY(lock);
	std::condition_variable read_released DUCKDB_GUARDED_BY(lock);
	bool block_reads DUCKDB_GUARDED_BY(lock) = false;
	idx_t read_count DUCKDB_GUARDED_BY(lock) = 0;
};

class LocationBlockingFileSystem : public SimpleTrackingFileSystem {
public:
	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		{
			annotated_unique_lock<annotated_mutex> guard(lock);
			if (block_reads && location == blocked_location) {
				read_blocked = true;
				read_started.notify_all();
				read_released.wait(guard, [&]() DUCKDB_REQUIRES(lock) { return !block_reads; });
			}
		}
		SimpleTrackingFileSystem::Read(handle, buffer, nr_bytes, location);
	}

	void BlockReadsAt(idx_t location) {
		annotated_lock_guard<annotated_mutex> guard(lock);
		blocked_location = location;
		block_reads = true;
	}

	void WaitForBlockedRead() {
		annotated_unique_lock<annotated_mutex> guard(lock);
		read_started.wait(guard, [&]() DUCKDB_REQUIRES(lock) { return read_blocked; });
	}

	void ReleaseReads() {
		annotated_lock_guard<annotated_mutex> guard(lock);
		block_reads = false;
		read_released.notify_all();
	}

private:
	annotated_mutex lock;
	std::condition_variable read_started DUCKDB_GUARDED_BY(lock);
	std::condition_variable read_released DUCKDB_GUARDED_BY(lock);
	idx_t blocked_location DUCKDB_GUARDED_BY(lock) = 0;
	bool block_reads DUCKDB_GUARDED_BY(lock) = false;
	bool read_blocked DUCKDB_GUARDED_BY(lock) = false;
};

OpenFileInfo MakeTestOpenFileInfo(const string &path) {
	OpenFileInfo info(path);
	info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	return info;
}

OpenFileInfo MakeValidatingOpenFileInfo(const string &path) {
	OpenFileInfo info(path);
	info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(true);
	return info;
}

FileOpenFlags ReaderSizedFlags() {
	auto flags = FileFlags::FILE_FLAGS_READ;
	flags.SetRequestSizing(RequestSizing::BY_READER);
	return flags;
}

string MakeTestContent(idx_t size) {
	string content(size, '\0');
	for (idx_t i = 0; i < size; i++) {
		content[i] = static_cast<char>('A' + (i % 26));
	}
	return content;
}

string ReadFull(CachingFileHandle &handle, idx_t size, idx_t offset = 0, const vector<FileRange> &absorb_ranges = {}) {
	auto group = handle.Read(size, offset, absorb_ranges);
	string result(size, '\0');
	group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), size);
	return result;
}

string ReadSequential(CachingFileHandle &handle, idx_t size) {
	auto read_size = size;
	auto group = handle.Read(read_size);
	string result(read_size, '\0');
	group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), read_size);
	return result;
}

void WriteTestContent(const string &path, const string &content) {
	auto &local_fs = TestLocalFileSystem();
	auto handle = local_fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
	handle->Write(TestServicesContext(), const_cast<char *>(content.data()), content.size(), 0);
	handle->Sync();
}

idx_t CountCachedBlocks(ExternalFileCache &cache) {
	return cache.GetCachedFileInformation().size();
}

idx_t TotalCachedBytes(ExternalFileCache &cache) {
	idx_t total = 0;
	for (auto &info : cache.GetCachedFileInformation()) {
		total += info.nr_bytes;
	}
	return total;
}

void EvictObjectCache(ObjectCache &object_cache) {
	const auto memory = object_cache.GetCurrentMemory();
	REQUIRE(memory > 0);
	REQUIRE(object_cache.EvictToReduceMemory(memory) > 0);
}

} // namespace

TEST_CASE("Reads cache exactly the requested bytes", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t FILE_SIZE = 65536;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_exact_ranges.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE_FALSE(handle->TryReadResident(5000, 1000));
	REQUIRE(recording_fs->TakeReads().empty());
	REQUIRE(CountCachedBlocks(cache) == 0);

	REQUIRE(ReadFull(*handle, 5000, 1000) == content.substr(1000, 5000));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{1000, 5000}});
	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(TotalCachedBytes(cache) == 5000);

	// A repeated read is served from the cache
	REQUIRE(ReadFull(*handle, 5000, 1000) == content.substr(1000, 5000));
	REQUIRE(recording_fs->TakeReads().empty());
	{
		auto resident = handle->TryReadResident(5000, 1000);
		REQUIRE(resident);
		string result(5000, '\0');
		resident->CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), result.size());
		REQUIRE(result == content.substr(1000, 5000));
	}
	REQUIRE(recording_fs->TakeReads().empty());

	// An overlapping read only fetches the bytes that are not cached yet
	REQUIRE_FALSE(handle->TryReadResident(8000, 2000));
	REQUIRE(recording_fs->TakeReads().empty());
	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(ReadFull(*handle, 8000, 2000) == content.substr(2000, 8000));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{6000, 4000}});
	REQUIRE(CountCachedBlocks(cache) == 2);
	REQUIRE(TotalCachedBytes(cache) == 9000);
	// The complete resident range can span multiple buffers.
	{
		auto resident = handle->TryReadResident(8000, 2000);
		REQUIRE(resident);
		REQUIRE(resident->GetHandles().size() == 2);
		string result(8000, '\0');
		resident->CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), result.size());
		REQUIRE(result == content.substr(2000, 8000));
	}
	REQUIRE(recording_fs->TakeReads().empty());
	REQUIRE(CountCachedBlocks(cache) == 2);
}

TEST_CASE("Resident reads share lookup locks and defer to writers", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	Connection con(db);
	REQUIRE(!con.Query("SET external_file_cache_local_max_block_size=4096")->HasError());
	const auto content = MakeTestContent(3 * 4096);
	EFCTestFileGuard test_file("test_efc_resident_locks.bin", content);
	EFCTrackingFileSystem recording_fs;
	BoundFileSystem cfs_bound(recording_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	REQUIRE(ReadFull(*handle, content.size()) == content);
	recording_fs.TakeReads();
	auto &cache = db.instance->GetExternalFileCache();
	auto cached_file = cache.GetOrCreateCachedFile(test_file.GetPath());
	const bool metadata = GENERATE(false, true);
	const bool writer = GENERATE(false, true);
	auto &lock = metadata ? cached_file->meta_lock : cached_file->map_lock;
	// The probe runs on another thread: recursively locking a shared mutex is undefined.
	auto probe = [&]() {
		return handle->TryReadResident(content.size(), 0);
	};
	std::future<optional<FileBufferHandleGroup>> reader;
	std::future_status completion;
	if (writer) {
		const annotated_lock_guard<annotated_shared_mutex> guard(lock);
		reader = std::async(std::launch::async, probe);
		completion = reader.wait_for(std::chrono::seconds(5));
	} else {
		const annotated_shared_lock<annotated_shared_mutex> guard(lock);
		reader = std::async(std::launch::async, probe);
		completion = reader.wait_for(std::chrono::seconds(5));
	}
	// Release the lock before joining, so a blocking-probe regression fails without deadlocking the test.
	auto resident = reader.get();
	REQUIRE(completion == std::future_status::ready);
	REQUIRE(bool(resident) == !writer);
	REQUIRE(recording_fs.TakeReads().empty());
	if (resident) {
		// Dropping the map after lookup must preserve the retained data and invalidate subsequent probes.
		cache.DropBlocks(*cached_file);
		REQUIRE_FALSE(handle->TryReadResident(content.size(), 0));
		string result(content.size(), '\0');
		resident->CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), result.size());
		REQUIRE(result == content);
	} else {
		REQUIRE(handle->TryReadResident(content.size(), 0));
	}
	REQUIRE(recording_fs.TakeReads().empty());
}

TEST_CASE("Resident reads require valid bytes throughout the requested range", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	Connection con(db);
	constexpr idx_t BLOCK_SIZE = 4096;
	REQUIRE(!con.Query("SET external_file_cache_local_max_block_size=4096")->HasError());
	auto content = MakeTestContent(3 * BLOCK_SIZE);
	EFCTestFileGuard test_file("test_efc_short_resident_block.bin", content);
	EFCTrackingFileSystem recording_fs;
	BoundFileSystem cfs_bound(recording_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	REQUIRE(ReadFull(*handle, content.size()) == content);
	recording_fs.TakeReads();

	// Loaded blocks can contain only a prefix of their nominal range. Keep a later block resident
	// as well: summing the returned lengths alone would not detect an interior gap.
	auto &cache = db.instance->GetExternalFileCache();
	auto cached_file = cache.GetOrCreateCachedFile(test_file.GetPath());
	auto blocks = cache.AcquireBlocks(*cached_file, 0, content.size(), BLOCK_SIZE);
	REQUIRE(blocks.size() == 3);
	const idx_t short_block = GENERATE(0, 1);
	{
		auto &block = *blocks[short_block];
		const annotated_lock_guard<annotated_mutex> guard(block.mtx);
		block.nr_bytes = BLOCK_SIZE / 2;
#ifdef DEBUG
		auto pin = cache.GetBufferManager().Pin(block.block_handle);
		block.checksum = Checksum(pin.Ptr(), block.nr_bytes);
#endif
	}
	const auto location = short_block * BLOCK_SIZE;
	auto prefix = handle->TryReadResident(BLOCK_SIZE / 2, location);
	REQUIRE(prefix);
	string result(BLOCK_SIZE / 2, '\0');
	prefix->CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), result.size());
	REQUIRE(result == content.substr(location, result.size()));
	REQUIRE_FALSE(handle->TryReadResident(BLOCK_SIZE, location));
	REQUIRE_FALSE(handle->TryReadResident(BLOCK_SIZE / 2, location + BLOCK_SIZE / 2));
	REQUIRE_FALSE(handle->TryReadResident(BLOCK_SIZE + 1, location));
	REQUIRE_FALSE(handle->TryReadResident(2 * BLOCK_SIZE, location));
	REQUIRE(recording_fs.TakeReads().empty());
}

TEST_CASE("Large reads are split at the cache block size", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 4096;
	const idx_t FILE_SIZE = BLOCK_SIZE * 3 + 100;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));

	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_split_reads.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() ==
	        vector<FileRange> {
	            {0, BLOCK_SIZE}, {BLOCK_SIZE, BLOCK_SIZE}, {2 * BLOCK_SIZE, BLOCK_SIZE}, {3 * BLOCK_SIZE, 100}});
	REQUIRE(CountCachedBlocks(cache) == 4);
	REQUIRE(TotalCachedBytes(cache) == FILE_SIZE);

	// Cached blocks stay valid when the block size changes
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE * 4));
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads().empty());
	REQUIRE(CountCachedBlocks(cache) == 4);
}

TEST_CASE("Uncached reads are split at the cache block size", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 4096;
	const idx_t FILE_SIZE = BLOCK_SIZE * 3 + 100;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));
	auto &cache = db_instance.GetExternalFileCache();
	cache.SetEnabled(false);

	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_uncached_split_reads.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);

	// The same reads as with the cache enabled, but nothing is kept
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() ==
	        vector<FileRange> {
	            {0, BLOCK_SIZE}, {BLOCK_SIZE, BLOCK_SIZE}, {2 * BLOCK_SIZE, BLOCK_SIZE}, {3 * BLOCK_SIZE, 100}});
	REQUIRE(CountCachedBlocks(cache) == 0);

	// A read of at most one block stays a single read
	REQUIRE(ReadFull(*handle, BLOCK_SIZE, 100) == content.substr(100, BLOCK_SIZE));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{100, BLOCK_SIZE}});

	// Without async threads, worker threads still run the pieces in parallel, so the read is still split
	REQUIRE(!con.Query("SET threads=4")->HasError());
	REQUIRE(!con.Query("SET async_threads=0")->HasError());
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads().size() == 4);

	// Without any other thread the pieces cannot run in parallel, so the read stays whole
	REQUIRE(!con.Query("SET threads=1")->HasError());
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, FILE_SIZE}});
}

TEST_CASE("Uncached remote reads honor EXACT request sizing", "[external_file_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	const idx_t BLOCK_SIZE = 16384;
	REQUIRE(!con.Query("SET threads=4")->HasError());
	REQUIRE(!con.Query("SET async_threads=0")->HasError());
	REQUIRE(!con.Query("SET enable_external_file_cache=false")->HasError());
	REQUIRE(
	    !con.Query(StringUtil::Format("SET external_file_cache_remote_max_block_size=%llu", BLOCK_SIZE))->HasError());

	const idx_t READ_OFFSET = 100;
	const idx_t READ_SIZE = 2 * BLOCK_SIZE + 1;
	auto content = MakeTestContent(READ_OFFSET + READ_SIZE);
	EFCTestFileGuard test_file("test_efc_uncached_exact_reads.bin", content);
	EFCTrackingFileSystem recording_fs;
	BoundFileSystem cfs_bound(recording_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(CACHING_TEST_REMOTE_PREFIX + test_file.GetPath()),
	                 FileFlags::FILE_FLAGS_READ);

	REQUIRE(ReadFull(*handle, READ_SIZE, READ_OFFSET) == content.substr(READ_OFFSET));
	REQUIRE(recording_fs.TakeReads() == vector<FileRange> {{READ_OFFSET, BLOCK_SIZE},
	                                                       {READ_OFFSET + BLOCK_SIZE, BLOCK_SIZE},
	                                                       {READ_OFFSET + 2 * BLOCK_SIZE, 1}});

	REQUIRE(!con.Query("SET external_file_cache_request_sizing='EXACT'")->HasError());
	REQUIRE(ReadFull(*handle, READ_SIZE, READ_OFFSET) == content.substr(READ_OFFSET));
	auto reads = recording_fs.TakeReads();
	REQUIRE(reads.size() == 1);
	REQUIRE(reads[0] == FileRange(READ_OFFSET, READ_SIZE));
}

TEST_CASE("Reads of files the cache does not handle are not split", "[external_file_cache]") {
	DuckDB db(nullptr);
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 4096;
	const idx_t FILE_SIZE = BLOCK_SIZE * 3 + 100;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));

	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_local_unsplit_reads.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);

	// Local files are not cached by default, so their reads stay whole
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, FILE_SIZE}});
}

TEST_CASE("A handle can still read after its caching file system is destroyed", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t FILE_SIZE = 65536;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_handle_outlives_fs.bin", content);

	// Readers own their caching file system, but read-ahead tasks can keep the handle alive longer
	BoundFileSystem recording_bound_fs(*recording_fs, db.instance->GetContext());
	auto cfs = make_uniq<CachingFileSystem>(recording_bound_fs, db_instance);
	auto handle =
	    cfs->OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	cfs.reset();

	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	db_instance.GetExternalFileCache().SetEnabled(false);
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
}

TEST_CASE("Compressed remote files are read in chunks of up to the file size", "[external_file_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	EFCTestFileGuard test_file("test_compressed_read_chunks.csv.gz", "");
	REQUIRE(!con.Query(StringUtil::Format("COPY (SELECT i, md5(i::VARCHAR) AS h FROM range(40000) t(i)) TO '%s' "
	                                      "(FORMAT csv, COMPRESSION gzip)",
	                                      test_file.GetPath()))
	             ->HasError());

	CompressedStreamFileSystem compressed_fs;
	SimpleTrackingFileSystem tracking_fs;
	auto open_compressed = [&](const string &path) {
		auto child = tracking_fs.OpenFile(*con.context, path, FileFlags::FILE_FLAGS_READ);
		return compressed_fs.OpenCompressedFile(*con.context, *con.context, nullptr, std::move(child), "gzip", false);
	};
	auto input_size = [](FileHandle &handle) {
		return handle.Cast<CompressedStreamFileHandle>().InputBufferSize();
	};
	auto read_all = [](FileHandle &handle) {
		string result;
		vector<char> buffer(65536);
		int64_t read;
		while ((read = handle.Read(buffer.data(), buffer.size())) > 0) {
			result.append(buffer.data(), NumericCast<idx_t>(read));
		}
		return result;
	};

	SECTION("local files keep the buffer size of the compression") {
		auto local = open_compressed(test_file.GetPath());
		REQUIRE(input_size(*local) == CompressedStreamFileHandle::INPUT_BUFFER_SIZE);
	}
	SECTION("remote files smaller than a chunk are read whole") {
		auto local = open_compressed(test_file.GetPath());
		auto remote = open_compressed(CACHING_TEST_REMOTE_PREFIX + test_file.GetPath());
		REQUIRE(remote->GetFileSize() > CompressedStreamFileHandle::INPUT_BUFFER_SIZE);
		REQUIRE(input_size(*remote) == remote->GetFileSize());
		REQUIRE(read_all(*remote) == read_all(*local));
	}
	SECTION("the buffers count toward the memory limit") {
		auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
		const auto used_before = buffer_manager.GetUsedMemory();
		auto remote = open_compressed(CACHING_TEST_REMOTE_PREFIX + test_file.GetPath());
		REQUIRE(buffer_manager.GetUsedMemory() >= used_before + input_size(*remote));
		remote.reset();
		REQUIRE(buffer_manager.GetUsedMemory() == used_before);
	}
}

TEST_CASE("A read spanning cached ranges only fetches the gaps between them", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	// larger than the default local block size, so the file is not fetched whole
	const idx_t FILE_SIZE = 20480;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_fill_gaps.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE(ReadFull(*handle, 4096, 0) == content.substr(0, 4096));
	REQUIRE(ReadFull(*handle, 4096, 16384) == content.substr(16384, 4096));
	recording_fs->TakeReads();

	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{4096, 12288}});
	REQUIRE(CountCachedBlocks(cache) == 3);
	REQUIRE(TotalCachedBytes(cache) == FILE_SIZE);
}

TEST_CASE("Small cached ranges between gaps are fetched with the gaps", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 65536;
	const idx_t ABSORB_SIZE = BLOCK_SIZE / 8;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));

	const idx_t FILE_SIZE = 100000;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_absorb.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE(ReadFull(*handle, 4096, 8192) == content.substr(8192, 4096));
	REQUIRE(ReadFull(*handle, ABSORB_SIZE, 20480) == content.substr(20480, ABSORB_SIZE));
	recording_fs->TakeReads();

	// the 4096 byte range is fetched again with its gaps, the range of exactly ABSORB_SIZE is kept
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	const idx_t after = 20480 + ABSORB_SIZE;
	REQUIRE(recording_fs->TakeReads() ==
	        vector<FileRange> {{0, 20480}, {after, BLOCK_SIZE}, {after + BLOCK_SIZE, FILE_SIZE - after - BLOCK_SIZE}});
	REQUIRE(CountCachedBlocks(cache) == 4);
	REQUIRE(TotalCachedBytes(cache) == FILE_SIZE);

	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads().empty());
}

TEST_CASE("Small cached ranges are kept when fetching them with the gaps saves no request", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 65536;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));

	// the gaps around the cached range need one request each, merged they would still need two
	const idx_t FILE_SIZE = 8192 + 4096 + 61440;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_absorb_no_saving.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE(ReadFull(*handle, 4096, 8192) == content.substr(8192, 4096));
	recording_fs->TakeReads();

	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, 8192}, {12288, 61440}});
	REQUIRE(CountCachedBlocks(cache) == 3);
	REQUIRE(TotalCachedBytes(cache) == FILE_SIZE);
}

TEST_CASE("A read re-fetches the cached ranges with the gaps only within the ranges it asks for",
          "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 65536;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));

	const idx_t FILE_SIZE = 100000;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard plain_file("test_efc_absorb_plain.bin", content);
	EFCTestFileGuard elsewhere_file("test_efc_absorb_elsewhere.bin", content);
	EFCTestFileGuard absorbed_file("test_efc_absorb_asked.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto &cache = db_instance.GetExternalFileCache();
	const vector<FileRange> kept_reads {
	    {0, 8192}, {24576, BLOCK_SIZE}, {24576 + BLOCK_SIZE, FILE_SIZE - 24576 - BLOCK_SIZE}};

	// a cached range larger than an eighth of the block is kept by an ordinary read: the gaps around it are fetched
	auto plain =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(plain_file.GetPath()), ReaderSizedFlags());
	REQUIRE(ReadFull(*plain, 16384, 8192) == content.substr(8192, 16384));
	recording_fs->TakeReads();
	REQUIRE(ReadFull(*plain, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() == kept_reads);
	REQUIRE(CountCachedBlocks(cache) == 4);

	// a read that asks for absorption elsewhere in the file keeps the range as well
	auto elsewhere =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(elsewhere_file.GetPath()), ReaderSizedFlags());
	REQUIRE(ReadFull(*elsewhere, 16384, 8192) == content.substr(8192, 16384));
	recording_fs->TakeReads();
	REQUIRE(ReadFull(*elsewhere, FILE_SIZE, 0, {{50000, FILE_SIZE - 50000}}) == content);
	REQUIRE(recording_fs->TakeReads() == kept_reads);
	REQUIRE(CountCachedBlocks(cache) == 8);

	// a read whose asked-for range covers it re-fetches it with its gaps, saving a request
	auto absorbed =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(absorbed_file.GetPath()), ReaderSizedFlags());
	REQUIRE(ReadFull(*absorbed, 16384, 8192) == content.substr(8192, 16384));
	recording_fs->TakeReads();
	REQUIRE(ReadFull(*absorbed, FILE_SIZE, 0, {{8192, 16384}}) == content);
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, BLOCK_SIZE}, {BLOCK_SIZE, FILE_SIZE - BLOCK_SIZE}});
	REQUIRE(CountCachedBlocks(cache) == 10);
	REQUIRE(TotalCachedBytes(cache) == 3 * FILE_SIZE);

	REQUIRE(ReadFull(*absorbed, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads().empty());
}

TEST_CASE("Cached ranges of local files between gaps are kept at the default block size", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	// larger than the default local block size, so the file is not fetched whole
	const idx_t FILE_SIZE = 20480;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_keep_local.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE(ReadFull(*handle, 4096, 4096) == content.substr(4096, 4096));
	REQUIRE(ReadFull(*handle, 4096, 12288) == content.substr(12288, 4096));
	recording_fs->TakeReads();

	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, 4096}, {8192, 4096}, {16384, 4096}});
	REQUIRE(CountCachedBlocks(cache) == 5);
	REQUIRE(TotalCachedBytes(cache) == FILE_SIZE);
}

TEST_CASE("A file no larger than the block size is fetched whole on the first read", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t FILE_SIZE = 3000;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_small_file.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto &cache = db_instance.GetExternalFileCache();

	REQUIRE(ReadFull(*handle, 100, 2800) == content.substr(2800, 100));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, FILE_SIZE}});
	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(TotalCachedBytes(cache) == FILE_SIZE);

	// Any later read of the file is served from the cache
	REQUIRE(ReadFull(*handle, 500, 100) == content.substr(100, 500));
	REQUIRE(recording_fs->TakeReads().empty());
}

TEST_CASE("Reads of remote files are rounded out to the minimum blocks around them", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto remote_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t MAX_BLOCK_SIZE = 16384;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_remote_max_block_size=%llu", MAX_BLOCK_SIZE));
	const idx_t MIN_BLOCK_SIZE = 4096;
	const idx_t FILE_SIZE = 16 * MIN_BLOCK_SIZE + 100;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_min_block.bin", content);

	BoundFileSystem cfs_bound(*remote_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(CACHING_TEST_REMOTE_PREFIX + test_file.GetPath()),
	                 ReaderSizedFlags());

	REQUIRE(ReadFull(*handle, 1, 5000) == content.substr(5000, 1));
	REQUIRE(remote_fs->TakeReads() == vector<FileRange> {{MIN_BLOCK_SIZE, MIN_BLOCK_SIZE}});

	REQUIRE(ReadFull(*handle, 10, 6000) == content.substr(6000, 10));
	REQUIRE(remote_fs->TakeReads().empty());

	REQUIRE(ReadFull(*handle, 100, 2 * MIN_BLOCK_SIZE - 50) == content.substr(2 * MIN_BLOCK_SIZE - 50, 100));
	REQUIRE(remote_fs->TakeReads() == vector<FileRange> {{2 * MIN_BLOCK_SIZE, MIN_BLOCK_SIZE}});

	const idx_t long_read = 5 * MIN_BLOCK_SIZE + 10;
	REQUIRE(ReadFull(*handle, MAX_BLOCK_SIZE + 1, long_read) == content.substr(long_read, MAX_BLOCK_SIZE + 1));
	REQUIRE(remote_fs->TakeReads() ==
	        vector<FileRange> {{5 * MIN_BLOCK_SIZE, MAX_BLOCK_SIZE}, {9 * MIN_BLOCK_SIZE, MIN_BLOCK_SIZE}});

	REQUIRE(ReadFull(*handle, 10, FILE_SIZE - 10) == content.substr(FILE_SIZE - 10, 10));
	REQUIRE(remote_fs->TakeReads() == vector<FileRange> {{16 * MIN_BLOCK_SIZE, 100}});
}

TEST_CASE("Short reads of local files are not widened", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t FILE_SIZE = 65636;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_local_short.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());

	REQUIRE(ReadFull(*handle, 1, 5000) == content.substr(5000, 1));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{5000, 1}});
}

TEST_CASE("Reads sized by the cache fetch the cache blocks around them", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();
	auto &cache = db_instance.GetExternalFileCache();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const idx_t FILE_SIZE = 3 * BLOCK_SIZE + 50;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_cache_sized.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);

	REQUIRE(ReadFull(*handle, 100, 0) == content.substr(0, 100));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{0, BLOCK_SIZE}});

	for (idx_t offset = 100; offset + 1000 <= BLOCK_SIZE; offset += 1000) {
		REQUIRE(ReadFull(*handle, 1000, offset) == content.substr(offset, 1000));
	}
	REQUIRE(recording_fs->TakeReads().empty());

	REQUIRE(ReadFull(*handle, 100, BLOCK_SIZE) == content.substr(BLOCK_SIZE, 100));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{BLOCK_SIZE, BLOCK_SIZE}});

	REQUIRE(ReadFull(*handle, 100, 2 * BLOCK_SIZE + 100) == content.substr(2 * BLOCK_SIZE + 100, 100));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{2 * BLOCK_SIZE, BLOCK_SIZE}});

	REQUIRE(ReadFull(*handle, 10, FILE_SIZE - 10) == content.substr(FILE_SIZE - 10, 10));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{3 * BLOCK_SIZE, 50}});
	REQUIRE(CountCachedBlocks(cache) == 4);
}

TEST_CASE("Reads past the end of the file fetch only the bytes in it", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();
	auto &cache = db_instance.GetExternalFileCache();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const idx_t FILE_SIZE = 2 * BLOCK_SIZE + 50;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_past_end.bin", content);

	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);

	auto group = handle->Read(100, FILE_SIZE - 10);
	REQUIRE(group.GetHandles().size() == 1);
	REQUIRE(group.GetHandles()[0].length == 10);
	string tail(10, '\0');
	group.CopyTo(reinterpret_cast<data_ptr_t>(&tail[0]), 10);
	REQUIRE(tail == content.substr(FILE_SIZE - 10));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{2 * BLOCK_SIZE, 50}});

	REQUIRE(handle->Read(10, FILE_SIZE).GetHandles().empty());
	REQUIRE(recording_fs->TakeReads().empty());
	REQUIRE(CountCachedBlocks(cache) == 1);
}

TEST_CASE("Disabled external file cache does not insert into ObjectCache", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	const idx_t FILE_SIZE = 16384;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_disabled.bin", content);

	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();
	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);

	// Disable the cache.
	cache.SetEnabled(false);
	REQUIRE_FALSE(cache.IsEnabled());
	REQUIRE(cache.GetCachedFileCount() == 0);

	// Open and fully read the file with caching disabled.
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	}

	// With caching disabled, no entry should exist in the cache file map.
	REQUIRE(cache.GetCachedFileCount() == 0);
	REQUIRE(CountCachedBlocks(cache) == 0);

	// When cache enabled, opening and reading the file does populate the map.
	cache.SetEnabled(true);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	}
	REQUIRE(cache.GetCachedFileCount() == 1);
}

TEST_CASE("Sequential read preserves its position when the cache is disabled", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string first_block(block_size, 'A');
	const string second_block(block_size, 'B');
	EFCTestFileGuard test_file("test_efc_disabled_sequential_position.bin", first_block + second_block);

	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, *db.instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadSequential(*handle, block_size) == first_block);
	REQUIRE(CountCachedBlocks(cache) == 1);

	cache.SetEnabled(false);
	REQUIRE(ReadSequential(*handle, block_size) == second_block);
}

TEST_CASE("Re-enabled external file cache refreshes live handle metadata", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	const string content_a(64, 'A');
	const string content_b(128, 'B');
	EFCTestFileGuard test_file("test_efc_reenabled_live_handle_metadata.bin", content_a);

	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();
	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);

	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(handle->GetFileSize() == content_a.size());
	REQUIRE(cache.GetCachedFileCount() == 1);

	cache.SetEnabled(false);
	REQUIRE(cache.GetCachedFileCount() == 0);
	WriteTestContent(test_file.GetPath(), content_b);

	cache.SetEnabled(true);
	REQUIRE(handle->GetFileSize() == content_b.size());
	REQUIRE(cache.GetCachedFileCount() == 1);
}

TEST_CASE("Concurrent SET and Read do not corrupt data or cache state", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;

	constexpr idx_t FILE_SIZE = 64 * 1024 + 137; // odd tail to stress boundaries
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_set_vs_read.bin", content);

	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();
	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);

	constexpr idx_t READER_COUNT = 4;
	constexpr idx_t SETTER_COUNT = 2;
	constexpr array<idx_t, 3> BLOCK_SIZES = {4096, 8192, 16384};

	atomic<bool> stop {false};
	atomic<idx_t> mismatches {0};

	struct ReadFixture {
		idx_t off;
		idx_t len;
	};
	const array<ReadFixture, 5> FIXTURES = {{
	    {0, 4096},
	    {123, 8000},
	    {17000, 17000},
	    {FILE_SIZE - 1024, 1024},
	    {0, FILE_SIZE},
	}};

	vector<std::thread> threads;
	threads.reserve(READER_COUNT + SETTER_COUNT);

	for (idx_t r = 0; r < READER_COUNT; r++) {
		threads.emplace_back([&, r]() {
			auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
			                           FileFlags::FILE_FLAGS_READ);
			idx_t i = r;
			while (!stop.load()) {
				const auto &fx = FIXTURES[i % FIXTURES.size()];
				if (ReadFull(*handle, fx.len, fx.off) != content.substr(fx.off, fx.len)) {
					mismatches.fetch_add(1);
				}
				i++;
			}
		});
	}

	for (idx_t s = 0; s < SETTER_COUNT; s++) {
		threads.emplace_back([&, s]() {
			Connection con(db);
			idx_t i = s;
			while (!stop.load()) {
				const idx_t bs = BLOCK_SIZES[i % BLOCK_SIZES.size()];
				con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", bs));
				i++;
			}
		});
	}

	// Run the set and read for a while.
	std::this_thread::sleep_for(std::chrono::milliseconds(500));
	stop.store(true);
	for (auto &t : threads) {
		t.join();
	}
	REQUIRE(mismatches.load() == 0);

	auto &cache = db_instance.GetExternalFileCache();
	idx_t total_cached_bytes = 0;
	for (auto &info : cache.GetCachedFileInformation()) {
		REQUIRE(info.location + info.nr_bytes <= FILE_SIZE);
		total_cached_bytes += info.nr_bytes;
	}

	REQUIRE(total_cached_bytes <= FILE_SIZE);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
}

TEST_CASE("Disabling external file cache clears ObjectCache sentinels", "[external_file_cache]") {
	const bool keep_lazy_handle = GENERATE(false, true);
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();
	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);
	auto &cache = db_instance.GetExternalFileCache();
	auto &object_cache = db_instance.GetObjectCache();

	const auto block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const auto content = MakeTestContent(block_size);
	EFCTestFileGuard test_file("test_efc_object_cache_disable.bin", content);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, block_size) == content);
	}

	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(object_cache.GetCurrentMemory() > 0);

	unique_ptr<CachingFileHandle> handle;
	if (keep_lazy_handle) {
		handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                      FileFlags::FILE_FLAGS_READ);
		REQUIRE(handle->GetFileSize() == block_size);
	}

	cache.SetEnabled(false);
	REQUIRE(CountCachedBlocks(cache) == 0);
	REQUIRE(cache.GetCachedFileCount() == 0);
	REQUIRE(object_cache.GetCurrentMemory() == 0);

	cache.SetEnabled(true);
	SECTION("replacement has no blocks") {
	}
	SECTION("replacement metadata is uninitialized despite having block placeholders") {
		auto replacement = cache.GetOrCreateCachedFile(test_file.GetPath());
		cache.AcquireBlocks(*replacement, 0, block_size, block_size);
	}
	if (!handle) {
		handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                      FileFlags::FILE_FLAGS_READ);
	}
	REQUIRE(handle->GetFileSize() == block_size);
	REQUIRE(ReadFull(*handle, block_size) == content);
	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(cache.GetCachedFileCount() == 1);
}

TEST_CASE("Entry evicted while referenced allows re-creation of the same path", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();
	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);
	auto &cache = db_instance.GetExternalFileCache();
	auto &object_cache = db_instance.GetObjectCache();

	const auto block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const auto content = MakeTestContent(block_size);
	EFCTestFileGuard test_file("test_efc_evict_referenced_entry.bin", content);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, content.size()) == content);
	}
	REQUIRE(cache.GetCachedFileCount() == 1);

	auto held_entry = object_cache.GetObject(StringUtil::Format("external_file_cache-%s", test_file.GetPath()));
	REQUIRE(held_entry);

	EvictObjectCache(object_cache);
	REQUIRE(cache.GetCachedFileCount() == 1);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, content.size()) == content);
	}
	REQUIRE(cache.GetCachedFileCount() == 1);

	held_entry.reset();
	REQUIRE(cache.GetCachedFileCount() == 1);
}

TEST_CASE("Failed CachingFileHandle construction leaves evictable cached file entries", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<EFCTrackingFileSystem>();
	BoundFileSystem cfs_bound(*tracking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);
	auto &cache = db_instance.GetExternalFileCache();

	auto &local_fs = TestLocalFileSystem();
	const auto missing_a = TestCreatePath("test_efc_missing_a.bin");
	const auto missing_b = TestCreatePath("test_efc_missing_b.bin");
	local_fs.TryRemoveFile(missing_a);
	local_fs.TryRemoveFile(missing_b);

	REQUIRE_THROWS(
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(missing_a), FileFlags::FILE_FLAGS_READ));
	REQUIRE_THROWS(
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(missing_b), FileFlags::FILE_FLAGS_READ));

	REQUIRE(cache.GetCachedFileCount() == 2);

	const auto content = MakeTestContent(cache.GetCacheMaxBlockSize(missing_a));
	WriteTestContent(missing_a, content);
	{
		auto handle =
		    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(missing_a), FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, content.size()) == content);
	}
	REQUIRE(cache.GetCachedFileCount() == 2);

	auto &object_cache = db_instance.GetObjectCache();
	EvictObjectCache(object_cache);
	REQUIRE(cache.GetCachedFileCount() == 0);
}

TEST_CASE("File with freshness deadline but no validators is cached and reused", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	auto fresh_fs = make_uniq<FreshnessOnlyFileSystem>();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(BLOCK_SIZE, 'A');
	const string content_b(BLOCK_SIZE, 'B'); // same size as content_a
	EFCTestFileGuard test_file("test_efc_freshness_reuse.bin", content_a);

	BoundFileSystem cfs_bound(*fresh_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);

	// First read populates the cache.
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);
	}
	REQUIRE(CountCachedBlocks(cache) == 1);
	auto cached_file = cache.GetOrCreateCachedFile(test_file.GetPath());
	optional<timestamp_t> original_valid_until;
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached_file->meta_lock);
		original_valid_until = cached_file->validation_info.cache_valid_until;
	}

	// Overwrite with same-size content. Within the freshness deadline the cached content is still served,
	// because the file provides no validators to detect the change.
	WriteTestContent(test_file.GetPath(), content_b);
	fresh_fs->max_age_micros *= 2;
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);
	}
	REQUIRE(CountCachedBlocks(cache) == 1);
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached_file->meta_lock);
		REQUIRE(cached_file->validation_info.cache_valid_until == original_valid_until);
	}
}

TEST_CASE("NO_VALIDATION retains and enforces the initial freshness deadline", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	auto fresh_fs = make_uniq<FreshnessOnlyFileSystem>();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(BLOCK_SIZE, 'A');
	const string content_b(BLOCK_SIZE, 'B');
	const string content_c(BLOCK_SIZE, 'C');
	EFCTestFileGuard test_file("test_efc_no_validation_freshness.bin", content_a);

	BoundFileSystem cfs_bound(*fresh_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);
	}

	auto cached_file = cache.GetOrCreateCachedFile(test_file.GetPath());
	const auto expired_deadline = timestamp_t(0);
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached_file->meta_lock);
		REQUIRE(cached_file->validation_info.cache_valid_until != nullopt);
		cached_file->validation_info.cache_valid_until = expired_deadline;
	}

	WriteTestContent(test_file.GetPath(), content_b);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_b);
	}

	// Validate cache metadata.
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached_file->meta_lock);
		REQUIRE(cached_file->validation_info.cache_valid_until != nullopt);
		REQUIRE(*cached_file->validation_info.cache_valid_until != expired_deadline);
	}

	// The refreshed metadata allows the current file contents to be cached again.
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_b);
	}
	REQUIRE(CountCachedBlocks(cache) == 1);

	// NO_VALIDATION reuses the refreshed cache while its new deadline is fresh.
	WriteTestContent(test_file.GetPath(), content_c);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_b);
	}
}

TEST_CASE("File with freshness deadline is invalidated when the file size changes", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	auto fresh_fs = make_uniq<FreshnessOnlyFileSystem>();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(BLOCK_SIZE, 'A');
	const string content_b(BLOCK_SIZE * 2, 'B');
	EFCTestFileGuard test_file("test_efc_freshness_size_change.bin", content_a);

	BoundFileSystem cfs_bound(*fresh_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);
	}
	REQUIRE(CountCachedBlocks(cache) == 1);

	// Overwrite with larger content: the size mismatch invalidates the cache despite the freshness deadline.
	WriteTestContent(test_file.GetPath(), content_b);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(handle->GetFileSize() == content_b.size());
		REQUIRE(ReadFull(*handle, content_b.size()) == content_b);
	}
	REQUIRE(TotalCachedBytes(cache) == content_b.size());
}

TEST_CASE("Long-lived handle does not use cache after the freshness deadline", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	auto fresh_fs = make_uniq<FreshnessOnlyFileSystem>();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(BLOCK_SIZE, 'A');
	const string content_b(BLOCK_SIZE, 'B');
	EFCTestFileGuard test_file("test_efc_freshness_long_lived_handle.bin", content_a);

	BoundFileSystem cfs_bound(*fresh_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
	                           FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);

	auto cached_file = cache.GetOrCreateCachedFile(test_file.GetPath());
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached_file->meta_lock);
		cached_file->validation_info.cache_valid_until = timestamp_t(Timestamp::GetCurrentTimestamp().value - 1);
	}

	WriteTestContent(test_file.GetPath(), content_b);
	REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_b);
}

TEST_CASE("Long-lived handle with validators stops using cache after the freshness deadline", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto validating_fs = make_uniq<CachePolicyFileSystem>();
	validating_fs->cache_valid_until = timestamp_t(Timestamp::GetCurrentTimestamp().value + 600 * 1000000LL);

	const idx_t block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(block_size, 'A');
	const string content_b(block_size, 'B');
	EFCTestFileGuard test_file("test_efc_validator_freshness_long_lived_handle.bin", content_a);

	BoundFileSystem cfs_bound(*validating_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, *db.instance);
	auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
	                           FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*handle, block_size) == content_a);
	REQUIRE(validating_fs->stats_count == 1);

	auto cached_file = cache.GetOrCreateCachedFile(test_file.GetPath());
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached_file->meta_lock);
		cached_file->validation_info.cache_valid_until = timestamp_t(Timestamp::GetCurrentTimestamp().value - 1);
	}
	WriteTestContent(test_file.GetPath(), content_b);

	REQUIRE(ReadFull(*handle, block_size) == content_b);
	REQUIRE(validating_fs->stats_count == 1);
}

TEST_CASE("File marked as not cacheable does not retain cached blocks", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto policy_fs = make_uniq<CachePolicyFileSystem>();

	const idx_t block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(block_size, 'A');
	const string content_b(block_size, 'B');
	EFCTestFileGuard test_file("test_efc_no_store.bin", content_a);
	BoundFileSystem cfs_bound(*policy_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, block_size) == content_a);
	}
	REQUIRE(CountCachedBlocks(cache) == 1);

	WriteTestContent(test_file.GetPath(), content_b);
	policy_fs->cache_valid_until = timestamp_t::ninfinity();
	policy_fs->version_tag = "v2";
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, block_size) == content_b);
	}
	REQUIRE(CountCachedBlocks(cache) == 0);
}

TEST_CASE("Explicit cache reuse prohibition is honored under NO_VALIDATION", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto policy_fs = make_uniq<CachePolicyFileSystem>();
	policy_fs->cache_valid_until = timestamp_t::ninfinity();

	const idx_t block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(block_size, 'A');
	const string content_b(block_size, 'B');
	EFCTestFileGuard test_file("test_efc_no_reuse_no_validation.bin", content_a);
	BoundFileSystem cfs_bound(*policy_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, block_size) == content_a);
	}
	REQUIRE(CountCachedBlocks(cache) == 0);

	WriteTestContent(test_file.GetPath(), content_b);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, block_size) == content_b);
	}
	REQUIRE(CountCachedBlocks(cache) == 0);
}

TEST_CASE("Expired freshness deadline is not served from cache", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	auto fresh_fs = make_uniq<FreshnessOnlyFileSystem>();
	fresh_fs->max_age_micros = -1000000; // deadline is always in the past

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(BLOCK_SIZE, 'A');
	const string content_b(BLOCK_SIZE, 'B'); // same size as content_a
	EFCTestFileGuard test_file("test_efc_freshness_expired.bin", content_a);

	BoundFileSystem cfs_bound(*fresh_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);

	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);
	}

	// Overwrite with same-size content: the expired deadline prevents serving stale cached data.
	WriteTestContent(test_file.GetPath(), content_b);
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_b);
	}
}

TEST_CASE("Cache-only reads do not undo a renewed freshness deadline", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	CachePolicyFileSystem fs;
	BoundFileSystem bound(fs, db.instance->GetContext());
	CachingFileSystem cfs(bound, *db.instance);
	const string content(4096, 'x');
	EFCTestFileGuard file("test_efc_renewed_deadline.bin", content);
	fs.cache_valid_until = timestamp_t(Timestamp::GetCurrentTimestamp().value + 60LL * 1000000);
	auto initial =
	    cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*initial, content.size()) == content);
	auto lazy =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);

	fs.cache_valid_until = timestamp_t(fs.cache_valid_until.value + 60LL * 1000000);
	auto renewed =
	    cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(lazy->TryReadResident(content.size(), 0));
	REQUIRE(ReadFull(*lazy, content.size()) == content);
	auto cached = db.instance->GetExternalFileCache().GetOrCreateCachedFile(file.GetPath());
	annotated_lock_guard<annotated_shared_mutex> guard(cached->meta_lock);
	REQUIRE(cached->validation_info.cache_valid_until);
	REQUIRE(*cached->validation_info.cache_valid_until == fs.cache_valid_until);
	REQUIRE(fs.stats_count == 2);
}

TEST_CASE("Resident reads defer validator and deadline reconciliation to the ordinary path", "[external_file_cache]") {
	const bool change_version = GENERATE(false, true);
	DuckDB db = MakeCacheLocalFilesDB();
	CachePolicyFileSystem fs;
	BoundFileSystem bound(fs, db.instance->GetContext());
	CachingFileSystem cfs(bound, *db.instance);
	const string content(4096, 'x');
	EFCTestFileGuard file("test_efc_resident_reconciliation.bin", content);
	const auto initial_deadline = timestamp_t(Timestamp::GetCurrentTimestamp().value + 60LL * 1000000);
	fs.cache_valid_until = initial_deadline;
	auto initial =
	    cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*initial, content.size()) == content);

	fs.cache_valid_until = timestamp_t(initial_deadline.value + 60LL * 1000000);
	if (change_version) {
		fs.version_tag = "v2";
	}
	auto renewed =
	    cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(file.GetPath()), FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*renewed, content.size()) == content);
	REQUIRE(renewed->TryReadResident(content.size(), 0));
	REQUIRE_FALSE(initial->TryReadResident(content.size(), 0));

	auto &cache = db.instance->GetExternalFileCache();
	auto cached = cache.GetOrCreateCachedFile(file.GetPath());
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached->meta_lock);
		REQUIRE(cached->validation_info.version_tag == fs.version_tag);
		REQUIRE(cached->validation_info.cache_valid_until == optional<timestamp_t>(fs.cache_valid_until));
	}
	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(fs.stats_count == 2);

	// A failed resident attempt leaves the normal read to apply its policy.
	REQUIRE(ReadFull(*initial, content.size()) == content);
	{
		annotated_lock_guard<annotated_shared_mutex> guard(cached->meta_lock);
		REQUIRE(cached->validation_info.version_tag == "v1");
		REQUIRE(cached->validation_info.cache_valid_until == optional<timestamp_t>(initial_deadline));
	}
	// With another version, the cached block is dropped before the read instead of after it, so the read does
	// not return a block of the other version and the block it fetched stays cached.
	REQUIRE(CountCachedBlocks(cache) == 1);
	REQUIRE(fs.stats_count == 2);
}

TEST_CASE("Waiter on a loading block refetches when the response prohibits sharing", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto policy_fs = make_uniq<BlockingCachePolicyFileSystem>();

	const idx_t block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content(block_size, 'A');
	EFCTestFileGuard test_file("test_efc_loading_waiter.bin", content);
	BoundFileSystem cfs_bound(*policy_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);

	// Open both handles while the policy still allows sharing.
	auto handle_a = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
	                             FileFlags::FILE_FLAGS_READ);
	auto handle_b = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
	                             FileFlags::FILE_FLAGS_READ);

	// Content responses prohibit reuse, and hang until released.
	policy_fs->cache_valid_until = timestamp_t::ninfinity();
	policy_fs->BlockReads();

	string result_a;
	string result_b;
	std::thread reader_a([&]() { result_a = ReadFull(*handle_a, block_size); });
	// Once reader A's fetch is in flight, the block is LOADING, so reader B waits on it.
	policy_fs->WaitForReadCount(1);
	const bool resident_while_loading = bool(handle_b->TryReadResident(block_size, 0));

	annotated_mutex reader_b_lock;
	std::condition_variable reader_b_started;
	bool reader_b_is_started = false;
	std::thread reader_b([&]() {
		{
			annotated_lock_guard<annotated_mutex> guard(reader_b_lock);
			reader_b_is_started = true;
			reader_b_started.notify_one();
		}
		result_b = ReadFull(*handle_b, block_size);
	});
	{
		annotated_unique_lock<annotated_mutex> guard(reader_b_lock);
		reader_b_started.wait(guard, [&]() DUCKDB_REQUIRES(reader_b_lock) { return reader_b_is_started; });
	}
	policy_fs->ReleaseReads();

	reader_a.join();
	reader_b.join();
	REQUIRE_FALSE(resident_while_loading);
	REQUIRE(result_a == content);
	REQUIRE(result_b == content);
	// Reader B must not consume reader A's response: each reader issues its own request.
	REQUIRE(policy_fs->GetReadCount() == 2);
	REQUIRE(CountCachedBlocks(cache) == 0);
}

TEST_CASE("An evicted block held by an in-flight read is fetched once", "[external_file_cache]") {
	const bool resident_prefix = GENERATE(false, true);
	DuckDB db = MakeCacheLocalFilesDB();
	Connection con(db);
	REQUIRE(!con.Query("SET threads=1")->HasError());
	REQUIRE(!con.Query("SET async_threads=0")->HasError());
	const idx_t BLOCK_SIZE = 2097152;
	const idx_t SMALL_READ = 4096;
	REQUIRE(
	    !con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE))->HasError());

	auto content = MakeTestContent(BLOCK_SIZE * 3);
	EFCTestFileGuard test_file("test_efc_held_evicted_block.bin", content);
	auto blocking_fs = make_uniq<LocationBlockingFileSystem>();
	BoundFileSystem cfs_bound(*blocking_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	auto handle_a =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	auto handle_b =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);

	REQUIRE(ReadFull(*handle_b, 100, BLOCK_SIZE) == content.substr(BLOCK_SIZE, 100));
	REQUIRE(blocking_fs->TakeReads() == vector<FileRange> {{BLOCK_SIZE, BLOCK_SIZE}});

	const idx_t read_start = BLOCK_SIZE - SMALL_READ * (resident_prefix ? 2 : 1);
	const idx_t read_size = BLOCK_SIZE + 100 - read_start;
	if (resident_prefix) {
		REQUIRE(ReadFull(*handle_a, SMALL_READ, read_start) == content.substr(read_start, SMALL_READ));
		REQUIRE(blocking_fs->TakeReads() == vector<FileRange> {{read_start, SMALL_READ}});
	}

	blocking_fs->BlockReadsAt(BLOCK_SIZE - SMALL_READ);
	string result_a;
	std::thread reader_a([&]() { result_a = ReadFull(*handle_a, read_size, read_start); });
	blocking_fs->WaitForBlockedRead();
	auto cached_file = db.instance->GetExternalFileCache().GetOrCreateCachedFile(test_file.GetPath());
	auto blocks = db.instance->GetExternalFileCache().AcquireBlocks(*cached_file, read_start, read_size, BLOCK_SIZE);
	auto prefix_readers = [&]() {
		if (!resident_prefix) {
			return 0;
		}
		annotated_lock_guard<annotated_mutex> guard(blocks[0]->mtx);
		return blocks[0]->block_handle->GetMemory().GetReaders();
	};
	const auto readers_before = prefix_readers();
	const bool resident_while_loading = bool(handle_a->TryReadResident(read_size, read_start));
	const auto readers_after = prefix_readers();
	blocks.clear();
	auto evict = con.Query("SET memory_limit='2MB'");
	auto restore = con.Query("SET memory_limit='1GB'");
	auto result_b = ReadFull(*handle_b, 100, BLOCK_SIZE);
	blocking_fs->ReleaseReads();
	reader_a.join();

	REQUIRE_FALSE(resident_while_loading);
	REQUIRE((!resident_prefix || readers_before > 0));
	REQUIRE(readers_before == readers_after);
	REQUIRE(!evict->HasError());
	REQUIRE(!restore->HasError());
	REQUIRE(result_a == content.substr(read_start, read_size));
	REQUIRE(result_b == content.substr(BLOCK_SIZE, 100));
	REQUIRE(blocking_fs->TakeReads() ==
	        vector<FileRange> {{BLOCK_SIZE - SMALL_READ, SMALL_READ}, {BLOCK_SIZE, BLOCK_SIZE}});
}

TEST_CASE("Content response can prohibit cache reuse", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto policy_fs = make_uniq<CachePolicyFileSystem>();

	const idx_t block_size = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(block_size, 'A');
	const string content_b(block_size, 'B');
	EFCTestFileGuard test_file("test_efc_content_policy.bin", content_a);
	BoundFileSystem cfs_bound(*policy_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);

	auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
	                           FileFlags::FILE_FLAGS_READ);
	// Cache validation expiration is found after a successful open.
	policy_fs->cache_valid_until = timestamp_t::ninfinity();
	REQUIRE(ReadFull(*handle, block_size) == content_a);
	REQUIRE(CountCachedBlocks(cache) == 0);

	WriteTestContent(test_file.GetPath(), content_b);
	REQUIRE(ReadFull(*handle, block_size) == content_b);
	REQUIRE(CountCachedBlocks(cache) == 0);
}

TEST_CASE("No-metadata file is not cached and always returns fresh content", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &cache = db_instance.GetExternalFileCache();

	auto no_meta_fs = make_uniq<EFCNoMetadataFileSystem>();

	const idx_t BLOCK_SIZE = cache.GetCacheMaxBlockSize(TestDirectoryPath());
	const string content_a(BLOCK_SIZE, 'A');
	const string content_b(BLOCK_SIZE * 2, 'B');
	EFCTestFileGuard test_file("test_efc_no_metadata.bin", content_a);

	BoundFileSystem cfs_bound(*no_meta_fs, db.instance->GetContext());

	CachingFileSystem cfs(cfs_bound, db_instance);

	// First read: data is fetched from source.  No blocks should be stored in the cache.
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(handle->GetFileSize() == content_a.size());
		REQUIRE(ReadFull(*handle, BLOCK_SIZE) == content_a);
	}
	REQUIRE(CountCachedBlocks(cache) == 0);

	// Overwrite the file with larger content.
	WriteTestContent(test_file.GetPath(), content_b);

	// Second read: file size and content must reflect the new version, not the cached one.
	{
		auto handle = cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(test_file.GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		REQUIRE(handle->GetFileSize() == content_b.size());
		REQUIRE(ReadFull(*handle, content_b.size()) == content_b);
	}
	REQUIRE(CountCachedBlocks(cache) == 0);
}

TEST_CASE("Dropping cache blocks preserves existing readers and starts a new generation", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto cached_file = cache.GetOrCreateCachedFile("drop-blocks-test");

	constexpr idx_t BLOCK_SIZE = 4096;
	constexpr idx_t LOCATION = 7 * BLOCK_SIZE;
	auto acquired = cache.AcquireBlocks(*cached_file, LOCATION, 2 * BLOCK_SIZE, BLOCK_SIZE);
	REQUIRE(acquired.size() == 2);
	{
		const annotated_lock_guard<annotated_mutex> guard(acquired[0]->mtx);
		acquired[0]->state = CacheBlockState::LOADED;
		acquired[0]->nr_bytes = BLOCK_SIZE;
	}
	const auto generation = cache.GetContentGeneration(*cached_file);

	cache.DropBlocks(*cached_file);
	REQUIRE(cache.GetContentGeneration(*cached_file) == generation + 1);

	// Existing readers retain the blocks they hold
	{
		const annotated_lock_guard<annotated_mutex> guard(acquired[0]->mtx);
		REQUIRE(acquired[0]->state == CacheBlockState::LOADED);
		REQUIRE(acquired[0]->nr_bytes == BLOCK_SIZE);
	}
	// Future readers receive fresh blocks
	auto replacements = cache.AcquireBlocks(*cached_file, LOCATION, 2 * BLOCK_SIZE, BLOCK_SIZE);
	REQUIRE(replacements.size() == 2);
	REQUIRE(replacements[0] != acquired[0]);
	REQUIRE(replacements[1] != acquired[1]);
}

TEST_CASE("Metadata eviction stops when enough memory is reclaimed", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto &buffer_pool = db.instance->GetBufferPool();
	const auto initial_memory = buffer_pool.GetUsedMemory();
	constexpr idx_t FILE_COUNT = 20;
	constexpr idx_t EVICT_COUNT = 5;
	constexpr idx_t BLOCK_SIZE = 1024;
	idx_t block_count = 0;
	SECTION("Large metadata reservations") {
		block_count = 1024;
	}
	SECTION("Metadata reservations below the memory counter flush threshold") {
		block_count = 4;
	}

	idx_t file_memory = 0;
	for (idx_t i = 0; i < FILE_COUNT; i++) {
		auto file = cache.GetOrCreateCachedFile(StringUtil::Format("metadata-eviction-%02llu", i));
		cache.AcquireBlocks(*file, 0, block_count * BLOCK_SIZE, BLOCK_SIZE);
		if (i == 0) {
			file_memory = buffer_pool.GetUsedMemory() - initial_memory;
		}
	}
	REQUIRE(file_memory > 0);
	REQUIRE(cache.GetCachedFileCount() == FILE_COUNT);
	REQUIRE(buffer_pool.GetUsedMemory() == initial_memory + FILE_COUNT * file_memory);

	const auto limit = initial_memory + (FILE_COUNT - EVICT_COUNT) * file_memory;
	buffer_pool.SetLimit(db.instance->GetContext(), limit, "");
	REQUIRE(buffer_pool.GetUsedMemory() == limit);
	REQUIRE(cache.GetCachedFileCount() == FILE_COUNT - EVICT_COUNT);

	// The newest files keep their metadata; looking up an evicted file creates an empty one.
	for (idx_t i = 0; i < FILE_COUNT; i++) {
		auto file = cache.GetOrCreateCachedFile(StringUtil::Format("metadata-eviction-%02llu", i));
		const annotated_lock_guard<annotated_shared_mutex> guard(file->map_lock);
		REQUIRE(file->blocks.size() == (i < EVICT_COUNT ? 0 : block_count));
	}
}

TEST_CASE("Metadata eviction accounts for files retained by readers", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	auto &object_cache = db.instance->GetObjectCache();
	auto &buffer_pool = db.instance->GetBufferPool();
	const auto initial_memory = buffer_pool.GetUsedMemory();
	constexpr idx_t FILE_COUNT = 3;
	constexpr idx_t BLOCK_COUNT = 1024;
	constexpr idx_t BLOCK_SIZE = 1024;

	shared_ptr<ExternalFileCache::CachedFile> retained_file;
	for (idx_t i = 0; i < FILE_COUNT; i++) {
		auto file = cache.GetOrCreateCachedFile(StringUtil::Format("retained-metadata-%llu", i));
		cache.AcquireBlocks(*file, 0, BLOCK_COUNT * BLOCK_SIZE, BLOCK_SIZE);
		if (i == 0) {
			retained_file = file;
		}
	}
	const auto entry_memory = object_cache.GetCurrentMemory() / FILE_COUNT;
	const auto total_memory = buffer_pool.GetUsedMemory();
	const auto file_memory = (total_memory - initial_memory) / FILE_COUNT;
	const auto metadata_memory = file_memory - entry_memory;
	REQUIRE(metadata_memory > entry_memory);

	// Removing the oldest entry only frees its entry reservation while a reader retains the file.
	const auto limit = total_memory - entry_memory - file_memory;
	buffer_pool.SetLimit(db.instance->GetContext(), limit, "");
	REQUIRE(buffer_pool.GetUsedMemory() == limit);
	REQUIRE(cache.GetCachedFileCount() == 1);
	{
		const annotated_lock_guard<annotated_shared_mutex> guard(retained_file->map_lock);
		REQUIRE(retained_file->blocks.size() == BLOCK_COUNT);
	}

	retained_file.reset();
	REQUIRE(buffer_pool.GetUsedMemory() == initial_memory + file_memory);
}

TEST_CASE("Request sizing can make every read cover the aligned blocks around it", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 4096;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));
	con.Query("SET external_file_cache_request_sizing='GRID'");

	const idx_t FILE_SIZE = 5 * BLOCK_SIZE;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_request_sizing_grid.bin", content);

	// a reader that sizes its own requests reads whole blocks
	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), ReaderSizedFlags());
	recording_fs->TakeReads();

	REQUIRE(ReadFull(*handle, 100, BLOCK_SIZE + 10) == content.substr(BLOCK_SIZE + 10, 100));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{BLOCK_SIZE, BLOCK_SIZE}});
}

TEST_CASE("Request sizing can make every read cover exactly the requested bytes", "[external_file_cache]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto recording_fs = make_uniq<EFCTrackingFileSystem>();

	const idx_t BLOCK_SIZE = 4096;
	Connection con(db);
	con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", BLOCK_SIZE));
	con.Query("SET external_file_cache_request_sizing='EXACT'");

	const idx_t FILE_SIZE = 5 * BLOCK_SIZE;
	auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_request_sizing_exact.bin", content);

	// a reader sized by the cache reads exactly the requested bytes
	BoundFileSystem cfs_bound(*recording_fs, db.instance->GetContext());
	CachingFileSystem cfs(cfs_bound, db_instance);
	auto handle =
	    cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);
	recording_fs->TakeReads();

	REQUIRE(ReadFull(*handle, 100, BLOCK_SIZE + 10) == content.substr(BLOCK_SIZE + 10, 100));
	REQUIRE(recording_fs->TakeReads() == vector<FileRange> {{BLOCK_SIZE + 10, 100}});
}

//===----------------------------------------------------------------------===//
// external_file_cache_directory
//===----------------------------------------------------------------------===//

namespace {

constexpr idx_t DIRECTORY_BLOCK_SIZE = 16384;

//! A database instance that reads remote files through a cache directory, standing in for one process
struct DirectoryCacheInstance {
	explicit DirectoryCacheInstance(const string &directory)
	    : db(nullptr), con(db), bound_fs(fs, db.instance->GetContext()), cfs(bound_fs, *db.instance) {
		Run(StringUtil::Format("SET external_file_cache_remote_max_block_size=%llu", DIRECTORY_BLOCK_SIZE));
		if (!directory.empty()) {
			Run("SET external_file_cache_directory='" + directory + "'");
		}
	}

	void Run(const string &query) {
		REQUIRE(!con.Query(query)->HasError());
	}

	string Read(const string &path, idx_t size, idx_t offset = 0) {
		auto handle =
		    cfs.OpenFile(db.instance->GetContext(), MakeValidatingOpenFileInfo(path), FileFlags::FILE_FLAGS_READ);
		return ReadFull(*handle, size, offset);
	}

	DuckDB db;
	Connection con;
	CachePolicyFileSystem fs;
	BoundFileSystem bound_fs;
	CachingFileSystem cfs;
};

vector<string> ListDirectoryBlocks(const string &directory) {
	vector<string> result;
	auto &fs = TestLocalFileSystem();
	fs.ListFiles(directory,
	             [&](const string &name, bool is_directory) { result.push_back(fs.JoinPath(directory, name)); });
	std::sort(result.begin(), result.end());
	return result;
}

idx_t DirectorySize(const string &directory) {
	idx_t result = 0;
	for (auto &file : ListDirectoryBlocks(directory)) {
		result += NumericCast<idx_t>(TestLocalFileSystem().OpenFile(file, FileFlags::FILE_FLAGS_READ)->GetFileSize());
	}
	return result;
}

string EmptyCacheDirectory(const string &name) {
	auto directory = TestCreatePath(name);
	TestDeleteDirectory(directory);
	return directory;
}

} // namespace

TEST_CASE("Blocks in the cache directory are read by other instances and after a restart", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_shared");
	const idx_t FILE_SIZE = 3 * DIRECTORY_BLOCK_SIZE + 100;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_shared.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		// the first instance fetches the blocks and stores them in the directory
		DirectoryCacheInstance first(directory);
		REQUIRE(first.Read(remote_path, FILE_SIZE) == content);
		REQUIRE(first.fs.TakeReads().size() == 4);
		REQUIRE(ListDirectoryBlocks(directory).size() == 4);

		// a second instance that runs at the same time reads them from there
		DirectoryCacheInstance second(directory);
		REQUIRE(second.Read(remote_path, FILE_SIZE) == content);
		REQUIRE(second.fs.TakeReads().empty());
		// a block that was evicted from memory comes back from the directory as well
		second.db.instance->GetExternalFileCache().SetEnabled(false);
		second.db.instance->GetExternalFileCache().SetEnabled(true);
		REQUIRE(second.Read(remote_path, 100, DIRECTORY_BLOCK_SIZE + 10) ==
		        content.substr(DIRECTORY_BLOCK_SIZE + 10, 100));
		REQUIRE(second.fs.TakeReads().empty());
	}
	// the blocks outlive the instances that wrote them
	DirectoryCacheInstance restarted(directory);
	REQUIRE(restarted.Read(remote_path, FILE_SIZE) == content);
	REQUIRE(restarted.fs.TakeReads().empty());
	REQUIRE(ListDirectoryBlocks(directory).size() == 4);
}

TEST_CASE("A changed file does not read the blocks of its previous version from the cache directory",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_version");
	const idx_t FILE_SIZE = 2 * DIRECTORY_BLOCK_SIZE;
	const string content_a(FILE_SIZE, 'A');
	const string content_b(FILE_SIZE, 'B');
	EFCTestFileGuard test_file("test_efc_directory_version.bin", content_a);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		DirectoryCacheInstance first(directory);
		REQUIRE(first.Read(remote_path, FILE_SIZE) == content_a);
	}
	// same path and size, different version
	WriteTestContent(test_file.GetPath(), content_b);
	{
		DirectoryCacheInstance second(directory);
		second.fs.version_tag = "v2";
		REQUIRE(second.Read(remote_path, FILE_SIZE) == content_b);
		REQUIRE(second.fs.TakeReads().size() == 2);
	}
	// both versions are stored; each reader finds the blocks of the version it sees
	REQUIRE(ListDirectoryBlocks(directory).size() == 4);
	DirectoryCacheInstance third(directory);
	third.fs.version_tag = "v2";
	REQUIRE(third.Read(remote_path, FILE_SIZE) == content_b);
	REQUIRE(third.fs.TakeReads().empty());
}

TEST_CASE("Damaged and missing blocks of the cache directory are fetched again", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_damaged");
	const idx_t FILE_SIZE = 4 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_damaged.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		DirectoryCacheInstance first(directory);
		REQUIRE(first.Read(remote_path, FILE_SIZE) == content);
	}
	auto blocks = ListDirectoryBlocks(directory);
	REQUIRE(blocks.size() == 4);
	auto &local_fs = TestLocalFileSystem();
	// one block is removed, one is cut short, and one has a flipped byte
	local_fs.RemoveFile(blocks[0]);
	{
		auto handle = local_fs.OpenFile(blocks[1], FileFlags::FILE_FLAGS_WRITE);
		handle->Truncate(100);
	}
	{
		auto handle = local_fs.OpenFile(blocks[2], FileFlags::FILE_FLAGS_WRITE);
		char damaged = '!';
		handle->Write(TestServicesContext(), &damaged, 1, 1000);
	}
	{
		DirectoryCacheInstance second(directory);
		REQUIRE(second.Read(remote_path, FILE_SIZE) == content);
		REQUIRE(second.fs.TakeReads().size() == 3);
	}
	// the fetched blocks replaced the damaged ones
	{
		DirectoryCacheInstance third(directory);
		REQUIRE(third.Read(remote_path, FILE_SIZE) == content);
		REQUIRE(third.fs.TakeReads().empty());
	}

	// blocks, and the directory itself, can disappear while a file is being read
	DirectoryCacheInstance fourth(directory);
	auto handle = fourth.cfs.OpenFile(fourth.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
	                                  FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*handle, DIRECTORY_BLOCK_SIZE) == content.substr(0, DIRECTORY_BLOCK_SIZE));
	REQUIRE(fourth.fs.TakeReads().empty());
	TestDeleteDirectory(directory);
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content);
	REQUIRE(fourth.fs.TakeReads().size() == 3);
}

TEST_CASE("The cache directory stays within the temporary directory size limit", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_budget");
	const idx_t BLOCK_COUNT = 64;
	const idx_t FILE_SIZE = BLOCK_COUNT * DIRECTORY_BLOCK_SIZE;
	const idx_t LIMIT = 16 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_budget.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	DirectoryCacheInstance first(directory);
	first.Run(StringUtil::Format("SET max_temp_directory_size='%llu B'", LIMIT));
	first.Run("SET threads=1");
	for (idx_t block_idx = 0; block_idx < BLOCK_COUNT; block_idx++) {
		const auto offset = block_idx * DIRECTORY_BLOCK_SIZE;
		REQUIRE(first.Read(remote_path, DIRECTORY_BLOCK_SIZE, offset) == content.substr(offset, DIRECTORY_BLOCK_SIZE));
		// a writer may pass the limit by the block it writes
		REQUIRE(DirectorySize(directory) <= LIMIT + 2 * DIRECTORY_BLOCK_SIZE);
	}
	REQUIRE(first.fs.TakeReads().size() == BLOCK_COUNT);
	REQUIRE(DirectorySize(directory) >= LIMIT / 2);

	// the blocks that were written last are the ones that are left
	DirectoryCacheInstance second(directory);
	second.Run(StringUtil::Format("SET max_temp_directory_size='%llu B'", LIMIT));
	const auto last_offset = (BLOCK_COUNT - 1) * DIRECTORY_BLOCK_SIZE;
	REQUIRE(second.Read(remote_path, DIRECTORY_BLOCK_SIZE, last_offset) == content.substr(last_offset));
	REQUIRE(second.fs.TakeReads().empty());
	REQUIRE(second.Read(remote_path, DIRECTORY_BLOCK_SIZE, 0) == content.substr(0, DIRECTORY_BLOCK_SIZE));
	REQUIRE(second.fs.TakeReads().size() == 1);

	// nothing is stored when the limit leaves no room
	TestDeleteDirectory(directory);
	DirectoryCacheInstance third(directory);
	third.Run("SET max_temp_directory_size='0 B'");
	REQUIRE(third.Read(remote_path, FILE_SIZE) == content);
	REQUIRE(ListDirectoryBlocks(directory).empty());
}

TEST_CASE("Only versioned remote files are stored in the cache directory", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_unused");
	const idx_t FILE_SIZE = 2 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_unused.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	// the setting is not set
	DirectoryCacheInstance unset("");
	REQUIRE(unset.Read(remote_path, FILE_SIZE) == content);
	// a local file
	DirectoryCacheInstance local(directory);
	local.Run("SET cache_local_files=true");
	REQUIRE(local.Read(test_file.GetPath(), FILE_SIZE) == content);
	// a file without a version tag whose last modified time is not old enough to tell versions apart
	DirectoryCacheInstance unversioned(directory);
	unversioned.fs.version_tag = "";
	unversioned.fs.last_modified = timestamp_t(Timestamp::GetCurrentTimestamp().value + Interval::MICROS_PER_HOUR);
	REQUIRE(unversioned.Read(remote_path, FILE_SIZE) == content);
	// a file whose responses may not be reused
	DirectoryCacheInstance prohibited(directory);
	prohibited.fs.cache_valid_until = timestamp_t::ninfinity();
	REQUIRE(prohibited.Read(remote_path, FILE_SIZE) == content);
	// temporary files are encrypted with a key that only this instance has
	DirectoryCacheInstance encrypted(directory);
	encrypted.Run("SET temp_file_encryption=true");
	REQUIRE(encrypted.Read(remote_path, FILE_SIZE) == content);

	REQUIRE(ListDirectoryBlocks(directory).empty());

	DirectoryCacheInstance stored(directory);
	REQUIRE(stored.Read(remote_path, FILE_SIZE) == content);
	REQUIRE(ListDirectoryBlocks(directory).size() == 2);
}

TEST_CASE("Reads of different ranges find the blocks of the cache directory", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_ranges");
	const idx_t MB = 1024ULL * 1024ULL;
	const idx_t FILE_SIZE = 5 * MB + 100;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_ranges.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	// every read below is a new instance with an empty cache in memory, at the default block size
	auto read = [&](idx_t offset, idx_t size) {
		DirectoryCacheInstance instance(directory);
		instance.Run("RESET external_file_cache_remote_max_block_size");
		// sized by the reader, as the reads of Parquet files are
		auto handle = instance.cfs.OpenFile(instance.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                                    ReaderSizedFlags());
		REQUIRE(ReadFull(*handle, size, offset) == content.substr(offset, size));
		return instance.fs.TakeReads();
	};
	// a read that straddles two directory blocks fetches and stores both
	REQUIRE(read(MB + MB / 2, MB) == vector<FileRange> {{MB, 2 * MB}});
	REQUIRE(ListDirectoryBlocks(directory).size() == 2);
	// reads contained in the stored blocks, at other offsets and lengths, read nothing from the file
	REQUIRE(read(MB + 10, 100).empty());
	REQUIRE(read(2 * MB - 1000, 2000).empty());
	REQUIRE(read(MB, 2 * MB).empty());
	// a read that overlaps the stored blocks fetches the rest
	REQUIRE(read(2 * MB + MB / 2, MB + MB / 2 + 10) == vector<FileRange> {{3 * MB, MB}, {4 * MB, MB}});
	// a read of the whole file fetches what is left at both ends
	REQUIRE(read(0, FILE_SIZE) == vector<FileRange> {{0, MB}, {5 * MB, 100}});
	REQUIRE(read(0, FILE_SIZE).empty());
	// every byte of the file is stored once
	REQUIRE(ListDirectoryBlocks(directory).size() == 6);
	REQUIRE(DirectorySize(directory) == FILE_SIZE + 6 * 32);
}

TEST_CASE("The last modified time is the version of a file without a version tag in the cache directory",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_modified");
	const idx_t FILE_SIZE = 2 * DIRECTORY_BLOCK_SIZE;
	const string content_a(FILE_SIZE, 'A');
	const string content_b(FILE_SIZE, 'B');
	EFCTestFileGuard test_file("test_efc_directory_modified.bin", content_a);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	const auto modified_a = Timestamp::FromEpochSeconds(1600000000);
	const auto modified_b = Timestamp::FromEpochSeconds(1700000000);
	auto read = [&](timestamp_t last_modified, const string &content) {
		DirectoryCacheInstance instance(directory);
		instance.fs.version_tag = "";
		instance.fs.last_modified = last_modified;
		REQUIRE(instance.Read(remote_path, FILE_SIZE) == content);
		return instance.fs.TakeReads().size();
	};
	REQUIRE(read(modified_a, content_a) == 2);
	REQUIRE(read(modified_a, content_a) == 0);
	REQUIRE(ListDirectoryBlocks(directory).size() == 2);
	// same path and size, modified later
	WriteTestContent(test_file.GetPath(), content_b);
	REQUIRE(read(modified_b, content_b) == 2);
	REQUIRE(read(modified_b, content_b) == 0);
	REQUIRE(ListDirectoryBlocks(directory).size() == 4);
}

TEST_CASE("Files that the cache directory did not write are neither counted nor removed", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_foreign");
	TestCreateDirectory(directory);
	auto &local_fs = TestLocalFileSystem();
	const auto database = local_fs.JoinPath(directory, "user.duckdb");
	const idx_t FILE_SIZE = 8 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_foreign.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	// files with other names, among them names that only resemble those of blocks
	const string hex(64, 'a');
	const vector<string> foreign_names {"notes.txt",
	                                    "data.block",
	                                    hex + ".block.bak",
	                                    hex.substr(1) + ".block",
	                                    StringUtil::Upper(hex) + ".block",
	                                    hex + ".block.tmp",
	                                    hex + ".block.not-a-uuid.tmp",
	                                    hex + ".block." + string(36, '-') + ".tmp"};
	const string foreign_content(4 * DIRECTORY_BLOCK_SIZE, 'x');
	for (auto &name : foreign_names) {
		WriteTestContent(local_fs.JoinPath(directory, name), foreign_content);
	}
	// a directory with the name of a block
	TestCreateDirectory(local_fs.JoinPath(directory, string(64, 'b') + ".block"));

	DirectoryCacheInstance instance(directory);
	instance.Run("ATTACH '" + database + "' AS u");
	instance.Run("CREATE TABLE u.t AS SELECT range AS i FROM range(100000)");
	instance.Run("CHECKPOINT u");
	// the limit is smaller than the files that are already there: they do not count, so blocks are still stored
	const idx_t LIMIT = 4 * DIRECTORY_BLOCK_SIZE;
	instance.Run(StringUtil::Format("SET max_temp_directory_size='%llu B'", LIMIT));
	instance.Run("SET threads=1");
	for (idx_t offset = 0; offset < FILE_SIZE; offset += DIRECTORY_BLOCK_SIZE) {
		REQUIRE(instance.Read(remote_path, DIRECTORY_BLOCK_SIZE, offset) ==
		        content.substr(offset, DIRECTORY_BLOCK_SIZE));
	}
	idx_t block_count = 0;
	for (auto &file : ListDirectoryBlocks(directory)) {
		const auto name = local_fs.ExtractName(file);
		block_count += name.size() == 70 && name[0] != 'a' && name[0] != 'A' && local_fs.FileExists(file);
	}
	// blocks were stored and evicted within the limit
	REQUIRE(block_count >= 1);
	REQUIRE(block_count <= 5);
	// everything else is as it was
	for (auto &name : foreign_names) {
		auto handle = local_fs.OpenFile(local_fs.JoinPath(directory, name), FileFlags::FILE_FLAGS_READ);
		REQUIRE(NumericCast<idx_t>(handle->GetFileSize()) == foreign_content.size());
	}
	REQUIRE(local_fs.DirectoryExists(local_fs.JoinPath(directory, string(64, 'b') + ".block")));
	instance.Run("DETACH u");
	instance.Run("ATTACH '" + database + "' AS u");
	auto result = instance.con.Query("SELECT count(*) FROM u.t");
	REQUIRE(CHECK_COLUMN(result, 0, {100000}));
}

TEST_CASE("Bytes fetched after a change are not stored under the old version in the cache directory",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_stale");
	const idx_t FILE_SIZE = 3 * DIRECTORY_BLOCK_SIZE;
	const string content_a(FILE_SIZE, 'A');
	const string content_b(FILE_SIZE, 'B');
	EFCTestFileGuard test_file("test_efc_directory_stale.bin", content_a);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		DirectoryCacheInstance first(directory);
		auto &context = first.db.instance->GetContext();
		// this reader does not validate the cache
		auto handle = first.cfs.OpenFile(context, MakeTestOpenFileInfo(remote_path), FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, DIRECTORY_BLOCK_SIZE) == content_a.substr(0, DIRECTORY_BLOCK_SIZE));
		handle.reset();
		// what it read through the handle that saw the version is stored
		REQUIRE(ListDirectoryBlocks(directory).size() == 1);
		// the file changes to v2
		WriteTestContent(test_file.GetPath(), content_b);
		first.fs.version_tag = "v2";
		handle = first.cfs.OpenFile(context, MakeTestOpenFileInfo(remote_path), FileFlags::FILE_FLAGS_READ);
		REQUIRE(ReadFull(*handle, DIRECTORY_BLOCK_SIZE, DIRECTORY_BLOCK_SIZE) ==
		        content_b.substr(DIRECTORY_BLOCK_SIZE, DIRECTORY_BLOCK_SIZE));
		// this handle read v2 while the version cached in memory is v1: nothing is stored
		REQUIRE(ListDirectoryBlocks(directory).size() == 1);
	}
	// the file is v1 again, for example restored with its old version tag
	WriteTestContent(test_file.GetPath(), content_a);
	DirectoryCacheInstance second(directory);
	REQUIRE(second.Read(remote_path, FILE_SIZE) == content_a);
	REQUIRE(second.fs.TakeReads().size() == 2);

	// a reader that does not validate reads the blocks of the version that it has in memory
	DirectoryCacheInstance third(directory);
	auto handle = third.cfs.OpenFile(third.db.instance->GetContext(), MakeTestOpenFileInfo(remote_path),
	                                 FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*handle, FILE_SIZE) == content_a);
	REQUIRE(third.fs.TakeReads().empty());
}

TEST_CASE("A removed cache directory is created again", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_removed");
	const idx_t FILE_SIZE = 2 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_removed.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	DirectoryCacheInstance instance(directory);
	REQUIRE(instance.Read(remote_path, DIRECTORY_BLOCK_SIZE) == content.substr(0, DIRECTORY_BLOCK_SIZE));
	TestDeleteDirectory(directory);
	REQUIRE(instance.Read(remote_path, DIRECTORY_BLOCK_SIZE, DIRECTORY_BLOCK_SIZE) ==
	        content.substr(DIRECTORY_BLOCK_SIZE));
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);

	// another directory is used from the next write on
	const auto other_directory = EmptyCacheDirectory("efc_directory_removed_other");
	instance.Run("SET external_file_cache_directory='" + other_directory + "'");
	EFCTestFileGuard other_file("test_efc_directory_removed_other.bin", content);
	REQUIRE(instance.Read(CACHING_TEST_REMOTE_PREFIX + other_file.GetPath(), FILE_SIZE) == content);
	REQUIRE(ListDirectoryBlocks(other_directory).size() == 2);
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
}

TEST_CASE("A temporary directory size limit lowered to zero stops writes to the cache directory",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_lowered");
	const idx_t FILE_SIZE = 2 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_lowered.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	DirectoryCacheInstance instance(directory);
	REQUIRE(instance.Read(remote_path, DIRECTORY_BLOCK_SIZE) == content.substr(0, DIRECTORY_BLOCK_SIZE));
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
	instance.Run("SET max_temp_directory_size='0 B'");
	REQUIRE(instance.Read(remote_path, DIRECTORY_BLOCK_SIZE, DIRECTORY_BLOCK_SIZE) ==
	        content.substr(DIRECTORY_BLOCK_SIZE));
	// nothing is written, and an instance without a budget does not remove the blocks other instances may use
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
}

TEST_CASE("Temporary files of the instance come out of the budget of the cache directory", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_swap");
	const auto temp_directory = EmptyCacheDirectory("efc_directory_swap_tmp");
	const idx_t BLOCK_COUNT = 64;
	const idx_t FILE_SIZE = BLOCK_COUNT * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_swap.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	DirectoryCacheInstance instance(directory);
	instance.Run("SET temp_directory='" + temp_directory + "'");
	instance.Run("SET threads=1");
	// a table that does not fit in memory leaves temporary files behind
	instance.Run("SET memory_limit='16MB'");
	instance.Run("CREATE TABLE big AS SELECT range AS i, hash(range) AS h FROM range(3000000)");
	instance.Run("SET memory_limit='1GB'");
	const auto used_swap = instance.db.instance->GetBufferManager().GetUsedSwap();
	REQUIRE(used_swap > 64 * DIRECTORY_BLOCK_SIZE);
	// what the limit leaves next to the temporary files is the budget of the cache directory
	const idx_t BUDGET = 8 * DIRECTORY_BLOCK_SIZE;
	instance.Run(StringUtil::Format("SET max_temp_directory_size='%llu B'", used_swap + BUDGET));
	for (idx_t offset = 0; offset < FILE_SIZE; offset += DIRECTORY_BLOCK_SIZE) {
		REQUIRE(instance.Read(remote_path, DIRECTORY_BLOCK_SIZE, offset) ==
		        content.substr(offset, DIRECTORY_BLOCK_SIZE));
		REQUIRE(DirectorySize(directory) <= BUDGET + 2 * DIRECTORY_BLOCK_SIZE);
	}
	REQUIRE(DirectorySize(directory) >= BUDGET / 2);
}

TEST_CASE("Reads keep their size when the cache directory cannot be used", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_rounding");
	const idx_t MB = 1024ULL * 1024ULL;
	const idx_t FILE_SIZE = 16 * MB;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_rounding.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	auto read = [&](const string &instance_directory, bool encrypted) {
		DirectoryCacheInstance instance(instance_directory);
		instance.Run("RESET external_file_cache_remote_max_block_size");
		if (encrypted) {
			instance.Run("SET temp_file_encryption=true");
		}
		auto handle = instance.cfs.OpenFile(instance.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                                    ReaderSizedFlags());
		REQUIRE(ReadFull(*handle, 100, MB + 10) == content.substr(MB + 10, 100));
		return instance.fs.TakeReads();
	};
	const auto plain = read("", false);
	REQUIRE(plain.size() == 1);
	REQUIRE(plain[0].length < MB);
	// with encrypted temporary files nothing is stored, so the read is not rounded out to a directory block either
	REQUIRE(read(directory, true) == plain);
	REQUIRE(ListDirectoryBlocks(directory).empty());
	REQUIRE(read(directory, false) == vector<FileRange> {{MB, MB}});
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
}

TEST_CASE("Cache blocks from before the cache directory was set are not stored in it", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_before");
	const idx_t MB = 1024ULL * 1024ULL;
	const idx_t FILE_SIZE = 16 * MB;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_before.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	DirectoryCacheInstance instance("");
	instance.Run("RESET external_file_cache_remote_max_block_size");
	auto handle = instance.cfs.OpenFile(instance.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
	                                    ReaderSizedFlags());
	// a block that does not start at a multiple of the directory block size
	const idx_t OFFSET = 5000;
	const idx_t SIZE = MB + MB / 2;
	REQUIRE(ReadFull(*handle, SIZE, OFFSET) == content.substr(OFFSET, SIZE));
	const auto reads = instance.fs.TakeReads();
	REQUIRE(reads.size() == 1);
	REQUIRE(reads[0].offset % MB != 0);

	instance.Run("SET external_file_cache_directory='" + directory + "'");
	// the block in memory is used as it is. The read is now rounded out to directory blocks, and what is fetched
	// around the block in memory is not made of directory blocks either: nothing is stored
	REQUIRE(ReadFull(*handle, SIZE, OFFSET) == content.substr(OFFSET, SIZE));
	for (auto &range : instance.fs.TakeReads()) {
		REQUIRE(range.length < MB);
	}
	REQUIRE(ListDirectoryBlocks(directory).empty());
	// once they are evicted, these blocks are fetched again with the ranges that they have, and not stored either
	instance.Run("SET memory_limit='1MB'");
	instance.Run("SET memory_limit='1GB'");
	REQUIRE(ReadFull(*handle, SIZE, OFFSET) == content.substr(OFFSET, SIZE));
	REQUIRE(!instance.fs.TakeReads().empty());
	REQUIRE(ListDirectoryBlocks(directory).empty());
	// blocks that are created from now on are stored
	REQUIRE(ReadFull(*handle, 100, 8 * MB + 10) == content.substr(8 * MB + 10, 100));
	REQUIRE(instance.fs.TakeReads() == vector<FileRange> {{8 * MB, MB}});
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
}

TEST_CASE("Instances that store the same blocks in the cache directory at the same time", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_concurrent");
	const idx_t BLOCK_COUNT = 64;
	const idx_t INSTANCE_COUNT = 4;
	const idx_t THREAD_COUNT = 4;
	const idx_t FILE_SIZE = BLOCK_COUNT * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_concurrent.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();

	vector<unique_ptr<DirectoryCacheInstance>> instances;
	for (idx_t i = 0; i < INSTANCE_COUNT; i++) {
		instances.push_back(make_uniq<DirectoryCacheInstance>(directory));
	}
	atomic<idx_t> wrong_reads(0);
	vector<std::thread> threads;
	for (idx_t i = 0; i < INSTANCE_COUNT * THREAD_COUNT; i++) {
		threads.emplace_back([&, i]() {
			auto &instance = *instances[i % INSTANCE_COUNT];
			auto handle = instance.cfs.OpenFile(instance.db.instance->GetContext(),
			                                    MakeValidatingOpenFileInfo(remote_path), FileFlags::FILE_FLAGS_READ);
			// every thread starts at another block and reads the whole file
			for (idx_t block_idx = 0; block_idx < BLOCK_COUNT; block_idx++) {
				const auto offset = (block_idx + i * 5) % BLOCK_COUNT * DIRECTORY_BLOCK_SIZE;
				if (ReadFull(*handle, DIRECTORY_BLOCK_SIZE, offset) != content.substr(offset, DIRECTORY_BLOCK_SIZE)) {
					wrong_reads++;
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(wrong_reads == 0);
	instances.clear();
	// every block is there once, complete, and nothing else is left behind
	REQUIRE(ListDirectoryBlocks(directory).size() == BLOCK_COUNT);
	REQUIRE(DirectorySize(directory) == FILE_SIZE + BLOCK_COUNT * 32);
	DirectoryCacheInstance reader(directory);
	REQUIRE(reader.Read(remote_path, FILE_SIZE) == content);
	REQUIRE(reader.fs.TakeReads().empty());
}

namespace {

//! DirectoryCacheInstance whose remote reads can be held back
struct BlockingDirectoryInstance {
	explicit BlockingDirectoryInstance(const string &directory)
	    : db(nullptr), con(db), bound_fs(fs, db.instance->GetContext()), cfs(bound_fs, *db.instance) {
		REQUIRE(!con.Query("SET external_file_cache_remote_max_block_size=16384")->HasError());
		REQUIRE(!con.Query("SET external_file_cache_directory='" + directory + "'")->HasError());
	}

	DuckDB db;
	Connection con;
	BlockingCachePolicyFileSystem fs;
	BoundFileSystem bound_fs;
	CachingFileSystem cfs;
};

} // namespace

TEST_CASE("A reader of a new version does not get the blocks an older reader took from the cache directory",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_older_reader");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	EFCTestFileGuard test_file("test_efc_directory_older_reader.bin", string(2 * SIZE, 'A'));
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		// another process stored block 0 of version v1
		DirectoryCacheInstance writer(directory);
		REQUIRE(writer.Read(remote_path, SIZE) == string(SIZE, 'A'));
	}
	BlockingDirectoryInstance instance(directory);
	auto open = [&]() {
		return instance.cfs.OpenFile(instance.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                             FileFlags::FILE_FLAGS_READ);
	};
	// a query opens version v1, the file is replaced, and a second query opens version v2
	auto older = open();
	WriteTestContent(test_file.GetPath(), string(2 * SIZE, 'B'));
	instance.fs.version_tag = "v2";
	auto newer = open();
	// the first query reads both blocks while the cached file is of version v2: it reads the file, not the directory
	instance.fs.BlockReads();
	std::thread reader([&]() { ReadFull(*older, 2 * SIZE); });
	const bool read_started = instance.fs.TryWaitForReadCount(1);
	instance.fs.ReleaseReads();
	reader.join();
	REQUIRE(read_started);
	REQUIRE(ReadFull(*newer, 2 * SIZE) == string(2 * SIZE, 'B'));
	// a later reader of version v2 does not find blocks of version v1 either
	DirectoryCacheInstance later(directory);
	later.fs.version_tag = "v2";
	REQUIRE(later.Read(remote_path, 2 * SIZE) == string(2 * SIZE, 'B'));
}

TEST_CASE("A block size changed during a fetch does not store bytes under another block", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_block_size_change");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	// three blocks of 16 KiB: 'A', 'B' and 'C'
	const auto content = string(SIZE, 'A') + string(SIZE, 'B') + string(SIZE, 'C');
	EFCTestFileGuard test_file("test_efc_directory_block_size_change.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		BlockingDirectoryInstance writer(directory);
		writer.fs.BlockReads();
		string fetched;
		std::thread reader([&]() {
			auto handle = writer.cfs.OpenFile(writer.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
			                                  FileFlags::FILE_FLAGS_READ);
			fetched = ReadFull(*handle, SIZE, SIZE);
		});
		const bool read_started = writer.fs.TryWaitForReadCount(1);
		// another connection doubles the block size while block 1 is fetched
		Connection other(writer.db);
		const bool size_set = !other.Query("SET external_file_cache_remote_max_block_size=32768")->HasError();
		writer.fs.ReleaseReads();
		reader.join();
		REQUIRE(read_started);
		REQUIRE(size_set);
		REQUIRE(fetched == string(SIZE, 'B'));
	}
	// with 32 KiB blocks, block 1 is the last 16 KiB of the file
	DirectoryCacheInstance later(directory);
	later.Run("SET external_file_cache_remote_max_block_size=32768");
	REQUIRE(later.Read(remote_path, SIZE, 2 * SIZE) == string(SIZE, 'C'));
	// the block that was fetched is found under the size it was fetched with
	DirectoryCacheInstance same(directory);
	REQUIRE(same.Read(remote_path, SIZE, SIZE) == string(SIZE, 'B'));
	REQUIRE(same.fs.TakeReads().empty());
}

TEST_CASE("Settings that change during a fetch do not store blocks elsewhere", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_setting_change");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(2 * SIZE);
	EFCTestFileGuard test_file("test_efc_directory_setting_change.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	BlockingDirectoryInstance writer(directory);
	writer.fs.BlockReads();
	string fetched;
	std::thread reader([&]() {
		auto handle = writer.cfs.OpenFile(writer.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                                  FileFlags::FILE_FLAGS_READ);
		fetched = ReadFull(*handle, SIZE);
	});
	const bool read_started = writer.fs.TryWaitForReadCount(1);
	// the directory is unset while the block is fetched: the block still goes where the read started
	Connection other(writer.db);
	const bool directory_reset = !other.Query("RESET external_file_cache_directory")->HasError();
	writer.fs.ReleaseReads();
	reader.join();
	REQUIRE(read_started);
	REQUIRE(directory_reset);
	REQUIRE(fetched == content.substr(0, SIZE));
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
}

TEST_CASE("Reads keep their size for files that cannot be stored in the cache directory", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_unversioned_rounding");
	const idx_t MB = 1024ULL * 1024ULL;
	const idx_t FILE_SIZE = 16 * MB;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_unversioned_rounding.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	auto read = [&](const string &instance_directory, bool versioned) {
		DirectoryCacheInstance instance(instance_directory);
		instance.Run("RESET external_file_cache_remote_max_block_size");
		if (!versioned) {
			// no version tag, and a last modified time that is not old enough to tell versions apart
			instance.fs.version_tag = "";
			instance.fs.last_modified = timestamp_t(Timestamp::GetCurrentTimestamp().value + Interval::MICROS_PER_HOUR);
		}
		auto handle = instance.cfs.OpenFile(instance.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                                    ReaderSizedFlags());
		REQUIRE(ReadFull(*handle, 100, MB + 10) == content.substr(MB + 10, 100));
		return instance.fs.TakeReads();
	};
	const auto plain = read("", false);
	REQUIRE(plain.size() == 1);
	REQUIRE(plain[0].length < MB);
	REQUIRE(read(directory, false) == plain);
	REQUIRE(ListDirectoryBlocks(directory).empty());
	REQUIRE(read(directory, true) == vector<FileRange> {{MB, MB}});
}

TEST_CASE("A cache directory that is not a valid local path is rejected", "[external_file_cache]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE(con.Query("SET external_file_cache_directory='file://not-localhost/cache'")->HasError());
	REQUIRE(con.Query("SET external_file_cache_directory='s3://bucket/cache'")->HasError());
	REQUIRE(con.Query("SET external_file_cache_directory=NULL")->HasError());
	auto result = con.Query("SELECT current_setting('external_file_cache_directory')");
	REQUIRE(CHECK_COLUMN(result, 0, {""}));
}

TEST_CASE("A block copied to the name of another block of the cache directory is not used", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_swapped");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	const auto content = string(SIZE, 'A') + string(SIZE, 'B');
	EFCTestFileGuard test_file("test_efc_directory_swapped.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		DirectoryCacheInstance writer(directory);
		REQUIRE(writer.Read(remote_path, 2 * SIZE) == content);
	}
	auto blocks = ListDirectoryBlocks(directory);
	REQUIRE(blocks.size() == 2);
	auto &local_fs = TestLocalFileSystem();
	local_fs.MoveFile(blocks[0], blocks[0] + ".swap");
	local_fs.MoveFile(blocks[1], blocks[0]);
	local_fs.MoveFile(blocks[0] + ".swap", blocks[1]);

	DirectoryCacheInstance reader(directory);
	REQUIRE(reader.Read(remote_path, 2 * SIZE) == content);
	REQUIRE(reader.fs.TakeReads().size() == 2);
}

TEST_CASE("A reader of a new version does not get the blocks an older reader read after it from the cache directory",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_older_reader_after");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	EFCTestFileGuard test_file("test_efc_directory_older_reader_after.bin", string(2 * SIZE, 'A'));
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		// another process stored both blocks of version v1
		DirectoryCacheInstance writer(directory);
		REQUIRE(writer.Read(remote_path, 2 * SIZE) == string(2 * SIZE, 'A'));
	}
	DirectoryCacheInstance instance(directory);
	auto open = [&]() {
		return instance.cfs.OpenFile(instance.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                             FileFlags::FILE_FLAGS_READ);
	};
	// a query opens version v1, the file is replaced, and a second query opens version v2
	auto older = open();
	WriteTestContent(test_file.GetPath(), string(2 * SIZE, 'B'));
	instance.fs.version_tag = "v2";
	auto newer = open();
	// the first query reads block 0, then block 1
	ReadFull(*older, SIZE);
	ReadFull(*older, SIZE, SIZE);
	REQUIRE(ReadFull(*newer, SIZE, SIZE) == string(SIZE, 'B'));
	REQUIRE(ReadFull(*newer, SIZE) == string(SIZE, 'B'));
}

TEST_CASE("Encryption of temporary files enabled during a fetch does not store blocks elsewhere",
          "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_encryption_change");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(2 * SIZE);
	EFCTestFileGuard test_file("test_efc_directory_encryption_change.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	BlockingDirectoryInstance writer(directory);
	writer.fs.BlockReads();
	string fetched;
	std::thread reader([&]() {
		auto handle = writer.cfs.OpenFile(writer.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
		                                  FileFlags::FILE_FLAGS_READ);
		fetched = ReadFull(*handle, SIZE);
	});
	const bool read_started = writer.fs.TryWaitForReadCount(1);
	// the block that is being fetched still goes to the directory, as decided when its read started
	Connection other(writer.db);
	const bool encryption_set = !other.Query("SET temp_file_encryption=true")->HasError();
	writer.fs.ReleaseReads();
	reader.join();
	REQUIRE(read_started);
	REQUIRE(encryption_set);
	REQUIRE(fetched == content.substr(0, SIZE));
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
	// the next read does not use the directory
	auto handle = writer.cfs.OpenFile(writer.db.instance->GetContext(), MakeValidatingOpenFileInfo(remote_path),
	                                  FileFlags::FILE_FLAGS_READ);
	REQUIRE(ReadFull(*handle, SIZE, SIZE) == content.substr(SIZE, SIZE));
	REQUIRE(ListDirectoryBlocks(directory).size() == 1);
}

namespace {

//! A source that keeps serving the version of the file that a handle opened, like an object store does for a
//! request with a version condition. Every open sees the version that is current at that time.
class VersionedFileSystem : public CachePolicyFileSystem {
public:
	static char ContentByte(idx_t version, idx_t block) {
		return static_cast<char>(33 + (version * 7 + block * 3) % 90);
	}

	static string Content(idx_t version, idx_t block) {
		return string(DIRECTORY_BLOCK_SIZE, ContentByte(version, block));
	}

	unique_ptr<FileHandle> OpenFile(Context &context, const string &path, FileOpenFlags flags) override {
		auto handle = CachePolicyFileSystem::OpenFile(context, path, flags);
		if (handle) {
			const lock_guard<mutex> guard(lock);
			versions[handle.get()] = current_version;
		}
		return handle;
	}

	FileMetadata Stats(FileHandle &handle) override {
		auto metadata = CachePolicyFileSystem::Stats(handle);
		metadata.version_tag = "version-" + to_string(GetVersion(handle));
		return metadata;
	}

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		const auto version = GetVersion(handle);
		if (failing_version == version) {
			throw IOException("the source does not respond");
		}
		auto target = char_ptr_cast(buffer);
		for (idx_t i = 0; i < NumericCast<idx_t>(nr_bytes); i++) {
			target[i] = ContentByte(version, (location + i) / DIRECTORY_BLOCK_SIZE);
		}
	}

	idx_t GetVersion(FileHandle &handle) {
		const lock_guard<mutex> guard(lock);
		return versions.at(&handle);
	}

	atomic<idx_t> current_version {0};
	atomic<idx_t> failing_version {DConstants::INVALID_INDEX};

private:
	mutex lock;
	unordered_map<FileHandle *, idx_t> versions;
};

//! Runs handles of different versions of one file through every interleaving of their operations
struct VersionInterleavings {
	explicit VersionInterleavings(const string &name, bool use_directory)
	    : db(nullptr), con(db), bound_fs(fs, db.instance->GetContext()), cfs(bound_fs, *db.instance),
	      test_file("test_efc_" + name + ".bin", string(2 * DIRECTORY_BLOCK_SIZE, '.')),
	      remote_path(CACHING_TEST_REMOTE_PREFIX + test_file.GetPath()) {
		REQUIRE(
		    !con.Query(StringUtil::Format("SET external_file_cache_remote_max_block_size=%llu", DIRECTORY_BLOCK_SIZE))
		         ->HasError());
		if (use_directory) {
			directory = EmptyCacheDirectory("efc_" + name);
			REQUIRE(!con.Query("SET external_file_cache_directory='" + directory + "'")->HasError());
		}
	}

	//! One program per handle: 'O' opens it, '0' and '1' read that block, 'F' reads block 1 while the source
	//! fails for the version of the handle, 'C' closes it. 'versions' has the version each handle opens, and
	//! 'validating' whether it validates the cache.
	void Run(const vector<string> &programs, const vector<idx_t> &versions, const vector<bool> &validating) {
		vector<idx_t> positions(programs.size(), 0);
		string sequence;
		Interleave(programs, versions, validating, positions, sequence);
	}

	void Interleave(const vector<string> &programs, const vector<idx_t> &versions, const vector<bool> &validating,
	                vector<idx_t> &positions, string &sequence) {
		bool complete = true;
		for (idx_t handle_idx = 0; handle_idx < programs.size(); handle_idx++) {
			if (positions[handle_idx] == programs[handle_idx].size()) {
				continue;
			}
			complete = false;
			sequence += static_cast<char>('a' + handle_idx);
			sequence += programs[handle_idx][positions[handle_idx]++];
			Interleave(programs, versions, validating, positions, sequence);
			positions[handle_idx]--;
			sequence.resize(sequence.size() - 2);
		}
		if (complete) {
			Execute(sequence, versions, validating);
		}
	}

	void Execute(const string &sequence, const vector<idx_t> &versions, const vector<bool> &validating) {
		// every sequence has versions of its own; what earlier sequences cached and stored is still there
		const idx_t first_version = next_version;
		next_version += versions.size();
		vector<unique_ptr<CachingFileHandle>> handles(versions.size());
		sequences++;
		for (idx_t i = 0; i < sequence.size(); i += 2) {
			const auto handle_idx = NumericCast<idx_t>(sequence[i] - 'a');
			const auto version = first_version + versions[handle_idx];
			const auto op = sequence[i + 1];
			bool correct = true;
			try {
				if (op == 'O') {
					fs.current_version = version;
					handles[handle_idx] = cfs.OpenFile(db.instance->GetContext(),
					                                   validating[handle_idx] ? MakeValidatingOpenFileInfo(remote_path)
					                                                          : MakeTestOpenFileInfo(remote_path),
					                                   FileFlags::FILE_FLAGS_READ);
				} else if (op == 'C') {
					handles[handle_idx].reset();
				} else {
					const idx_t block = op == '0' ? 0 : 1;
					fs.failing_version = op == 'F' ? version : DConstants::INVALID_INDEX;
					const auto bytes =
					    ReadFull(*handles[handle_idx], DIRECTORY_BLOCK_SIZE, block * DIRECTORY_BLOCK_SIZE);
					if (strict && validating[handle_idx]) {
						// exactly the version that the handle opened
						correct = bytes == VersionedFileSystem::Content(version, block);
					} else {
						// one version, whichever is cached
						correct = bytes == string(DIRECTORY_BLOCK_SIZE, bytes[0]);
					}
				}
			} catch (std::exception &) {
				// only a read from a failing source may fail
				correct = op == 'F';
			}
			fs.failing_version = DConstants::INVALID_INDEX;
			if (!correct && first_failure.empty()) {
				first_failure = sequence + " at " + to_string(i / 2);
			}
		}
		if (!verify_directory) {
			return;
		}
		// another instance, which has nothing of these versions in memory, reads each version through the directory
		handles.clear();
		if (!directory_reader) {
			directory_reader = make_uniq<DirectoryReader>(directory);
		}
		for (idx_t version = first_version; version < next_version; version++) {
			directory_reader->fs.current_version = version;
			auto handle =
			    directory_reader->cfs.OpenFile(directory_reader->db.instance->GetContext(),
			                                   MakeValidatingOpenFileInfo(remote_path), FileFlags::FILE_FLAGS_READ);
			for (idx_t block = 0; block < 2; block++) {
				if (ReadFull(*handle, DIRECTORY_BLOCK_SIZE, block * DIRECTORY_BLOCK_SIZE) !=
				        VersionedFileSystem::Content(version, block) &&
				    first_failure.empty()) {
					first_failure = sequence + " in the directory";
				}
			}
		}
	}

	struct DirectoryReader {
		explicit DirectoryReader(const string &directory)
		    : db(nullptr), con(db), bound_fs(fs, db.instance->GetContext()), cfs(bound_fs, *db.instance) {
			REQUIRE(!con.Query(StringUtil::Format("SET external_file_cache_remote_max_block_size=%llu",
			                                      DIRECTORY_BLOCK_SIZE))
			             ->HasError());
			REQUIRE(!con.Query("SET external_file_cache_directory='" + directory + "'")->HasError());
		}

		DuckDB db;
		Connection con;
		VersionedFileSystem fs;
		BoundFileSystem bound_fs;
		CachingFileSystem cfs;
	};

	DuckDB db;
	Connection con;
	VersionedFileSystem fs;
	BoundFileSystem bound_fs;
	CachingFileSystem cfs;
	EFCTestFileGuard test_file;
	string remote_path;
	string directory;
	unique_ptr<DirectoryReader> directory_reader;
	//! Whether a handle that validates has to read exactly the version it opened
	bool strict = true;
	//! Whether to check after every sequence that the directory has each version under its own name
	bool verify_directory = false;
	idx_t next_version = 0;
	idx_t sequences = 0;
	//! The first sequence in which a handle read other bytes than those of its version, and the failing step
	string first_failure;
};

} // namespace

TEST_CASE("Two readers of different versions read their own version in every order of opens and reads and closes",
          "[external_file_cache]") {
	for (auto use_directory : {true, false}) {
		VersionInterleavings interleavings(use_directory ? "versions_two" : "versions_two_memory", use_directory);
		interleavings.Run({"O01C", "O01C"}, {0, 1}, {true, true});
		// the blocks are read in the other order, and twice
		interleavings.Run({"O10C", "O011"}, {0, 1}, {true, true});
		REQUIRE(interleavings.first_failure == string());
		REQUIRE(interleavings.sequences == 140);
	}
}

TEST_CASE("Three readers of different versions read their own version in every order of opens and reads",
          "[external_file_cache]") {
	for (auto use_directory : {true, false}) {
		VersionInterleavings interleavings(use_directory ? "versions_three" : "versions_three_memory", use_directory);
		interleavings.Run({"O01", "O01", "O1"}, {0, 1, 2}, {true, true, true});
		// the file changes back: the third reader opens the version of the first
		interleavings.Run({"O01", "O1", "O01"}, {0, 1, 0}, {true, true, true});
		REQUIRE(interleavings.first_failure == string());
		REQUIRE(interleavings.sequences == 1120);
	}
}

TEST_CASE("Readers of different versions read their own version around failed reads", "[external_file_cache]") {
	for (auto use_directory : {true, false}) {
		VersionInterleavings interleavings(use_directory ? "versions_failed" : "versions_failed_memory", use_directory);
		interleavings.Run({"O0F1C", "O01"}, {0, 1}, {true, true});
		interleavings.Run({"OF01", "O0F1"}, {0, 1}, {true, true});
		REQUIRE(interleavings.first_failure == string());
		REQUIRE(interleavings.sequences == 126);
	}
}

TEST_CASE("A reader that does not validate reads whole blocks of one version next to readers of other versions",
          "[external_file_cache]") {
	// A reader that does not validate shares the blocks it fetched whatever version they are of, so next to it
	// no reader is sure of the version it gets. The cache directory still only holds blocks under their version.
	VersionInterleavings interleavings("versions_mixed", true);
	interleavings.strict = false;
	interleavings.verify_directory = true;
	interleavings.Run({"O01", "O1", "O01"}, {0, 1, 2}, {true, true, false});
	REQUIRE(interleavings.first_failure == string());
	REQUIRE(interleavings.sequences == 560);
}

#ifndef _WIN32
TEST_CASE("A pipe with the name of a block of the cache directory is not read", "[external_file_cache]") {
	const auto directory = EmptyCacheDirectory("efc_directory_pipe");
	const idx_t SIZE = DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(SIZE);
	EFCTestFileGuard test_file("test_efc_directory_pipe.bin", content);
	const auto remote_path = CACHING_TEST_REMOTE_PREFIX + test_file.GetPath();
	{
		DirectoryCacheInstance writer(directory);
		REQUIRE(writer.Read(remote_path, SIZE) == content);
	}
	auto blocks = ListDirectoryBlocks(directory);
	REQUIRE(blocks.size() == 1);
	TestLocalFileSystem().RemoveFile(blocks[0]);
	REQUIRE(mkfifo(blocks[0].c_str(), 0600) == 0);

	// opening the pipe would wait for a writer
	DirectoryCacheInstance reader(directory);
	REQUIRE(reader.Read(remote_path, SIZE) == content);
	REQUIRE(reader.fs.TakeReads().size() == 1);
}

TEST_CASE("A cache directory that cannot be listed stays within the size limit", "[external_file_cache]") {
	if (geteuid() == 0) {
		// permissions do not stop the listing
		return;
	}
	const auto directory = EmptyCacheDirectory("efc_directory_unlisted");
	TestCreateDirectory(directory);
	// files can be created and read by name, but the directory cannot be listed
	REQUIRE(chmod(directory.c_str(), 0300) == 0);
	const idx_t FILE_SIZE = 32 * DIRECTORY_BLOCK_SIZE;
	const auto content = MakeTestContent(FILE_SIZE);
	EFCTestFileGuard test_file("test_efc_directory_unlisted.bin", content);
	string result;
	{
		DirectoryCacheInstance instance(directory);
		instance.Run("SET max_temp_directory_size='64 KiB'");
		result = instance.Read(CACHING_TEST_REMOTE_PREFIX + test_file.GetPath(), FILE_SIZE);
	}
	REQUIRE(chmod(directory.c_str(), 0700) == 0);
	REQUIRE(result == content);
	REQUIRE(ListDirectoryBlocks(directory).empty());
}
#endif

} // namespace duckdb
