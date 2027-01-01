#include "test_helpers.hpp"
#include "duckdb/common/types/timestamp.hpp"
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
		return metadata;
	}

	optional<timestamp_t> GetCacheValidUntil(FileHandle &handle) override {
		return cache_valid_until;
	}

	string version_tag = "v1";
	timestamp_t cache_valid_until = timestamp_t::infinity();
	idx_t stats_count = 0;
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

	const idx_t iterations = 32;
	atomic<idx_t> setters_running {SETTER_COUNT};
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

	std::mutex start_mutex;
	std::condition_variable start_cv;
	idx_t ready = 0;
	auto wait_for_workers = [&]() {
		std::unique_lock<std::mutex> lock(start_mutex);
		ready++;
		if (ready == READER_COUNT + SETTER_COUNT) {
			start_cv.notify_all();
		}
		start_cv.wait(lock, [&]() { return ready == READER_COUNT + SETTER_COUNT; });
	};

	vector<std::thread> threads;
	threads.reserve(READER_COUNT + SETTER_COUNT);

	for (idx_t r = 0; r < READER_COUNT; r++) {
		threads.emplace_back([&, r]() {
			auto handle = cfs.OpenFile(db.instance->GetContext(), MakeTestOpenFileInfo(test_file.GetPath()),
			                           FileFlags::FILE_FLAGS_READ);
			wait_for_workers();
			for (idx_t i = r; i < r + iterations || setters_running.load() > 0; i++) {
				const auto &fx = FIXTURES[i % FIXTURES.size()];
				if (ReadFull(*handle, fx.len, fx.off) != content.substr(fx.off, fx.len)) {
					mismatches.fetch_add(1);
				}
			}
		});
	}

	for (idx_t s = 0; s < SETTER_COUNT; s++) {
		threads.emplace_back([&, s]() {
			Connection con(db);
			wait_for_workers();
			for (idx_t i = s; i < s + iterations; i++) {
				const idx_t bs = BLOCK_SIZES[i % BLOCK_SIZES.size()];
				con.Query(StringUtil::Format("SET external_file_cache_local_max_block_size=%llu", bs));
			}
			setters_running--;
		});
	}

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
	REQUIRE(CountCachedBlocks(cache) == (change_version ? 0 : 1));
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
// external_file_cache_spill with a full temporary directory
//===----------------------------------------------------------------------===//

namespace {

constexpr idx_t SPILL_FILE_SIZE = 4ULL * 1024 * 1024;
constexpr idx_t SPILL_FILE_COUNT = 8;
constexpr idx_t SPILL_TEMP_LIMIT = 16ULL * 1024 * 1024;

//! A database that spills the cache blocks of remote files, with less memory and temporary space than the files need
struct SpillingCacheInstance {
	explicit SpillingCacheInstance(const string &name, idx_t temp_limit)
	    : db(nullptr), con(db), bound_fs(fs, db.instance->GetContext()), cfs(bound_fs, *db.instance) {
		const auto temp_directory = TestCreatePath(name);
		TestDeleteDirectory(temp_directory);
		Run("SET temp_directory='" + temp_directory + "'");
		Run("SET threads=1");
		Run("SET memory_limit='16MB'");
		Run(StringUtil::Format("SET max_temp_directory_size='%llu B'", temp_limit));
		Run("SET external_file_cache_spill=true");
		for (idx_t file_idx = 0; file_idx < SPILL_FILE_COUNT; file_idx++) {
			contents.push_back(string(SPILL_FILE_SIZE, static_cast<char>('a' + file_idx)));
			files.push_back(make_uniq<EFCTestFileGuard>(name + "_" + to_string(file_idx) + ".bin", contents.back()));
		}
	}

	void Run(const string &query) {
		REQUIRE(!con.Query(query)->HasError());
	}

	string Read(idx_t file_idx) {
		auto handle = cfs.OpenFile(db.instance->GetContext(),
		                           MakeTestOpenFileInfo(CACHING_TEST_REMOTE_PREFIX + files[file_idx]->GetPath()),
		                           FileFlags::FILE_FLAGS_READ);
		return ReadFull(*handle, SPILL_FILE_SIZE);
	}

	//! Reads every file, which evicts the blocks of the files read before
	void ReadAll() {
		for (idx_t file_idx = 0; file_idx < SPILL_FILE_COUNT; file_idx++) {
			REQUIRE(Read(file_idx) == contents[file_idx]);
		}
	}

	idx_t SpilledBlockCount() {
		idx_t result = 0;
		for (auto &info : db.instance->GetExternalFileCache().GetCachedFileInformation()) {
			result += info.spilled;
		}
		return result;
	}

	idx_t UsedTemporarySpace() {
		return BufferManager::GetBufferManager(*db.instance).GetUsedSwap();
	}

	DuckDB db;
	Connection con;
	EFCTrackingFileSystem fs;
	BoundFileSystem bound_fs;
	CachingFileSystem cfs;
	vector<string> contents;
	vector<unique_ptr<EFCTestFileGuard>> files;
};

} // namespace

TEST_CASE("Spilled cache blocks are dropped when the temporary directory is full", "[external_file_cache]") {
	SpillingCacheInstance instance("efc_spill_full", SPILL_TEMP_LIMIT);
	// the files need twice the memory limit, and more temporary space than there is
	instance.ReadAll();
	REQUIRE(instance.SpilledBlockCount() > 0);
	REQUIRE(instance.UsedTemporarySpace() > SPILL_TEMP_LIMIT / 2);
	REQUIRE(instance.UsedTemporarySpace() <= SPILL_TEMP_LIMIT);
	instance.fs.TakeReads();

	// the blocks that were spilled first made room for the later ones, and are read from the file again
	REQUIRE(instance.Read(0) == instance.contents[0]);
	REQUIRE(instance.fs.TakeReads().size() == 2);
	// reading everything again keeps working
	instance.ReadAll();
	REQUIRE(instance.UsedTemporarySpace() <= SPILL_TEMP_LIMIT);
}

TEST_CASE("Cache blocks are dropped instead of spilled without room in the temporary directory",
          "[external_file_cache]") {
	SpillingCacheInstance instance("efc_spill_no_room", 0);
	instance.ReadAll();
	instance.ReadAll();
	REQUIRE(instance.SpilledBlockCount() == 0);
	REQUIRE(instance.UsedTemporarySpace() == 0);
}

TEST_CASE("Spilled cache blocks make room for data that has to be in the temporary directory",
          "[external_file_cache]") {
	SpillingCacheInstance instance("efc_spill_yield", SPILL_TEMP_LIMIT);
	instance.ReadAll();
	REQUIRE(instance.UsedTemporarySpace() > SPILL_TEMP_LIMIT / 2);

	// a table that does not fit in memory needs room that the spilled cache blocks occupy
	instance.Run("CREATE TABLE big AS SELECT i, hash(i) AS h FROM range(1500000) t(i)");
	auto result = instance.con.Query("SELECT count(*), sum(i)::BIGINT FROM big");
	REQUIRE(CHECK_COLUMN(result, 0, {1500000}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BIGINT(1124999250000)}));
	REQUIRE(instance.UsedTemporarySpace() <= SPILL_TEMP_LIMIT);

	// the cached files are still readable, from the cache or from the file
	instance.ReadAll();

	// data that has to be in the temporary directory still fails when it does not fit there by itself
	auto failed = instance.con.Query("CREATE TABLE bigger AS SELECT i, hash(i) AS h FROM range(15000000) t(i)");
	REQUIRE(failed->HasError());
	REQUIRE(StringUtil::Contains(failed->GetError(), "failed to offload data block"));
}

TEST_CASE("Spilled cache blocks make room while files are read and data is spilled at the same time",
          "[external_file_cache]") {
	// The table shares the memory with the readers, so nearly all of its 19 MB can end up in the temporary
	// directory: that has to fit by itself. The 32 MB of cached files still fill what the table leaves.
	const idx_t temp_limit = 2 * SPILL_TEMP_LIMIT;
	SpillingCacheInstance instance("efc_spill_concurrent", temp_limit);
	instance.Run("SET threads=4");
	atomic<bool> done(false);
	atomic<idx_t> wrong_reads(0);
	atomic<idx_t> failed_reads(0);
	vector<std::thread> readers;
	for (idx_t reader_idx = 0; reader_idx < 2; reader_idx++) {
		readers.emplace_back([&, reader_idx]() {
			for (idx_t i = reader_idx; !done; i++) {
				const auto file_idx = i % SPILL_FILE_COUNT;
				try {
					wrong_reads += instance.Read(file_idx) != instance.contents[file_idx];
				} catch (...) {
					failed_reads++;
				}
			}
		});
	}
	// tables that do not fit in memory, while the cache keeps filling the temporary directory
	string error;
	bool table_spilled = false;
	for (idx_t round = 0; round < 3 && error.empty(); round++) {
		instance.con.Query("DROP TABLE IF EXISTS big");
		auto created = instance.con.Query("CREATE TABLE big AS SELECT i, hash(i) AS h FROM range(1200000) t(i)");
		auto spilled =
		    instance.con.Query("SELECT temporary_storage_bytes > 0 FROM duckdb_memory() WHERE tag = 'IN_MEMORY_TABLE'");
		table_spilled = table_spilled || CHECK_COLUMN(spilled, 0, {true});
		auto result = instance.con.Query("SELECT count(*), sum(i)::BIGINT FROM big");
		if (created->HasError()) {
			error = created->GetError();
		} else if (result->HasError()) {
			error = result->GetError();
		} else if (!CHECK_COLUMN(result, 1, {Value::BIGINT(719999400000)})) {
			error = "wrong result";
		}
	}
	done = true;
	for (auto &reader : readers) {
		reader.join();
	}
	REQUIRE(error == string());
	REQUIRE(table_spilled);
	REQUIRE(wrong_reads == 0);
	REQUIRE(failed_reads == 0);
	REQUIRE(instance.UsedTemporarySpace() <= temp_limit);
}

TEST_CASE("A spilled cache block can still make room after a failed read-back", "[external_file_cache]") {
	auto directory = TestCreatePath("efc_failed_read_back");
	TestDeleteDirectory(directory);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE(!con.Query("SET temp_directory='" + directory + "'")->HasError());
	REQUIRE(!con.Query("SET external_file_cache_spill=true")->HasError());
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	const idx_t size = 1024 * 1024;
	auto cache_block = ExternalFileCache::AllocateCacheBuffer(manager, CACHING_TEST_REMOTE_PREFIX + "read_back", size)
	                       .GetBlockHandle();
	auto required_block = manager.Allocate(MemoryTag::IN_MEMORY_TABLE, size, false).GetBlockHandle();
	{
		auto lock = cache_block->GetMemory().GetLock();
		cache_block->GetMemory().Unload(lock);
	}
	// the temporary directory only has room for one of the two blocks
	manager.SetSwapLimit(optional_idx(manager.GetUsedSwap()));

	// reading the spilled cache block back fails once
	auto &fs = FileSystem::GetFileSystem(*db.instance);
	auto path = manager.GetTemporaryFiles()[0].path;
	fs.MoveFile(path, path + ".saved");
	REQUIRE_THROWS(manager.Pin(cache_block));
	fs.MoveFile(path + ".saved", path);

	// the block that has to be spilled takes the room of the cache block
	auto lock = required_block->GetMemory().GetLock();
	REQUIRE_NOTHROW(required_block->GetMemory().Unload(lock));
}

namespace {

constexpr idx_t SMALL_SPILL_BLOCK_SIZE = 2ULL * 1024 * 1024;

//! 16 MB of memory and room for two spilled cache blocks of 2 MiB in the temporary directory, not three
struct SmallSpillDatabase {
	SmallSpillDatabase() : db(nullptr), con(db), manager(BufferManager::GetBufferManager(*db.instance)) {
		auto directory = TestCreatePath("efc_small_spill");
		TestDeleteDirectory(directory);
		Run("SET temp_directory='" + directory + "'");
		Run("SET threads=1");
		Run("SET memory_limit='16MB'");
		Run("SET max_temp_directory_size='5MB'");
		Run("SET external_file_cache_spill=true");
	}

	void Run(const string &query) {
		REQUIRE(!con.Query(query)->HasError());
	}

	shared_ptr<BlockHandle> AllocateCacheBlock() {
		return ExternalFileCache::AllocateCacheBuffer(manager, CACHING_TEST_REMOTE_PREFIX + "small",
		                                              SMALL_SPILL_BLOCK_SIZE)
		    .GetBlockHandle();
	}

	//! Unloads every unpinned block
	void EvictAll() {
		Run("SET memory_limit='1MB'");
		Run("SET memory_limit='16MB'");
	}

	DuckDB db;
	Connection con;
	BufferManager &manager;
};

//! Unloads a block, returns false if that fails
bool TryUnload(BlockHandle &block, BlockLock &lock) {
	try {
		block.GetMemory().Unload(lock);
	} catch (std::exception &) {
		return false;
	}
	return true;
}

} // namespace

TEST_CASE("The spilled cache block that gives way is the one spilled first", "[external_file_cache]") {
	SmallSpillDatabase instance;
	auto first = instance.AllocateCacheBlock();
	auto second = instance.AllocateCacheBlock();
	instance.EvictAll();
	// the first block is read back and spilled again, after the second
	instance.manager.Pin(first);
	instance.EvictAll();
	// a third block needs the room of one of them
	auto third = instance.AllocateCacheBlock();
	instance.EvictAll();
	REQUIRE(first->GetMemory().CanReload());
	REQUIRE(!second->GetMemory().CanReload());
}

TEST_CASE("Data larger than a block that has to be spilled drops a spilled cache block", "[external_file_cache]") {
	SmallSpillDatabase instance;
	auto first = instance.AllocateCacheBlock();
	auto second = instance.AllocateCacheBlock();
	instance.EvictAll();
	auto required = instance.manager.Allocate(MemoryTag::HASH_TABLE, SMALL_SPILL_BLOCK_SIZE, false).GetBlockHandle();
	instance.EvictAll();
	REQUIRE(required->GetMemory().IsUnloaded());
	REQUIRE(!first->GetMemory().CanReload());
	REQUIRE(second->GetMemory().CanReload());
	REQUIRE(instance.manager.GetUsedSwap() <= 5000000);
}

TEST_CASE("Data that cannot fit in the temporary directory does not drop spilled cache blocks",
          "[external_file_cache]") {
	SmallSpillDatabase instance;
	auto first = instance.AllocateCacheBlock();
	auto second = instance.AllocateCacheBlock();
	instance.EvictAll();
	// larger than the whole temporary directory
	auto required =
	    instance.manager.Allocate(MemoryTag::HASH_TABLE, 3 * SMALL_SPILL_BLOCK_SIZE, false).GetBlockHandle();
	{
		auto lock = required->GetMemory().GetLock();
		REQUIRE_THROWS(required->GetMemory().Unload(lock));
	}
	REQUIRE(first->GetMemory().CanReload());
	REQUIRE(second->GetMemory().CanReload());
}

TEST_CASE("A spilled cache block that is in use is skipped when room is made", "[external_file_cache]") {
	SmallSpillDatabase instance;
	auto first = instance.AllocateCacheBlock();
	auto second = instance.AllocateCacheBlock();
	instance.EvictAll();
	auto required = instance.manager.Allocate(MemoryTag::HASH_TABLE, SMALL_SPILL_BLOCK_SIZE, false).GetBlockHandle();
	auto other = instance.manager.Allocate(MemoryTag::HASH_TABLE, SMALL_SPILL_BLOCK_SIZE, false).GetBlockHandle();
	// the block that was spilled first is locked by another thread, as it is while it is read back
	std::promise<void> locked;
	std::promise<void> release;
	std::thread holder([&]() {
		auto first_lock = first->GetMemory().GetLock();
		locked.set_value();
		release.get_future().wait();
	});
	locked.get_future().wait();
	bool unloaded;
	bool unloaded_other;
	{
		auto lock = required->GetMemory().GetLock();
		unloaded = TryUnload(*required, lock);
	}
	const bool second_dropped = !second->GetMemory().CanReload();
	const bool first_kept = first->GetMemory().CanReload();
	// the only spilled cache block that is left is locked: the write waits for it instead of failing
	atomic<bool> writer_done(false);
	std::thread writer([&]() {
		{
			auto lock = other->GetMemory().GetLock();
			unloaded_other = TryUnload(*other, lock);
		}
		writer_done = true;
	});
	// The writer holds the lock of its block from before the write until after it. Once it has that lock, give
	// it the time to reach the lock of the cache block: the test also passes if it did not get there yet. A
	// writer that did not wait at all is done, and fails the test below.
	while (!writer_done && other->GetMemory().TryGetLock().owns_lock()) {
		std::this_thread::yield();
	}
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	release.set_value();
	holder.join();
	writer.join();
	REQUIRE(unloaded);
	REQUIRE(second_dropped);
	REQUIRE(first_kept);
	REQUIRE(unloaded_other);
	REQUIRE(!first->GetMemory().CanReload());
}

TEST_CASE("A required write can use the room of a cache block that is read back meanwhile", "[external_file_cache]") {
	auto directory = TestCreatePath("efc_read_back_meanwhile");
	TestDeleteDirectory(directory);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE(!con.Query("SET temp_directory='" + directory + "'")->HasError());
	REQUIRE(!con.Query("SET external_file_cache_spill=true")->HasError());
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	idx_t failed = 0;
	for (idx_t i = 0; i < 1000; i++) {
		manager.SetSwapLimit(optional_idx());
		auto cache_block =
		    ExternalFileCache::AllocateCacheBuffer(manager, CACHING_TEST_REMOTE_PREFIX + "meanwhile", 1024 * 1024)
		        .GetBlockHandle();
		{
			auto lock = cache_block->GetMemory().GetLock();
			cache_block->GetMemory().Unload(lock);
		}
		// the spilled cache block fills the temporary directory
		manager.SetSwapLimit(optional_idx(manager.GetUsedSwap()));
		// a block of the grouped temporary files is spilled while another thread reads the cache block back
		auto required_block =
		    manager.Allocate(MemoryTag::IN_MEMORY_TABLE, manager.GetBlockSize(), false).GetBlockHandle();
		atomic<bool> start(false);
		std::thread reader([&]() {
			while (!start) {
			}
			manager.Pin(cache_block);
		});
		{
			auto lock = required_block->GetMemory().GetLock();
			start = true;
			failed += !TryUnload(*required_block, lock);
		}
		reader.join();
	}
	REQUIRE(failed == 0);
}

namespace {

//! Holds the removal of a '.block' temporary file for a moment, as a slow disk or a busy file system would
class SlowRemovalFileSystem : public LocalFileSystem {
public:
	explicit SlowRemovalFileSystem(string root_p) : root(std::move(root_p)) {
	}
	bool CanHandleFile(const string &fpath) override {
		return StringUtil::StartsWith(fpath, root);
	}
	bool IsManuallySet() override {
		return true;
	}
	string GetName() const override {
		return "SlowRemovalFileSystem";
	}
	void RemoveFile(Context &context, const string &filename) override {
		if (StringUtil::EndsWith(filename, ".block")) {
			removing = true;
			std::this_thread::sleep_for(std::chrono::milliseconds(100));
		}
		LocalFileSystem::RemoveFile(context, filename);
	}

	string root;
	atomic<bool> removing {false};
};

} // namespace

TEST_CASE("A required write can use the room of a spilled cache block that is being destroyed",
          "[external_file_cache]") {
	auto directory = TestCreatePath("efc_destroyed_meanwhile");
	TestDeleteDirectory(directory);
	DuckDB db(nullptr);
	Connection con(db);
	auto slow_fs = make_uniq<SlowRemovalFileSystem>(directory);
	auto &removal = slow_fs->removing;
	VirtualFileSystem::Get(*db.instance).RegisterSubSystem(std::move(slow_fs));
	REQUIRE(!con.Query("SET temp_directory='" + directory + "'")->HasError());
	REQUIRE(!con.Query("SET external_file_cache_spill=true")->HasError());
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	auto cache_block =
	    ExternalFileCache::AllocateCacheBuffer(manager, CACHING_TEST_REMOTE_PREFIX + "destroyed", 1024 * 1024)
	        .GetBlockHandle();
	{
		auto lock = cache_block->GetMemory().GetLock();
		cache_block->GetMemory().Unload(lock);
	}
	// the spilled cache block fills the temporary directory
	manager.SetSwapLimit(optional_idx(manager.GetUsedSwap()));
	auto required_block = manager.Allocate(MemoryTag::IN_MEMORY_TABLE, manager.GetBlockSize(), false).GetBlockHandle();
	// the last owner of the cache block lets go of it, which removes its temporary file
	atomic<bool> destroyed(false);
	std::thread owner([&]() {
		cache_block.reset();
		destroyed = true;
	});
	// if the file is never seen being removed, the write below fails the test
	while (!removal && !destroyed) {
		std::this_thread::yield();
	}
	const bool removal_seen = removal;
	bool unloaded;
	{
		auto lock = required_block->GetMemory().GetLock();
		unloaded = TryUnload(*required_block, lock);
	}
	owner.join();
	REQUIRE(removal_seen);
	REQUIRE(unloaded);
}

#ifndef _WIN32
TEST_CASE("A spilled cache block can still make room after its file could not be removed", "[external_file_cache]") {
	if (geteuid() == 0) {
		// permissions do not stop the removal
		return;
	}
	auto directory = TestCreatePath("efc_failed_removal");
	TestDeleteDirectory(directory);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE(!con.Query("SET temp_directory='" + directory + "'")->HasError());
	REQUIRE(!con.Query("SET external_file_cache_spill=true")->HasError());
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	const idx_t size = 1024 * 1024;
	auto cache_block =
	    ExternalFileCache::AllocateCacheBuffer(manager, CACHING_TEST_REMOTE_PREFIX + "removal", size).GetBlockHandle();
	auto required_block = manager.Allocate(MemoryTag::IN_MEMORY_TABLE, size, false).GetBlockHandle();
	{
		auto lock = cache_block->GetMemory().GetLock();
		cache_block->GetMemory().Unload(lock);
	}
	// the temporary directory only has room for one of the two blocks
	manager.SetSwapLimit(optional_idx(manager.GetUsedSwap()));

	// removing the file of the cache block fails once
	REQUIRE(chmod(directory.c_str(), 0555) == 0);
	bool unloaded;
	{
		auto lock = required_block->GetMemory().GetLock();
		unloaded = TryUnload(*required_block, lock);
	}
	REQUIRE(chmod(directory.c_str(), 0755) == 0);
	REQUIRE(!unloaded);

	// the block that has to be spilled takes the room of the cache block
	auto lock = required_block->GetMemory().GetLock();
	REQUIRE_NOTHROW(required_block->GetMemory().Unload(lock));
}

TEST_CASE("A cache block whose spill raised an error does not keep later writes waiting", "[external_file_cache]") {
	if (geteuid() == 0) {
		// permissions do not stop the write
		return;
	}
	auto directory = TestCreatePath("efc_failed_spill");
	TestDeleteDirectory(directory);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE(!con.Query("SET temp_directory='" + directory + "'")->HasError());
	REQUIRE(!con.Query("SET external_file_cache_spill=true")->HasError());
	auto &manager = BufferManager::GetBufferManager(*db.instance);
	const idx_t size = 1024 * 1024;
	auto first_block = manager.Allocate(MemoryTag::IN_MEMORY_TABLE, size, false).GetBlockHandle();
	auto second_block = manager.Allocate(MemoryTag::IN_MEMORY_TABLE, size, false).GetBlockHandle();
	auto cache_block =
	    ExternalFileCache::AllocateCacheBuffer(manager, CACHING_TEST_REMOTE_PREFIX + "failed", size).GetBlockHandle();
	{
		auto lock = first_block->GetMemory().GetLock();
		first_block->GetMemory().Unload(lock);
	}

	// the file of the cache block cannot be created: its spill raises an error
	REQUIRE(chmod(directory.c_str(), 0555) == 0);
	bool cache_unloaded;
	{
		auto lock = cache_block->GetMemory().GetLock();
		cache_unloaded = TryUnload(*cache_block, lock);
	}
	REQUIRE(chmod(directory.c_str(), 0755) == 0);
	REQUIRE(!cache_unloaded);

	// A write that finds no room and nothing to drop waits for the cache spills that are under way. The failed
	// one is not among them any more, so this write fails instead of waiting forever.
	manager.SetSwapLimit(optional_idx(manager.GetUsedSwap()));
	auto lock = second_block->GetMemory().GetLock();
	REQUIRE(!TryUnload(*second_block, lock));
}
#endif

} // namespace duckdb
