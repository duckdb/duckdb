#include "test_helpers.hpp"
#include "catch.hpp"
#include "bound_file_system.hpp"
#include "caching_test_utils.hpp"
#include "duckdb/common/mutex.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system_wrapper.hpp"

#include <thread>
#include "duckdb/main/settings/async_threads.hpp"
#include "duckdb/main/settings/threads.hpp"

namespace duckdb {

//===----------------------------------------------------------------------===//
// Test Utilities
//===----------------------------------------------------------------------===//

using TestFileGuard = CachingTestFileGuard;

//! The database-wide Context used for the file system calls of the tests
static Context &CfsTestContext() {
	static DuckDB db(nullptr);
	return db.instance->GetContext();
}

constexpr idx_t TEST_BUFFER_SIZE = 200;

class FailingFileSystem : public LocalFileSystem {
public:
	mutable annotated_mutex mu;
	bool should_fail DUCKDB_GUARDED_BY(mu) = false;

	string GetName() const override {
		return "FailingFileSystem";
	}

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, duckdb::idx_t location) override {
		const annotated_lock_guard<duckdb::annotated_mutex> lock(mu);
		if (should_fail) {
			throw IOException("Injected read failure");
		}
		LocalFileSystem::Read(handle, buffer, nr_bytes, location);
	}

	void SetShouldFail(bool value) DUCKDB_EXCLUDES(mu) {
		const annotated_lock_guard<duckdb::annotated_mutex> lock(mu);
		should_fail = value;
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, TestDirectoryPath());
	}

	bool CanSeek() override {
		return true;
	}
};

// A test filesystem that tracks read operations in the order of invocation.
class TrackingFileSystem : public LocalFileSystem {
public:
	struct ReadCall {
		string path;
		idx_t location;
		idx_t size;
	};

	mutable annotated_mutex read_calls_mutex;
	vector<ReadCall> read_calls;

	string GetName() const override {
		return "TrackingFileSystem";
	}
	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		const annotated_lock_guard<annotated_mutex> lock(read_calls_mutex);
		read_calls.push_back({handle.GetPath(), location, UnsafeNumericCast<idx_t>(nr_bytes)});
		LocalFileSystem::Read(handle, buffer, nr_bytes, location);
	}

	void Clear() {
		const annotated_lock_guard<annotated_mutex> lock(read_calls_mutex);
		read_calls.clear();
	}

	size_t GetReadCount(const string &path, idx_t location, idx_t size) const {
		const annotated_lock_guard<annotated_mutex> lock(read_calls_mutex);
		size_t count = 0;
		for (const auto &call : read_calls) {
			if (call.path == path && call.location == location && call.size == size) {
				++count;
			}
		}
		return count;
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, TestDirectoryPath());
	}

	bool CanSeek() override {
		return true;
	}

	FileMetadata Stats(FileHandle &handle) override {
		auto metadata = LocalFileSystem::Stats(handle);
		metadata.version_tag =
		    StringUtil::Format("%lld:%lld", metadata.file_size, metadata.last_modification_time.value);
		return metadata;
	}
};

// A file system that counts OpenFile calls to verify when the underlying file is (not) opened.
class CountingFileSystem : public LocalFileSystem {
public:
	mutable annotated_mutex mu;
	size_t open_count DUCKDB_GUARDED_BY(mu) = 0;
	bool fail_next_stats = false;

	string GetName() const override {
		return "CountingFileSystem";
	}

	unique_ptr<FileHandle> OpenFile(Context &context, const string &path, FileOpenFlags flags) override {
		const annotated_lock_guard<annotated_mutex> lock(mu);
		open_count++;
		return LocalFileSystem::OpenFile(context, path, flags);
	}

	size_t GetOpenCount() const {
		const annotated_lock_guard<annotated_mutex> lock(mu);
		return open_count;
	}

	FileMetadata Stats(FileHandle &handle) override {
		if (fail_next_stats) {
			fail_next_stats = false;
			throw IOException("Injected metadata failure");
		}
		return LocalFileSystem::Stats(handle);
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, TestDirectoryPath());
	}

	bool CanSeek() override {
		return true;
	}
};

// A filesystem that simulates an HTTP endpoint with no Last-Modified header and no ETag.
class NoMetadataFileSystem : public LocalFileSystem {
public:
	string GetName() const override {
		return "NoMetadataFileSystem";
	}

	FileMetadata Stats(FileHandle &handle) override {
		auto metadata = LocalFileSystem::Stats(handle);
		metadata.last_modification_time = FileMetadata {}.last_modification_time;
		metadata.version_tag.clear();
		return metadata;
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, TestDirectoryPath());
	}

	bool CanSeek() override {
		return true;
	}
};

//===----------------------------------------------------------------------===//
// CachingFileSystemWrapper Tests
//===----------------------------------------------------------------------===//

TEST_CASE("CachingFileSystemWrapper write operations not allowed", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "This is test content for write testing.";
	TestFileGuard test_file("test_caching_write.txt", test_content);

	// Open file for reading through caching wrapper
	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);

	// Test that write operations are not allowed - CachingFileSystemWrapper is read-only
	const string write_data = "Attempted write data";
	string write_buffer(100, '\0');
	memcpy(const_cast<char *>(write_buffer.data()), write_data.c_str(), write_data.size());

	// Try to write at a location, which should throw NotImplementedException
	REQUIRE_THROWS_WITH(caching_wrapper->Write(*handle, &write_buffer[0], write_data.size(), /*location=*/0),
	                    Catch::Contains("Write operations are not supported"));

	// Try truncate, which should also throw NotImplementedException
	REQUIRE_THROWS_WITH(caching_wrapper->Truncate(*handle, 0),
	                    Catch::Contains("Truncate operations are not supported"));

	// Try FileSync, which should also throw NotImplementedException
	REQUIRE_THROWS_WITH(caching_wrapper->FileSync(*handle), Catch::Contains("FileSync operations are not supported"));

	// Try Trim, which should also throw NotImplementedException
	REQUIRE_THROWS_WITH(caching_wrapper->Trim(*handle, 0, 10), Catch::Contains("Trim operations are not supported"));

	handle.reset();

	// Test that opening file with write flags is rejected
	REQUIRE_THROWS_WITH(caching_wrapper->OpenFile(CfsTestContext(), test_file.GetPath(), FileFlags::FILE_FLAGS_WRITE),
	                    Catch::Contains("Cannot open file for writing"));
	REQUIRE_THROWS_WITH(caching_wrapper->OpenFile(CfsTestContext(), test_file.GetPath(),
	                                              FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE),
	                    Catch::Contains("Cannot open file for writing"));
}

TEST_CASE("CachingFileSystemWrapper caches reads", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	auto tracking_fs_ptr = tracking_fs.get();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "This is test content for caching verification. It should only be read once.";
	TestFileGuard test_file("test_caching_file.txt", test_content);

	// Test 1: Read the same content multiple times, which should only hit underlying FS once
	{
		tracking_fs_ptr->Clear();

		// Create OpenFileInfo with validation disabled to allow caching to work
		OpenFileInfo file_info(test_file.GetPath());
		file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

		// First read
		auto handle1 = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer1(TEST_BUFFER_SIZE, '\0');
		handle1->Read(CfsTestContext(), &buffer1[0], test_content.size(), /*location=*/0);
		handle1.reset();

		// Second read of the same location
		auto handle2 = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer2(TEST_BUFFER_SIZE, '\0');
		handle2->Read(CfsTestContext(), &buffer2[0], test_content.size(), /*location=*/0);
		handle2.reset();

		// Third read of the same location
		auto handle3 = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer3(TEST_BUFFER_SIZE, '\0');
		handle3->Read(CfsTestContext(), &buffer3[0], test_content.size(), /*location=*/0);
		handle3.reset();

		// Verify content is correct
		REQUIRE(buffer1.substr(0, test_content.size()) == test_content);
		REQUIRE(buffer2.substr(0, test_content.size()) == test_content);
		REQUIRE(buffer3.substr(0, test_content.size()) == test_content);

		// Verify the underlying filesystem was only called once for this read
		auto read_count = tracking_fs_ptr->GetReadCount(test_file.GetPath(), /*location=*/0, test_content.size());
		REQUIRE(read_count == 1);
	}

	// Test 2: Read different locations, with each request hitting underlying FS once
	{
		// Use a different file for this test to avoid interference from Test 1's cache
		const string test_content2 = "This is test content for chunked read testing. It has enough content.";
		TestFileGuard test_file2("test_caching_file2.txt", test_content2);

		tracking_fs_ptr->Clear();

		// Create OpenFileInfo with validation disabled
		OpenFileInfo file_info(test_file2.GetPath());
		file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

		const idx_t chunk_size = 20;
		auto handle1 = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer1(TEST_BUFFER_SIZE, '\0');
		handle1->Read(CfsTestContext(), &buffer1[0], chunk_size, /*location=*/0);
		handle1.reset();

		auto handle2 = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer2(TEST_BUFFER_SIZE, '\0');
		handle2->Read(CfsTestContext(), &buffer2[0], chunk_size, chunk_size);
		handle2.reset();

		// Read first chunk again - should use cache
		auto handle3 = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer3(TEST_BUFFER_SIZE, '\0');
		handle3->Read(CfsTestContext(), &buffer3[0], chunk_size, /*location=*/0);
		handle3.reset();

		// With block-aligned caching, both 20-byte reads fall within block 0.
		// Only one underlying read of the full file at offset 0.
		REQUIRE(tracking_fs_ptr->GetReadCount(test_file2.GetPath(), 0, test_content2.size()) == 1);
	}
}

TEST_CASE("CachingFileSystemWrapper sequential reads", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	auto tracking_fs_ptr = tracking_fs.get();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "This is test content for sequential read testing.";
	TestFileGuard test_file("test_caching_sequential.txt", test_content);

	// Test sequential reads using location-based reads
	{
		tracking_fs_ptr->Clear();

		auto handle = caching_wrapper->OpenFile(CfsTestContext(), test_file.GetPath(), FileFlags::FILE_FLAGS_READ);
		string buffer(TEST_BUFFER_SIZE, '\0');

		// First read from position 0
		handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/10, /*location=*/0);

		// Second read from position 10
		handle->Read(CfsTestContext(), &buffer[10], /*nr_bytes=*/10, /*location=*/10);

		// Verify content
		REQUIRE(buffer.substr(0, 20) == test_content.substr(0, 20));

		handle.reset();
	}
}

TEST_CASE("CachingFileSystemWrapper seek operations", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
	TestFileGuard test_file("test_caching_seek.txt", test_content);

	// Open file for reading through caching wrapper
	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);

	string buffer(100, '\0');

	// Test 1: Basic seek and read
	handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/5, /*location=*/0);
	REQUIRE(buffer.substr(0, 5) == "01234");

	// Seek to position 10
	caching_wrapper->Seek(*handle, /*location=*/10);
	REQUIRE(caching_wrapper->SeekPosition(*handle) == 10);

	// Read from position 10
	handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/5, /*location=*/10);
	REQUIRE(buffer.substr(0, 5) == "ABCDE");

	// Seek to position 5
	caching_wrapper->Seek(*handle, /*location=*/5);
	REQUIRE(caching_wrapper->SeekPosition(*handle) == 5);

	// Read from position 5
	handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/5, /*location=*/5);
	REQUIRE(buffer.substr(0, 5) == "56789");

	// Test 2: Reset.
	caching_wrapper->Reset(*handle);
	REQUIRE(caching_wrapper->SeekPosition(*handle) == 0);

	// Read from beginning again
	handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/5, /*location=*/0);
	REQUIRE(buffer.substr(0, 5) == "01234");

	// Test 3: Multiple seek + get offset + read operations
	struct SeekReadTest {
		idx_t seek_pos;
		idx_t read_size;
		string expected;
	};

	vector<SeekReadTest> tests = {
	    {0, 3, "012"}, {5, 4, "5678"}, {10, 5, "ABCDE"}, {15, 4, "FGHI"}, {20, 3, "KLM"}, {25, 4, "PQRS"},
	};

	for (const auto &test : tests) {
		caching_wrapper->Seek(*handle, test.seek_pos);
		REQUIRE(caching_wrapper->SeekPosition(*handle) == test.seek_pos);
		handle->Read(CfsTestContext(), &buffer[0], test.read_size, test.seek_pos);
		REQUIRE(buffer.substr(0, test.read_size) == test.expected);
	}

	// Test 4: Read after seek
	caching_wrapper->Seek(*handle, 30);
	REQUIRE(caching_wrapper->SeekPosition(*handle) == 30);
	handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/6, /*location=*/30);
	REQUIRE(buffer.substr(0, 6) == "UVWXYZ");

	// Test 5: Seek back and verify position
	caching_wrapper->Seek(*handle, 12);
	REQUIRE(caching_wrapper->SeekPosition(*handle) == 12);
	handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/3, /*location=*/12);
	REQUIRE(buffer.substr(0, 3) == "CDE");

	handle.reset();
}

TEST_CASE("CachingFileSystemWrapper list operations", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	// Create a test directory
	auto test_dir = TestCreatePath("test_list_dir");
	auto &local_fs = TestLocalFileSystem();
	local_fs.CreateDirectory(test_dir);

	// Create several test files in the directory.
	vector<string> expected_files = {"file1.txt", "file2.txt", "file3.txt", "file4.txt"};
	vector<string> file_paths;
	for (const auto &filename : expected_files) {
		auto file_path = local_fs.JoinPath(test_dir, filename);
		file_paths.push_back(file_path);
		auto handle = local_fs.OpenFile(file_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
		const string content = "Test content for " + filename;
		handle->Write(CfsTestContext(), const_cast<char *>(content.data()), content.size(), /*location=*/0);
		handle->Sync();
		handle.reset();
	}

	// List files using the caching wrapper
	vector<string> actual_files;
	caching_wrapper->ListFiles(CfsTestContext(), test_dir, [&actual_files](const string &path, bool is_dir) {
		if (!is_dir) {
			actual_files.emplace_back(path);
		}
	});

	std::sort(expected_files.begin(), expected_files.end());
	std::sort(actual_files.begin(), actual_files.end());
	REQUIRE(actual_files.size() == expected_files.size());
	for (size_t idx = 0; idx < expected_files.size(); ++idx) {
		REQUIRE(actual_files[idx] == expected_files[idx]);
	}

	for (const auto &file_path : file_paths) {
		local_fs.TryRemoveFile(file_path);
	}
	local_fs.RemoveDirectory(test_dir);
}

TEST_CASE("CachingFileSystemWrapper read with parallel accesses", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content =
	    "Test content for parallel read access. This is a longer string to allow multiple reads."
	    " Adding more content so that eight threads can each read twenty bytes without going past the end of the file.";
	TestFileGuard test_file("test_caching_parallel.txt", test_content);
	constexpr idx_t THREAD_COUNT = 8;

	// Open file with parallel access flag - single handle shared by all threads
	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	auto shared_handle = caching_wrapper->OpenFile(CfsTestContext(), file_info,
	                                               FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);

	// Use multiple threads to read from the same file handle in parallel using pread semantics
	vector<std::thread> threads;
	mutex results_mutex;
	vector<bool> results(THREAD_COUNT, false);

	const idx_t chunk_size = 20;
	for (size_t idx = 0; idx < THREAD_COUNT; ++idx) {
		threads.emplace_back([&, idx]() {
			const idx_t read_location = idx * chunk_size;
			string buffer(TEST_BUFFER_SIZE, '\0');
			shared_handle->Read(CfsTestContext(), &buffer[0], chunk_size, read_location);
			const bool ok = (buffer.substr(0, chunk_size) == test_content.substr(read_location, chunk_size));
			// Cannot check inside of the thread because "REQUIRE" is not thread-safe.
			{
				const lock_guard<mutex> lock(results_mutex);
				results[idx] = ok;
			}
		});
	}
	for (auto &thd : threads) {
		thd.join();
	}

	for (size_t idx = 0; idx < THREAD_COUNT; ++idx) {
		REQUIRE(results[idx]);
	}
}

// Testing scenario: mimic open file with duckdb instance, which open a file goes through opener filesystem, meanwhile
// with caching enabled.
//
// Example usage in production:
// auto &fs = FileSystem::GetFileSystem(context);
// auto file_handle = fs.OpenFile(path, flag);
TEST_CASE("Open file in opener filesystem cache modes", "[file_system][caching]") {
	const string test_content = "File used for caching enabled testing";
	TestFileGuard test_file("test_caching_parallel.txt", test_content);

	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &opener_filesystem = db_instance.GetFileSystem().Cast<FileSystem>();
	opener_filesystem.RegisterSubSystem(make_uniq<TrackingFileSystem>());

	// Shared variable both all caching modes.
	string buffer(TEST_BUFFER_SIZE, '\0');
	const auto &external_file_cache = db_instance.GetExternalFileCache();

	auto run_case = [&](CachingMode mode) {
		FileOpenFlags flags {FileFlags::FILE_FLAGS_READ};
		flags.SetCachingMode(mode);

		// Perform read operation and check correctness.
		auto handle = opener_filesystem.OpenFile(test_file.GetPath(), flags);
		handle->Read(CfsTestContext(), &buffer[0], test_content.length(), /*location=*/0);
		REQUIRE(buffer.substr(0, test_content.length()) == test_content);

		// Check seeability.
		REQUIRE(handle->CanSeek());
	};

	SECTION("cache enabled") {
		run_case(CachingMode::ALWAYS_CACHE);
		// Check external cache file has something cached.
		REQUIRE(!external_file_cache.GetCachedFileInformation().empty());
	}

	SECTION("cache disabled") {
		run_case(CachingMode::NO_CACHING);
		// Check external cache file has nothing cached.
		REQUIRE(external_file_cache.GetCachedFileInformation().empty());
	}
}

// Testing scenario: a compressed file is cached as stored, and the decompression is applied on top of the cache.
TEST_CASE("Open compressed file with caching", "[file_system][caching]") {
	const string test_content = "File used for compressed caching testing";
	TestFileGuard test_file("test_caching_compressed.txt.gz", "");

	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &opener_filesystem = db_instance.GetFileSystem().Cast<FileSystem>();

	{
		FileOpenFlags write_flags {FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE};
		write_flags.SetCompression(FileCompressionType::GZIP);
		auto handle = opener_filesystem.OpenFile(test_file.GetPath(), write_flags);
		handle->Write(TestServicesContext(), const_cast<char *>(test_content.data()), test_content.size());
		handle->Close();
	}

	for (auto compression : {FileCompressionType::GZIP, FileCompressionType::AUTO_DETECT}) {
		FileOpenFlags flags {FileFlags::FILE_FLAGS_READ};
		flags.SetCompression(compression);
		flags.SetCachingMode(CachingMode::ALWAYS_CACHE);

		auto handle = opener_filesystem.OpenFile(test_file.GetPath(), flags);
		string buffer(test_content.size(), '\0');
		REQUIRE(handle->Read(TestServicesContext(), &buffer[0], buffer.size()) == static_cast<int64_t>(buffer.size()));
		REQUIRE(buffer == test_content);
	}
	// the cache holds the compressed file
	const auto cached = db_instance.GetExternalFileCache().GetCachedFileInformation();
	REQUIRE(cached.size() == 1);
	REQUIRE(cached[0].nr_bytes != test_content.size());
}

// Testing scenario: read end offset exceeds file size, caching filesystem is expected to truncate.
TEST_CASE("Request over-sized range read", "[file_system][caching]") {
	const string test_content = "File used for over-sized read testing";
	TestFileGuard test_file("test_oversized_read.txt", test_content);

	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &opener_filesystem = db_instance.GetFileSystem().Cast<FileSystem>();
	opener_filesystem.RegisterSubSystem(make_uniq<TrackingFileSystem>());

	FileOpenFlags flags {FileFlags::FILE_FLAGS_READ};
	flags.SetCachingMode(CachingMode::ALWAYS_CACHE);

	// Perform read operation and check correctness.
	auto handle = opener_filesystem.OpenFile(test_file.GetPath(), flags);
	string buffer(TEST_BUFFER_SIZE, '\0');
	const idx_t actual_read = handle->Read(CfsTestContext(), &buffer[0], test_content.length() + 1);
	REQUIRE(actual_read == test_content.length());
	REQUIRE(buffer.substr(0, test_content.length()) == test_content);
}

TEST_CASE("CachingFileSystemWrapper concurrent reads same block", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	auto tracking_fs_ptr = tracking_fs.get();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content =
	    "Test content for concurrent same-block access. All threads read the same region of this file.";
	TestFileGuard test_file("test_caching_concurrent_block.txt", test_content);
	constexpr idx_t THREAD_COUNT = 8;

	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

	tracking_fs_ptr->Clear();

	mutex results_mutex;
	vector<bool> results(THREAD_COUNT, false);
	vector<std::thread> threads;

	for (size_t idx = 0; idx < THREAD_COUNT; ++idx) {
		threads.emplace_back([&, idx]() {
			auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
			string buffer(TEST_BUFFER_SIZE, '\0');
			handle->Read(CfsTestContext(), &buffer[0], test_content.size(), /*location=*/0);
			const bool ok = (buffer.substr(0, test_content.size()) == test_content);
			// Cannot check inside of the thread because "REQUIRE" is not thread-safe.
			{
				const lock_guard<mutex> lock(results_mutex);
				results[idx] = ok;
			}
		});
	}
	for (auto &thd : threads) {
		thd.join();
	}

	for (size_t idx = 0; idx < THREAD_COUNT; ++idx) {
		REQUIRE(results[idx]);
	}
	REQUIRE(tracking_fs_ptr->GetReadCount(test_file.GetPath(), 0, test_content.size()) == 1);
}

TEST_CASE("CachingFileSystemWrapper IO error propagates to waiters", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto failing_fs = make_uniq<FailingFileSystem>();
	auto failing_fs_ptr = failing_fs.get();
	BoundFileSystem caching_wrapper_bound(*failing_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "Test content for IO error propagation testing across multiple threads.";
	TestFileGuard test_file("test_caching_io_error.txt", test_content);

	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

	failing_fs_ptr->SetShouldFail(true);

	constexpr idx_t THREAD_COUNT = 4;
	mutex results_mutex;
	vector<bool> got_error(THREAD_COUNT, false);
	vector<std::thread> threads;

	for (size_t idx = 0; idx < THREAD_COUNT; ++idx) {
		threads.emplace_back([&, idx]() {
			try {
				auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
				string buffer(TEST_BUFFER_SIZE, '\0');
				handle->Read(CfsTestContext(), &buffer[0], test_content.size(), /*location=*/0);
			} catch (...) {
				// Cannot check inside of the thread because "REQUIRE" is not thread-safe.
				const lock_guard<mutex> lock(results_mutex);
				got_error[idx] = true;
			}
		});
	}
	for (auto &thd : threads) {
		thd.join();
	}

	for (size_t idx = 0; idx < THREAD_COUNT; ++idx) {
		REQUIRE(got_error[idx]);
	}
}

TEST_CASE("CachingFileSystemWrapper transient IO error recovery", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto failing_fs = make_uniq<FailingFileSystem>();
	auto failing_fs_ptr = failing_fs.get();
	BoundFileSystem caching_wrapper_bound(*failing_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "Transient error recovery test content for caching file system.";
	TestFileGuard test_file("test_caching_transient.txt", test_content);

	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

	// First attempt: fail
	failing_fs_ptr->SetShouldFail(true);
	{
		auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer(TEST_BUFFER_SIZE, '\0');
		REQUIRE_THROWS(handle->Read(CfsTestContext(), &buffer[0], test_content.size(), /*location=*/0));
	}

	// Second attempt: succeed after clearing the failure
	failing_fs_ptr->SetShouldFail(false);
	{
		auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
		string buffer(TEST_BUFFER_SIZE, '\0');
		REQUIRE_NOTHROW(handle->Read(CfsTestContext(), &buffer[0], test_content.size(), /*location=*/0));
		REQUIRE(buffer.substr(0, test_content.size()) == test_content);
	}
}

TEST_CASE("CachingFileSystemWrapper zero-byte read", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();
	BoundFileSystem caching_wrapper_bound(*tracking_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "Some content for zero-byte read testing.";
	TestFileGuard test_file("test_caching_zero_read.txt", test_content);

	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

	auto handle = caching_wrapper->OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
	string buffer(TEST_BUFFER_SIZE, '\0');

	REQUIRE_NOTHROW(handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/0, /*location=*/0));
	REQUIRE_NOTHROW(handle->Read(CfsTestContext(), &buffer[0], /*nr_bytes=*/0, /*location=*/10));
}

TEST_CASE("CachingFileSystemWrapper does not overflow on ninfinity last_modified", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto no_meta_fs = make_uniq<NoMetadataFileSystem>();
	BoundFileSystem caching_wrapper_bound(*no_meta_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);

	const string test_content = "Test content for ninfinity last_modified overflow reproducer.";
	TestFileGuard test_file("test_ninfinity_last_modified.txt", test_content);

	auto handle = caching_wrapper->OpenFile(CfsTestContext(), test_file.GetPath(), FileFlags::FILE_FLAGS_READ);
	string buffer(200, '\0');
	REQUIRE_NOTHROW(handle->Read(CfsTestContext(), &buffer[0], test_content.size(), /*location=*/0));
	REQUIRE(buffer.substr(0, test_content.size()) == test_content);
}

//===----------------------------------------------------------------------===//
// CachingFileSystem Tests
//===----------------------------------------------------------------------===//

TEST_CASE("Uncached read buffer reuse preserves pins and exact read ranges",
          "[file_system][caching][read_buffer_reuse]") {
	DuckDB db;
	auto con = make_uniq<Connection>(db);
	auto &manager = BufferManager::GetBufferManager(*con->context);
	TrackingFileSystem file_system;
	BoundFileSystem cfs_bound(file_system, CfsTestContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	const idx_t size = 270 * 1024;
	string content(size, 'a');
	content += string(size, 'b');
	TestFileGuard test_file("uncached_read_reuse.bin", content);
	auto handle = cfs.OpenFile(*con->context, OpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);

	auto first = handle->Read(size, 0);
	auto block = first.GetHandles()[0].handle.GetBlockHandle();
	auto pin = manager.Pin(block);
	first = FileBufferHandleGroup();
	auto second = handle->Read(size, size);
	REQUIRE(second.Ptr() != pin.Ptr());
	REQUIRE(memcmp(pin.Ptr(), content.data(), size) == 0);
	REQUIRE(memcmp(second.Ptr(), content.data() + size, size) == 0);
	pin.Destroy();
	auto third = handle->Read(size - 1, size);
	REQUIRE(third.GetHandles()[0].length == size - 1);
	REQUIRE(third.GetHandles()[0].handle.GetBlockHandle() != block);
	REQUIRE(memcmp(third.Ptr(), content.data() + size, size - 1) == 0);
	REQUIRE(file_system.GetReadCount(test_file.GetPath(), 0, size) == 1);
	REQUIRE(file_system.GetReadCount(test_file.GetPath(), size, size) == 1);
	REQUIRE(file_system.GetReadCount(test_file.GetPath(), size, size - 1) == 1);

	third = FileBufferHandleGroup();
	second = FileBufferHandleGroup();
	manager.SetMemoryLimit(256 * 1024);
	REQUIRE(block->GetMemory().IsUnloaded());
	manager.SetMemoryLimit(64 * 1024 * 1024);
	auto fourth = handle->Read(size, 0);
	REQUIRE(memcmp(fourth.Ptr(), content.data(), size) == 0);
	weak_ptr<BlockHandle> retained = fourth.GetHandles()[0].handle.GetBlockHandle();
	fourth = FileBufferHandleGroup();
	REQUIRE(retained.expired());
	REQUIRE_NO_FAIL(con->Query("SELECT 1"));
	REQUIRE(retained.expired());
	handle.reset();
	con.reset();
	REQUIRE(retained.expired());
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Concurrent uncached reads keep their buffers until the last consumer", "[caching][read_buffer_reuse]") {
	DuckDB db;
	Connection con(db);
	LocalFileSystem file_system;
	BoundFileSystem cfs_bound(file_system, CfsTestContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	const idx_t size = 270 * 1024;
	string content;
	for (idx_t i = 0; i < 8; i++) {
		content += string(size, static_cast<char>('a' + i));
	}
	TestFileGuard test_file("concurrent_uncached_read_reuse.bin", content);
	auto handle = cfs.OpenFile(*con.context, OpenFileInfo(test_file.GetPath()),
	                           FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
	atomic<bool> correct {true};
	vector<std::thread> threads;
	for (idx_t i = 0; i < 8; i++) {
		threads.emplace_back([&, i] {
			try {
				for (idx_t iteration = 0; iteration < 32; iteration++) {
					const auto offset = (i + iteration) % 8 * size;
					auto group = handle->Read(size, offset);
					std::this_thread::yield();
					if (memcmp(group.Ptr(), content.data() + offset, size) != 0) {
						correct = false;
					}
				}
			} catch (...) {
				correct = false;
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(correct.load());
}
#endif

TEST_CASE("Uncached reads fit alongside other pinned buffers", "[caching][read_buffer_reuse]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &manager = BufferManager::GetBufferManager(*con.context);
	BufferHandle pinned;
	idx_t read_count = 1;
	SECTION("Only the requested read size fits") {
		manager.SetMemoryLimit(64 * 1024 * 1024);
		pinned = manager.Allocate(MemoryTag::BASE_TABLE, 61 * 1024 * 1024 + 768 * 1024);
	}
	SECTION("Two reads must fit at the same time") {
		manager.SetMemoryLimit(8 * 1024 * 1024);
		pinned = manager.Allocate(MemoryTag::BASE_TABLE, 3 * 1024 * 1024);
		read_count = 2;
	}
	LocalFileSystem file_system;
	BoundFileSystem cfs_bound(file_system, CfsTestContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	const idx_t size = 2 * 1024 * 1024 + 1;
	string content(size, 'x');
	TestFileGuard test_file("uncached_read_pressure.bin", content);
	auto handle = cfs.OpenFile(*con.context, OpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);
	vector<FileBufferHandleGroup> groups;
	for (idx_t i = 0; i < read_count; i++) {
		groups.push_back(handle->Read(size, 0));
	}
	for (auto &group : groups) {
		REQUIRE(group.GetHandles().size() == 1);
		REQUIRE(group.GetHandles()[0].length == size);
		REQUIRE(memcmp(group.Ptr(), content.data(), size) == 0);
	}
}

TEST_CASE("Uncached read rounding leaves headroom for concurrent readers", "[caching][read_buffer_reuse]") {
	DBConfig config;
	Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(1));
	Settings::Set<AsyncThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(0));
	const idx_t size = 2 * 1024 * 1024 + 1;
	idx_t memory_limit = 16 * 1024 * 1024;
	idx_t expected_capacity = 4 * 1024 * 1024;
	SECTION("Round when memory is plentiful") {
	}
#ifndef DUCKDB_NO_THREADS
	SECTION("Keep exact sizes when each worker has little memory") {
		Settings::Set<ThreadsSetting>(config, SetScope::GLOBAL, Value::BIGINT(4));
		expected_capacity = BufferManager::GetAllocSize(size + Storage::DEFAULT_BLOCK_HEADER_SIZE);
	}
#endif
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &manager = BufferManager::GetBufferManager(*con.context);
	manager.SetMemoryLimit(memory_limit);
	LocalFileSystem file_system;
	BoundFileSystem cfs_bound(file_system, CfsTestContext());
	CachingFileSystem cfs(cfs_bound, *db.instance);
	string content(size, 'x');
	TestFileGuard test_file("uncached_read_rounding.bin", content);
	auto handle = cfs.OpenFile(*con.context, OpenFileInfo(test_file.GetPath()), FileFlags::FILE_FLAGS_READ);
	const auto initial_memory = manager.GetUsedMemory();
	auto group = handle->Read(size, 0);
	REQUIRE(group.GetHandles().size() == 1);
	REQUIRE(group.GetHandles()[0].handle.GetBlockHandle()->GetMemory().GetMemoryUsage() == expected_capacity);
	REQUIRE(manager.GetUsedMemory() == initial_memory + expected_capacity);
	REQUIRE(group.GetHandles()[0].length == size);
	REQUIRE(memcmp(group.Ptr(), content.data(), size) == 0);
}

TEST_CASE("CachingFileHandle Read returns correct FileBufferHandleGroup", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();

	const idx_t BLOCK_SIZE = db_instance.GetExternalFileCache().GetCacheMaxBlockSize(TestDirectoryPath());
	const idx_t EXTRA = 100;
	const idx_t FILE_SIZE = BLOCK_SIZE + EXTRA;

	string content(FILE_SIZE, '\0');
	for (idx_t i = 0; i < FILE_SIZE; i++) {
		content[i] = static_cast<char>('A' + (i % 26));
	}
	TestFileGuard test_file("test_multi_block.bin", content);

	BoundFileSystem cfs_bound(*tracking_fs, CfsTestContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

	auto handle = cfs.OpenFile(CfsTestContext(), file_info, FileFlags::FILE_FLAGS_READ);
	auto &cache = db_instance.GetExternalFileCache();

	// Full file read: should produce 2 handles
	{
		auto group = handle->Read(FILE_SIZE, 0);
		auto &handles = group.GetHandles();
		REQUIRE(handles.size() == 2);
		REQUIRE(handles[0].start_offset == 0);
		REQUIRE(handles[0].length == BLOCK_SIZE);
		REQUIRE(handles[1].start_offset == 0);
		REQUIRE(handles[1].length == EXTRA);

		string result(FILE_SIZE, '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), FILE_SIZE);
		REQUIRE(result == content);

		// Both blocks should be cached
		auto cached = cache.GetCachedFileInformation();
		REQUIRE(cached.size() == 2);
		std::sort(cached.begin(), cached.end(), [](const CachedFileInformation &a, const CachedFileInformation &b) {
			return a.location < b.location;
		});
		REQUIRE(cached[0].location == 0);
		REQUIRE(cached[0].nr_bytes == BLOCK_SIZE);
		REQUIRE(cached[0].loaded);
		REQUIRE(cached[1].location == BLOCK_SIZE);
		REQUIRE(cached[1].nr_bytes == EXTRA);
		REQUIRE(cached[1].loaded);
	}

	// Cross-boundary read: last 200 bytes of block 0 + first 50 bytes of block 1
	{
		const idx_t read_offset = BLOCK_SIZE - 200;
		const idx_t read_size = 250;
		auto group = handle->Read(read_size, read_offset);
		auto &handles = group.GetHandles();
		REQUIRE(handles.size() == 2);
		REQUIRE(handles[0].start_offset == BLOCK_SIZE - 200);
		REQUIRE(handles[0].length == 200);
		REQUIRE(handles[1].start_offset == 0);
		REQUIRE(handles[1].length == 50);

		string result(read_size, '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), read_size);
		REQUIRE(result == content.substr(read_offset, read_size));
	}

	{
		const idx_t read_offset = BLOCK_SIZE + 10;
		const idx_t read_size = 50;
		auto group = handle->Read(read_size, read_offset);
		auto &handles = group.GetHandles();
		REQUIRE(handles.size() == 1);
		REQUIRE(handles[0].start_offset == 10);
		REQUIRE(handles[0].length == 50);

		string result(read_size, '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), read_size);
		REQUIRE(result == content.substr(read_offset, read_size));
	}

	{
		auto group = handle->Read(100, 0);
		auto &handles = group.GetHandles();
		REQUIRE(handles.size() == 1);
		REQUIRE(handles[0].start_offset == 0);
		REQUIRE(handles[0].length == 100);
	}
}

TEST_CASE("CachingFileHandle EOF read behavior", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto tracking_fs = make_uniq<TrackingFileSystem>();

	const string content = "Hello, this is test content for EOF behavior.";
	TestFileGuard test_file("test_eof_behavior.bin", content);

	BoundFileSystem cfs_bound(*tracking_fs, CfsTestContext());

	CachingFileSystem cfs(cfs_bound, db_instance);
	OpenFileInfo file_info(test_file.GetPath());
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);

	FileOpenFlags flags {FileFlags::FILE_FLAGS_READ};
	flags.SetCachingMode(CachingMode::ALWAYS_CACHE);

	// Seeking Read past EOF returns partial data.
	{
		auto handle = cfs.OpenFile(CfsTestContext(), file_info, flags);
		auto group = handle->Read(100, content.size() - 10);
		auto &handles = group.GetHandles();
		REQUIRE(handles.size() == 1);
		REQUIRE(handles[0].length == 10);

		string result(10, '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), 10);
		REQUIRE(result == content.substr(content.size() - 10, 10));
	}

	// Non-seeking Read past EOF truncates nr_bytes to remaining file size.
	{
		auto handle = cfs.OpenFile(CfsTestContext(), file_info, flags);
		idx_t requested = content.size() + 100;
		auto group = handle->Read(requested);
		REQUIRE(requested == content.size());

		string result(requested, '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), requested);
		REQUIRE(result == content);
	}
}

TEST_CASE("Fully cached reads reuse metadata without opening the file", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto counting_fs = make_uniq<CountingFileSystem>();
	auto *counting_fs_ptr = counting_fs.get();

	const idx_t BLOCK_SIZE = db_instance.GetExternalFileCache().GetCacheMaxBlockSize(TestDirectoryPath());
	const idx_t FILE_SIZE = BLOCK_SIZE;

	string content(FILE_SIZE, 'X');
	TestFileGuard test_file("test_skip_open.bin", content);

	BoundFileSystem cfs_bound(*counting_fs, CfsTestContext());

	CachingFileSystem cfs(cfs_bound, db_instance);

	auto make_file_info = [&]() {
		OpenFileInfo info(test_file.GetPath());
		info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
		return info;
	};

	// First read: populates the cache
	{
		auto handle = cfs.OpenFile(CfsTestContext(), make_file_info(), FileFlags::FILE_FLAGS_READ);
		auto group = handle->Read(FILE_SIZE, 0);
		string result(FILE_SIZE, '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), FILE_SIZE);
		REQUIRE(result == content);
		REQUIRE(counting_fs_ptr->GetOpenCount() >= 1);
	}

	// Second read: all blocks are cached, validation is off, so we should not open the underlying file
	{
		auto handle = cfs.OpenFile(CfsTestContext(), make_file_info(), FileFlags::FILE_FLAGS_READ);
		REQUIRE(counting_fs_ptr->GetOpenCount() == 1);
		auto expected = content;
		SECTION("current generation") {
		}
		SECTION("replacement generation populated by another handle") {
			auto &cache = db_instance.GetExternalFileCache();
			cache.SetEnabled(false);
			cache.SetEnabled(true);
			expected = string(FILE_SIZE + 128, 'Y');
			{
				auto writer = TestLocalFileSystem().OpenFile(
				    test_file.GetPath(), FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
				writer->Write(CfsTestContext(), &expected[0], expected.size(), 0);
			}
			auto replacement = cfs.OpenFile(CfsTestContext(), make_file_info(), FileFlags::FILE_FLAGS_READ);
			auto populated = replacement->Read(expected.size(), 0);
			REQUIRE(populated.GetHandles().size() == 2);
			REQUIRE(counting_fs_ptr->GetOpenCount() == 2);
		}
		SECTION("a failed generation refresh is retried before publishing metadata") {
			auto &cache = db_instance.GetExternalFileCache();
			cache.SetEnabled(false);
			cache.SetEnabled(true);
			counting_fs_ptr->fail_next_stats = true;
			REQUIRE_THROWS(handle->GetFileSize());
			REQUIRE(handle->GetFileSize() == FILE_SIZE);
			REQUIRE(counting_fs_ptr->GetOpenCount() == 3);
		}
		SECTION("failed metadata fetch does not publish an underlying handle") {
			counting_fs_ptr->fail_next_stats = true;
			REQUIRE_THROWS(handle->GetFileHandle());
			REQUIRE(handle->GetFileHandle());
			REQUIRE(counting_fs_ptr->GetOpenCount() == 3);
		}
		const auto opens = counting_fs_ptr->GetOpenCount();
		REQUIRE(handle->GetFileSize() == expected.size());
		auto group = handle->Read(expected.size(), 0);
		string result(expected.size(), '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), expected.size());
		REQUIRE(result == expected);
		REQUIRE(counting_fs_ptr->GetOpenCount() == opens);
	}
}

TEST_CASE("Resident pins distinguish cached memory from spilled blocks", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &cache = db.instance->GetExternalFileCache();
	TrackingFileSystem fs;
	BoundFileSystem bound(fs, db.instance->GetContext());
	CachingFileSystem cfs(bound, *db.instance);
	string content(4096, 'x');
	TestFileGuard file("resident_pin.bin", content);
	auto handle = cfs.OpenFile(db.instance->GetContext(), file.GetPath(), FileFlags::FILE_FLAGS_READ);
	auto group = handle->Read(content.size(), 0);
	auto block = group.GetHandles()[0].handle.GetBlockHandle();
	{
		auto pin = block->TryPinResident();
		REQUIRE(pin.IsValid());
		REQUIRE(block->GetMemory().GetReaders() == 2);
	}
	group = FileBufferHandleGroup();
	REQUIRE(block->GetMemory().GetReaders() == 0);

	SECTION("a resident unpinned block can acquire its first reader") {
		auto pin = block->TryPinResident();
		REQUIRE(pin.IsValid());
		REQUIRE(block->GetMemory().GetReaders() == 1);
		cache.DropBlocks(*cache.GetOrCreateCachedFile(file.GetPath()));
		REQUIRE(string(reinterpret_cast<const char *>(pin.Ptr()), content.size()) == content);
	}
	SECTION("a contended block is left untouched") {
		auto lock = block->GetMemory().GetLock();
		bool pinned = true;
		std::thread reader([&]() { pinned = block->TryPinResident().IsValid(); });
		reader.join();
		REQUIRE_FALSE(pinned);
		REQUIRE(block->GetMemory().GetReaders() == 0);
	}
	SECTION("a detached buffer with an outstanding reader cannot be pinned again") {
		auto pin = block->TryPinResident();
		unique_ptr<FileBuffer> detached;
		{
			// Conversion moves the buffer before releasing the old handle's final pin.
			auto lock = block->GetMemory().GetLock();
			detached = std::move(block->GetMemory().GetBuffer(lock));
			block->GetMemory().SetState(BlockState::BLOCK_UNLOADED);
		}
		const auto pinned = block->TryPinResident().IsValid();
		const auto readers = block->GetMemory().GetReaders();
		{
			auto lock = block->GetMemory().GetLock();
			block->GetMemory().SetBuffer(std::move(detached));
			block->GetMemory().SetState(BlockState::BLOCK_LOADED);
		}
		REQUIRE_FALSE(pinned);
		REQUIRE(readers == 1);
	}
	SECTION("a spilled block is not loaded") {
		cache.GetBufferManager().SetTemporaryDirectory(TestDirectoryPath() + "/resident-pin-spill");
		block->GetMemory().SetDestroyBufferUpon(DestroyBufferUpon::BLOCK);
		{
			auto lock = block->GetMemory().GetLock();
			block->GetMemory().Unload(lock);
		}
		REQUIRE_FALSE(block->TryPinResident().IsValid());
		REQUIRE(block->GetMemory().IsUnloaded());
		REQUIRE(block->GetMemory().GetReaders() == 0);
	}
	REQUIRE(fs.GetReadCount(file.GetPath(), 0, content.size()) == 1);
}

TEST_CASE("Caching modes return null for missing file with FILE_FLAGS_NULL_IF_NOT_EXISTS", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	auto &opener_filesystem = db_instance.GetFileSystem();

	auto missing_path = TestCreatePath("test_caching_missing_file.bin");
	TestLocalFileSystem().TryRemoveFile(missing_path);

	auto validate = GENERATE(true, false);
	OpenFileInfo file_info(missing_path);
	file_info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(validate);

	for (auto mode : {CachingMode::NO_CACHING, CachingMode::CACHE_REMOTE_ONLY, CachingMode::ALWAYS_CACHE}) {
		FileOpenFlags flags {FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS};
		flags.SetCachingMode(mode);
		REQUIRE(opener_filesystem.OpenFile(file_info, flags) == nullptr);

		FileOpenFlags throwing_flags {FileFlags::FILE_FLAGS_READ};
		throwing_flags.SetCachingMode(mode);
		REQUIRE_THROWS_WITH(opener_filesystem.OpenFile(file_info, throwing_flags), Catch::Contains("Cannot open file"));
	}

	LocalFileSystem local_fs;
	BoundFileSystem caching_wrapper_bound(local_fs, CfsTestContext());
	auto caching_wrapper =
	    make_shared_ptr<CachingFileSystemWrapper>(caching_wrapper_bound, db_instance, CachingMode::ALWAYS_CACHE);
	REQUIRE(caching_wrapper->OpenFile(CfsTestContext(), file_info,
	                                  FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS) ==
	        nullptr);

	BoundFileSystem cfs_bound(local_fs, CfsTestContext());
	CachingFileSystem cfs(cfs_bound, db_instance);
	REQUIRE(cfs.OpenFile(CfsTestContext(), file_info,
	                     FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS) == nullptr);
}

TEST_CASE("Cached file removed after caching with FILE_FLAGS_NULL_IF_NOT_EXISTS", "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	LocalFileSystem local_fs;
	BoundFileSystem cfs_bound(local_fs, CfsTestContext());
	CachingFileSystem cfs(cfs_bound, db_instance);

	const string content = "Content that gets cached and then removed from disk.";
	TestFileGuard test_file("test_caching_removed_file.bin", content);

	auto make_file_info = [&](bool validate) {
		OpenFileInfo info(test_file.GetPath());
		info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		info.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(validate);
		return info;
	};
	const FileOpenFlags flags {FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS};

	{
		auto handle = cfs.OpenFile(CfsTestContext(), make_file_info(false), flags);
		REQUIRE(handle);
		auto group = handle->Read(content.size(), 0);
		string result(content.size(), '\0');
		group.CopyTo(reinterpret_cast<data_ptr_t>(&result[0]), content.size());
		REQUIRE(result == content);
	}
	local_fs.RemoveFile(CfsTestContext(), test_file.GetPath());

	// Validation must open the file, so the missing file is reported as a null handle
	REQUIRE(cfs.OpenFile(CfsTestContext(), make_file_info(true), flags) == nullptr);

	// Without validation the cached blocks defer opening the file; opening it later throws a regular IO error
	auto handle = cfs.OpenFile(CfsTestContext(), make_file_info(false), flags);
	REQUIRE(handle);
	REQUIRE_THROWS_WITH(handle->GetFileHandle(), Catch::Contains("file does not exist"));
}

namespace {
class NonSeekableFileSystem : public LocalFileSystem {
public:
	bool CanSeek() override {
		return false;
	}
};
} // namespace

TEST_CASE("CachingFileSystemWrapper handles report the seekability of the wrapped file system",
          "[file_system][caching]") {
	DuckDB db = MakeCacheLocalFilesDB();
	auto &db_instance = *db.instance;
	TestFileGuard test_file("test_caching_seekable.txt", "content");

	auto run_case = [&](BaseFileSystem &fs, bool expect_seekable) {
		BoundFileSystem bound_fs(fs, db_instance.GetContext());
		auto wrapper = make_shared_ptr<CachingFileSystemWrapper>(bound_fs, db_instance, CachingMode::ALWAYS_CACHE);
		auto handle = wrapper->OpenFile(db_instance.GetContext(), test_file.GetPath(), FileFlags::FILE_FLAGS_READ);
		REQUIRE(handle->CanSeek() == expect_seekable);
	};

	TrackingFileSystem seekable_fs;
	NonSeekableFileSystem non_seekable_fs;
	run_case(seekable_fs, true);
	run_case(non_seekable_fs, false);
}

} // namespace duckdb
