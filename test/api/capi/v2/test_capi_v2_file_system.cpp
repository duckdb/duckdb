#include <filesystem>
#include "test_capi_v2.hpp"

#include <algorithm>
#include <atomic>
#include <string>
#include <thread>
#include <vector>

// ---------------------------------------------------------------------------
// V2 file system tests: borrow the engine's file system, open files through
// it, and read/write/seek them.
// ---------------------------------------------------------------------------

namespace test_capi_v2 {

namespace {

duckdb_v2_file_system_handle FsOf(duckdb_v2_connection_handle conn) {
	duckdb_v2_file_system_handle fs = nullptr;
	REQUIRE(duckdb_v2_connection_get_file_system(conn, &fs, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(fs != nullptr);
	return fs;
}

// Opens with nothing but flags, which is what most of these cases need.
duckdb_v2_file_handle FsOpen(duckdb_v2_file_system_handle fs, const std::string &path,
                             const std::vector<DUCKDB_V2_FILE_FLAG> &flags) {
	duckdb_v2_file_handle handle = nullptr;
	auto path_str = std::string_view(path);
	auto rc = duckdb_v2_file_system_open(fs, path_str.data(), path_str.size(), flags.data(), flags.size(), nullptr,
	                                     &handle, nullptr);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	REQUIRE(handle != nullptr);
	return handle;
}

// The same, reporting the code rather than asserting success.
DUCKDB_V2_ERROR FsTryOpen(duckdb_v2_file_system_handle fs, const std::string &path,
                          const std::vector<DUCKDB_V2_FILE_FLAG> &flags, duckdb_v2_file_handle *out) {
	auto path_str = std::string_view(path);
	return duckdb_v2_file_system_open(fs, path_str.data(), path_str.size(), flags.data(), flags.size(), nullptr, out,
	                                  nullptr);
}

void FsWrite(duckdb_v2_file_handle handle, const std::string &data) {
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write(handle, data.data(), data.size(), &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(written == data.size());
}

// Reads the whole file from the current position.
std::string FsReadAll(duckdb_v2_file_handle handle, idx_t capacity) {
	std::vector<char> buffer(capacity, '\0');
	idx_t read = 0;
	REQUIRE(duckdb_v2_file_read(handle, buffer.data(), capacity, &read, nullptr) == DUCKDB_V2_ERROR_NONE);
	return std::string(buffer.data(), read);
}

idx_t FsSize(duckdb_v2_file_handle handle) {
	idx_t size = 0;
	REQUIRE(duckdb_v2_file_size(handle, &size, nullptr) == DUCKDB_V2_ERROR_NONE);
	return size;
}

idx_t FsTell(duckdb_v2_file_handle handle) {
	idx_t position = 0;
	REQUIRE(duckdb_v2_file_tell(handle, &position, nullptr) == DUCKDB_V2_ERROR_NONE);
	return position;
}

} // namespace

TEST_CASE("V2 file system: write, read back, and seek", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_roundtrip.bin");

	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		FsWrite(handle, "hello world");
		REQUIRE(FsTell(handle) == 11);
		REQUIRE(FsSize(handle) == 11);
		REQUIRE(duckdb_v2_file_sync(handle, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_file_destroy(&handle) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(handle == nullptr);
	}

	auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(FsSize(handle) == 11);
	REQUIRE(FsReadAll(handle, 32) == "hello world");
	// Reading again at the end yields nothing, which is not an error.
	REQUIRE(FsReadAll(handle, 32).empty());

	// Seeking moves the position; a partial read stops where asked.
	REQUIRE(duckdb_v2_file_seek(handle, 6, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(FsTell(handle) == 6);
	REQUIRE(FsReadAll(handle, 5) == "world");

	REQUIRE(duckdb_v2_file_seek(handle, 0, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(FsReadAll(handle, 5) == "hello");

	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 file system: borrowed from an instance or a connection", "[capi_v2][file_system]") {
	EnvFixture fx;
	duckdb_v2_file_system_handle from_conn = nullptr;
	REQUIRE(duckdb_v2_connection_get_file_system(fx.conn, &from_conn, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(from_conn != nullptr);
	// Borrowed: there is no destroy, and asking twice gives the same file system.
	duckdb_v2_file_system_handle again = nullptr;
	REQUIRE(duckdb_v2_connection_get_file_system(fx.conn, &again, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(again == from_conn);

	// The instance has a file system of its own, which opens files just the same.
	duckdb_v2_file_system_handle from_instance = nullptr;
	REQUIRE(duckdb_v2_instance_get_file_system(fx.instance, &from_instance, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(from_instance != nullptr);
	REQUIRE(from_instance != from_conn);
	auto path = duckdb::TestCreatePath("v2_fs_instance.txt");
	auto handle = FsOpen(from_instance, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 file system: CREATE opens an existing file as it is", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_create.bin");

	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		FsWrite(handle, "original");
		duckdb_v2_file_destroy(&handle);
	}
	{
		// CREATE on an existing file leaves the contents alone.
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE});
		REQUIRE(FsSize(handle) == 8);
		duckdb_v2_file_destroy(&handle);
	}
}

TEST_CASE("V2 file system: CREATE_NEW truncates an existing file", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_create_new.bin");

	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE});
		FsWrite(handle, "hello");
		duckdb_v2_file_destroy(&handle);
	}
	{
		// CREATE_NEW truncates rather than failing: the earlier contents are gone.
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		REQUIRE(FsSize(handle) == 0);
		FsWrite(handle, "hi");
		duckdb_v2_file_destroy(&handle);
	}
	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ});
		REQUIRE(FsReadAll(handle, 32) == "hi");
		duckdb_v2_file_destroy(&handle);
	}
}

TEST_CASE("V2 file system: EXCLUSIVE_CREATE refuses an existing file", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_exclusive.bin");

	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE});
		FsWrite(handle, "taken");
		duckdb_v2_file_destroy(&handle);
	}

	// The file is there, so the exclusive create fails rather than opening or truncating it.
	duckdb_v2_file_handle handle = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	(void)err;
	REQUIRE(FsTryOpen(fs, path,
	                  {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE, DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE},
	                  &handle) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(handle == nullptr);

	// The contents survived.
	auto reader = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(FsReadAll(reader, 32) == "taken");
	duckdb_v2_file_destroy(&reader);
}

TEST_CASE("V2 file system: APPEND writes at the end", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_append.bin");

	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		FsWrite(handle, "one");
		duckdb_v2_file_destroy(&handle);
	}
	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_APPEND});
		FsWrite(handle, "two");
		duckdb_v2_file_destroy(&handle);
	}
	{
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ});
		REQUIRE(FsReadAll(handle, 32) == "onetwo");
		duckdb_v2_file_destroy(&handle);
	}
}

TEST_CASE("V2 file system: open refusals", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	duckdb_v2_file_handle handle = nullptr;

	// A missing file without CREATE.
	auto missing = duckdb::TestCreatePath("v2_fs_missing.bin");
	REQUIRE(FsTryOpen(fs, missing, {DUCKDB_V2_FILE_FLAG_READ}, &handle) != DUCKDB_V2_ERROR_NONE);
	REQUIRE(handle == nullptr);

	// An open without flags cannot say whether the file is being read or written.
	auto path = duckdb::TestCreatePath("v2_fs_flags.bin");
	REQUIRE(FsTryOpen(fs, path, {}, &handle) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(handle == nullptr);
	// INVALID names no behaviour, and neither does a value outside the enum.
	REQUIRE(FsTryOpen(fs, path, {DUCKDB_V2_FILE_FLAG_INVALID}, &handle) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(FsTryOpen(fs, path, {static_cast<DUCKDB_V2_FILE_FLAG>(99)}, &handle) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(handle == nullptr);
}

TEST_CASE("V2 file system: close leaves the handle destroyable", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_close.bin");

	auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	FsWrite(handle, "data");
	REQUIRE(duckdb_v2_file_close(handle, nullptr) == DUCKDB_V2_ERROR_NONE);
	// The handle itself is still alive and must still be destroyed.
	REQUIRE(duckdb_v2_file_destroy(&handle) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(handle == nullptr);
}

TEST_CASE("V2 file system: null arguments and destroy null-safety", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_nulls.bin");
	auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});

	duckdb_v2_file_system_handle out_fs = nullptr;
	duckdb_v2_file_handle out_handle = nullptr;
	idx_t count = 0;
	char buffer[4] = {0};

	REQUIRE(duckdb_v2_context_get_file_system(nullptr, &out_fs, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_connection_get_file_system(nullptr, &out_fs, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_instance_get_file_system(nullptr, &out_fs, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_connection_get_file_system(fx.conn, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	const DUCKDB_V2_FILE_FLAG read_flag = DUCKDB_V2_FILE_FLAG_READ;
	auto path_str = std::string_view(path);
	REQUIRE(duckdb_v2_file_system_open(nullptr, path_str.data(), path_str.size(), &read_flag, 1, nullptr, &out_handle,
	                                   nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_open(fs, nullptr, 1, &read_flag, 1, nullptr, &out_handle, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_open(fs, path_str.data(), path_str.size(), nullptr, 1, nullptr, &out_handle,
	                                   nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_open(fs, path_str.data(), path_str.size(), &read_flag, 1, nullptr, nullptr,
	                                   nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);

	REQUIRE(duckdb_v2_file_read(nullptr, buffer, 4, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_read(handle, nullptr, 4, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_write(nullptr, buffer, 4, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_write(handle, nullptr, 4, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_tell(nullptr, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_tell(handle, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_size(nullptr, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_size(handle, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_seek(nullptr, 0, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_sync(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_close(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);

	REQUIRE(duckdb_v2_file_destroy(&handle) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(handle == nullptr);
	REQUIRE(duckdb_v2_file_destroy(&handle) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2 file system: positional read and write", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_positional.bin");
	const auto flags = {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW,
	                    DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS};

	auto handle = FsOpen(fs, path, flags);
	const std::string data = "abcdefghij";
	FsWrite(handle, data);
	REQUIRE(FsTell(handle) == 10);

	// A positional read does not move the position.
	char buffer[4] = {0};
	idx_t bytes_read = 0;
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 2, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 4);
	REQUIRE(std::string(buffer, 4) == "cdef");
	REQUIRE(FsTell(handle) == 10);

	// Neither does a positional write.
	idx_t bytes_written = 0;
	REQUIRE(duckdb_v2_file_write_at(handle, "XY", 2, 4, &bytes_written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_written == 2);
	REQUIRE(FsTell(handle) == 10);
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 2, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 4);
	REQUIRE(std::string(buffer, 4) == "cdXY");

	// A read crossing the end comes up short, and one at or past it reads nothing.
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 8, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 2);
	REQUIRE(std::string(buffer, 2) == "ij");
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 10, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 0);

	// A positional write past the end extends the file.
	REQUIRE(duckdb_v2_file_write_at(handle, "Z", 1, 15, &bytes_written, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_written == 1);
	REQUIRE(FsSize(handle) == 16);

	duckdb_v2_file_destroy(&handle);

	// The sequential view of the file agrees with what the positional writes did.
	auto reader = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(FsReadAll(reader, 32).substr(0, 10) == "abcdXYghij");
	duckdb_v2_file_destroy(&reader);
}

TEST_CASE("V2 file system: truncate and abort", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);

	auto path = duckdb::TestCreatePath("v2_fs_truncate.bin");
	auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	FsWrite(handle, "abcdefghij");
	REQUIRE(duckdb_v2_file_truncate(handle, 4, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(FsSize(handle) == 4);
	REQUIRE(duckdb_v2_file_truncate(nullptr, 4, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_file_destroy(&handle);

	// A positional read after a truncate through the same file comes up short at the new end.
	auto reread_path = duckdb::TestCreatePath("v2_fs_truncate_read.bin");
	auto reread =
	    FsOpen(fs, reread_path, {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write_at(reread, "abcdef", 6, 0, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	char buffer[6];
	idx_t bytes_read = 0;
	REQUIRE(duckdb_v2_file_read_at(reread, buffer, 6, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 6);
	REQUIRE(duckdb_v2_file_truncate(reread, 2, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_read_at(reread, buffer, 6, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 2);
	REQUIRE(std::string(buffer, 2) == "ab");
	duckdb_v2_file_destroy(&reread);

	// Aborting a file created exclusively removes it, and leaves the handle to be destroyed.
	auto aborted_path = duckdb::TestCreatePath("v2_fs_abort.bin");
	std::remove(aborted_path.c_str());
	auto aborted =
	    FsOpen(fs, aborted_path,
	           {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE, DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE});
	FsWrite(aborted, "partial");
	REQUIRE(duckdb_v2_file_abort(aborted, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_abort(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_file_destroy(&aborted);
	REQUIRE(!std::filesystem::exists(aborted_path));
}

TEST_CASE("V2 file system: a positional read comes up short after another handle truncates", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_truncate_other.bin");
	auto a = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	auto b = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE});
	idx_t written = 0;
	REQUIRE(duckdb_v2_file_write(a, "abcdef", 6, &written, nullptr) == DUCKDB_V2_ERROR_NONE);
	char buffer[6];
	idx_t bytes_read = 0;
	REQUIRE(duckdb_v2_file_read_at(a, buffer, 6, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 6);

	// `a` last saw 6 bytes, but `b` truncated the file since.
	REQUIRE(duckdb_v2_file_truncate(b, 2, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_read_at(a, buffer, 6, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 2);
	REQUIRE(std::string(buffer, 2) == "ab");
	REQUIRE(duckdb_v2_file_truncate(b, 0, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_read_at(a, buffer, 2, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 0);
	duckdb_v2_file_destroy(&b);
	duckdb_v2_file_destroy(&a);
}

#ifdef __linux__
TEST_CASE("V2 file system: a positional read of a file that reports no size", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	// Files in /proc report a size of 0 whatever they hold.
	auto handle = FsOpen(fs, "/proc/self/status", {DUCKDB_V2_FILE_FLAG_READ});
	char buffer[4];
	idx_t bytes_read = 0;
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 4);
	REQUIRE(std::string(buffer, 4) == "Name");
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 2, 2, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 2);
	REQUIRE(std::string(buffer, 2) == "me");
	// The read left the position where it was.
	REQUIRE(FsTell(handle) == 0);
	REQUIRE(duckdb_v2_file_read(handle, buffer, 4, &bytes_read, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(bytes_read == 4);
	REQUIRE(std::string(buffer, 4) == "Name");
	duckdb_v2_file_destroy(&handle);
}
#endif

TEST_CASE("V2 file system: positional read and write null arguments", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_positional_nulls.bin");
	auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	char buffer[4] = {0};

	idx_t bytes_read = 0;
	REQUIRE(duckdb_v2_file_read_at(nullptr, buffer, 4, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_read_at(handle, nullptr, 4, 0, &bytes_read, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_read_at(handle, buffer, 4, 0, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	idx_t bytes_written = 0;
	REQUIRE(duckdb_v2_file_write_at(nullptr, buffer, 4, 0, &bytes_written, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_write_at(handle, nullptr, 4, 0, &bytes_written, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_write_at(handle, buffer, 4, 0, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);

	duckdb_v2_file_destroy(&handle);
}

TEST_CASE("V2 file system: metadata accompanies an open", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_options.bin");

	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_metadata_create(&metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(metadata != nullptr);
	REQUIRE(duckdb_v2_file_metadata_set_size(metadata, 4, nullptr) == DUCKDB_V2_ERROR_NONE);

	// Values a file system does not recognise are carried and ignored rather than rejected.
	auto unknown = MakeVarcharValue(fx.factory, "nobody-reads-this");
	auto made_up_option_str = std::string_view("made_up_option");
	REQUIRE(duckdb_v2_file_metadata_set_value(metadata, made_up_option_str.data(), made_up_option_str.size(), unknown,
	                                          nullptr) == DUCKDB_V2_ERROR_NONE);
	// Copied at the call, so the value can go immediately.
	duckdb_v2_value_destroy(&unknown);
	duckdb_v2_value_handle read_back = nullptr;
	REQUIRE(duckdb_v2_file_metadata_view_get_value(ViewOf(metadata), made_up_option_str.data(),
	                                               made_up_option_str.size(), &read_back,
	                                               nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(read_back != nullptr);
	duckdb_v2_value_destroy(&read_back);
	auto another_option_str = std::string_view("another_option");
	REQUIRE(duckdb_v2_file_metadata_view_get_value(ViewOf(metadata), another_option_str.data(),
	                                               another_option_str.size(), &read_back,
	                                               nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(read_back == nullptr);

	// Passing the same flag twice is harmless.
	const std::vector<DUCKDB_V2_FILE_FLAG> flags {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW,
	                                              DUCKDB_V2_FILE_FLAG_WRITE};
	duckdb_v2_file_handle handle = nullptr;
	auto path_str = std::string_view(path);
	REQUIRE(duckdb_v2_file_system_open(fs, path_str.data(), path_str.size(), flags.data(), flags.size(),
	                                   ViewOf(metadata), &handle, nullptr) == DUCKDB_V2_ERROR_NONE);
	FsWrite(handle, "data");
	duckdb_v2_file_destroy(&handle);

	// The same metadata accompanies as many opens as you like, and is copied by another.
	auto second = duckdb::TestCreatePath("v2_fs_options_second.bin");
	auto second_str = std::string_view(second);
	REQUIRE(duckdb_v2_file_system_open(fs, second_str.data(), second_str.size(), flags.data(), flags.size(),
	                                   ViewOf(metadata), &handle, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_destroy(&handle);
	duckdb_v2_file_metadata_handle copy = nullptr;
	REQUIRE(duckdb_v2_file_metadata_create(&copy, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_copy(copy, ViewOf(metadata), nullptr) == DUCKDB_V2_ERROR_NONE);
	idx_t size = 0;
	bool known = false;
	REQUIRE(duckdb_v2_file_metadata_view_get_size(ViewOf(copy), &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(known);
	REQUIRE(size == 4);
	REQUIRE(duckdb_v2_file_metadata_view_get_value(ViewOf(copy), made_up_option_str.data(), made_up_option_str.size(),
	                                               &read_back, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(read_back != nullptr);
	duckdb_v2_value_destroy(&read_back);
	duckdb_v2_file_metadata_destroy(&copy);

	REQUIRE(duckdb_v2_file_metadata_destroy(&metadata) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(metadata == nullptr);

	auto reader = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_READ});
	REQUIRE(FsReadAll(reader, 32) == "data");
	duckdb_v2_file_destroy(&reader);
}

TEST_CASE("V2 file system: metadata value null arguments and reserved names", "[capi_v2][file_system]") {
	EnvFixture fx;
	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_metadata_create(&metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto value = MakeInt64Value(fx.factory, 1);
	duckdb_v2_value_handle out = nullptr;

	REQUIRE(duckdb_v2_file_metadata_create(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	auto k_str = std::string_view("k");
	REQUIRE(duckdb_v2_file_metadata_set_value(nullptr, k_str.data(), k_str.size(), value, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_set_value(metadata, k_str.data(), k_str.size(), nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_view_get_value(nullptr, k_str.data(), k_str.size(), &out, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_view_get_value(ViewOf(metadata), k_str.data(), k_str.size(), nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_copy(nullptr, ViewOf(metadata), nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_copy(metadata, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	// An empty name is not a usable key, and the typed fields have setters of their own.
	auto empty_str = std::string_view("");
	REQUIRE(duckdb_v2_file_metadata_set_value(metadata, empty_str.data(), empty_str.size(), value, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	auto file_size_str = std::string_view("file_size");
	REQUIRE(duckdb_v2_file_metadata_set_value(metadata, file_size_str.data(), file_size_str.size(), value, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	auto file_size_str2 = std::string_view("FILE_SIZE");
	REQUIRE(duckdb_v2_file_metadata_set_value(metadata, file_size_str2.data(), file_size_str2.size(), value, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);

	// Names are case-sensitive, and values are kept as given: whoever reads one casts it.
	auto flag = MakeVarcharValue(fx.factory, "sometimes");
	auto force_full_download_str = std::string_view("FORCE_FULL_DOWNLOAD");
	REQUIRE(duckdb_v2_file_metadata_set_value(metadata, force_full_download_str.data(), force_full_download_str.size(),
	                                          flag, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_value_destroy(&flag);
	REQUIRE(duckdb_v2_file_metadata_view_get_value(ViewOf(metadata), force_full_download_str.data(),
	                                               force_full_download_str.size(), &out,
	                                               nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(out != nullptr);
	duckdb_v2_value_destroy(&out);
	auto force_full_download_str2 = std::string_view("force_full_download");
	REQUIRE(duckdb_v2_file_metadata_view_get_value(ViewOf(metadata), force_full_download_str2.data(),
	                                               force_full_download_str2.size(), &out,
	                                               nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(out == nullptr);

	duckdb_v2_value_destroy(&value);
	duckdb_v2_file_metadata_destroy(&metadata);
}

#ifndef _WIN32
TEST_CASE("V2 file system: a directory that cannot be read is not reported missing", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto root = duckdb::TestCreatePath("v2_fs_unreadable");
	auto sub = root + "/sub";
	std::filesystem::create_directories(sub);
	std::filesystem::permissions(sub, std::filesystem::perms::none);
	auto sub_str = std::string_view(sub);
	duckdb_v2_file_listing_handle listing = nullptr;
	auto rc = duckdb_v2_file_system_list(fs, sub_str.data(), sub_str.size(), &listing, nullptr);
	std::filesystem::permissions(sub, std::filesystem::perms::owner_all);
	std::filesystem::remove_all(root);
	if (rc == DUCKDB_V2_ERROR_NONE) {
		// Running with the privilege to read it anyway.
		duckdb_v2_file_listing_destroy(&listing);
		return;
	}
	REQUIRE(rc == DUCKDB_V2_ERROR_IO_GENERAL);
}
#endif

TEST_CASE("V2 file system: PRIVATE creates a file only its owner can access", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_private.bin");
	std::remove(path.c_str());

	auto handle =
	    FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE, DUCKDB_V2_FILE_FLAG_PRIVATE});
	FsWrite(handle, "secret");
	duckdb_v2_file_destroy(&handle);
#ifndef _WIN32
	auto permissions = std::filesystem::status(path).permissions();
	REQUIRE((permissions & std::filesystem::perms::all) ==
	        (std::filesystem::perms::owner_read | std::filesystem::perms::owner_write));
	// Its permissions could not be set on a file that exists, so that is refused.
	REQUIRE(FsTryOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE, DUCKDB_V2_FILE_FLAG_PRIVATE},
	                  &handle) != DUCKDB_V2_ERROR_NONE);
#endif
	std::remove(path.c_str());
}

TEST_CASE("V2 file system: owned metadata and listings are read through views", "[capi_v2][file_system]") {
	EnvFixture fx;

	// A view reads what the owned metadata holds at the time of each call.
	duckdb_v2_file_metadata_handle metadata = nullptr;
	REQUIRE(duckdb_v2_file_metadata_create(&metadata, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_file_metadata_view_handle view = nullptr;
	REQUIRE(duckdb_v2_file_metadata_as_view(metadata, &view, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(view != nullptr);
	idx_t size = 0;
	bool known = true;
	REQUIRE(duckdb_v2_file_metadata_view_get_size(view, &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!known);
	REQUIRE(duckdb_v2_file_metadata_set_size(metadata, 7, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_view_get_size(view, &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(known);
	REQUIRE(size == 7);
	auto tag_str = std::string_view("v1");
	REQUIRE(duckdb_v2_file_metadata_set_version_tag(metadata, tag_str.data(), tag_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);

	// A listing copies the metadata of an entry, so the same owned metadata can be refilled for the next one.
	duckdb_v2_file_listing_handle listing = nullptr;
	REQUIRE(duckdb_v2_file_listing_create(&listing, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto a_str = std::string_view("a.bin");
	REQUIRE(duckdb_v2_file_listing_add_entry(listing, a_str.data(), a_str.size(), DUCKDB_V2_FILE_TYPE_REGULAR, view,
	                                         nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_set_size(metadata, 9, nullptr) == DUCKDB_V2_ERROR_NONE);
	// The entry's type is the one it is added with, whatever the metadata says.
	REQUIRE(duckdb_v2_file_metadata_set_type(metadata, DUCKDB_V2_FILE_TYPE_REGULAR, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto sub_str = std::string_view("sub");
	REQUIRE(duckdb_v2_file_listing_add_entry(listing, sub_str.data(), sub_str.size(), DUCKDB_V2_FILE_TYPE_DIRECTORY,
	                                         view, nullptr) == DUCKDB_V2_ERROR_NONE);
	auto bare_str = std::string_view("bare.bin");
	REQUIRE(duckdb_v2_file_listing_add_entry(listing, bare_str.data(), bare_str.size(), DUCKDB_V2_FILE_TYPE_REGULAR,
	                                         nullptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_destroy(&metadata) == DUCKDB_V2_ERROR_NONE);

	duckdb_v2_file_listing_view_handle listing_view = nullptr;
	REQUIRE(duckdb_v2_file_listing_as_view(listing, &listing_view, nullptr) == DUCKDB_V2_ERROR_NONE);
	idx_t count = 0;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(listing_view, &count, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(count == 3);
	DUCKDB_V2_FILE_TYPE type = DUCKDB_V2_FILE_TYPE_INVALID;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_type(listing_view, 1, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_DIRECTORY);
	duckdb_v2_file_metadata_view_handle entry = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(listing_view, 0, &entry, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_view_get_size(entry, &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(known);
	REQUIRE(size == 7);
	const char *tag = nullptr;
	idx_t tag_length = 0;
	REQUIRE(duckdb_v2_file_metadata_view_get_version_tag(entry, &tag, &tag_length, &known, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(known);
	REQUIRE(std::string(tag, tag_length) == "v1");
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(listing_view, 1, &entry, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_view_get_size(entry, &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(size == 9);
	REQUIRE(duckdb_v2_file_metadata_view_get_type(entry, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == DUCKDB_V2_FILE_TYPE_DIRECTORY);
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(listing_view, 2, &entry, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_metadata_view_get_size(entry, &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(!known);

	// An entry's view and its borrowed path stay valid while more entries are added.
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(listing_view, 0, &entry, nullptr) == DUCKDB_V2_ERROR_NONE);
	const char *path = nullptr;
	idx_t path_length = 0;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_path(listing_view, 0, &path, &path_length, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	for (idx_t i = 0; i < 100; i++) {
		auto name = "more_" + std::to_string(i);
		REQUIRE(duckdb_v2_file_listing_add_entry(listing, name.data(), name.size(), DUCKDB_V2_FILE_TYPE_REGULAR,
		                                         nullptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	}
	REQUIRE(duckdb_v2_file_metadata_view_get_size(entry, &size, &known, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(size == 7);
	const char *path_after = nullptr;
	REQUIRE(duckdb_v2_file_listing_view_get_entry_path(listing_view, 0, &path_after, &path_length, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(path_after == path);
	REQUIRE(std::string(path, path_length) == "a.bin");
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(listing_view, &count, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(count == 103);
	REQUIRE(duckdb_v2_file_listing_view_get_entry_metadata(listing_view, 103, &entry, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(entry == nullptr);

	// Null arguments are reported, not dereferenced.
	REQUIRE(duckdb_v2_file_metadata_as_view(nullptr, &view, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_listing_as_view(nullptr, &listing_view, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_listing_as_view(listing, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_listing_create(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_listing_add_entry(nullptr, a_str.data(), a_str.size(), DUCKDB_V2_FILE_TYPE_REGULAR, nullptr,
	                                         nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_listing_view_get_entry_count(nullptr, &count, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_metadata_view_get_type(nullptr, &type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	// Neither a type that is not one nor an empty path makes an entry.
	REQUIRE(duckdb_v2_file_listing_add_entry(listing, a_str.data(), a_str.size(), DUCKDB_V2_FILE_TYPE_INVALID, nullptr,
	                                         nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_listing_add_entry(listing, nullptr, 0, DUCKDB_V2_FILE_TYPE_REGULAR, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);

	REQUIRE(duckdb_v2_file_listing_destroy(&listing) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(listing == nullptr);
	REQUIRE(duckdb_v2_file_listing_destroy(&listing) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_file_listing_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);
}

TEST_CASE("V2 file system: path queries", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);

	auto exists = [&](const std::string &path) {
		auto path_str = std::string_view(path);
		bool result = false;
		REQUIRE(duckdb_v2_file_system_path_exists(fs, path_str.data(), path_str.size(), &result, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		return result;
	};
	auto is_remote = [&](const std::string &path) {
		auto path_str = std::string_view(path);
		bool result = false;
		REQUIRE(duckdb_v2_file_system_path_is_remote(fs, path_str.data(), path_str.size(), &result, nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		return result;
	};
	auto expand = [&](const std::string &path) {
		auto path_str = std::string_view(path);
		TextSinkTarget result;
		REQUIRE(duckdb_v2_file_system_path_expand(fs, path_str.data(), path_str.size(), AppendToString, &result,
		                                          nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(result.calls == 1);
		return result.text;
	};

	auto path = duckdb::TestCreatePath("v2_fs_path_exists.bin");
	REQUIRE_FALSE(exists(path));
	auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
	duckdb_v2_file_destroy(&handle);
	REQUIRE(exists(path));
	// A directory is not a file.
	REQUIRE_FALSE(exists(duckdb::TestDirectoryPath()));

	REQUIRE(is_remote("s3://bucket/key.xlsx"));
	REQUIRE(is_remote("https://example.com/file.xlsx"));
	REQUIRE_FALSE(is_remote(path));
	REQUIRE_FALSE(is_remote("relative/file.xlsx"));

	// A leading ~ becomes the configured home directory; anything else is handed back as it is.
	duckdb_v2_result_handle result = nullptr;
	REQUIRE(Query(fx.conn, "SET home_directory = '/v2_home'", &result) == DUCKDB_V2_ERROR_NONE);
	DrainRowCount(result);
	duckdb_v2_result_destroy(&result);
	REQUIRE(expand("~/book.xlsx") == "/v2_home/book.xlsx");
	REQUIRE(expand("/abs/book.xlsx") == "/abs/book.xlsx");

	auto path_str = std::string_view(path);
	bool out = false;
	REQUIRE(duckdb_v2_file_system_path_exists(nullptr, path_str.data(), path_str.size(), &out, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_path_is_remote(fs, path_str.data(), path_str.size(), nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_path_expand(fs, path_str.data(), path_str.size(), nullptr, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
}

namespace {

void FsCollectGlob(const char *path, idx_t path_length, void *user_data, duckdb_v2_error_info_handle *) {
	static_cast<std::vector<std::string> *>(user_data)->emplace_back(path, path_length);
}

void FsFailGlob(const char *, idx_t, void *, duckdb_v2_error_info_handle *err) {
	auto code = DUCKDB_V2_ERROR_IO_GENERAL;
	duckdb_v2_error_info_set_code(*err, code);
}

std::vector<std::string> FsGlob(duckdb_v2_file_system_handle fs, const std::string &pattern) {
	std::vector<std::string> matches;
	auto pattern_str = std::string_view(pattern);
	REQUIRE(duckdb_v2_file_system_path_glob(fs, pattern_str.data(), pattern_str.size(), FsCollectGlob, &matches,
	                                        nullptr) == DUCKDB_V2_ERROR_NONE);
	std::sort(matches.begin(), matches.end());
	return matches;
}

} // namespace

TEST_CASE("V2 file system: glob, move and remove", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto first = duckdb::TestCreatePath("v2_fs_glob_a.globtest");
	auto second = duckdb::TestCreatePath("v2_fs_glob_b.globtest");
	for (auto &path : {first, second}) {
		auto handle = FsOpen(fs, path, {DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW});
		FsWrite(handle, "x");
		duckdb_v2_file_destroy(&handle);
	}

	auto pattern = duckdb::TestCreatePath("v2_fs_glob_*.globtest");
	auto matches = FsGlob(fs, pattern);
	REQUIRE(matches.size() == 2);
	REQUIRE(duckdb::StringUtil::EndsWith(matches[0], "v2_fs_glob_a.globtest"));
	REQUIRE(duckdb::StringUtil::EndsWith(matches[1], "v2_fs_glob_b.globtest"));
	REQUIRE(FsGlob(fs, duckdb::TestCreatePath("v2_fs_glob_none_*.globtest")).empty());
	// A callback error stops the glob.
	auto pattern_str = std::string_view(pattern);
	REQUIRE(duckdb_v2_file_system_path_glob(fs, pattern_str.data(), pattern_str.size(), FsFailGlob, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_IO_GENERAL);

	auto moved = duckdb::TestCreatePath("v2_fs_glob_moved.globtest");
	auto first_str = std::string_view(first);
	auto moved_str = std::string_view(moved);
	REQUIRE(duckdb_v2_file_system_path_move(fs, first_str.data(), first_str.size(), moved_str.data(), moved_str.size(),
	                                        nullptr) == DUCKDB_V2_ERROR_NONE);
	bool exists = true;
	REQUIRE(duckdb_v2_file_system_path_exists(fs, first_str.data(), first_str.size(), &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE_FALSE(exists);
	REQUIRE(duckdb_v2_file_system_path_exists(fs, moved_str.data(), moved_str.size(), &exists, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(exists);
	REQUIRE(duckdb_v2_file_system_path_move(fs, first_str.data(), first_str.size(), moved_str.data(), moved_str.size(),
	                                        nullptr) != DUCKDB_V2_ERROR_NONE);

	bool removed = false;
	REQUIRE(duckdb_v2_file_system_path_remove(fs, moved_str.data(), moved_str.size(), &removed, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(removed);
	// Nothing to remove is not an error.
	REQUIRE(duckdb_v2_file_system_path_remove(fs, moved_str.data(), moved_str.size(), &removed, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE_FALSE(removed);
	auto second_str = std::string_view(second);
	REQUIRE(duckdb_v2_file_system_path_remove(fs, second_str.data(), second_str.size(), nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(FsGlob(fs, pattern).empty());

	// Null arguments.
	REQUIRE(duckdb_v2_file_system_path_glob(fs, nullptr, 1, FsCollectGlob, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_path_glob(fs, pattern_str.data(), pattern_str.size(), nullptr, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_path_move(fs, nullptr, 1, moved_str.data(), moved_str.size(), nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_file_system_path_remove(nullptr, moved_str.data(), moved_str.size(), nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
}

TEST_CASE("V2 file system: parallel positional reads of an empty file keep the position", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto fs = FsOf(fx.conn);
	auto path = duckdb::TestCreatePath("v2_fs_empty_parallel.bin");
	auto file = FsOpen(fs, path,
	                   {DUCKDB_V2_FILE_FLAG_READ, DUCKDB_V2_FILE_FLAG_WRITE, DUCKDB_V2_FILE_FLAG_CREATE_NEW,
	                    DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS});
	REQUIRE(duckdb_v2_file_seek(file, 123, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::atomic<int> failures {0};
	std::vector<std::thread> threads;
	for (idx_t t = 0; t < 4; t++) {
		threads.emplace_back([&, t]() {
			for (int i = 0; i < 2000; i++) {
				char c;
				idx_t bytes_read = 0;
				// Past the end of the empty file, so every read returns 0 bytes.
				if (duckdb_v2_file_read_at(file, &c, 1, t + 1, &bytes_read, nullptr) != DUCKDB_V2_ERROR_NONE ||
				    bytes_read != 0) {
					failures++;
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	auto position = FsTell(file);
	duckdb_v2_file_destroy(&file);
	REQUIRE(failures == 0);
	REQUIRE(position == 123);
}

TEST_CASE("V2 file system: a file error a callback passes on keeps one prefix", "[capi_v2][file_system]") {
	EnvFixture fx;
	auto init = [](duckdb_v2_context_handle context, void *, duckdb_v2_context_state_handle,
	               duckdb_v2_error_info_handle *err) {
		duckdb_v2_file_system_handle fs = nullptr;
		if (duckdb_v2_context_get_file_system(context, &fs, err) != DUCKDB_V2_ERROR_NONE) {
			return;
		}
		auto path = std::string_view("missing_dir/missing.csv");
		DUCKDB_V2_FILE_FLAG flags[] = {DUCKDB_V2_FILE_FLAG_READ};
		duckdb_v2_file_handle file = nullptr;
		// The open fails and reports into the callback's own error slot.
		duckdb_v2_file_system_open(fs, path.data(), path.size(), flags, 1, nullptr, &file, err);
	};
	auto key = std::string_view("passes_on_a_file_error");
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_connection_get_or_create_state(fx.conn, key.data(), key.size(), init, nullptr, nullptr, &err) ==
	        DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND);
	const char *text = nullptr;
	idx_t length = 0;
	REQUIRE(duckdb_v2_error_info_get_text(err, &text, &length) == DUCKDB_V2_ERROR_NONE);
	auto message = std::string(text, length);
	duckdb_v2_error_info_destroy(&err);
	INFO(message);
	REQUIRE(message.find(" Error: ") == message.rfind(" Error: "));
	REQUIRE(message.find("missing.csv") != std::string::npos);
}

} // namespace test_capi_v2
