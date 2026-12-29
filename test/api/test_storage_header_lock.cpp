#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/base_file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/prefetched_file_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/magic_bytes.hpp"
#include "duckdb/storage/storage_info.hpp"

#include <atomic>
#include <cstring>
#include <functional>

using namespace duckdb;

namespace {

static constexpr idx_t HEADER_REGION_SIZE = 3 * Storage::FILE_HEADER_SIZE;

class InterceptingHeaderFileSystem : public LocalFileSystem {
public:
	InterceptingHeaderFileSystem(string target_name_p, bool on_disk_p,
	                             FileLockType intercept_lock_p = FileLockType::NO_LOCK,
	                             std::function<void()> before_locked_open_p = nullptr)
	    : target_name(std::move(target_name_p)), on_disk(on_disk_p), intercept_lock(intercept_lock_p),
	      before_locked_open(std::move(before_locked_open_p)) {
	}

	unique_ptr<FileHandle> OpenFile(Context &context, const string &path, FileOpenFlags flags) override {
		if (MatchesTarget(path) && intercept_lock != FileLockType::NO_LOCK && flags.Lock() == intercept_lock &&
		    before_locked_open) {
			auto callback = std::move(before_locked_open);
			before_locked_open = nullptr;
			++hook_calls;
			callback();
		}
		return LocalFileSystem::OpenFile(context, path, flags);
	}

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		if (MatchesTarget(handle.GetPath())) {
			RecordRead(handle, nr_bytes, location);
		}
		LocalFileSystem::Read(handle, buffer, nr_bytes, location);
	}

	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
		const idx_t location = LocalFileSystem::SeekPosition(handle);
		const int64_t bytes_read = LocalFileSystem::Read(handle, buffer, nr_bytes);
		if (MatchesTarget(handle.GetPath()) && bytes_read > 0) {
			RecordRead(handle, bytes_read, location);
		}
		return bytes_read;
	}

	bool OnDiskFile(FileHandle &handle) override {
		if (MatchesTarget(handle.GetPath())) {
			return on_disk;
		}
		return LocalFileSystem::OnDiskFile(handle);
	}

	atomic<idx_t> hook_calls {0};
	atomic<idx_t> unlocked_max_read_bytes {0};
	atomic<idx_t> locked_header_reads {0};

private:
	bool MatchesTarget(const string &path) const {
		return StringUtil::EndsWith(path, target_name);
	}

	void RecordRead(const FileHandle &handle, int64_t nr_bytes, idx_t location) {
		const auto bytes = NumericCast<idx_t>(nr_bytes);
		if (handle.GetFlags().Lock() == FileLockType::NO_LOCK) {
			idx_t prev = unlocked_max_read_bytes.load();
			while (bytes > prev && !unlocked_max_read_bytes.compare_exchange_weak(prev, bytes)) {
			}
		} else if (location < HEADER_REGION_SIZE) {
			++locked_header_reads;
		}
	}

	string target_name;
	bool on_disk;
	FileLockType intercept_lock;
	std::function<void()> before_locked_open;
};

class NoOnDiskFileHandle : public FileHandle {
public:
	NoOnDiskFileHandle(BaseFileSystem &fs, unique_ptr<FileHandle> inner_p)
	    : FileHandle(fs, inner_p->GetPath(), inner_p->GetFlags()), inner(std::move(inner_p)) {
	}

	void Close() override {
		if (inner) {
			inner->Close();
		}
	}

	unique_ptr<FileHandle> inner;
};

//! Minimal BaseFileSystem that intentionally leaves OnDiskFile unimplemented.
class NoOnDiskFileSystem : public BaseFileSystem {
public:
	static constexpr const char *PREFIX = "no_ondisk://";

	string GetName() const override {
		return "NoOnDiskFileSystem";
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, PREFIX);
	}

	unique_ptr<FileHandle> OpenFile(Context &context, const string &path, FileOpenFlags flags) override {
		const string real_path = path.substr(strlen(PREFIX));
		auto inner = local_fs.OpenFile(context, real_path, flags);
		if (!inner) {
			return nullptr;
		}
		return make_uniq<NoOnDiskFileHandle>(*this, std::move(inner));
	}

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		local_fs.Read(*handle.Cast<NoOnDiskFileHandle>().inner, buffer, nr_bytes, location);
	}

	int64_t GetFileSize(FileHandle &handle) override {
		return local_fs.GetFileSize(*handle.Cast<NoOnDiskFileHandle>().inner);
	}

private:
	LocalFileSystem local_fs;
};

static void CreateSeedDatabase(const string &path) {
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(v VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES ('init')"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
}

static void CommitRowInSeparateInstance(const string &path, const string &value) {
	DuckDB other_db(path);
	Connection other_con(other_db);
	REQUIRE_NO_FAIL(other_con.Query("INSERT INTO t VALUES ('" + value + "')"));
	REQUIRE_NO_FAIL(other_con.Query("CHECKPOINT"));
}

} // namespace

TEST_CASE("On-disk READ_WRITE open does not lose concurrent commits made before file lock", "[api]") {
	const string db_name = "storage_header_lock_rw.db";
	const string db_path = TestCreatePath(db_name);
	CreateSeedDatabase(db_path);

	// 1. Direct DuckDB(path) open: another writer commits 'B' after CheckMagicBytes and before WRITE_LOCK.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, true, FileLockType::WRITE_LOCK,
		                                                  [&]() { CommitRowInSeparateInstance(db_path, "B"); });
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));

		DuckDB db(db_path, &config);
		REQUIRE(fs_ptr->hook_calls.load() == 1);
		REQUIRE(fs_ptr->unlocked_max_read_bytes.load() <= 16);
		REQUIRE(fs_ptr->locked_header_reads.load() >= 3);

		Connection con(db);
		auto res = con.Query("SELECT v FROM t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"B", "init"}));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES ('A')"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	}

	{
		DuckDB verify_db(db_path);
		Connection verify_con(verify_db);
		auto res = verify_con.Query("SELECT v FROM t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"A", "B", "init"}));
	}

	// 2. ATTACH (READ_WRITE): another writer commits 'D' after CheckMagicBytes and before WRITE_LOCK.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, true, FileLockType::WRITE_LOCK,
		                                                  [&]() { CommitRowInSeparateInstance(db_path, "D"); });
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));

		DuckDB db(nullptr, &config);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + db_path + "' AS db1 (READ_WRITE)"));
		REQUIRE(fs_ptr->hook_calls.load() == 1);
		REQUIRE(fs_ptr->unlocked_max_read_bytes.load() <= 16);
		REQUIRE(fs_ptr->locked_header_reads.load() >= 3);

		auto res = con.Query("SELECT v FROM db1.t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"A", "B", "D", "init"}));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO db1.t VALUES ('C')"));
		REQUIRE_NO_FAIL(con.Query("DETACH db1"));
	}

	{
		DuckDB verify_db(db_path);
		Connection verify_con(verify_db);
		auto res = verify_con.Query("SELECT v FROM t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"A", "B", "C", "D", "init"}));
	}

	DeleteDatabase(db_path);
}

TEST_CASE("On-disk READ_ONLY open sees commits made before acquiring read lock", "[api]") {
	const string db_name = "storage_header_lock_ro.db";
	const string db_path = TestCreatePath(db_name);
	CreateSeedDatabase(db_path);

	// 1. Direct READ_ONLY open: another writer commits 'B' after CheckMagicBytes and before READ_LOCK.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, true, FileLockType::READ_LOCK,
		                                                  [&]() { CommitRowInSeparateInstance(db_path, "B"); });
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.options.access_mode = AccessMode::READ_ONLY;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));

		DuckDB db(db_path, &config);
		REQUIRE(fs_ptr->hook_calls.load() == 1);
		REQUIRE(fs_ptr->unlocked_max_read_bytes.load() <= 16);
		REQUIRE(fs_ptr->locked_header_reads.load() >= 3);

		Connection con(db);
		auto res = con.Query("SELECT v FROM t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"B", "init"}));
	}

	// 2. ATTACH (READ_ONLY): another writer commits 'C' after CheckMagicBytes and before READ_LOCK.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, true, FileLockType::READ_LOCK,
		                                                  [&]() { CommitRowInSeparateInstance(db_path, "C"); });
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));

		DuckDB db(nullptr, &config);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + db_path + "' AS db1 (READ_ONLY)"));
		REQUIRE(fs_ptr->hook_calls.load() == 1);
		REQUIRE(fs_ptr->unlocked_max_read_bytes.load() <= 16);
		REQUIRE(fs_ptr->locked_header_reads.load() >= 3);

		auto res = con.Query("SELECT v FROM db1.t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"B", "C", "init"}));
		REQUIRE_NO_FAIL(con.Query("DETACH db1"));
	}

	DeleteDatabase(db_path);
}

TEST_CASE("Non-on-disk files prefetch headers for READ_ONLY attaches but not READ_WRITE", "[api]") {
	const string db_name = "storage_header_lock_remote.db";
	const string db_path = TestCreatePath(db_name);
	CreateSeedDatabase(db_path);

	// 1. Non-on-disk READ_ONLY attach serves the initial header reads from the prefetched buffer.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, false);
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));

		DuckDB db(nullptr, &config);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + db_path + "' AS ro (READ_ONLY)"));
		REQUIRE(fs_ptr->unlocked_max_read_bytes.load() == HEADER_REGION_SIZE);
		REQUIRE(fs_ptr->locked_header_reads.load() == 0);

		auto res = con.Query("SELECT v FROM ro.t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"init"}));
		REQUIRE_NO_FAIL(con.Query("DETACH ro"));
	}

	// 2. Non-on-disk READ_WRITE attach must still read headers after acquiring WRITE_LOCK.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, false, FileLockType::WRITE_LOCK,
		                                                  [&]() { CommitRowInSeparateInstance(db_path, "B"); });
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));

		DuckDB db(nullptr, &config);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + db_path + "' AS rw (READ_WRITE)"));
		REQUIRE(fs_ptr->hook_calls.load() == 1);
		REQUIRE(fs_ptr->locked_header_reads.load() >= 3);

		auto res = con.Query("SELECT v FROM rw.t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"B", "init"}));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO rw.t VALUES ('A')"));
		REQUIRE_NO_FAIL(con.Query("DETACH rw"));
	}

	{
		DuckDB verify_db(db_path);
		Connection verify_con(verify_db);
		auto res = verify_con.Query("SELECT v FROM t ORDER BY v");
		REQUIRE(CHECK_COLUMN(res, 0, {"A", "B", "init"}));
	}

	DeleteDatabase(db_path);
}

TEST_CASE("MagicBytes::CheckMagicBytes only populates prefetched header for non-on-disk files", "[api]") {
	const string db_name = "storage_header_lock_magic.db";
	const string db_path = TestCreatePath(db_name);
	CreateSeedDatabase(db_path);

	// On-disk filesystem: no prefetch.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, true);
		auto *fs_ptr = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		DuckDB db(nullptr, &config);
		Connection con(db);
		auto &context = *con.context;

		PrefetchedFileData prefetch;
		auto file_type = MagicBytes::CheckMagicBytes(context, FileSystem::GetFileSystem(context), db_path, &prefetch);
		REQUIRE(file_type == DataFileType::DUCKDB_FILE);
		REQUIRE(!prefetch.HasHeader());
		REQUIRE(fs_ptr->unlocked_max_read_bytes.load() <= 16);
	}

	// Non-on-disk filesystem: prefetches MainHeader + both DatabaseHeaders.
	{
		auto fs = make_uniq<InterceptingHeaderFileSystem>(db_name, false);
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		DuckDB db(nullptr, &config);
		Connection con(db);
		auto &context = *con.context;

		PrefetchedFileData prefetch;
		auto file_type = MagicBytes::CheckMagicBytes(context, FileSystem::GetFileSystem(context), db_path, &prefetch);
		REQUIRE(file_type == DataFileType::DUCKDB_FILE);
		REQUIRE(prefetch.HasHeader());
		REQUIRE(prefetch.header->size() == HEADER_REGION_SIZE);
	}

	// Filesystem that does not implement OnDiskFile: falls back safely without throwing or prefetching.
	{
		DBConfig config;
		config.file_system->RegisterSubSystem(make_uniq<NoOnDiskFileSystem>());
		DuckDB db(nullptr, &config);
		Connection con(db);
		auto &context = *con.context;

		PrefetchedFileData prefetch;
		const string prefixed_path = string(NoOnDiskFileSystem::PREFIX) + db_path;
		auto file_type =
		    MagicBytes::CheckMagicBytes(context, FileSystem::GetFileSystem(context), prefixed_path, &prefetch);
		REQUIRE(file_type == DataFileType::DUCKDB_FILE);
		REQUIRE(!prefetch.HasHeader());
	}

	DeleteDatabase(db_path);
}
