#ifndef DUCKDB_NO_THREADS

#include "catch.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <chrono>
#include <thread>

using namespace duckdb;

namespace {

//! Serves slow-open://<name> from a local file, with a delay on every open that tracks how many opens overlap
class SlowOpenFileSystem : public LocalFileSystem {
public:
	//! Resolve the test directory on the test's own thread: the query runs on other threads, where the
	//! test helpers cannot tell which test is active and would resolve a different directory
	SlowOpenFileSystem() : local_prefix(TestCreatePath("slow_open_")) {
	}

	static const string &Prefix() {
		static const string prefix = "slow-open://";
		return prefix;
	}

	string MapPath(const string &path) const {
		if (!StringUtil::StartsWith(path, Prefix())) {
			return path;
		}
		return local_prefix + path.substr(Prefix().size());
	}

	string GetName() const override {
		return "SlowOpenFileSystem";
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, Prefix());
	}

	bool FileExists(Context &context, const string &path) override {
		return LocalFileSystem::FileExists(context, MapPath(path));
	}

	//! Route globs through the plain Glob override below, which can map the slow-open:// prefix
	bool SupportsGlobExtended() const override {
		return false;
	}

	vector<OpenFileInfo> Glob(Context &context, const string &path) override {
		auto local_files =
		    LocalFileSystem::GlobFilesExtended(context, MapPath(path), FileGlobOptions::ALLOW_EMPTY)->GetAllFiles();
		if (!CanHandleFile(path)) {
			return local_files;
		}
		vector<OpenFileInfo> result;
		for (auto &file : local_files) {
			result.emplace_back(Prefix() + file.path.substr(local_prefix.size()));
		}
		return result;
	}

	//! Decrements the open counter on scope exit, so a throwing open cannot leak a count
	struct OpenCountGuard {
		explicit OpenCountGuard(std::atomic<idx_t> &count) : count(count) {
		}
		~OpenCountGuard() {
			--count;
		}
		std::atomic<idx_t> &count;
	};

	unique_ptr<FileHandle> OpenFile(Context &context, const string &path, FileOpenFlags flags) override {
		const auto concurrent = ++open_count;
		OpenCountGuard guard(open_count);
		idx_t current_max = max_concurrent_opens.load();
		while (concurrent > current_max && !max_concurrent_opens.compare_exchange_weak(current_max, concurrent)) {
		}
		// hold the open long enough for parallel opens to overlap; sleeping yields the CPU, so
		// overlap also happens on a single core
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
		return LocalFileSystem::OpenFile(context, MapPath(path), flags);
	}

	idx_t MaxConcurrentOpens() const {
		return max_concurrent_opens.load();
	}

	void ResetMaxConcurrentOpens() {
		max_concurrent_opens = 0;
	}

private:
	const string local_prefix;
	std::atomic<idx_t> open_count {0};
	std::atomic<idx_t> max_concurrent_opens {0};
};

} // namespace

TEST_CASE("read_blob and read_text read a multi-file glob in parallel and in file-list order", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=8"));

	auto slow_fs = make_uniq<SlowOpenFileSystem>();
	auto &fs_control = *slow_fs;
	constexpr idx_t FILE_COUNT = 64;
	string file_array;
	for (idx_t i = 0; i < FILE_COUNT; i++) {
		auto name = StringUtil::Format("f%04d.txt", i);
		auto path = slow_fs->MapPath(SlowOpenFileSystem::Prefix() + name);
		REQUIRE_NO_FAIL(con.Query(
		    StringUtil::Format("COPY (SELECT 'content %d' AS c) TO '%s' (FORMAT csv, HEADER false)", i, path)));
		file_array +=
		    (file_array.empty() ? "" : ", ") + StringUtil::Format("'%s%s'", SlowOpenFileSystem::Prefix(), name);
	}
	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(slow_fs));

	// an explicit file list fixes the file order; the rows must come back in that order even when
	// the files are read by several threads
	auto result = con.Query("SELECT filename, content FROM read_text([" + file_array + "])");
	REQUIRE_NO_FAIL(*result);
	vector<Value> expected_names;
	vector<Value> expected_contents;
	for (idx_t i = 0; i < FILE_COUNT; i++) {
		expected_names.emplace_back(StringUtil::Format("%sf%04d.txt", SlowOpenFileSystem::Prefix(), i));
		expected_contents.emplace_back(StringUtil::Format("content %d\n", i));
	}
	REQUIRE(CHECK_COLUMN(result, 0, expected_names));
	REQUIRE(CHECK_COLUMN(result, 1, expected_contents));

	// with 8 threads and a 10 ms delay inside every open, a parallel scan must overlap opens;
	// a serial scan can never report more than one concurrent open
	INFO("max concurrent opens: " << fs_control.MaxConcurrentOpens());
	REQUIRE(fs_control.MaxConcurrentOpens() > 1);

	// read_blob takes the same path
	auto blob_result = con.Query("SELECT count(*) FROM read_blob('" + SlowOpenFileSystem::Prefix() + "f*.txt')");
	REQUIRE_NO_FAIL(*blob_result);
	REQUIRE(CHECK_COLUMN(blob_result, 0, {Value::BIGINT(FILE_COUNT)}));

	// a single-threaded scan never overlaps opens, and returns the same rows in the same order
	fs_control.ResetMaxConcurrentOpens();
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	auto serial_result = con.Query("SELECT filename, content FROM read_text([" + file_array + "])");
	REQUIRE_NO_FAIL(*serial_result);
	REQUIRE(CHECK_COLUMN(serial_result, 0, expected_names));
	REQUIRE(CHECK_COLUMN(serial_result, 1, expected_contents));
	REQUIRE(fs_control.MaxConcurrentOpens() == 1);
}

#endif
