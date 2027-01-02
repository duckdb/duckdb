#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <condition_variable>
#include <future>

#ifndef DUCKDB_NO_THREADS

using namespace duckdb;

namespace {

//! Serves shared-prefetch://<name> from a local file and holds back the first read of a data block
class HeldReadFileSystem : public LocalFileSystem {
public:
	HeldReadFileSystem() : local_prefix(TestCreatePath("shared_prefetch_")) {
	}

	static const string &Prefix() {
		static const string prefix = "shared-prefetch://";
		return prefix;
	}

	string MapPath(const string &path) const {
		return StringUtil::StartsWith(path, Prefix()) ? local_prefix + path.substr(Prefix().size()) : path;
	}

	string GetName() const override {
		return "HeldReadFileSystem";
	}

	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, Prefix());
	}

	bool IsLocalFileSystem() const override {
		return false;
	}

	bool FileExists(Context &context, const string &path) override {
		return LocalFileSystem::FileExists(context, MapPath(path));
	}

	unique_ptr<FileHandle> OpenFile(Context &context, const string &path, FileOpenFlags flags) override {
		return LocalFileSystem::OpenFile(context, MapPath(path), flags);
	}

	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		bool fail = false;
		{
			unique_lock<mutex> guard(lock);
			if (hold_next && nr_bytes >= 262144 && StringUtil::StartsWith(handle.GetPath(), local_prefix)) {
				hold_next = false;
				held = true;
				begin = location;
				end = location + NumericCast<idx_t>(nr_bytes);
				changed.notify_all();
				// the limit turns a missing release into a failure instead of a hang
				changed.wait_for(guard, std::chrono::seconds(60), [&]() { return released; });
				fail = fail_held;
			} else if (held && location < end && location + NumericCast<idx_t>(nr_bytes) > begin) {
				++repeated_reads;
				changed.notify_all();
			}
		}
		if (fail) {
			throw IOException("injected prefetch failure");
		}
		LocalFileSystem::Read(handle, buffer, nr_bytes, location);
	}

	void HoldNextRead(bool fail) {
		lock_guard<mutex> guard(lock);
		hold_next = true;
		fail_held = fail;
	}

	bool WaitForHeldRead() {
		unique_lock<mutex> guard(lock);
		return changed.wait_for(guard, std::chrono::seconds(30), [&]() { return held; });
	}

	//! Whether a block of the held read is read again within the time
	bool WaitForRepeatedRead(std::chrono::milliseconds time) {
		unique_lock<mutex> guard(lock);
		return changed.wait_for(guard, time, [&]() { return repeated_reads > 0; });
	}

	idx_t RepeatedReads() {
		lock_guard<mutex> guard(lock);
		return repeated_reads;
	}

	void Release() {
		lock_guard<mutex> guard(lock);
		released = true;
		changed.notify_all();
	}

private:
	const string local_prefix;
	mutex lock;
	std::condition_variable changed;
	bool hold_next = false;
	bool fail_held = false;
	bool held = false;
	bool released = false;
	idx_t begin = 0;
	idx_t end = 0;
	idx_t repeated_reads = 0;
};

//! Releases the held read when a test leaves early, so that no query is left waiting for it
struct ReleaseGuard {
	explicit ReleaseGuard(HeldReadFileSystem &control) : control(control) {
	}
	~ReleaseGuard() {
		control.Release();
	}
	HeldReadFileSystem &control;
};

string QueryToString(Connection &con, const string &query = "SELECT sum(a) FROM s.t") {
	auto result = con.Query(query);
	return result->HasError() ? result->GetError() : result->Fetch()->GetValue(0, 0).ToString();
}

//! Creates a table of small row groups that share blocks, and attaches it so that prefetches go through the file system
string AttachSharedBlocks(Connection &con, unique_ptr<HeldReadFileSystem> held_fs, const string &name) {
	const auto path = HeldReadFileSystem::Prefix() + name;
	const auto local_path = held_fs->MapPath(path);
	TestDeleteFile(local_path);
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + local_path + "' AS s (ROW_GROUP_SIZE 2048)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.t AS SELECT hash(i) AS a FROM range(100000) t(i)"));
	auto expected = QueryToString(con);
	REQUIRE_NO_FAIL(con.Query("DETACH s"));

	VirtualFileSystem::Get(*con.context).RegisterSubSystem(std::move(held_fs));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='64MB'"));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=4"));
	REQUIRE_NO_FAIL(con.Query("SET storage_block_prefetch='debug_force_always'"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (READ_ONLY)"));
	// load the metadata, so that the held read is one of column data
	REQUIRE_NO_FAIL(con.Query("SELECT count(*) FROM pragma_storage_info('s.t')"));
	return expected;
}

enum class HeldReadOutcome { SUCCESS, FAILURE, INTERRUPT, OUT_OF_MEMORY };

} // namespace

TEST_CASE("Two scans of one query read a shared block once and continue when that read ends", "[api][.]") {
	const auto outcome = GENERATE(HeldReadOutcome::SUCCESS, HeldReadOutcome::FAILURE, HeldReadOutcome::INTERRUPT,
	                              HeldReadOutcome::OUT_OF_MEMORY);

	DuckDB db(nullptr);
	Connection con(db);
	auto held_fs = make_uniq<HeldReadFileSystem>();
	auto &control = *held_fs;
	AttachSharedBlocks(con, std::move(held_fs), "shared.db");
	// both scans run at the same time
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	REQUIRE_NO_FAIL(con.Query("SET preserve_insertion_order=false"));
	const string query = "SELECT count(*) FROM (SELECT a FROM s.t WHERE a > 5 UNION ALL SELECT a FROM s.t WHERE a > 7)";
	// hash(0) is 0, so each filter removes one row
	const string expected = "199998";

	control.HoldNextRead(outcome == HeldReadOutcome::FAILURE);
	auto pending = std::async(std::launch::async, [&]() { return QueryToString(con, query); });
	ReleaseGuard release_guard(control);
	const bool held = control.WaitForHeldRead();
	const bool read_while_held = control.WaitForRepeatedRead(std::chrono::milliseconds(200));

	if (outcome == HeldReadOutcome::INTERRUPT) {
		con.Interrupt();
	}
	vector<BufferHandle> occupied;
	if (outcome == HeldReadOutcome::OUT_OF_MEMORY) {
		// leave no memory for the blocks of the held read, so that its prefetch gives up
		auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
		const auto fill_memory = [&]() {
			while (true) {
				occupied.push_back(buffer_manager.Allocate(MemoryTag::EXTENSION, buffer_manager.GetBlockSize(), false));
			}
		};
		REQUIRE_THROWS_MATCHES(
		    fill_memory(), std::exception,
		    ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("could not allocate block")));
	}
	control.Release();
	const auto result = pending.get();
	REQUIRE(held);
	REQUIRE(!read_while_held);
	switch (outcome) {
	case HeldReadOutcome::SUCCESS:
		REQUIRE(result == expected);
		REQUIRE(control.RepeatedReads() == 0);
		break;
	case HeldReadOutcome::FAILURE:
		REQUIRE(StringUtil::Contains(result, "injected prefetch failure"));
		break;
	case HeldReadOutcome::INTERRUPT:
		REQUIRE(StringUtil::Contains(result, "Interrupted"));
		break;
	case HeldReadOutcome::OUT_OF_MEMORY:
		// the scan reads the blocks itself, if they fit
		REQUIRE((result == expected || StringUtil::Contains(result, "Out of Memory")));
		occupied.clear();
		REQUIRE(QueryToString(con, query) == expected);
		break;
	}
}

TEST_CASE("Two queries read a shared block once and do not affect each other's result", "[api][.]") {
	enum class Event { NONE, FIRST_FAILS, FIRST_INTERRUPTED, SECOND_INTERRUPTED };
	const auto event = GENERATE(Event::NONE, Event::FIRST_FAILS, Event::FIRST_INTERRUPTED, Event::SECOND_INTERRUPTED);

	DuckDB db(nullptr);
	Connection first(db);
	Connection second(db);
	auto held_fs = make_uniq<HeldReadFileSystem>();
	auto &control = *held_fs;
	const auto expected = AttachSharedBlocks(first, std::move(held_fs), "two_queries.db");

	control.HoldNextRead(event == Event::FIRST_FAILS);
	auto first_pending = std::async(std::launch::async, [&]() { return QueryToString(first); });
	const bool held = control.WaitForHeldRead();
	auto second_pending = std::async(std::launch::async, [&]() { return QueryToString(second); });
	ReleaseGuard release_guard(control);
	const bool read_while_held = control.WaitForRepeatedRead(std::chrono::milliseconds(200));
	if (event == Event::FIRST_INTERRUPTED) {
		first.Interrupt();
	}
	bool ended_early = false;
	if (event == Event::SECOND_INTERRUPTED) {
		second.Interrupt();
		// the held read still refers to the scan of the second query, so the query has to wait for it
		ended_early = second_pending.wait_for(std::chrono::milliseconds(200)) == std::future_status::ready;
	}
	control.Release();
	const auto first_result = first_pending.get();
	const auto second_result = second_pending.get();
	REQUIRE(held);
	REQUIRE(!read_while_held);
	REQUIRE(!ended_early);
	if (event == Event::FIRST_FAILS) {
		REQUIRE(StringUtil::Contains(first_result, "injected prefetch failure"));
	} else if (event == Event::FIRST_INTERRUPTED) {
		REQUIRE(StringUtil::Contains(first_result, "Interrupted"));
	} else {
		REQUIRE(first_result == expected);
	}
	if (event == Event::SECOND_INTERRUPTED) {
		REQUIRE(StringUtil::Contains(second_result, "Interrupted"));
	} else {
		REQUIRE(second_result == expected);
	}
}

// The thread that ends a read can also destroy the scan, which can still wait for other reads of that thread
TEST_CASE("The state of a scan can be destroyed while its reads run", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto held_fs = make_uniq<HeldReadFileSystem>();
	auto &control = *held_fs;
	AttachSharedBlocks(con, std::move(held_fs), "scan_state.db");

	con.BeginTransaction();
	auto &context = *con.context;
	auto &table = Catalog::GetEntry<TableCatalogEntry>(context, QualifiedName("s", DEFAULT_SCHEMA, "t"));
	unique_ptr<FunctionData> bind_data;
	auto scan = table.GetScanFunction(context, bind_data);
	const vector<idx_t> projection_ids;
	TableFunctionInitInput init_input(bind_data.get(), vector<column_t> {0}, projection_ids, nullptr);
	auto global_state = scan.init_global(context, init_input);
	ThreadContext thread(context);
	ExecutionContext execution(context, thread, nullptr);
	auto local_state = scan.init_local(execution, init_input, global_state.get());

	control.HoldNextRead(false);
	ReleaseGuard release_guard(control);
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	const InterruptState interrupt_state {weak_ptr<InterruptDoneSignalState>(signal)};
	TableFunctionInput input(bind_data.get(), local_state.get(), global_state.get());
	input.results_execution_mode = AsyncResultsExecutionMode::TASK_EXECUTOR;
	input.interrupt_state = interrupt_state;
	DataChunk chunk;
	chunk.Initialize(context, {LogicalType::UBIGINT});
	scan.function(context, input, chunk);
	const bool parked = input.async_result.GetResultType() == AsyncResultType::BLOCKED;
	const bool held = control.WaitForHeldRead();

	auto destroyed = std::async(std::launch::async, [&]() { local_state.reset(); });
	const bool finished = destroyed.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	control.Release();
	destroyed.get();
	global_state.reset();
	con.Rollback();
	REQUIRE(parked);
	REQUIRE(held);
	REQUIRE(finished);
}

#endif
