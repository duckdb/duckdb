#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"

#include <chrono>
#include <condition_variable>
#include <thread>

using namespace duckdb;

// A commit is published before its WAL is durable. These tests check that a transaction starting in
// that window does not get to see it
namespace {

constexpr idx_t ROW_COUNT = 5000;

//! Parks WAL fsyncs while armed
class GatedFsyncFileSystem : public LocalFileSystem {
public:
	void FileSync(FileHandle &handle) override {
		if (StringUtil::Contains(handle.GetPath(), ".wal")) {
			unique_lock<mutex> guard(lock);
			if (armed) {
				parked = true;
				cv.notify_all();
				cv.wait(guard, [&]() { return released; });
			}
		}
		LocalFileSystem::FileSync(handle);
	}
	void Arm() {
		lock_guard<mutex> guard(lock);
		armed = true;
		parked = false;
		released = false;
	}
	bool WaitUntilParked() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(60), [&]() { return parked; });
	}
	void Release() {
		{
			lock_guard<mutex> guard(lock);
			released = true;
			armed = false;
		}
		cv.notify_all();
	}

private:
	mutex lock;
	std::condition_variable cv;
	bool armed = false;
	bool parked = false;
	bool released = false;
};

struct GatedDatabase {
	explicit GatedDatabase(const string &name) {
		auto path = TestCreatePath(name);
		DeleteDatabase(path);
		auto fs = make_uniq<GatedFsyncFileSystem>();
		gate = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		db = make_uniq<DuckDB>(path, &config);
	}
	~GatedDatabase() {
		FinishWriter();
	}

	void StartWriter(const string &query) {
		// keep another transaction open, or the writer syncs under the transaction lock
		holder = make_uniq<Connection>(*db);
		REQUIRE_NO_FAIL(holder->Query("BEGIN"));
		REQUIRE_NO_FAIL(holder->Query("SELECT count(*) FROM t"));
		gate->Arm();
		writer = std::thread([this, query]() {
			Connection con(*db);
			writer_failed = con.Query(query)->HasError();
		});
		REQUIRE(gate->WaitUntilParked());
	}
	bool FinishWriter() {
		gate->Release();
		if (writer.joinable()) {
			writer.join();
		}
		if (holder) {
			holder->Query("ROLLBACK");
			holder.reset();
		}
		return !writer_failed;
	}

	unique_ptr<DuckDB> db;
	GatedFsyncFileSystem *gate;
	unique_ptr<Connection> holder;
	std::thread writer;
	bool writer_failed = false;
};

idx_t ScalarValue(Connection &con, const string &query) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<idx_t>();
}

} // namespace

TEST_CASE("A commit pending durability is not visible to a transaction that starts after it", "[api][group_commit]") {
	GatedDatabase gated("group_commit_bound.db");
	auto &db = *gated.db;

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE scratch(i INTEGER)"));

	gated.StartWriter("INSERT INTO t SELECT * FROM range(" + to_string(ROW_COUNT) + ")");

	Connection reader(db);
	REQUIRE_NO_FAIL(reader.Query("BEGIN"));
	REQUIRE(ScalarValue(reader, "SELECT count(*) FROM t") == 0);

	// the rollback runs the writer's queued cleanup, which must keep the pending rows hidden
	Connection drainer(db);
	REQUIRE_NO_FAIL(drainer.Query("BEGIN"));
	REQUIRE_NO_FAIL(drainer.Query("INSERT INTO scratch VALUES (1)"));
	REQUIRE_NO_FAIL(drainer.Query("ROLLBACK"));

	REQUIRE(ScalarValue(reader, "SELECT count(*) FROM t") == 0);
	REQUIRE_NO_FAIL(reader.Query("COMMIT"));

	REQUIRE(gated.FinishWriter());

	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == ROW_COUNT);
}

TEST_CASE("A bounded transaction conflicts with the commit it cannot see", "[api][group_commit]") {
	GatedDatabase gated("group_commit_bound_conflict.db");
	auto &db = *gated.db;

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(setup.Query("INSERT INTO t VALUES (1, 0)"));

	gated.StartWriter("UPDATE t SET v = 1 WHERE i = 1");

	// cannot see the update, but must still conflict with it
	Connection writer2(db);
	REQUIRE_NO_FAIL(writer2.Query("BEGIN"));
	REQUIRE(ScalarValue(writer2, "SELECT v FROM t WHERE i = 1") == 0);
	auto conflict = writer2.Query("UPDATE t SET v = 2 WHERE i = 1");
	REQUIRE(conflict->HasError());
	REQUIRE_NO_FAIL(writer2.Query("ROLLBACK"));

	REQUIRE(gated.FinishWriter());

	REQUIRE(ScalarValue(setup, "SELECT v FROM t WHERE i = 1") == 1);
}

TEST_CASE("txid_current stays unique while commits are pending durability", "[api][group_commit]") {
	GatedDatabase gated("group_commit_bound_txid.db");
	auto &db = *gated.db;

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER)"));

	gated.StartWriter("INSERT INTO t SELECT * FROM range(" + to_string(ROW_COUNT) + ")");

	// same visibility bound, distinct ids
	Connection first(db);
	Connection second(db);
	REQUIRE_NO_FAIL(first.Query("BEGIN"));
	REQUIRE_NO_FAIL(second.Query("BEGIN"));
	REQUIRE(ScalarValue(first, "SELECT count(*) FROM t") == 0);
	REQUIRE(ScalarValue(second, "SELECT count(*) FROM t") == 0);
	REQUIRE(ScalarValue(first, "SELECT txid_current()") != ScalarValue(second, "SELECT txid_current()"));
	REQUIRE_NO_FAIL(first.Query("COMMIT"));
	REQUIRE_NO_FAIL(second.Query("COMMIT"));

	REQUIRE(gated.FinishWriter());
}

namespace {

//! Parks or fails WAL writes (and optionally parks WAL fsyncs) while armed
class GatedWalWriteFileSystem : public LocalFileSystem {
public:
	using LocalFileSystem::Write;

	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
		if (StringUtil::Contains(handle.GetPath(), ".wal")) {
			unique_lock<mutex> guard(lock);
			if (fail_next) {
				fail_next = false;
				throw IOException("injected WAL write failure");
			}
			if (armed) {
				parked = true;
				cv.notify_all();
				cv.wait(guard, [&]() { return released; });
			}
		}
		return LocalFileSystem::Write(handle, buffer, nr_bytes);
	}
	void FileSync(FileHandle &handle) override {
		if (StringUtil::Contains(handle.GetPath(), ".wal")) {
			unique_lock<mutex> guard(lock);
			if (sync_armed) {
				sync_parked = true;
				cv.notify_all();
				cv.wait(guard, [&]() { return sync_released; });
			}
		}
		LocalFileSystem::FileSync(handle);
	}
	void Arm() {
		lock_guard<mutex> guard(lock);
		armed = true;
		parked = false;
		released = false;
		fail_next = false;
	}
	void ArmFailure() {
		lock_guard<mutex> guard(lock);
		armed = false;
		parked = false;
		released = true;
		fail_next = true;
	}
	void ArmSync() {
		lock_guard<mutex> guard(lock);
		sync_armed = true;
		sync_parked = false;
		sync_released = false;
	}
	bool WaitUntilParked() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(60), [&]() { return parked; });
	}
	bool WaitUntilSyncParked() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(60), [&]() { return sync_parked; });
	}
	void Release() {
		{
			lock_guard<mutex> guard(lock);
			released = true;
			armed = false;
			fail_next = false;
		}
		cv.notify_all();
	}
	void ReleaseSync() {
		{
			lock_guard<mutex> guard(lock);
			sync_released = true;
			sync_armed = false;
		}
		cv.notify_all();
	}

private:
	mutex lock;
	std::condition_variable cv;
	bool armed = false;
	bool parked = false;
	bool released = false;
	bool fail_next = false;
	bool sync_armed = false;
	bool sync_parked = false;
	bool sync_released = false;
};

unique_ptr<QueryResult> QueryWhileParked(GatedWalWriteFileSystem &gate, Connection &con, const string &query) {
	mutex done_lock;
	std::condition_variable done_cv;
	bool done = false;
	unique_ptr<QueryResult> result;
	std::thread runner([&]() {
		result = con.Query(query);
		{
			lock_guard<mutex> guard(done_lock);
			done = true;
		}
		done_cv.notify_all();
	});
	bool finished_while_parked = false;
	{
		unique_lock<mutex> guard(done_lock);
		finished_while_parked = done_cv.wait_for(guard, std::chrono::seconds(10), [&]() { return done; });
	}
	if (!finished_while_parked) {
		gate.Release();
	}
	runner.join();
	REQUIRE(finished_while_parked);
	return result;
}

} // namespace

TEST_CASE("Concurrent transactions do not block while a commit flushes its WAL marker", "[api][group_commit]") {
	auto path = TestCreatePath("group_commit_flush_marker.db");
	DeleteDatabase(path);
	auto fs = make_uniq<GatedWalWriteFileSystem>();
	auto *gate = fs.get();
	DBConfig config;
	config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
	DuckDB db(path, &config);

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(setup.Query("INSERT INTO t VALUES (1, 0)"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE scratch(i INTEGER)"));

	// keep another transaction open so the commit takes the deferred FlushMarker + SyncUpTo path
	Connection holder(db);
	REQUIRE_NO_FAIL(holder.Query("BEGIN"));
	REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));

	gate->Arm();
	bool writer_failed = false;
	std::thread writer([&]() {
		Connection con(db);
		writer_failed = con.Query("UPDATE t SET v = 1 WHERE i = 1")->HasError();
	});
	struct WriterGuard {
		GatedWalWriteFileSystem &gate;
		std::thread &writer;
		~WriterGuard() {
			gate.Release();
			if (writer.joinable()) {
				writer.join();
			}
		}
	} writer_guard {*gate, writer};
	REQUIRE(gate->WaitUntilParked());

	// readers must neither block on transaction_lock nor see the flushing commit
	Connection reader(db);
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, reader, "BEGIN"));
	auto val_res = QueryWhileParked(*gate, reader, "SELECT v FROM t WHERE i = 1");
	REQUIRE_NO_FAIL(*val_res);
	REQUIRE(val_res->Collection().GetValue(0, 0).GetValue<idx_t>() == 0);
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, reader, "COMMIT"));

	// a concurrent updater cannot see the update yet, but must still conflict with it, proving
	// writer already published under transaction_lock and is parked in FlushMarker
	Connection conflicter(db);
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, conflicter, "BEGIN"));
	auto conflict_res = QueryWhileParked(*gate, conflicter, "UPDATE t SET v = 2 WHERE i = 1");
	REQUIRE(conflict_res->HasError());
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, conflicter, "ROLLBACK"));

	// rollbacks must also proceed without blocking on FlushMarker
	Connection drainer(db);
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, drainer, "BEGIN"));
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, drainer, "INSERT INTO scratch VALUES (1)"));
	REQUIRE_NO_FAIL(*QueryWhileParked(*gate, drainer, "ROLLBACK"));

	gate->Release();
	writer.join();
	REQUIRE(!writer_failed);
	REQUIRE_NO_FAIL(holder.Query("ROLLBACK"));

	REQUIRE(ScalarValue(setup, "SELECT v FROM t WHERE i = 1") == 1);
}

TEST_CASE("Syncing an earlier commit does not expose a later commit still flushing its WAL marker",
          "[api][group_commit]") {
	auto path = TestCreatePath("group_commit_pending_flush_bound.db");
	DeleteDatabase(path);
	auto fs = make_uniq<GatedWalWriteFileSystem>();
	auto *gate = fs.get();
	DBConfig config;
	config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
	DuckDB db(path, &config);

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER)"));

	Connection holder(db);
	REQUIRE_NO_FAIL(holder.Query("BEGIN"));
	REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));

	// writer1 flushes its marker, releases commit_lock, and parks in SyncUpTo
	gate->ArmSync();
	bool writer1_failed = false;
	bool writer2_failed = false;
	std::thread writer1([&]() {
		Connection con(db);
		writer1_failed = con.Query("INSERT INTO t VALUES (1)")->HasError();
	});
	std::thread writer2;
	struct WritersGuard {
		GatedWalWriteFileSystem &gate;
		std::thread &w1;
		std::thread &w2;
		~WritersGuard() {
			gate.ReleaseSync();
			gate.Release();
			if (w1.joinable()) {
				w1.join();
			}
			if (w2.joinable()) {
				w2.join();
			}
		}
	} writers_guard {*gate, writer1, writer2};
	REQUIRE(gate->WaitUntilSyncParked());

	// writer2 publishes with PENDING_WAL_FLUSH and parks inside FlushMarker
	gate->Arm();
	writer2 = std::thread([&]() {
		Connection con(db);
		writer2_failed = con.Query("INSERT INTO t VALUES (2)")->HasError();
	});
	REQUIRE(gate->WaitUntilParked());

	// writer1 finishes SyncUpTo and advances durable_bound while writer2 is still PENDING_WAL_FLUSH
	gate->ReleaseSync();
	writer1.join();
	REQUIRE(!writer1_failed);

	// a new reader must see writer1's durable commit, but not writer2's unflushed commit
	Connection reader(db);
	auto count_res = QueryWhileParked(*gate, reader, "SELECT count(*) FROM t");
	REQUIRE_NO_FAIL(*count_res);
	REQUIRE(count_res->Collection().GetValue(0, 0).GetValue<idx_t>() == 1);
	auto max_res = QueryWhileParked(*gate, reader, "SELECT max(i) FROM t");
	REQUIRE_NO_FAIL(*max_res);
	REQUIRE(max_res->Collection().GetValue(0, 0).GetValue<idx_t>() == 1);

	gate->Release();
	writer2.join();
	REQUIRE(!writer2_failed);
	REQUIRE_NO_FAIL(holder.Query("ROLLBACK"));

	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 2);
	REQUIRE(ScalarValue(setup, "SELECT max(i) FROM t") == 2);
}

TEST_CASE("A failed WAL marker flush fails the commit and invalidates the database", "[api][group_commit]") {
	auto path = TestCreatePath("group_commit_flush_marker_failure.db");
	DeleteDatabase(path);
	{
		auto fs = make_uniq<GatedWalWriteFileSystem>();
		auto *gate = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		DuckDB db(path, &config);

		Connection setup(db);
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
		REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER)"));
		REQUIRE_NO_FAIL(setup.Query("INSERT INTO t VALUES (1)"));

		// keep another transaction open so FlushMarker runs outside transaction_lock
		Connection holder(db);
		REQUIRE_NO_FAIL(holder.Query("BEGIN"));
		REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));

		gate->ArmFailure();
		Connection writer(db);
		auto res = writer.Query("INSERT INTO t VALUES (2)");
		REQUIRE(res->HasError());
		REQUIRE(StringUtil::Contains(res->GetError(), "injected WAL write failure"));

		auto after = setup.Query("SELECT count(*) FROM t");
		REQUIRE(after->HasError());
		REQUIRE(StringUtil::Contains(after->GetError(), "flushing the WAL after a commit failed"));
	}

	// reopen and verify the failed commit did not become durable
	DuckDB reopened(path);
	Connection verify(reopened);
	REQUIRE(ScalarValue(verify, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("Deferred WAL marker flush commits optimistic blocks before finalizing drops", "[api][group_commit]") {
	auto path = TestCreatePath("group_commit_flush_marker_drop.db");
	DeleteDatabase(path);
	{
		DuckDB db(path);
		Connection setup(db);
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
		REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(a INTEGER, b INTEGER)"));
		REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t2(a INTEGER)"));

		// keep another transaction open so the commits take the deferred FlushMarker path
		Connection holder(db);
		REQUIRE_NO_FAIL(holder.Query("BEGIN"));
		REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));

		// bulk insert writes optimistic blocks; DROP COLUMN / DROP TABLE must run after MarkBlockAsCommitted
		Connection writer(db);
		REQUIRE_NO_FAIL(writer.Query("BEGIN"));
		REQUIRE_NO_FAIL(writer.Query("INSERT INTO t SELECT i, i FROM range(130000) r(i)"));
		REQUIRE_NO_FAIL(writer.Query("ALTER TABLE t DROP COLUMN b"));
		REQUIRE_NO_FAIL(writer.Query("COMMIT"));

		REQUIRE_NO_FAIL(writer.Query("BEGIN"));
		REQUIRE_NO_FAIL(writer.Query("INSERT INTO t2 SELECT i FROM range(130000) r(i)"));
		REQUIRE_NO_FAIL(writer.Query("DROP TABLE t2"));
		REQUIRE_NO_FAIL(writer.Query("COMMIT"));

		REQUIRE_NO_FAIL(holder.Query("ROLLBACK"));
	}

	// reopen and replay the WAL to verify the optimistic blocks and drops survived cleanly
	DuckDB reopened(path);
	Connection verify(reopened);
	REQUIRE(ScalarValue(verify, "SELECT count(*) FROM t") == 130000);
	REQUIRE(verify.Query("SELECT * FROM t2")->HasError());
}
