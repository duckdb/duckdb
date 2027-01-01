#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_sink.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/external_resources_manager.hpp"
#include "duckdb/planner/extension_callback.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

#include <atomic>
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
		return cv.wait_for(guard, std::chrono::seconds(300), [&]() { return parked; });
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

//! Parks writes to the main database file while armed (used to pause automatic checkpoint after WAL-skipping commit)
class GatedCheckpointWriteFileSystem : public LocalFileSystem {
public:
	explicit GatedCheckpointWriteFileSystem(string db_name_p) : db_name(std::move(db_name_p)) {
	}

	using LocalFileSystem::Write;

	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		if (StringUtil::EndsWith(handle.GetPath(), db_name)) {
			unique_lock<mutex> guard(lock);
			if (armed) {
				armed = false;
				parked = true;
				cv.notify_all();
				cv.wait(guard, [&]() { return released; });
				if (fail_write) {
					throw IOException("Injected checkpoint write failure");
				}
			}
		}
		LocalFileSystem::Write(handle, buffer, nr_bytes, location);
	}

	void Arm(bool fail = false) {
		lock_guard<mutex> guard(lock);
		armed = true;
		parked = false;
		released = false;
		fail_write = fail;
	}

	bool WaitUntilParked() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(300), [&]() { return parked; });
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
	string db_name;
	mutex lock;
	std::condition_variable cv;
	bool armed = false;
	bool parked = false;
	bool released = false;
	bool fail_write = false;
};

struct GatedCheckpointDatabase {
	explicit GatedCheckpointDatabase(const string &db_name_p) : db_name(db_name_p), path(TestCreatePath(db_name_p)) {
		DeleteDatabase(path);
		Reopen();
	}
	~GatedCheckpointDatabase() {
		FinishWriter();
		db.reset();
		DeleteDatabase(path);
	}

	void Reopen() {
		FinishWriter();
		db.reset();
		auto fs = make_uniq<GatedCheckpointWriteFileSystem>(db_name);
		gate = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		db = make_uniq<DuckDB>(path, &config);
	}

	void StartWriter(const string &query, bool fail_write = false) {
		FinishWriter();
		writer_failed = false;
		gate->Arm(fail_write);
		writer = std::thread([this, query]() {
			Connection con(*db);
			writer_failed = con.Query(query)->HasError();
		});
		REQUIRE(gate->WaitUntilParked());
	}

	bool FinishWriter() {
		if (gate) {
			gate->Release();
		}
		if (writer.joinable()) {
			writer.join();
		}
		return !writer_failed;
	}

	string db_name;
	string path;
	unique_ptr<DuckDB> db;
	GatedCheckpointWriteFileSystem *gate = nullptr;
	std::thread writer;
	bool writer_failed = false;
};

TEST_CASE("A commit that skips the WAL is not visible before its checkpoint completes", "[api][group_commit]") {
	GatedCheckpointDatabase gated("skip_wal_checkpoint_bound.db");

	{
		Connection setup(*gated.db);
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(setup.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
		// Seed 1 row in a partly filled vector and checkpoint before testing appends
		REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER PRIMARY KEY)"));
		REQUIRE_NO_FAIL(setup.Query("INSERT INTO t VALUES (-1)"));
		REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
	}

	// 1a) Pre-existing reader held across a WAL-skipping append and CTAS observes its pre-commit snapshot
	{
		Connection pre_reader(*gated.db);
		REQUIRE_NO_FAIL(pre_reader.Query("BEGIN"));
		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM t") == 1);

		gated.StartWriter("BEGIN; INSERT INTO t SELECT * FROM range(" + to_string(ROW_COUNT) +
		                  "); CREATE TABLE ctas_tbl AS SELECT * FROM range(2000); COMMIT;");

		REQUIRE(gated.FinishWriter());

		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM t") == 1);
		REQUIRE_NO_FAIL(pre_reader.Query("COMMIT"));
	}

	// 1b) With no pre-existing reader, a new reader starting during the checkpoint waits until durability completes
	{
		Connection setup(*gated.db);
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
		REQUIRE_NO_FAIL(setup.Query("INSERT INTO t VALUES (999999)"));
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1KB'"));

		gated.StartWriter("BEGIN; INSERT INTO t SELECT range + 100000 FROM range(" + to_string(ROW_COUNT) +
		                  "); COMMIT;");

		std::atomic<bool> mid_began {false};
		std::atomic<bool> mid_failed {false};
		Connection mid_reader(*gated.db);
		std::thread mid_thread([&]() {
			if (mid_reader.Query("BEGIN")->HasError()) {
				mid_failed = true;
				return;
			}
			if (mid_reader.Query("SELECT count(*) FROM t")->HasError()) {
				mid_failed = true;
				return;
			}
			mid_began = true;
		});
		struct ThreadJoinGuard {
			GatedCheckpointDatabase &gated_db;
			std::thread &worker_thread;
			~ThreadJoinGuard() {
				if (worker_thread.joinable()) {
					gated_db.FinishWriter();
					worker_thread.join();
				}
			}
		} join_guard {gated, mid_thread};

		auto &db_mgr = DatabaseManager::Get(*gated.db->instance);
		auto &main_tm = DuckTransactionManager::Get(*db_mgr.GetDatabase(db_mgr.GetDefaultDatabase()));
		REQUIRE(main_tm.WaitForCheckpointStallWaiters(1));
		REQUIRE(!mid_began.load());

		REQUIRE(gated.FinishWriter());
		mid_thread.join();
		REQUIRE(mid_began.load());
		REQUIRE(!mid_failed.load());

		auto expected_count = static_cast<idx_t>(2 * ROW_COUNT + 2);
		REQUIRE(ScalarValue(mid_reader, "SELECT count(*) FROM t") == expected_count);
		REQUIRE(ScalarValue(mid_reader, "SELECT count(*) FROM t") == expected_count);
		REQUIRE_NO_FAIL(mid_reader.Query("COMMIT"));
	}

	gated.Reopen();
	{
		Connection verify(*gated.db);
		REQUIRE_NO_FAIL(verify.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(verify.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(verify.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM t") == static_cast<idx_t>(2 * ROW_COUNT + 2));
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM ctas_tbl") == 2000);
	}

	// 2a) Indexed primary-key DELETE and non-indexed DELETE skipping the WAL preserve rows for held readers
	{
		Connection pre_reader(*gated.db);
		REQUIRE_NO_FAIL(pre_reader.Query("BEGIN"));
		auto before_delete = ScalarValue(pre_reader, "SELECT count(*) FROM t");

		gated.StartWriter(
		    "BEGIN; DELETE FROM t WHERE i >= 0 AND i < 5000 AND i % 2 = 0; DELETE FROM ctas_tbl; COMMIT;");

		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM t") == before_delete);
		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM t WHERE i = 2") == 1);
		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM ctas_tbl") == 2000);

		REQUIRE(gated.FinishWriter());

		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM t") == before_delete);
		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM t WHERE i = 2") == 1);
		REQUIRE(ScalarValue(pre_reader, "SELECT count(*) FROM ctas_tbl") == 2000);
		REQUIRE_NO_FAIL(pre_reader.Query("COMMIT"));
	}

	gated.Reopen();
	{
		Connection verify(*gated.db);
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM t WHERE i = 2") == 0);
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM ctas_tbl") == 0);
		REQUIRE_NO_FAIL(verify.Query("INSERT INTO t VALUES (2)"));
		REQUIRE(ScalarValue(verify, "SELECT count(*) FILTER (WHERE i = 2) FROM t") == 1);
	}

	// 2b) WAL-skipping full checkpoints merge small row groups and reclaim blocks across large delete and insert churn
	{
		Connection compress_con(*gated.db);
		REQUIRE_NO_FAIL(compress_con.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(compress_con.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(compress_con.Query("CREATE TABLE bp_merge_test (val BIGINT)"));
		REQUIRE_NO_FAIL(compress_con.Query("INSERT INTO bp_merge_test SELECT range FROM range(10000)"));
		REQUIRE_NO_FAIL(compress_con.Query("INSERT INTO bp_merge_test SELECT range FROM range(10000)"));
		REQUIRE_NO_FAIL(compress_con.Query("CHECKPOINT"));
		REQUIRE(ScalarValue(
		            compress_con,
		            "SELECT count(*) FROM pragma_storage_info('bp_merge_test') WHERE segment_type ILIKE 'BIGINT'") ==
		        1);

		REQUIRE_NO_FAIL(compress_con.Query("INSERT INTO bp_merge_test SELECT range FROM range(245760)"));
		REQUIRE_NO_FAIL(compress_con.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(compress_con.Query("BEGIN"));
		REQUIRE_NO_FAIL(compress_con.Query("DELETE FROM bp_merge_test WHERE val < 220000"));
		REQUIRE_NO_FAIL(compress_con.Query("INSERT INTO bp_merge_test SELECT range + 10000000 FROM range(10000)"));
		REQUIRE_NO_FAIL(compress_con.Query("COMMIT"));
		REQUIRE_NO_FAIL(compress_con.Query("CREATE TABLE tmp_churn AS SELECT range AS i FROM range(50000)"));
		REQUIRE_NO_FAIL(compress_con.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(compress_con.Query("DROP TABLE tmp_churn"));
		REQUIRE_NO_FAIL(compress_con.Query("CHECKPOINT"));
		REQUIRE(ScalarValue(compress_con, "SELECT free_blocks FROM pragma_database_size()") >= 1);
		REQUIRE_NO_FAIL(compress_con.Query("DROP TABLE bp_merge_test"));
	}

	// 3a) Non-key UPDATE and DROP TABLE skip the WAL cleanly, stall new readers until checkpoint completion, and
	// persist
	{
		Connection setup(*gated.db);
		REQUIRE_NO_FAIL(setup.Query("CREATE TABLE upd_tbl(id INTEGER PRIMARY KEY, val INTEGER)"));
		REQUIRE_NO_FAIL(setup.Query("INSERT INTO upd_tbl SELECT range, 10 FROM range(5000)"));
		REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(setup.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		auto &db_mgr = DatabaseManager::Get(*gated.db->instance);
		auto &main_tm = DuckTransactionManager::Get(*db_mgr.GetDatabase(db_mgr.GetDefaultDatabase()));

		gated.StartWriter("UPDATE upd_tbl SET val = val + 15");
		Connection upd_reader(*gated.db);
		unique_ptr<QueryResult> upd_res;
		std::thread upd_waiter([&]() { upd_res = upd_reader.Query("SELECT min(val) FROM upd_tbl"); });
		struct UpdJoinGuard {
			GatedCheckpointDatabase &gated_db;
			std::thread &worker;
			~UpdJoinGuard() {
				if (worker.joinable()) {
					gated_db.FinishWriter();
					worker.join();
				}
			}
		} upd_guard {gated, upd_waiter};
		REQUIRE(main_tm.WaitForCheckpointStallWaiters(1));
		REQUIRE(gated.FinishWriter());
		upd_waiter.join();
		REQUIRE(upd_res);
		REQUIRE_NO_FAIL(*upd_res);
		REQUIRE(upd_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 25);

		gated.StartWriter(
		    "BEGIN; DROP TABLE ctas_tbl; INSERT INTO upd_tbl SELECT range + 10000, 25 FROM range(5000); COMMIT;");
		Connection drop_reader(*gated.db);
		unique_ptr<QueryResult> drop_res;
		std::thread drop_waiter([&]() { drop_res = drop_reader.Query("SELECT count(*) FROM ctas_tbl"); });
		UpdJoinGuard drop_guard {gated, drop_waiter};
		REQUIRE(main_tm.WaitForCheckpointStallWaiters(1));
		REQUIRE(gated.FinishWriter());
		drop_waiter.join();
		REQUIRE_FAIL(drop_res);
	}
	gated.Reopen();
	{
		Connection verify(*gated.db);
		REQUIRE_FAIL(verify.Query("SELECT count(*) FROM ctas_tbl"));
		REQUIRE(ScalarValue(verify, "SELECT min(val) FROM upd_tbl") == 25);
	}

	// 3b) Concurrent DELETE and DROP TABLE committed during an explicit CHECKPOINT recover without corruption
	{
		Connection setup(*gated.db);
		REQUIRE_NO_FAIL(setup.Query("CREATE TABLE r1_del_tbl AS SELECT range::INTEGER AS i FROM range(10000)"));
		REQUIRE_NO_FAIL(
		    setup.Query("CREATE TABLE r1_victim AS SELECT range::INTEGER AS i, range::VARCHAR AS s FROM range(1000)"));
		REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(setup.Query("DELETE FROM r1_del_tbl WHERE i < 5"));
		REQUIRE_NO_FAIL(setup.Query("INSERT INTO r1_victim VALUES (1, 'x')"));
		REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));

		Connection deleter(*gated.db);
		REQUIRE_NO_FAIL(deleter.Query("BEGIN"));
		REQUIRE_NO_FAIL(deleter.Query("DELETE FROM r1_del_tbl WHERE i >= 5 AND i < 10"));

		gated.StartWriter("CHECKPOINT");

		REQUIRE_NO_FAIL(deleter.Query("COMMIT"));
		Connection dropper(*gated.db);
		REQUIRE_NO_FAIL(dropper.Query("DROP TABLE r1_victim"));

		REQUIRE(gated.FinishWriter());
	}
	gated.Reopen();
	{
		Connection verify(*gated.db);
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM r1_del_tbl") == 9990);
		REQUIRE_FAIL(verify.Query("SELECT count(*) FROM r1_victim"));
	}

	// 3c) External-resource teardown that writes to the checkpointed database drains cleanly after locks release,
	// and multiple queued ordinary waiters respond promptly to Interrupt()
	{
		Connection setup(*gated.db);
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(setup.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(setup.Query("CREATE SEQUENCE main_teardown_seq"));
		REQUIRE_NO_FAIL(setup.Query("CREATE MACRO skip_wal_checkpoint_bound.main.probe_destroy(h) AS TABLE SELECT "
		                            "nextval('skip_wal_checkpoint_bound.main.main_teardown_seq') AS status"));
		REQUIRE_NO_FAIL(setup.Query("ATTACH ':memory:' AS aux_db"));
		REQUIRE_NO_FAIL(setup.Query("CREATE MACRO aux_db.probe_create(p) AS TABLE SELECT MAP {'id': 'r1'} AS handle"));
		REQUIRE_NO_FAIL(setup.Query("CREATE MACRO aux_db.probe_status(h) AS TABLE SELECT 'ready' AS state, MAP {'uri': "
		                            "':memory:', 'attached_db_type': 'duckdb'} AS result"));

		Connection attach_tx(*gated.db);
		REQUIRE_NO_FAIL(attach_tx.Query("USE aux_db"));
		REQUIRE_NO_FAIL(
		    attach_tx.Query("CALL register_external_resource_type('probe@local', kind := 'catalog', create_function := "
		                    "'probe_create', status_function := 'probe_status', destroy_function := "
		                    "'skip_wal_checkpoint_bound.main.probe_destroy')"));
		REQUIRE_NO_FAIL(attach_tx.Query("BEGIN"));
		REQUIRE_NO_FAIL(attach_tx.Query("ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE 'probe@local' AS probe_db"));

		gated.StartWriter("INSERT INTO t SELECT range + 300000 FROM range(" + to_string(ROW_COUNT) + ")");

		class QueryOnInternalClose : public ExtensionCallback {
		public:
			void OnConnectionUnregistered(ClientContext &context) override {
				if (context.GetConnectionType() == ConnectionType::INTERNAL && armed.exchange(false)) {
					Connection con(*context.db);
					auto res = con.Query("SELECT count(*) FROM t");
					close_query_ok = !res->HasError();
				}
			}
			std::atomic<bool> armed {false};
			std::atomic<bool> close_query_ok {false};
		};
		auto on_close_cb = make_shared_ptr<QueryOnInternalClose>();
		ExtensionCallback::Register(DBConfig::GetConfig(*gated.db->instance), on_close_cb);

		// Two ordinary waiters parked on the checkpoint stall can both be interrupted before checkpoint release
		Connection waiter1(*gated.db);
		Connection waiter2(*gated.db);
		unique_ptr<QueryResult> w1_res;
		unique_ptr<QueryResult> w2_res;
		mutex waiter_done_lock;
		std::condition_variable waiter_done_cv;
		idx_t waiters_finished = 0;
		auto notify_waiter_done = [&]() {
			{
				lock_guard<mutex> guard(waiter_done_lock);
				++waiters_finished;
			}
			waiter_done_cv.notify_all();
		};
		std::thread w1([&]() {
			w1_res = waiter1.Query("SELECT count(*) FROM t");
			notify_waiter_done();
		});
		std::thread w2([&]() {
			w2_res = waiter2.Query("SELECT count(*) FROM t");
			notify_waiter_done();
		});
		struct MultiWaiterJoinGuard {
			GatedCheckpointDatabase &gated_db;
			std::thread &t1;
			std::thread &t2;
			~MultiWaiterJoinGuard() {
				if (t1.joinable() || t2.joinable()) {
					gated_db.FinishWriter();
					if (t1.joinable()) {
						t1.join();
					}
					if (t2.joinable()) {
						t2.join();
					}
				}
			}
		} multi_waiter_guard {gated, w1, w2};
		auto &db_mgr = DatabaseManager::Get(*gated.db->instance);
		auto &main_tm = DuckTransactionManager::Get(*db_mgr.GetDatabase(db_mgr.GetDefaultDatabase()));
		REQUIRE(main_tm.WaitForCheckpointStallWaiters(2));
		waiter1.Interrupt();
		waiter2.Interrupt();
		{
			unique_lock<mutex> guard(waiter_done_lock);
			REQUIRE(waiter_done_cv.wait_for(guard, std::chrono::seconds(15), [&]() { return waiters_finished == 2; }));
		}
		w1.join();
		w2.join();
		REQUIRE_FAIL(w1_res);
		REQUIRE_FAIL(w2_res);

		// Rolling back while awaiting_checkpoint_commit is true runs its writing teardown on the rolling-back thread,
		// waiting for the checkpoint stall to finish rather than delegating teardown to CommitTransaction.
		unique_ptr<QueryResult> rb_res;
		std::thread rb_thread([&]() { rb_res = attach_tx.Query("ROLLBACK"); });
		struct RollbackJoinGuard {
			GatedCheckpointDatabase &gated_db;
			std::thread &worker;
			~RollbackJoinGuard() {
				if (worker.joinable()) {
					gated_db.FinishWriter();
					worker.join();
				}
			}
		} rb_join_guard {gated, rb_thread};
		REQUIRE(main_tm.WaitForCheckpointStallWaiters(1));
		on_close_cb->armed = true;
		REQUIRE(gated.FinishWriter());
		rb_thread.join();
		REQUIRE_NO_FAIL(std::move(rb_res));
		REQUIRE(on_close_cb->close_query_ok.load());
		REQUIRE(ScalarValue(setup, "SELECT currval('main_teardown_seq')") == 1);
		REQUIRE_NO_FAIL(attach_tx.Query("USE skip_wal_checkpoint_bound"));
		REQUIRE_NO_FAIL(setup.Query("DETACH aux_db"));
	}

	// 4) Failed checkpoint write during a WAL-skipping commit invalidates the database AND rejects an already-waiting
	// reader
	idx_t committed_before = 0;
	{
		Connection setup(*gated.db);
		committed_before = ScalarValue(setup, "SELECT count(*) FROM t");
		REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(setup.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
		gated.StartWriter("INSERT INTO t SELECT range + 500000 FROM range(" + to_string(ROW_COUNT) + ")", true);

		Connection waiting_reader(*gated.db);
		unique_ptr<QueryResult> waiter_result;
		std::thread waiter_thread([&]() { waiter_result = waiting_reader.Query("SELECT count(*) FROM t"); });
		struct WaiterJoinGuard {
			GatedCheckpointDatabase &gated_db;
			std::thread &worker_thread;
			~WaiterJoinGuard() {
				if (worker_thread.joinable()) {
					gated_db.FinishWriter();
					worker_thread.join();
				}
			}
		} waiter_guard {gated, waiter_thread};

		auto &db_mgr = DatabaseManager::Get(*gated.db->instance);
		auto &main_tm = DuckTransactionManager::Get(*db_mgr.GetDatabase(db_mgr.GetDefaultDatabase()));
		REQUIRE(main_tm.WaitForCheckpointStallWaiters(1));
		REQUIRE(!gated.FinishWriter());
		waiter_thread.join();
		REQUIRE(waiter_result);
		REQUIRE_FAIL(waiter_result);

		Connection probe(*gated.db);
		REQUIRE_FAIL(probe.Query("SELECT count(*) FROM t"));
	}
	gated.Reopen();
	{
		Connection reopened_verify(*gated.db);
		REQUIRE(ScalarValue(reopened_verify, "SELECT count(*) FROM t") == committed_before);
	}

	// 5) Failed WAL-skipping checkpoint on an attached database scopes invalidation to that database and recovers on
	// DETACH + ATTACH
	auto attached_path = TestCreatePath("skip_wal_attached_fail.db");
	DeleteDatabase(attached_path);
	{
		auto fs = make_uniq<GatedCheckpointWriteFileSystem>("skip_wal_attached_fail.db");
		auto *att_gate = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		DuckDB host_db(nullptr, &config);
		Connection host_con(host_db);
		REQUIRE_NO_FAIL(host_con.Query("ATTACH '" + attached_path + "' AS att_db"));
		REQUIRE_NO_FAIL(host_con.Query("CREATE TABLE att_db.t(i INTEGER)"));
		REQUIRE_NO_FAIL(host_con.Query("INSERT INTO att_db.t VALUES (7)"));
		REQUIRE_NO_FAIL(host_con.Query("CHECKPOINT att_db"));
		REQUIRE_NO_FAIL(host_con.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(host_con.Query("SET auto_checkpoint_skip_wal_threshold=1024"));

		att_gate->Arm(true);
		std::atomic<bool> att_writer_failed {false};
		std::thread att_writer([&]() {
			Connection wcon(host_db);
			att_writer_failed = wcon.Query("INSERT INTO att_db.t SELECT range FROM range(5000)")->HasError();
		});
		struct AttachedWriterJoinGuard {
			GatedCheckpointWriteFileSystem *gate;
			std::thread &thread;
			~AttachedWriterJoinGuard() {
				if (thread.joinable()) {
					gate->Release();
					thread.join();
				}
			}
		} att_writer_guard {att_gate, att_writer};
		REQUIRE(att_gate->WaitUntilParked());
		att_gate->Release();
		att_writer.join();
		REQUIRE(att_writer_failed.load());
		REQUIRE_FAIL(host_con.Query("SELECT count(*) FROM att_db.t"));
		REQUIRE_NO_FAIL(host_con.Query("DETACH att_db"));
		REQUIRE_NO_FAIL(host_con.Query("ATTACH '" + attached_path + "' AS att_db"));
		REQUIRE(ScalarValue(host_con, "SELECT count(*) FROM att_db.t") == 1);
		REQUIRE_NO_FAIL(host_con.Query("DETACH att_db"));
	}
	DeleteDatabase(attached_path);
}

TEST_CASE("Internal checkpoint connection callbacks and setup failures do not deadlock or expose lost rows",
          "[api][group_commit]") {
	class CheckpointCallbackProbe : public ExtensionCallback {
	public:
		void OnConnectionOpened(ClientContext &context) override {
			if (context.GetConnectionType() != ConnectionType::INTERNAL) {
				return;
			}
			if (fail_open.exchange(false)) {
				if (query_con) {
					query_con->Query("SELECT nextval('survive_seq')");
				}
				throw IOException("injected failure opening the checkpoint connection");
			}
			if (write_on_open.exchange(false) && query_con) {
				write_open_ok = !query_con->Query("INSERT INTO close_log VALUES (10)")->HasError();
			}
			if (query_on_callbacks && query_con) {
				auto res = query_con->Query("SELECT count(*) FROM t");
				if (!res->HasError()) {
					opened_count = res->Collection().GetValue(0, 0).GetValue<idx_t>();
				}
			}
		}
		void OnConnectionUnregistered(ClientContext &context) override {
			if (context.GetConnectionType() != ConnectionType::INTERNAL) {
				return;
			}
			if (write_on_close.exchange(false)) {
				Connection write_con(*context.db);
				write_close_ok = !write_con.Query("INSERT INTO close_log VALUES (1)")->HasError();
			}
			if (query_on_callbacks && query_con) {
				auto res = query_con->Query("SELECT count(*) FROM t");
				if (!res->HasError()) {
					unregistered_count = res->Collection().GetValue(0, 0).GetValue<idx_t>();
				}
			}
		}
		std::atomic<bool> fail_open {false};
		std::atomic<bool> query_on_callbacks {false};
		std::atomic<bool> write_on_open {false};
		std::atomic<bool> write_open_ok {false};
		std::atomic<bool> write_on_close {false};
		std::atomic<bool> write_close_ok {false};
		Connection *query_con = nullptr;
		std::atomic<idx_t> opened_count {0};
		std::atomic<idx_t> unregistered_count {0};
	};

	auto path = TestCreatePath("skip_wal_internal_conn_callbacks.db");
	DeleteDatabase(path);

	{
		auto callback = make_shared_ptr<CheckpointCallbackProbe>();
		DBConfig config;
		ExtensionCallback::Register(config, callback);
		DuckDB db(path, &config);
		Connection con(db);
		Connection cb_con(db);
		callback->query_con = &cb_con;

		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (42)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(con.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(con.Query("SET auto_checkpoint_skip_wal_threshold=1024"));

		// 1) Failure opening the pre-opened internal checkpoint connection falls back to writing the WAL so both
		// a direct commit and commits that never skip the WAL (held reader / UPDATE) succeed and survive WAL replay.
		REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE survive_seq"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		callback->fail_open = true;
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT 1 FROM range(5000)"));
		REQUIRE(ScalarValue(cb_con, "SELECT count(*) FROM t") == 5001);
		REQUIRE(ScalarValue(cb_con, "SELECT currval('survive_seq')") == 1);
		Connection open_reader(db);
		REQUIRE_NO_FAIL(open_reader.Query("BEGIN"));
		REQUIRE(ScalarValue(open_reader, "SELECT count(*) FROM t") == 5001);
		callback->fail_open = true;
		REQUIRE_NO_FAIL(con.Query("UPDATE t SET i = 2 WHERE i = 1"));
		REQUIRE(!callback->fail_open);
		REQUIRE(ScalarValue(cb_con, "SELECT currval('survive_seq')") == 2);
		REQUIRE_NO_FAIL(open_reader.Query("COMMIT"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE i = 2"));
	}

	{
		auto callback = make_shared_ptr<CheckpointCallbackProbe>();
		DBConfig config;
		ExtensionCallback::Register(config, callback);
		DuckDB reopened(path, &config);
		Connection con(reopened);
		Connection cb_con(reopened);
		callback->query_con = &cb_con;

		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE(ScalarValue(con, "SELECT count(*) FROM t") == 1);
		REQUIRE(ScalarValue(con, "SELECT nextval('survive_seq')") == 3);

		// 2) Internal connection callbacks querying the database during open & close finish without self-blocking
		REQUIRE_NO_FAIL(con.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(con.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		callback->query_on_callbacks = true;
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT 1 FROM range(5000)"));
		callback->query_on_callbacks = false;
		REQUIRE(callback->opened_count.load() == 1);
		REQUIRE(callback->unregistered_count.load() == 5001);

		// 3) Both OnConnectionOpened and OnConnectionUnregistered run outside transaction/checkpoint/commit locks so
		// writing callbacks finish without self-blocking on both WAL fallback and WAL-skipping commits.
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE close_log(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		Connection held_reader(reopened);
		REQUIRE_NO_FAIL(held_reader.Query("BEGIN"));
		REQUIRE(ScalarValue(held_reader, "SELECT count(*) FROM t") == 5001);
		callback->write_on_open = true;
		callback->write_on_close = true;
		REQUIRE_NO_FAIL(con.Query("UPDATE t SET i = i + 1"));
		REQUIRE(callback->write_open_ok.load());
		REQUIRE(callback->write_close_ok.load());
		REQUIRE_NO_FAIL(held_reader.Query("COMMIT"));
		REQUIRE(ScalarValue(con, "SELECT count(*) FROM close_log") == 2);

		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		callback->write_on_open = true;
		callback->write_open_ok = false;
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT 1 FROM range(5000)"));
		REQUIRE(callback->write_open_ok.load());
		REQUIRE(ScalarValue(con, "SELECT count(*) FROM close_log") == 3);
	}

	{
		DuckDB reopened(path);
		Connection verify(reopened);
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM t") == 10001);
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM close_log") == 3);
		REQUIRE(ScalarValue(verify, "SELECT nextval('survive_seq')") == 4);
	}
	DeleteDatabase(path);

	// 4) Throwing log sink on the Commit log entry after publication is ignored so neither a WAL-skipping commit
	// (which proceeds to checkpoint) nor a group-committed WAL transaction (which proceeds to sync) fails or hangs.
	class ThrowOnCommitLogSink : public LogSink {
	public:
		void WriteLogEntry(timestamp_t, LogLevel, const string &log_type, const string &log_message,
		                   const RegisteredLoggingContext &) override {
			if (log_type == "Transaction" && StringUtil::Contains(log_message, "skip_wal_commit_log_fail") &&
			    StringUtil::Contains(log_message, "Commit") && armed.exchange(false)) {
				throw IOException("injected log sink failure on commit");
			}
		}
		void WriteLogEntries(DataChunk &, const RegisteredLoggingContext &) override {
		}
		void Flush(LoggingTargetTable) override {
		}
		void FlushAll() override {
		}
		bool IsEnabled(LoggingTargetTable table) override {
			return table == LoggingTargetTable::ALL_LOGS;
		}
		const string GetSinkName() override {
			return "throw_on_commit_log_sink";
		}
		std::atomic<bool> armed {false};
	};

	auto log_path = TestCreatePath("skip_wal_commit_log_fail.db");
	DeleteDatabase(log_path);
	{
		DuckDB log_db(log_path);
		shared_ptr<LogSink> sink_ptr = make_shared_ptr<ThrowOnCommitLogSink>();
		auto *throw_sink = static_cast<ThrowOnCommitLogSink *>(sink_ptr.get());
		REQUIRE(log_db.instance->GetLogManager().RegisterLogSink("throw_on_commit_log_sink", sink_ptr));

		Connection con1(log_db);
		Connection con2(log_db);
		Connection con3(log_db);
		REQUIRE_NO_FAIL(con1.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con1.Query("CREATE TABLE t(i INTEGER)"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO t VALUES (-1)"));
		REQUIRE_NO_FAIL(con1.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(con1.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(con1.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(con1.Query("SET enable_logging=true"));
		REQUIRE_NO_FAIL(con1.Query("SET logging_sink='throw_on_commit_log_sink'"));
		REQUIRE_NO_FAIL(con1.Query("SET logging_level='debug'"));

		// 4a) WAL-skipping commit ignores the log sink throw, checkpoints normally, and survives reopen.
		throw_sink->armed = true;
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO t SELECT range FROM range(5000)"));
		REQUIRE(ScalarValue(con3, "SELECT count(*) FROM t") == 5001);

		// 4b) Group-committed WAL write with an open reader also ignores the log sink throw and never hangs CHECKPOINT.
		REQUIRE_NO_FAIL(con1.Query("SET checkpoint_threshold='1TB'"));
		REQUIRE_NO_FAIL(con3.Query("BEGIN"));
		REQUIRE(ScalarValue(con3, "SELECT count(*) FROM t") == 5001);
		throw_sink->armed = true;
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO t VALUES (99)"));
		REQUIRE_NO_FAIL(con3.Query("COMMIT"));
		REQUIRE_NO_FAIL(con1.Query("CHECKPOINT"));
	}
	{
		DuckDB reopened(log_path);
		Connection verify(reopened);
		REQUIRE(ScalarValue(verify, "SELECT count(*) FROM t") == 5002);
	}
	DeleteDatabase(log_path);

	// 5) Successful commits never drain other connections' pending external-resource teardowns (neither under an
	// in-memory auto-checkpoint nor while another connection's FORCE CHECKPOINT waits for this transaction).
	{
		DuckDB mem_db(nullptr);
		Connection mem_con(mem_db);
		REQUIRE_NO_FAIL(mem_con.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(mem_con.Query("CREATE TABLE t AS SELECT range AS i FROM range(500000)"));
		REQUIRE_NO_FAIL(mem_con.Query("CREATE SEQUENCE destroy_seq"));
		REQUIRE_NO_FAIL(mem_con.Query("CREATE MACRO r_destroy(h) AS TABLE SELECT nextval('destroy_seq') AS status"));
		DatabaseManager::Get(*mem_db.instance)
		    .AddPendingTeardown(
		        make_uniq<ResourceDeleter>(*mem_db.instance, "r_destroy", Value::INTEGER(1), "memory_db", "r"));
		REQUIRE_NO_FAIL(mem_con.Query("DELETE FROM t"));
		REQUIRE(ScalarValue(mem_con, "SELECT count(*) FROM t") == 0);
		REQUIRE_FAIL(mem_con.Query("SELECT currval('destroy_seq')"));
		DatabaseManager::Get(*mem_db.instance).DrainPendingTeardowns();
		REQUIRE(ScalarValue(mem_con, "SELECT currval('destroy_seq')") == 1);
	}
	auto force_path = TestCreatePath("skip_wal_force_checkpoint_teardown.db");
	DeleteDatabase(force_path);
	{
		DuckDB force_db(force_path);
		Connection con(force_db), other(force_db);
		REQUIRE_NO_FAIL(con.Query("SET checkpoint_threshold='1KB'"));
		REQUIRE_NO_FAIL(con.Query("SET auto_checkpoint_skip_wal_threshold=1024"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT range AS i FROM range(50000)"));
		REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE force_destroy_seq"));
		REQUIRE_NO_FAIL(con.Query("CREATE MACRO r_destroy(h) AS TABLE SELECT nextval('force_destroy_seq') AS status"));
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("UPDATE t SET i = i + 1"));
		unique_ptr<QueryResult> ckpt_res;
		std::thread ckpt_thread([&]() { ckpt_res = other.Query("FORCE CHECKPOINT"); });
		std::this_thread::sleep_for(std::chrono::milliseconds(150));
		DatabaseManager::Get(*force_db.instance)
		    .AddPendingTeardown(
		        make_uniq<ResourceDeleter>(*force_db.instance, "r_destroy", Value::INTEGER(1), "memory_db", "r"));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		ckpt_thread.join();
		REQUIRE_NO_FAIL(std::move(ckpt_res));
		REQUIRE_FAIL(con.Query("SELECT currval('force_destroy_seq')"));
		DatabaseManager::Get(*force_db.instance).DrainPendingTeardowns();
		REQUIRE(ScalarValue(con, "SELECT currval('force_destroy_seq')") == 1);
	}
	DeleteDatabase(force_path);

	// 6) A leftover Interrupt() flag on an open transaction does not abort non-query transaction starters
	// (Appender / TableInfo) when no WAL-skipping checkpoint stall is active.
	auto intr_path = TestCreatePath("skip_wal_leftover_interrupt.db");
	DeleteDatabase(intr_path);
	{
		DuckDB intr_db(intr_path);
		Connection intr_con(intr_db);
		REQUIRE_NO_FAIL(intr_con.Query("CREATE TABLE t (i INTEGER)"));
		REQUIRE_NO_FAIL(intr_con.Query("BEGIN"));
		intr_con.Interrupt();
		REQUIRE(intr_con.TableInfo("t") != nullptr);
		Appender appender(intr_con, "t");
		appender.AppendRow(7);
		appender.Close();
		REQUIRE_NO_FAIL(intr_con.Query("COMMIT"));
		REQUIRE(ScalarValue(intr_con, "SELECT count(*) FROM t") == 1);
	}
	DeleteDatabase(intr_path);
}
