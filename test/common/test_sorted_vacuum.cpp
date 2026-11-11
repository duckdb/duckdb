#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/storage/sorted/sort_metadata.hpp"
#include "duckdb/storage/sorted/sort_observation.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/storage/sorted/vacuum_sort.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

#include <chrono>
#include <future>
#include <thread>

namespace duckdb {

namespace {

class GatedSortProgress : public ClientContextState {
public:
	GatedSortProgress(shared_ptr<ClientContextState> original_p, std::promise<void> &entered_p,
	                  std::shared_future<void> release_p)
	    : original(std::move(original_p)), entered(entered_p), release(std::move(release_p)) {
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		entered.set_value();
		release.wait();
		original->TransactionCommit(transaction, context);
	}

	void TransactionRollback(MetaTransaction &transaction, ClientContext &context,
	                         optional_ptr<ErrorData> error) override {
		original->TransactionRollback(transaction, context, error);
	}

private:
	shared_ptr<ClientContextState> original;
	std::promise<void> &entered;
	std::shared_future<void> release;
};

} // namespace

TEST_CASE("Sort fingerprint handles retain their database through detach", "[storage][sorted_vacuum]") {
	auto path = TestCreatePath("sorted_fingerprint_detach.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET enable_vacuum_sort=false; SET checkpoint_threshold='1TB'; ATTACH '" + path +
	                          "' AS s (STORAGE_VERSION 'v2.0.0'); USE s; CREATE TABLE t(k INTEGER); "
	                          "INSERT INTO t SELECT 4095-i FROM range(4096) r(i); ALTER TABLE t SET SORTED BY(k)"));
	unique_ptr<SortFingerprintState> fingerprints;
	weak_ptr<AttachedDatabase> database;
	string expected;
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		database = table.catalog.GetAttached().shared_from_this();
		fingerprints = make_uniq<SortFingerprintState>(table.catalog.GetAttached());
		auto lock = table.GetStorage().TryLockSortLayout();
		REQUIRE(lock.owns_lock());
		for (auto &node : table.GetStorage().GetRowGroupCollection()->GetRowGroups()->SegmentNodes()) {
			expected = fingerprints->Fingerprint(*con.context, node.GetNode(), node.GetRowStart(), {0});
			REQUIRE(SortFingerprintState::IsCurrent(expected));
			break;
		}
	});
	REQUIRE_FALSE(expected.empty());
	REQUIRE_NO_FAIL(con.Query("USE memory; DETACH s"));
	REQUIRE_FALSE(database.expired());
	fingerprints.reset();
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s; USE s"));
	auto current = con.Query("SELECT layout_fingerprint,valid_row_groups,ordered_rows FROM __duckdb_sort.groups "
	                         "JOIN duckdb_sort_layout('t') USING(rule_id,rule_version)");
	REQUIRE(CHECK_COLUMN(current, 0, {expected}));
	REQUIRE(CHECK_COLUMN(current, 1, {1}));
	REQUIRE(CHECK_COLUMN(current, 2, {4096}));
}

TEST_CASE("Aborted full sorting recovers through native checkpoint and WAL records", "[storage][sorted_vacuum]") {
	auto path = TestCreatePath("sorted_vacuum_abort.db");
	DeleteDatabase(path);
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; "
		                          "SET enable_sorted_write=false"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT 16383-i k,'v-'||i s FROM range(16384) t(i)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT; SET debug_checkpoint_abort='before_header'"));
		REQUIRE_FAIL(con.Query("ALTER TABLE t SET SORTED BY(k)"));
	}
	{
		DuckDB db(path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'"));
		auto result = con.Query("SELECT count(*),count_if(k!=16383-rowid OR s!='v-'||rowid) FROM t");
		REQUIRE(CHECK_COLUMN(result, 0, {16384}));
		REQUIRE(CHECK_COLUMN(result, 1, {0}));
		result = con.Query("SELECT count(*) FROM duckdb_schemas() WHERE schema_name='__duckdb_sort'");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
		REQUIRE_NO_FAIL(con.Query("SET debug_verify_blocks=true; ALTER TABLE t SET SORTED BY(k); CHECKPOINT"));
		result = con.Query("SELECT count(*),count_if(k!=rowid OR s!='v-'||(16383-k)) FROM t");
		REQUIRE(CHECK_COLUMN(result, 0, {16384}));
		REQUIRE(CHECK_COLUMN(result, 1, {0}));
	}
}

TEST_CASE("Sorted publication rejects late readers and excludes new transactions", "[storage][sorted_vacuum]") {
	auto path = TestCreatePath("sorted_vacuum_admission.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	Connection checkpoint(db);
	Connection late_reader(db);
	Connection new_reader(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT 4095-i k FROM range(4096) t(i)"));
	int64_t live_rows = 4096;
	SECTION("nonempty input") {
	}
	SECTION("empty input") {
		REQUIRE_NO_FAIL(con.Query("DROP TABLE t; CREATE TABLE t(k BIGINT)"));
		live_rows = 0;
	}
	SECTION("all rows deleted") {
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT; DELETE FROM t"));
		live_rows = 0;
	}
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		auto keys = BindSortKeySQL(*con.context, table.GetColumns(), {"k"});
		VacuumSortRequest request(table, std::move(keys.orders));
		request.Prepare(*con.context);
		REQUIRE_FALSE(request.Completed());

		checkpoint.BeginTransaction();
		checkpoint.context->RunFunctionInTransaction(
		    [&]() { DuckTransaction::Get(*checkpoint.context, table.catalog); });
		late_reader.BeginTransaction();
		auto result = late_reader.Query("SELECT count(*) FROM t");
		REQUIRE(CHECK_COLUMN(result, 0, {live_rows}));
		{
			auto rejected = request.TryAdmitRewrite(*con.context, *checkpoint.context);
			REQUIRE_FALSE(rejected.owns_lock());
			REQUIRE_FALSE(request.CanRewrite());
			REQUIRE_FALSE(request.Completed());
		}
		result = late_reader.Query("SELECT count(*) FROM t");
		REQUIRE(CHECK_COLUMN(result, 0, {live_rows}));
		late_reader.Rollback();

		new_reader.BeginTransaction();
		new_reader.context->transaction.SetReadOnly();
		REQUIRE_FALSE(Transaction::TryGet(*new_reader.context, table.catalog.GetAttached()));
		auto &transaction = DuckTransaction::Get(*con.context, table.catalog);
		auto &checkpoint_transaction = DuckTransaction::Get(*checkpoint.context, table.catalog);
		auto publication = transaction.GetTransactionManager().TryLockForSort(transaction, checkpoint_transaction);
		REQUIRE(publication.owns_lock());
		std::promise<void> entering;
		auto entered = entering.get_future();
		std::promise<void> completion;
		auto finished = completion.get_future();
		string error;
		std::thread reader([&]() {
			try {
				new_reader.context->RunFunctionInTransaction([&]() {
					entering.set_value();
					DuckTransaction::Get(*new_reader.context, table.catalog);
				});
			} catch (std::exception &ex) {
				error = ex.what();
			}
			completion.set_value();
		});
		auto entered_ready = entered.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
		auto blocked = entered_ready && finished.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout;
		publication.unlock();
		reader.join();
		new_reader.Rollback();
		checkpoint.Rollback();
		INFO(error);
		REQUIRE(error.empty());
		REQUIRE(entered_ready);
		REQUIRE(blocked);
	});
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE t SET SORTED BY(k)"));
	auto result = con.Query("SELECT count(*) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {live_rows}));
}

TEST_CASE("Late sort observations preserve recent results across wall-clock changes",
          "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_observation_order.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; CREATE TABLE t(k INTEGER) SORTED BY(k)"));
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		auto rule = *SortMetadata::GetRule(*con.context, table);
		SortTableMetrics first;
		first.attempt_start = 100;
		first.last_attempt = timestamp_t(2);
		first.explicit_sorts = 1;
		first.rows_rewritten = 2;
		first.status = "COMPLETED";
		SortObservation::RecordTable(table, rule, first);

		SortTableMetrics failure;
		failure.attempt_start = 200;
		failure.last_attempt = timestamp_t(1);
		failure.status = "ERROR";
		failure.last_error = "commit failed";
		SortObservation::RecordTable(table, rule, failure);
		auto current = SortObservation::ReadTable(table.catalog.GetAttached(), rule);
		REQUIRE(current.status == "ERROR");
		REQUIRE(current.last_attempt == timestamp_t(1));
		REQUIRE(current.explicit_sorts == 1);

		first.attempt_start = 150;
		first.last_attempt = timestamp_t(3);
		SortObservation::RecordTable(table, rule, first);
		current = SortObservation::ReadTable(table.catalog.GetAttached(), rule);
		REQUIRE(current.status == "ERROR");
		REQUIRE(current.last_error == "commit failed");
		REQUIRE(current.last_attempt == timestamp_t(1));
		REQUIRE(current.explicit_sorts == 2);
		REQUIRE(current.rows_rewritten == 4);

		auto &database = table.catalog.GetAttached();
		SortObservation::ProgressError(database, rule, first.attempt_start, "old progress failure");
		REQUIRE(SortObservation::ReadTable(database, rule).last_error == "commit failed");
		SortObservation::ProgressError(database, rule, failure.attempt_start, "current progress failure");
		current = SortObservation::ReadTable(database, rule);
		REQUIRE(current.status == "PROGRESS_ERROR");
		REQUIRE(current.last_error == "current progress failure");
		REQUIRE(current.last_attempt == timestamp_t(1));
		REQUIRE(current.explicit_sorts == 2);
		REQUIRE(current.rows_rewritten == 4);

		auto other_rule = rule;
		other_rule.version++;
		SortObservation::ProgressError(database, other_rule, failure.attempt_start, "other version failure");
		other_rule = rule;
		other_rule.id = UUIDv4::GenerateRandomUUID();
		SortObservation::ProgressError(database, other_rule, failure.attempt_start, "other rule failure");
		REQUIRE(SortObservation::ReadTable(database, rule).last_error == "current progress failure");
	});
}

TEST_CASE("Delayed progress callbacks only change the originating sort attempt", "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_late_progress.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection owner(db), newer(db);
	REQUIRE_NO_FAIL(owner.Query("SET threads=2; SET checkpoint_threshold='1TB'; SET enable_sorted_write=false; "
	                            "ATTACH '" +
	                            path +
	                            "' AS s (ROW_GROUP_SIZE 2048, STORAGE_VERSION 'v2.0.0'); USE s; "
	                            "CREATE TABLE t(k INTEGER) SORTED BY(k); "
	                            "INSERT INTO t SELECT 1 FROM range(4096); BEGIN; CHECKPOINT"));
	string newer_sort;
	SECTION("the originating attempt still reports progress failures") {
	}
	SECTION("newer success on the same rule") {
		newer_sort = "ALTER TABLE s.t SET SORTED BY(k)";
	}
	SECTION("newer success changes the rule version") {
		newer_sort = "ALTER TABLE s.t SET SORTED BY(CAST(k AS BIGINT))";
	}
	SECTION("newer success replaces the rule identity") {
		newer_sort = "ALTER TABLE s.t RESET SORTED BY; ALTER TABLE s.t SET SORTED BY(k)";
	}
	auto original = owner.context->GetContext().GetRegisteredState().Get<ClientContextState>("duckdb_sort_maintenance");
	REQUIRE(original);
	std::promise<void> entered, release;
	auto ready = entered.get_future();
	auto gate = make_shared_ptr<GatedSortProgress>(original, entered, release.get_future().share());
	owner.context->GetContext().GetRegisteredState().Remove("duckdb_sort_maintenance");
	owner.context->GetContext().GetRegisteredState().Insert("duckdb_sort_maintenance", gate);
	unique_ptr<QueryResult> committed;
	unique_ptr<QueryResult> before;
	const string status_query = "SELECT status,last_attempt,explicit_sorts,vacuum_tasks,rows_rewritten,last_error "
	                            "FROM s.__duckdb_sort.rules JOIN duckdb_sort_status() USING (rule_id,rule_version) "
	                            "WHERE database_name='s' AND table_name='t'";
	std::thread callback([&]() { committed = owner.Query("COMMIT"); });
	try {
		REQUIRE(ready.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
		if (!newer_sort.empty()) {
			REQUIRE_NO_FAIL(newer.Query(newer_sort));
		}
		before = newer.Query(status_query);
		REQUIRE(CHECK_COLUMN(before, 0, {"COMPLETED"}));
		REQUIRE_NO_FAIL(newer.Query("SET debug_force_commit_failure=true"));
	} catch (...) {
		release.set_value();
		callback.join();
		throw;
	}
	release.set_value();
	callback.join();
	REQUIRE_NO_FAIL(newer.Query("SET debug_force_commit_failure=false"));
	REQUIRE_NO_FAIL(*committed);
	auto after = newer.Query(status_query);
	REQUIRE_NO_FAIL(*after);
	REQUIRE(after->RowCount() == 1);
	REQUIRE(after->Collection().GetValue(0, 0).ToString() == (newer_sort.empty() ? "PROGRESS_ERROR" : "COMPLETED"));
	for (idx_t column = 1; column <= 4; column++) {
		REQUIRE(after->Collection().GetValue(column, 0) == before->Collection().GetValue(column, 0));
	}
	if (newer_sort.empty()) {
		REQUIRE(after->Collection().GetValue(5, 0).ToString().find("Forced commit failure") != string::npos);
	} else {
		REQUIRE(after->Collection().GetValue(5, 0).IsNull());
	}
	auto result = newer.Query("SELECT count(*),count_if(k!=1) FROM s.t");
	REQUIRE(CHECK_COLUMN(result, 0, {4096}));
	REQUIRE(CHECK_COLUMN(result, 1, {0}));
}

TEST_CASE("Explicit sort requests measure transaction admission waits", "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_explicit_wait.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db), checkpoint(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; CREATE TABLE t(k INTEGER); "
	                          "INSERT INTO t VALUES(2),(1)"));
	bool publication = false;
	SECTION("prepare admission") {
	}
	SECTION("publication admission") {
		publication = true;
	}
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		auto keys = BindSortKeySQL(*con.context, table.GetColumns(), {"k"});
		VacuumSortRequest request(table, std::move(keys.orders));
		optional_ptr<DuckTransaction> checkpoint_transaction;
		if (publication) {
			request.Prepare(*con.context);
			checkpoint.BeginTransaction();
			checkpoint.context->RunFunctionInTransaction(
			    [&]() { checkpoint_transaction = DuckTransaction::Get(*checkpoint.context, table.catalog); });
		}
		auto &transaction = DuckTransaction::Get(*con.context, table.catalog);
		auto blocker = transaction.GetTransactionManager().TryLockForSort(transaction, checkpoint_transaction);
		REQUIRE(blocker.owns_lock());
		std::promise<void> entered, completed;
		auto ready = entered.get_future();
		auto finished = completed.get_future();
		string error;
		bool admitted = false;
		std::thread sorting([&]() {
			try {
				entered.set_value();
				if (publication) {
					auto guard = request.TryAdmitRewrite(*con.context, *checkpoint.context);
					admitted = guard.owns_lock();
				} else {
					request.Prepare(*con.context);
					admitted = true;
				}
			} catch (std::exception &ex) {
				error = ex.what();
			}
			completed.set_value();
		});
		auto started = ready.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
		auto blocked = started && finished.wait_for(std::chrono::milliseconds(40)) == std::future_status::timeout;
		blocker.unlock();
		sorting.join();
		if (publication) {
			checkpoint.Rollback();
		}
		INFO(error);
		REQUIRE(error.empty());
		REQUIRE(admitted);
		REQUIRE(blocked);
		REQUIRE(request.WaitTime() >= 20000);
	});
}

TEST_CASE("Explicit sort observations wait for the rule transaction outcome", "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_observation_commit.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; SET enable_sorted_write=false; "
	                          "SET enable_vacuum_sort=false; CREATE TABLE t(k INTEGER,v INTEGER) SORTED BY(k); "
	                          "INSERT INTO t VALUES(2,1),(1,2); ALTER TABLE t SET SORTED BY(k)"));
	bool fail_commit = false;
	SECTION("successful rule change") {
	}
	SECTION("failed rule change") {
		fail_commit = true;
		REQUIRE_NO_FAIL(con.Query("SET debug_force_commit_failure=true"));
	}
	shared_ptr<AttachedDatabase> database;
	TableSortRule previous;
	TableSortRule current;
	string error;
	try {
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
			database = table.catalog.GetAttached().shared_from_this();
			previous = *SortMetadata::GetRule(*con.context, table);
			ExecuteFullTableSort(*con.context, table, BindSortKeySQL(*con.context, table.GetColumns(), {"v"}));
			current = *SortMetadata::GetRule(*con.context, table);
			REQUIRE(current.version == previous.version + 1);
			auto before_commit = SortObservation::ReadTable(*database, previous);
			REQUIRE(before_commit.explicit_sorts == 1);
			REQUIRE(before_commit.rows_rewritten == 2);
			REQUIRE(before_commit.status == "COMPLETED");
			REQUIRE(SortObservation::ReadTable(*database, current).explicit_sorts == 0);
		});
	} catch (std::exception &ex) {
		error = ex.what();
	}
	REQUIRE_NO_FAIL(con.Query("SET debug_force_commit_failure=false"));
	if (fail_commit) {
		REQUIRE(error.find("Forced commit failure") != string::npos);
		auto metrics = SortObservation::ReadTable(*database, previous);
		REQUIRE(metrics.explicit_sorts == 1);
		REQUIRE(metrics.rows_rewritten == 2);
		REQUIRE(metrics.status == "ERROR");
		REQUIRE(metrics.last_error.find("Forced commit failure") != string::npos);
	} else {
		REQUIRE(error.empty());
		auto metrics = SortObservation::ReadTable(*database, current);
		REQUIRE(metrics.explicit_sorts == 1);
		REQUIRE(metrics.rows_rewritten == 2);
		REQUIRE(metrics.status == "COMPLETED");
	}
}

TEST_CASE("Durable explicit sorts retain success when the following autocheckpoint fails",
          "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_observation_autocheckpoint.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	Connection control(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; SET enable_sorted_write=false; "
	                          "SET enable_vacuum_sort=false; ATTACH '" +
	                          path + "' AS s"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.t(k INTEGER,v INTEGER) SORTED BY(k); "
	                          "INSERT INTO s.t VALUES(2,1),(1,2); ALTER TABLE s.t SET SORTED BY(k)"));
	bool change_rule = false;
	SECTION("same rule") {
	}
	SECTION("new rule") {
		change_rule = true;
	}
	REQUIRE_NO_FAIL(con.Query("SET auto_checkpoint_skip_wal_threshold=9999999999"));
	shared_ptr<AttachedDatabase> database;
	TableSortRule committed_rule;
	string error;
	try {
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<DuckTableEntry>(
			    *con.context, QualifiedName(Identifier("s"), Identifier("main"), Identifier("t")));
			database = table.catalog.GetAttached().shared_from_this();
			ExecuteFullTableSort(*con.context, table,
			                     BindSortKeySQL(*con.context, table.GetColumns(), {change_rule ? "v" : "k"}));
			committed_rule = *SortMetadata::GetRule(*con.context, table);
			REQUIRE_NO_FAIL(control.Query("SET checkpoint_threshold='1B'; "
			                              "SET debug_checkpoint_abort='before_header_non_fatal'"));
		});
	} catch (std::exception &ex) {
		error = ex.what();
	}
	REQUIRE_NO_FAIL(control.Query("SET debug_checkpoint_abort='none'; SET checkpoint_threshold='1TB'"));
	INFO(error);
	REQUIRE(error.find("Transaction COMMIT succeeded and is durable") != string::npos);
	auto metrics = SortObservation::ReadTable(*database, committed_rule);
	REQUIRE(metrics.explicit_sorts == (change_rule ? 1 : 2));
	REQUIRE(metrics.rows_rewritten == (change_rule ? 2 : 4));
	REQUIRE(metrics.status != "ERROR");
	REQUIRE(SortObservation::ReadCheckpoint(*database).failed_checkpoints == 1);
	database.reset();
	REQUIRE_NO_FAIL(con.Query("DETACH s; ATTACH '" + path + "' AS s"));
	auto result = con.Query("SELECT k,v FROM s.t ORDER BY k");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	REQUIRE(CHECK_COLUMN(result, 1, {2, 1}));
	result = con.Query(string("SELECT rule_version,sort_keys=") + (change_rule ? "['v']" : "['k']") +
	                   " FROM s.__duckdb_sort.rules WHERE table_name='t'");
	REQUIRE(CHECK_COLUMN(result, 0, {change_rule ? 2 : 1}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BOOLEAN(true)}));
}

TEST_CASE("Sorted native ART remapping survives checkpoint failure and reopen", "[storage][sorted_vacuum_art]") {
	auto path = TestCreatePath("sorted_vacuum_art_abort.db");
	DeleteDatabase(path);
	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; "
		                          "SET enable_sorted_write=false"));
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(id BIGINT PRIMARY KEY,k BIGINT,s VARCHAR) SORTED BY(k)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT i,8191-i,'v-'||i FROM range(8192) t(i)"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE INDEX text_idx ON t(s); CHECKPOINT; SET debug_checkpoint_abort='before_header'"));
		REQUIRE_FAIL(con.Query("ALTER TABLE t SET SORTED BY(k)"));
	}
	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET debug_verify_blocks=true"));
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
		auto result = con.Query("SELECT k,s FROM t WHERE id=8191");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
		REQUIRE(CHECK_COLUMN(result, 1, {"v-8191"}));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE t SET SORTED BY(k); CHECKPOINT"));
		result = con.Query("SELECT count_if(k!=rowid OR k!=8191-id OR s!='v-'||id) FROM t");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
		result = con.Query("SELECT k,s FROM t WHERE id=8191");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
		REQUIRE(CHECK_COLUMN(result, 1, {"v-8191"}));
		auto plan = con.Query("EXPLAIN ANALYZE SELECT s FROM t WHERE id=8191");
		REQUIRE_NO_FAIL(*plan);
		bool index_scan = false;
		for (auto row : *plan) {
			index_scan = index_scan || row.GetValue<string>(1).find("Index Scan") != string::npos;
		}
		INFO(plan->ToString());
		REQUIRE(index_scan);
	}
}

TEST_CASE("Automatic sort progress does not recursively checkpoint and survives reopen",
          "[storage][sorted_vacuum_incremental]") {
	auto path = TestCreatePath("sorted_vacuum_autocommit.db");
	DeleteDatabase(path);
	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; "
		                          "SET enable_sorted_write=false"));
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(k BIGINT) SORTED BY(k); CHECKPOINT; SET checkpoint_threshold='1B'"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT 8191-i FROM range(8192) t(i)"));
		auto result = con.Query("SELECT count_if(k!=rowid) FROM t");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
		result = con.Query("SELECT count(*),count(DISTINCT run_id) FROM __duckdb_sort.groups");
		REQUIRE(CHECK_COLUMN(result, 0, {4}));
		REQUIRE(CHECK_COLUMN(result, 1, {1}));
	}
	{
		DuckDB db(path);
		Connection con(db);
		auto result = con.Query("SELECT count(*),sum(row_count) FROM __duckdb_sort.groups");
		REQUIRE(CHECK_COLUMN(result, 0, {4}));
		REQUIRE(CHECK_COLUMN(result, 1, {8192}));
	}
}

TEST_CASE("Incremental sorting preserves active readers and registers progress only after commit",
          "[storage][sorted_vacuum_incremental]") {
	auto path = TestCreatePath("sorted_vacuum_reader_progress.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	Connection reader(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; "
	                          "SET enable_sorted_write=false"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(k BIGINT) SORTED BY(k); CREATE TABLE touch(i INTEGER); "
	                          "INSERT INTO t SELECT 8191-i FROM range(8192) t(i)"));
	REQUIRE_NO_FAIL(reader.Query("BEGIN; SELECT * FROM s.t WHERE rowid=0"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	auto result = reader.Query("SELECT k FROM s.t WHERE rowid=0");
	REQUIRE(CHECK_COLUMN(result, 0, {8191}));
	result = con.Query("SELECT count(*) FROM __duckdb_sort.groups");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	reader.Rollback();
	REQUIRE_NO_FAIL(con.Query("INSERT INTO touch VALUES(1); BEGIN; CHECKPOINT"));
	result = con.Query("SELECT count(*) FROM __duckdb_sort.groups");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	con.Rollback();
	result = con.Query("SELECT count(*),count_if(k!=rowid) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {8192}));
	REQUIRE(CHECK_COLUMN(result, 1, {0}));
	result = con.Query("SELECT count(*) FROM __duckdb_sort.groups");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO touch VALUES(2); CHECKPOINT"));
	result = con.Query("SELECT count(*) FROM __duckdb_sort.groups");
	REQUIRE(CHECK_COLUMN(result, 0, {4}));
}

TEST_CASE("Incremental ART sorting recovers before and after checkpoint header publication",
          "[storage][sorted_vacuum_incremental]") {
	for (const string phase : {"before_header", "before_truncate", "before_wal_finish"}) {
		auto path = TestCreatePath("sorted_vacuum_incremental_abort.db");
		DeleteDatabase(path);
		{
			DuckDB db(nullptr);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; "
			                          "SET enable_sorted_write=false; SET max_vacuum_tasks=0"));
			REQUIRE_NO_FAIL(
			    con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
			REQUIRE_NO_FAIL(con.Query(
			    "CREATE TABLE t(id BIGINT PRIMARY KEY,k BIGINT) SORTED BY(k); "
			    "CREATE TABLE touch(i INTEGER); INSERT INTO t SELECT i,8191-i FROM range(8192) t(i); CHECKPOINT"));
			REQUIRE_NO_FAIL(con.Query(
			    "INSERT INTO touch VALUES(1); SET max_vacuum_tasks=1; SET debug_checkpoint_abort='" + phase + "'"));
			REQUIRE_FAIL(con.Query("CHECKPOINT"));
		}
		{
			DuckDB db(nullptr);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; SET "
			                          "debug_verify_blocks=true"));
			REQUIRE_NO_FAIL(
			    con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
			auto result = con.Query("SELECT count(*),count_if(k!=8191-id) FROM t");
			REQUIRE(CHECK_COLUMN(result, 0, {8192}));
			REQUIRE(CHECK_COLUMN(result, 1, {0}));
			result = con.Query("SELECT k FROM t WHERE id=731");
			REQUIRE(CHECK_COLUMN(result, 0, {7460}));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO touch VALUES(2); CHECKPOINT"));
			result = con.Query("SELECT count_if(k!=rowid) FROM t");
			REQUIRE(CHECK_COLUMN(result, 0, {0}));
			auto plan = con.Query("EXPLAIN ANALYZE SELECT k FROM t WHERE id=731");
			REQUIRE_NO_FAIL(*plan);
			bool index_scan = false;
			for (auto row : *plan) {
				index_scan |= row.GetValue<string>(1).find("Index Scan") != string::npos;
			}
			REQUIRE(index_scan);
		}
	}
}

TEST_CASE("Sort observations distinguish full concurrent and failed checkpoints across connections",
          "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_checkpoint_metrics.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	Connection reader(db);
	Connection observer(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET memory_limit='128MB'; SET checkpoint_threshold='1TB'; "
	                          "SET enable_sorted_write=false"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS s (ROW_GROUP_SIZE 2048,STORAGE_VERSION 'v2.0.0'); USE s"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(k BIGINT) SORTED BY(k); CREATE TABLE touch(i INTEGER); "
	                          "INSERT INTO t SELECT 4095-i FROM range(4096) r(i); CHECKPOINT"));
	REQUIRE_NO_FAIL(reader.Query("BEGIN; SELECT count(*) FROM s.t"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT 8191-i FROM range(4096) r(i); CHECKPOINT"));
	auto result = observer.Query("SELECT full_checkpoints,concurrent_checkpoints,failed_checkpoints FROM "
	                             "duckdb_sort_checkpoint_stats() WHERE database_name='s'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));
	REQUIRE(CHECK_COLUMN(result, 2, {0}));
	result = observer.Query("SELECT last_skip_reason FROM s.__duckdb_sort.rules JOIN duckdb_sort_status() "
	                        "USING (rule_id,rule_version) WHERE database_name='s' AND table_name='t'");
	REQUIRE(CHECK_COLUMN(result, 0, {"CONCURRENT_CHECKPOINT"}));
	result = reader.Query("SELECT count(*) FROM s.t");
	REQUIRE(CHECK_COLUMN(result, 0, {4096}));
	reader.Rollback();
	REQUIRE_NO_FAIL(con.Query("INSERT INTO touch VALUES(1); CHECKPOINT"));
	result = observer.Query("SELECT vacuum_tasks,rows_rewritten,ordered_rows FROM duckdb_sort_layout('s.t') "
	                        "JOIN duckdb_sort_status() USING (database_name,rule_id,rule_version)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE(CHECK_COLUMN(result, 1, {12288}));
	REQUIRE(CHECK_COLUMN(result, 2, {8192}));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO touch VALUES(2); SET debug_checkpoint_abort='before_header'"));
	REQUIRE_FAIL(con.Query("CHECKPOINT"));
	result = observer.Query("SELECT full_checkpoints,concurrent_checkpoints,failed_checkpoints,last_error IS NOT NULL "
	                        "FROM duckdb_sort_checkpoint_stats() WHERE database_name='s'");
	REQUIRE(CHECK_COLUMN(result, 0, {3}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));
	REQUIRE(CHECK_COLUMN(result, 2, {1}));
	REQUIRE(CHECK_COLUMN(result, 3, {true}));
}

TEST_CASE("Checkpoint lock waits are counted only for executed attempts", "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_vacuum_checkpoint_wait.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db), checkpointer(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; ATTACH '" + path +
	                          "' AS s; CREATE TABLE s.t(i INTEGER); INSERT INTO s.t VALUES(1); CHECKPOINT s"));
	bool has_work = false;
	bool fail = false;
	SECTION("no work") {
	}
	SECTION("successful checkpoint") {
		has_work = true;
	}
	SECTION("failed checkpoint") {
		has_work = true;
		fail = true;
	}
	if (has_work) {
		REQUIRE_NO_FAIL(con.Query("INSERT INTO s.t VALUES(2)"));
	}
	if (fail) {
		REQUIRE_NO_FAIL(con.Query("SET debug_checkpoint_abort='before_header_non_fatal'"));
	}
	shared_ptr<AttachedDatabase> database;
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(
		    *con.context, QualifiedName(Identifier("s"), Identifier("main"), Identifier("t")));
		database = table.catalog.GetAttached().shared_from_this();
	});
	const string stats_query = "SELECT * FROM duckdb_sort_checkpoint_stats() WHERE database_name='s'";
	unique_ptr<QueryResult> idle_stats;
	if (!has_work) {
		idle_stats = con.Query(stats_query);
		REQUIRE_NO_FAIL(*idle_stats);
		REQUIRE(idle_stats->RowCount() == 1);
		REQUIRE_NO_FAIL(checkpointer.Query("CHECKPOINT s"));
	}
	auto before = SortObservation::ReadCheckpoint(*database);
	auto blocker = DuckTransactionManager::Get(*database).SharedCheckpointLock();
	std::promise<void> entered, completed;
	auto ready = entered.get_future();
	auto finished = completed.get_future();
	unique_ptr<QueryResult> result;
	std::thread checkpoint_thread([&]() {
		entered.set_value();
		result = checkpointer.Query("FORCE CHECKPOINT s");
		completed.set_value();
	});
	auto started = ready.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	auto blocked = started && finished.wait_for(std::chrono::milliseconds(40)) == std::future_status::timeout;
	blocker.reset();
	checkpoint_thread.join();
	REQUIRE_NO_FAIL(con.Query("SET debug_checkpoint_abort='none'"));
	REQUIRE(blocked);
	REQUIRE(result->HasError() == fail);
	auto after = SortObservation::ReadCheckpoint(*database);
	REQUIRE(after.full_checkpoints == before.full_checkpoints + idx_t(has_work));
	REQUIRE(after.failed_checkpoints == before.failed_checkpoints + idx_t(fail));
	if (has_work) {
		REQUIRE(after.wait_us >= before.wait_us + 20000);
	} else {
		auto after_idle = con.Query(stats_query);
		REQUIRE_NO_FAIL(*after_idle);
		REQUIRE(idle_stats->Equals(*after_idle));
	}
}

TEST_CASE("Sorted runtime status does not read metadata or acquire layout locks", "[storage][sorted_vacuum_status]") {
	auto path = TestCreatePath("sorted_status_content_reads.db");
	DeleteDatabase(path);
	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; SET enable_sorted_write=false; "
		                          "SET enable_vacuum_sort=false; ATTACH '" +
		                          path + "' AS s (ROW_GROUP_SIZE 2048, STORAGE_VERSION 'v2.0.0')"));
		for (idx_t i = 0; i < 8; i++) {
			auto table = "s.t_" + to_string(i);
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE " + table +
			                          " AS SELECT 2047-i k FROM range(2048) r(i); ALTER TABLE " + table +
			                          " SET SORTED BY(k)"));
		}
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT s"));
	}
	auto read_bytes = [&](const string &sql, idx_t expected_count, optional_idx expected_rows = optional_idx()) {
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET threads=2; ATTACH '" + path + "' AS s (READ_ONLY)"));
		auto result = con.Query(sql);
		REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(expected_count)}));
		if (expected_rows.IsValid()) {
			REQUIRE(CHECK_COLUMN(result, 1, {Value::BIGINT(expected_rows.GetIndex())}));
		}
		return con.context->GetLiveQueryMetrics().at("io.total_bytes_read").GetValue<idx_t>();
	};
	auto names = read_bytes("SELECT count(*) FROM s.__duckdb_sort.rules", 8);
	auto metrics = read_bytes("SELECT count(*),coalesce(sum(explicit_sorts),0) FROM duckdb_sort_status()", 0, 0);
	auto one = read_bytes("SELECT count(*),sum(ordered_rows) FROM duckdb_sort_layout('s.t_0')", 1, 2048);
	INFO("bytes: names=" << names << " metrics=" << metrics << " one=" << one);
	REQUIRE(metrics == 0);
	REQUIRE(one > names);
	REQUIRE(one > metrics);
	{
		DuckDB db(path);
		Connection owner(db), observer(db);
		owner.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<DuckTableEntry>(*owner.context, QualifiedName(Identifier("t_0")));
			unique_ptr<StorageLockKey> checkpoint_lock;
			unique_lock<mutex> table_lock;
			SECTION("table publication in progress") {
				table_lock = table.GetStorage().TryLockSortLayout();
				REQUIRE(table_lock.owns_lock());
			}
			SECTION("database checkpoint in progress") {
				checkpoint_lock = DuckTransactionManager::Get(table.catalog.GetAttached()).TryGetCheckpointLock();
				REQUIRE(checkpoint_lock);
			}
			auto result = observer.Query("SELECT count(*) FROM duckdb_sort_status()");
			REQUIRE(CHECK_COLUMN(result, 0, {0}));
			result = observer.Query("SELECT * FROM duckdb_sort_layout('t_0')");
			REQUIRE_FAIL(result);
			REQUIRE(result->GetError().find("TABLE_BUSY") != string::npos);
		});
	}
}

} // namespace duckdb
