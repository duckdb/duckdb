#include "catch.hpp"
#include "duckdb.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/transaction/local_storage.hpp"

#include <chrono>
#include <functional>
#include <future>

using namespace duckdb;

static string ShareTransaction(Connection &con) {
	auto result = con.Query("SELECT share_transaction()");
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).ToString();
}

static void RequireValue(Connection &con, const string &query, int64_t expected) {
	auto result = con.Query(query);
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(expected)}));
}

TEST_CASE("Test sharing a transaction between connections", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con1(db);
	Connection con2(db);
	Connection con3(db);
	REQUIRE_NO_FAIL(con1.Query("CREATE TABLE tbl(i INTEGER)"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (1)"));

	SECTION("local changes and temporary tables are shared, changes flow both ways") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (2)"));
		REQUIRE_NO_FAIL(con1.Query("CREATE TEMPORARY TABLE tmp(i INTEGER)"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tmp VALUES (10)"));
		auto share_id = ShareTransaction(con1);

		// not visible outside of the transaction
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
		REQUIRE_FAIL(con3.Query("SELECT * FROM tmp"));

		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		RequireValue(con2, "SELECT SUM(i) FROM tbl", 3);
		RequireValue(con2, "SELECT SUM(i) FROM tmp", 10);

		// changes by the second connection are visible to the first
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tbl VALUES (3)"));
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tmp VALUES (20)"));
		REQUIRE_NO_FAIL(con2.Query("CREATE TEMPORARY TABLE tmp2 AS SELECT 5 AS i"));
		RequireValue(con1, "SELECT SUM(i) FROM tbl", 6);
		RequireValue(con1, "SELECT SUM(i) FROM tmp", 30);
		RequireValue(con1, "SELECT SUM(i) FROM tmp2", 5);

		// the second connection commits: the transaction is still running for the first connection
		REQUIRE_NO_FAIL(con2.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
		RequireValue(con1, "SELECT SUM(i) FROM tbl", 6);
		REQUIRE_NO_FAIL(con2.Query("SELECT 42"));
		REQUIRE_FAIL(con2.Query("COMMIT"));

		// the last connection to commit commits the transaction
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 6);
		// the share_id is no longer valid
		REQUIRE_FAIL(con3.Query("JOIN TRANSACTION '" + share_id + "'"));
	}
	SECTION("the owner can commit before the joined connection") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (2)"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tbl VALUES (3)"));
		// the share_id can still be joined while a participant remains
		REQUIRE_NO_FAIL(con3.Query("JOIN TRANSACTION '" + share_id + "'"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 6);
		REQUIRE_NO_FAIL(con3.Query("COMMIT"));
		RequireValue(con2, "SELECT SUM(i) FROM tbl", 6);
		REQUIRE_NO_FAIL(con2.Query("COMMIT"));
		RequireValue(con1, "SELECT SUM(i) FROM tbl", 6);
	}
	SECTION("a rollback by any participant rolls the whole transaction back") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (2)"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tbl VALUES (3)"));
		REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));
		// the transaction is still running for the first connection
		RequireValue(con1, "SELECT SUM(i) FROM tbl", 6);
		// the last statement is a COMMIT, but the transaction is rolled back
		REQUIRE_FAIL(con1.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
		RequireValue(con1, "SELECT SUM(i) FROM tbl", 1);
	}
	SECTION("a rollback by the last participant after a commit rolls back") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (2)"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(con2.Query("COMMIT"));
		REQUIRE_NO_FAIL(con1.Query("ROLLBACK"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
	}
	SECTION("exporting the same transaction twice returns the same share_id") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		auto share_id = ShareTransaction(con1);
		REQUIRE(share_id == ShareTransaction(con1));
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
	}
	SECTION("the owner closing the connection counts as a rollback, the others keep working") {
		auto owner = make_uniq<Connection>(db);
		REQUIRE_NO_FAIL(owner->Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(owner->Query("INSERT INTO tbl VALUES (2)"));
		REQUIRE_NO_FAIL(owner->Query("CREATE TEMPORARY TABLE tmp AS SELECT 7 AS i"));
		auto share_id = ShareTransaction(*owner);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		owner.reset();
		RequireValue(con2, "SELECT SUM(i) FROM tbl", 3);
		RequireValue(con2, "SELECT SUM(i) FROM tmp", 7);
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tbl VALUES (3)"));
		REQUIRE_FAIL(con2.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
	}
	SECTION("a joined connection closing counts as a rollback") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (2)"));
		auto share_id = ShareTransaction(con1);
		auto joined = make_uniq<Connection>(db);
		REQUIRE_NO_FAIL(joined->Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(joined->Query("INSERT INTO tbl VALUES (3)"));
		joined.reset();
		RequireValue(con1, "SELECT SUM(i) FROM tbl", 6);
		REQUIRE_FAIL(con1.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 1);
	}
#ifndef DUCKDB_NO_THREADS
	SECTION("concurrent inserts into a shared transaction") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		static constexpr idx_t ROWS_PER_THREAD = 24;
		atomic<int64_t> failures {0};
		auto insert = [&](Connection &con, int64_t base) {
			for (idx_t i = 0; i < ROWS_PER_THREAD; i++) {
				auto result = con.Query("INSERT INTO tbl VALUES (" + to_string(base + NumericCast<int64_t>(i)) + ")");
				failures += result->HasError();
			}
		};
		thread t1([&]() { insert(con1, 1000); });
		thread t2([&]() { insert(con2, 2000); });
		t1.join();
		t2.join();
		REQUIRE(failures == 0);
		RequireValue(con1, "SELECT COUNT(*) FROM tbl", 1 + 2 * ROWS_PER_THREAD);
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
		REQUIRE_NO_FAIL(con2.Query("COMMIT"));
		RequireValue(con3, "SELECT COUNT(*) FROM tbl", 1 + 2 * ROWS_PER_THREAD);
	}
	SECTION("concurrent reads and writes on a shared transaction") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("CREATE TEMPORARY TABLE tmp(i INTEGER)"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		atomic<int64_t> failures {0};
		auto work = [&](Connection &con, int64_t base) {
			for (int64_t i = 0; i < 15; i++) {
				failures += con.Query("INSERT INTO tmp VALUES (" + to_string(base + i) + ")")->HasError();
				failures += con.Query("SELECT COUNT(*), SUM(i) FROM tmp")->HasError();
				failures += con.Query("SELECT COUNT(*) FROM tbl")->HasError();
			}
		};
		thread t1([&]() { work(con1, 0); });
		thread t2([&]() { work(con2, 1000); });
		t1.join();
		t2.join();
		REQUIRE(failures == 0);
		RequireValue(con1, "SELECT COUNT(*) FROM tmp", 30);
		REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));
		REQUIRE_NO_FAIL(con1.Query("ROLLBACK"));
	}
#endif
	SECTION("the transaction outlives the connection that created it, with optimistic writes to disk") {
		auto path = TestCreatePath("shared_transaction_outlives_owner.db");
		DeleteDatabase(path);
		{
			DuckDB file_db;
			auto owner = make_uniq<Connection>(file_db);
			Connection joined(file_db);
			Connection reader(file_db);
			REQUIRE_NO_FAIL(
			    owner->Query("ATTACH " + Value(path).ToSQLString() + " AS shared_writes (ROW_GROUP_SIZE 4096)"));
			REQUIRE_NO_FAIL(owner->Query("CREATE TABLE shared_writes.big(i BIGINT)"));
			REQUIRE_NO_FAIL(owner->Query("BEGIN TRANSACTION"));
			REQUIRE_NO_FAIL(owner->Query("INSERT INTO shared_writes.big SELECT range FROM range(12288)"));
			auto share_id = ShareTransaction(*owner);
			REQUIRE_NO_FAIL(joined.Query("JOIN TRANSACTION '" + share_id + "'"));
			// the owner commits and goes away, the joined connection keeps using the transaction
			REQUIRE_NO_FAIL(owner->Query("COMMIT"));
			owner.reset();
			REQUIRE_NO_FAIL(joined.Query("INSERT INTO shared_writes.big SELECT range FROM range(12288)"));
			RequireValue(joined, "SELECT COUNT(*) FROM shared_writes.big", 24576);
			RequireValue(reader, "SELECT COUNT(*) FROM shared_writes.big", 0);
			REQUIRE_NO_FAIL(joined.Query("COMMIT"));
			RequireValue(reader, "SELECT COUNT(*) FROM shared_writes.big", 24576);
		}
		DuckDB reopened(path);
		Connection check(reopened);
		RequireValue(check, "SELECT COUNT(*) FROM big", 24576);
	}
#ifndef DUCKDB_NO_THREADS
	SECTION("a read of one connection sees the rows written by another connection grow") {
		auto path = TestCreatePath("shared_transaction_grow.db");
		DeleteDatabase(path);
		REQUIRE_NO_FAIL(con1.Query("ATTACH " + Value(path).ToSQLString() + " AS grow (ROW_GROUP_SIZE 2048)"));
		REQUIRE_NO_FAIL(con1.Query("CREATE TABLE grow.s(a BIGINT)"));
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		atomic<bool> done {false};
		atomic<int64_t> failures {0};
		thread writer([&]() {
			for (idx_t i = 0; i < 16; i++) {
				if (con1.Query("INSERT INTO grow.s SELECT * FROM range(4096)")->HasError()) {
					failures++;
				}
			}
			done = true;
		});
		int64_t previous = 0;
		bool monotonic = true;
		while (!done) {
			auto result = con2.Query("SELECT COUNT(*) FROM grow.s");
			if (result->HasError()) {
				failures++;
				break;
			}
			auto count = result->Collection().GetValue(0, 0).GetValue<int64_t>();
			monotonic = monotonic && count >= previous && count <= 16 * 4096;
			previous = count;
		}
		writer.join();
		REQUIRE(failures == 0);
		REQUIRE(monotonic);
		RequireValue(con2, "SELECT COUNT(*) FROM grow.s", 16 * 4096);
		REQUIRE_NO_FAIL(con2.Query("COMMIT"));
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
	}
#endif
	SECTION("errors") {
		// sharing requires a transaction
		REQUIRE_FAIL(con1.Query("SELECT share_transaction()"));
		// unknown identifier
		REQUIRE_FAIL(con2.Query("JOIN TRANSACTION 'unknown'"));
		REQUIRE_NO_FAIL(con2.Query("SELECT 42"));

		// a transaction that was never shared cannot be joined with an empty identifier
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		REQUIRE_NO_FAIL(con1.Query("INSERT INTO tbl VALUES (42)"));
		REQUIRE_FAIL(con2.Query("JOIN TRANSACTION ''"));
		RequireValue(con2, "SELECT COUNT(*) FROM tbl WHERE i = 42", 0);
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
		RequireValue(con2, "SELECT COUNT(*) FROM tbl WHERE i = 42", 1);

		// cannot join from within a transaction
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("BEGIN TRANSACTION"));
		REQUIRE_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));

		// cannot join a connection's own transaction
		REQUIRE_FAIL(con1.Query("JOIN TRANSACTION '" + share_id + "'"));

		// cannot join an aborted transaction
		REQUIRE_FAIL(con1.Query("SELECT * FROM nonexistent"));
		REQUIRE_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(con2.Query("SELECT 42"));
		REQUIRE_NO_FAIL(con1.Query("ROLLBACK"));
	}
	SECTION("a joined connection is in a transaction until it commits") {
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tbl VALUES (2)"));
		REQUIRE_NO_FAIL(con2.Query("COMMIT"));
		// back in auto-commit mode
		REQUIRE_FAIL(con2.Query("COMMIT"));
		REQUIRE_NO_FAIL(con2.Query("INSERT INTO tbl VALUES (3)"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 4);
		REQUIRE_NO_FAIL(con1.Query("COMMIT"));
		RequireValue(con3, "SELECT SUM(i) FROM tbl", 6);
	}
}

TEST_CASE("Queries planned before another connection of a shared transaction writes read its rows consistently",
          "[api][transaction]") {
	DuckDB db(TestCreatePath("shared_transaction_planned.db"));
	Connection con1(db);
	Connection filtered(db);
	Connection ordered(db);
	Connection nulls(db);
	Connection counted(db);
	Connection limited(db);
	Connection folded(db);
	Connection offset(db);
	// no background threads: the submitted queries only run when they are completed
	REQUIRE_NO_FAIL(con1.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con1.Query("CREATE TABLE s(a BIGINT, b VARCHAR)"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO s SELECT i, 'v' || i FROM range(5) t(i)"));
	// no transaction-local changes: the row group counts are exact when the query is planned
	REQUIRE_NO_FAIL(con1.Query("CREATE TABLE u AS SELECT 1 i"));
	REQUIRE_NO_FAIL(con1.Query("CREATE TABLE big AS SELECT range::INTEGER i FROM range(245760)"));
	// checkpointed row groups have exact min/max
	REQUIRE_NO_FAIL(con1.Query("CHECKPOINT"));
	REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO s SELECT i, 'v' || i FROM range(5, 10) t(i)"));
	auto share_id = ShareTransaction(con1);
	for (auto con : {&filtered, &ordered, &nulls, &counted, &limited, &folded, &offset}) {
		REQUIRE_NO_FAIL(con->Query("JOIN TRANSACTION '" + share_id + "'"));
	}

	auto filtered_result = filtered.Submit("SELECT count(*) FROM s WHERE a < 100");
	auto ordered_result = ordered.Submit("SELECT a, b FROM s ORDER BY a DESC LIMIT 1");
	auto nulls_result = nulls.Submit("SELECT count(*) FROM s WHERE a IS NULL");
	auto counted_result = counted.Submit("SELECT count(*) FROM u");
	auto limited_result = limited.Submit("SELECT i FROM u LIMIT 2");
	auto folded_result = folded.Submit("SELECT max(i) FROM u");
	auto offset_result = offset.Submit("SELECT i FROM big ORDER BY i OFFSET 122880 LIMIT 1");
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO s SELECT i, 'v' || i FROM range(1000, 4000) t(i)"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO s VALUES (NULL, NULL)"));
	REQUIRE_NO_FAIL(con1.Query("UPDATE s SET a = a + 10000 WHERE a = 3"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO u VALUES (2), (3)"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO big VALUES (-1)"));

	filtered_result->Complete();
	REQUIRE(CHECK_COLUMN(filtered_result, 0, {Value::BIGINT(9)}));
	ordered_result->Complete();
	REQUIRE(CHECK_COLUMN(ordered_result, 0, {Value::BIGINT(10003)}));
	REQUIRE(CHECK_COLUMN(ordered_result, 1, {"v3"}));
	nulls_result->Complete();
	REQUIRE(CHECK_COLUMN(nulls_result, 0, {Value::BIGINT(1)}));
	counted_result->Complete();
	REQUIRE(CHECK_COLUMN(counted_result, 0, {Value::BIGINT(3)}));
	limited_result->Complete();
	REQUIRE(limited_result->RowCount() == 2);
	folded_result->Complete();
	REQUIRE(CHECK_COLUMN(folded_result, 0, {3}));
	offset_result->Complete();
	REQUIRE(CHECK_COLUMN(offset_result, 0, {122879}));
	for (auto con : {&offset, &folded, &limited, &counted, &nulls, &ordered, &filtered, &con1}) {
		REQUIRE_NO_FAIL(con->Query("COMMIT"));
	}
}

TEST_CASE("Closing a connection leaves the shared transaction while its results are outstanding",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection joined(db);
	auto owner = make_uniq<Connection>(db);
	REQUIRE_NO_FAIL(owner->Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(owner->Query("BEGIN"));
	REQUIRE_NO_FAIL(owner->Query("INSERT INTO t VALUES (1)"));
	auto share_id = ShareTransaction(*owner);
	REQUIRE_NO_FAIL(joined.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto pending = owner->Submit("SELECT * FROM range(1000000)");
	owner.reset();
	// the closed connection voted to roll back and the joined connection is the last participant
	REQUIRE_FAIL(joined.Query("COMMIT"));
	pending.reset();
	RequireValue(joined, "SELECT count(*) FROM t", 0);
	// the transaction ended: the identifier can no longer be joined
	REQUIRE_FAIL(joined.Query("JOIN TRANSACTION '" + share_id + "'"));
}

static bool TableExists(Connection &con, const string &name) {
	auto result = con.Query("SELECT count(*) FROM duckdb_tables() WHERE table_name = '" + name + "'");
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<int64_t>() > 0;
}

TEST_CASE("Rows written to a table that another connection of the transaction drops are not committed",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con1(db);
	Connection con2(db);
	REQUIRE_NO_FAIL(con1.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con1.Query("CREATE TABLE t AS SELECT 1 AS a"));
	REQUIRE_NO_FAIL(con1.Query("BEGIN"));
	auto share_id = ShareTransaction(con1);
	REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));

	// the statement of the first connection, the table it writes, and the drop of the second connection
	string write;
	string table;
	vector<string> drop;
	bool replaced = false;
	// the new name of a table the second connection renames instead of dropping
	string renamed;
	SECTION("CREATE TABLE AS, DROP TABLE") {
		write = "CREATE TABLE r AS SELECT i AS a FROM range(1000) t(i)";
		table = "r";
		drop = {"DROP TABLE r"};
	}
	SECTION("CREATE TABLE AS, CREATE OR REPLACE TABLE") {
		write = "CREATE TABLE r AS SELECT i AS a FROM range(1000) t(i)";
		table = "r";
		drop = {"CREATE OR REPLACE TABLE r AS SELECT 42 AS a"};
		replaced = true;
	}
	SECTION("CREATE TABLE AS, COMMENT ON and DROP TABLE") {
		write = "CREATE TABLE r AS SELECT i AS a FROM range(1000) t(i)";
		table = "r";
		drop = {"COMMENT ON TABLE r IS 'c'", "DROP TABLE r"};
	}
	SECTION("INSERT, DROP TABLE") {
		write = "INSERT INTO t SELECT i FROM range(1000) t(i)";
		table = "t";
		drop = {"DROP TABLE t"};
	}
	SECTION("INSERT, COMMENT ON and DROP TABLE") {
		write = "INSERT INTO t SELECT i FROM range(1000) t(i)";
		table = "t";
		drop = {"COMMENT ON TABLE t IS 'c'", "DROP TABLE t"};
	}
	SECTION("INSERT, RENAME") {
		write = "INSERT INTO t SELECT i FROM range(1000) t(i)";
		table = "t";
		drop = {"ALTER TABLE t RENAME TO t2"};
		renamed = "t2";
	}
	auto statement = con1.Submit(write);
	REQUIRE_NO_FAIL(*statement);
	// the drop comes after the statement bound its table and before it wrote its rows
	while (!TableExists(con2, table)) {
		REQUIRE(!IsTerminal(statement->ExecuteTask()));
	}
	for (auto &query : drop) {
		REQUIRE_NO_FAIL(con2.Query(query));
	}
	statement->Complete();
	REQUIRE_NO_FAIL(*statement);
	REQUIRE_NO_FAIL(con2.Query("COMMIT"));
	if (!renamed.empty()) {
		// a rename is not a drop, so the commit may fail but must not discard the rows
		auto commit = con1.Query("COMMIT");
		if (!commit->HasError()) {
			RequireValue(con1, "SELECT count(*) FROM " + renamed, 1001);
		}
		return;
	}
	REQUIRE_NO_FAIL(con1.Query("COMMIT"));
	if (replaced) {
		RequireValue(con1, "SELECT count(*) FROM " + table, 1);
		RequireValue(con1, "SELECT sum(a) FROM " + table, 42);
	} else {
		REQUIRE_FAIL(con1.Query("SELECT * FROM " + table));
	}
}

static void ThrowParserError(DataChunk &args, ExpressionState &state, Vector &result) {
	throw ParserException("the statement fails while it runs");
}

TEST_CASE("A failing statement of a shared transaction does not count the writes of the other connections",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection reader(db);
	Connection writer(db);
	// without background threads the submitted query only runs when it is completed
	REQUIRE_NO_FAIL(reader.Query("SET threads = 1"));
	for (auto con : {&reader, &writer}) {
		REQUIRE_NO_FAIL(
		    con->Query("SET default_transaction_invalidation_policy = 'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'"));
	}
	// a run-time error of a type the policy lets pass
	CreateScalarFunctionInfo fail_info(ScalarFunction("fail_at_run_time", vector<LogicalType> {LogicalType::INTEGER},
	                                                  LogicalType::INTEGER, ThrowParserError));
	reader.context->RegisterFunction(fail_info);
	REQUIRE_NO_FAIL(reader.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(reader.Query("CREATE TABLE src AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(reader.Query("BEGIN"));
	auto share_id = ShareTransaction(reader);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	// the SELECT fails while it runs, after the other connection wrote
	auto failing = reader.Submit("SELECT fail_at_run_time(i) FROM src");
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO t VALUES (1)"));
	failing->Complete();
	REQUIRE(failing->HasError());
	REQUIRE(StringUtil::Contains(failing->GetError(), "Parser Error"));
	// the failing statement wrote nothing, so the transaction stays usable and the insert is committed
	RequireValue(writer, "SELECT count(*) FROM t", 1);
	RequireValue(reader, "SELECT count(*) FROM t", 1);
	REQUIRE_NO_FAIL(writer.Query("COMMIT"));
	REQUIRE_NO_FAIL(reader.Query("COMMIT"));
	RequireValue(reader, "SELECT count(*) FROM t", 1);
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("CREATE UNIQUE INDEX during inserts of a joined connection does not report false duplicates",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t AS SELECT range AS i FROM range(20000)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM t"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (100000000)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	static constexpr int64_t INSERT_COUNT = 256;
	atomic<int64_t> failures {0};
	std::promise<void> first_insert;
	auto inserted = first_insert.get_future();
	thread inserts([&]() {
		for (int64_t n = 0; n < INSERT_COUNT; n++) {
			failures += writer.Query("INSERT INTO t VALUES (" + to_string(200000000 + n) + ")")->HasError();
			if (n == 0) {
				first_insert.set_value();
			}
		}
	});
	inserted.wait();
	// the new index takes over the rows the transaction appended while the other connection keeps appending
	auto index = owner.Query("CREATE UNIQUE INDEX ux ON t(i)");
	inserts.join();
	REQUIRE_NO_FAIL(*index);
	REQUIRE(failures == 0);
	RequireValue(owner, "SELECT count(*) FROM t", 1 + INSERT_COUNT);
	RequireValue(writer, "SELECT count(*) FROM t", 1 + INSERT_COUNT);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(writer.Query("COMMIT"));
	// every key is in the index once and the index is enforced
	RequireValue(owner, "SELECT count(*) FROM t", 1 + INSERT_COUNT);
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (100000000)"));
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (200000000)"));
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (" + to_string(200000000 + INSERT_COUNT - 1) + ")"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO t VALUES (300000000)"));
	RequireValue(owner, "SELECT count(*) FROM t", 2 + INSERT_COUNT);
}

TEST_CASE("CREATE UNIQUE INDEX during deletes of a joined connection does not fail the deletes", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection deleter(db);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range FROM range(20000)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));
	atomic<bool> stop {false};
	atomic<int64_t> deleted {0};
	string delete_error;
	// the deletes leave row 0, which stays in the index however many of them run before the build is done
	thread deletes([&]() {
		for (int64_t n = 0; n < 19999 && !stop; n++) {
			auto result = deleter.Query("DELETE FROM t WHERE i = " + to_string(19999 - n));
			if (result->HasError()) {
				delete_error = result->GetError();
				break;
			}
			deleted++;
		}
	});
	// the new index takes over the rows the transaction appended while the other connection deletes some of them
	auto index = owner.Query("CREATE UNIQUE INDEX ux ON t(i)");
	stop = true;
	deletes.join();
	REQUIRE(delete_error.empty());
	REQUIRE_NO_FAIL(*index);
	RequireValue(owner, "SELECT count(*) FROM t", 20000 - deleted);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(deleter.Query("COMMIT"));
	// the deleted keys left the index, the remaining keys are enforced
	RequireValue(owner, "SELECT count(*) FROM t", 20000 - deleted);
	REQUIRE_FAIL(deleter.Query("INSERT INTO t VALUES (0)"));
	if (deleted > 0) {
		REQUIRE_NO_FAIL(deleter.Query("INSERT INTO t VALUES (19999)"));
		RequireValue(owner, "SELECT count(*) FROM t", 20001 - deleted);
	}
}

//! A hook that holds the statement evaluating it, once per arming, until the test releases it
struct Hold {
	atomic<bool> armed {false};
	//! If set, the evaluations pass until the table has a built index. The hold then catches the first evaluation of
	//! a new index after its publication.
	optional_ptr<const TableIndexList> published_indexes;
	atomic<bool> held {false};
	atomic<bool> released {false};
	//! Set once the held statement goes on
	atomic<bool> passed {false};

	void Arm(optional_ptr<const TableIndexList> indexes = nullptr) {
		held = false;
		released = false;
		passed = false;
		published_indexes = indexes;
		armed = true;
	}
	void Enter() {
		if (!armed) {
			return;
		}
		if (published_indexes && published_indexes->CountBuiltIndexes() == 0) {
			return;
		}
		if (!armed.exchange(false)) {
			return;
		}
		held = true;
		while (!released) {
			std::this_thread::yield();
		}
		passed = true;
	}
	void Release() {
		released = true;
	}
};

static Hold insert_hold;
static Hold build_hold;
static Hold delete_hold;
static Hold update_hold;
static Hold alter_hold;

//! Returns its argument after passing the hold, as a generated column of the inserted rows or as an index key
static void HoldInsert(DataChunk &args, ExpressionState &state, Vector &result) {
	insert_hold.Enter();
	result.Reference(args.data[0]);
}

static void HoldBuild(DataChunk &args, ExpressionState &state, Vector &result) {
	build_hold.Enter();
	result.Reference(args.data[0]);
}

//! As the key of a unique index, holds a delete while it appends the keys of the deleted rows to the delete indexes,
//! and as a filter holds it in its scan
static void HoldDelete(DataChunk &args, ExpressionState &state, Vector &result) {
	delete_hold.Enter();
	result.Reference(args.data[0]);
}

//! Holds an update before it writes its new values
static void HoldUpdate(DataChunk &args, ExpressionState &state, Vector &result) {
	update_hold.Enter();
	result.Reference(args.data[0]);
}

//! As a check constraint, holds an ALTER while it binds the constraints of the new table
static unique_ptr<FunctionData> HoldAlterBind(BindScalarFunctionInput &input) {
	alter_hold.Enter();
	return nullptr;
}

static void HoldAlter(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(args.data[0]);
}

static void RegisterHolds(Connection &con) {
	CreateScalarFunctionInfo insert_info(
	    ScalarFunction("hold_insert", vector<LogicalType> {LogicalType::BIGINT}, LogicalType::BIGINT, HoldInsert));
	con.context->RegisterFunction(insert_info);
	CreateScalarFunctionInfo build_info(
	    ScalarFunction("hold_build", vector<LogicalType> {LogicalType::BIGINT}, LogicalType::BIGINT, HoldBuild));
	con.context->RegisterFunction(build_info);
	CreateScalarFunctionInfo delete_info(
	    ScalarFunction("hold_delete", vector<LogicalType> {LogicalType::BIGINT}, LogicalType::BIGINT, HoldDelete));
	con.context->RegisterFunction(delete_info);
	CreateScalarFunctionInfo update_info(
	    ScalarFunction("hold_update", vector<LogicalType> {LogicalType::BIGINT}, LogicalType::BIGINT, HoldUpdate));
	con.context->RegisterFunction(update_info);
	CreateScalarFunctionInfo alter_info(ScalarFunction("hold_alter", vector<LogicalType> {LogicalType::BIGINT},
	                                                   LogicalType::BIGINT, HoldAlter, HoldAlterBind));
	con.context->RegisterFunction(alter_info);
}

//! The time the test waits for a step of its schedule
static constexpr int64_t SCHEDULE_TIMEOUT_MS = 20000;

//! Polls the condition until it holds and returns whether it did before the deadline
static bool WaitUntil(const std::function<bool()> &condition) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(SCHEDULE_TIMEOUT_MS);
	while (!condition()) {
		if (std::chrono::steady_clock::now() > deadline) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

//! The time a step that must not happen gets to show up
static constexpr int64_t SCHEDULE_HOLD_MS = 200;
//! The time a statement gets to reach a lock it then waits for, where the test cannot observe the wait
static constexpr int64_t SCHEDULE_REACH_MS = 1000;

//! Polls the condition for the given time and returns whether it stayed false
static bool StaysFalse(const std::function<bool()> &condition, int64_t hold_ms = SCHEDULE_HOLD_MS) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(hold_ms);
	while (std::chrono::steady_clock::now() < deadline) {
		if (condition()) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

//! Polls the condition until it holds, for a step that a statement reaches or fails however long it computes
static void WaitWithoutDeadline(const std::function<bool()> &condition) {
	while (!condition()) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
}

static DataTable &GetTable(Connection &con, const string &name) {
	return Catalog::GetEntry<TableCatalogEntry>(*con.context,
	                                            QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, Identifier(name)))
	    .GetStorage();
}

//! A statement of a schedule that runs in its own thread. The thread shares the state, so it can outlive a test that
//! gave it up after the deadline.
struct ScheduledStatement {
	struct State {
		unique_ptr<QueryResult> result;
		atomic<bool> done {false};
	};

	ScheduledStatement(Connection &con, const string &query) : state(make_shared_ptr<State>()) {
		auto shared_state = state;
		auto connection = &con;
		runner = thread([shared_state, connection, query]() {
			shared_state->result = connection->Query(query);
			shared_state->done = true;
		});
	}

	bool Done() const {
		return state->done.load();
	}
	unique_ptr<QueryResult> &Result() const {
		return state->result;
	}
	//! Joins the thread if the statement finishes before the deadline, otherwise detaches it and returns false
	bool Finish() {
		bool finished = WaitUntil([this]() { return Done(); });
		if (finished) {
			runner.join();
		} else {
			runner.detach();
		}
		return finished;
	}

	shared_ptr<State> state;
	thread runner;
};

//! The database of a schedule with the connection that owns the transaction and the one that joins it. It is leaked
//! if a statement does not finish, so the test fails instead of hanging or crashing.
struct ScheduleDatabase {
	ScheduleDatabase()
	    : db(make_uniq<DuckDB>(nullptr)), owner(make_uniq<Connection>(*db)), joined(make_uniq<Connection>(*db)) {
	}

	//! Finishes the statements and returns whether all of them finished before their deadline
	bool Finish(const vector<std::reference_wrapper<ScheduledStatement>> &statements) {
		bool finished = true;
		for (auto &statement : statements) {
			finished = statement.get().Finish() && finished;
		}
		if (!finished) {
			owner.release();
			joined.release();
			db.release();
		}
		return finished;
	}

	unique_ptr<DuckDB> db;
	unique_ptr<Connection> owner;
	unique_ptr<Connection> joined;
};

// The schedules below hold a statement at a point they need with the functions above and wait for every other step
// with a deadline. The results of the steps are checked after the threads were joined.
TEST_CASE("CREATE UNIQUE INDEX holds the keys the transaction deleted before a joined connection checks them",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	RegisterHolds(owner);
	// the generated column holds an insert before its unique constraints are checked
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT, g BIGINT GENERATED ALWAYS AS (hold_insert(i)))"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM t"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (100)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &indexes = GetTable(owner, "t").GetDataTableInfo()->GetIndexes();

	// the insert of a deleted key is held before it checks the unique indexes
	insert_hold.Arm();
	unique_ptr<QueryResult> insert_result;
	thread insert([&]() { insert_result = writer.Query("INSERT INTO t VALUES (99)"); });
	bool insert_held = WaitUntil([&]() { return insert_hold.held.load(); });

	// the evaluations of the build pass. The first evaluation after the index is published collects the deleted keys
	// and is held, so the insert checks the index while they are missing.
	build_hold.Arm(indexes);
	unique_ptr<QueryResult> index_result;
	atomic<bool> index_done {false};
	thread index([&]() {
		index_result = owner.Query("CREATE UNIQUE INDEX ux ON t(hold_build(i))");
		index_done = true;
	});
	WaitWithoutDeadline([&]() { return build_hold.held || index_done; });
	bool index_published = indexes.CountBuiltIndexes() == 1;
	insert_hold.Release();
	bool insert_passed = WaitUntil([&]() { return insert_hold.passed.load(); });
	build_hold.Release();
	insert.join();
	index.join();
	REQUIRE(insert_held);
	REQUIRE(index_published);
	REQUIRE(insert_passed);
	REQUIRE_NO_FAIL(*index_result);
	REQUIRE_NO_FAIL(*insert_result);
	RequireValue(owner, "SELECT count(*) FROM t", 2);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(writer.Query("COMMIT"));
	// the deleted keys left the index, the inserted keys are enforced
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (99)"));
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (100)"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO t VALUES (0)"));
	RequireValue(owner, "SELECT count(*) FROM t", 3);
}

TEST_CASE("An insert of a joined connection waits for the deleted keys of a new unique index", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	RegisterHolds(owner);
	// the generated column holds an insert before its unique constraints are checked
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT, g BIGINT GENERATED ALWAYS AS (hold_insert(i)))"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range FROM range(100000)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM t"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (100000)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &indexes = GetTable(owner, "t").GetDataTableInfo()->GetIndexes();

	// the insert of a deleted key is held before it checks the unique indexes
	insert_hold.Arm();
	unique_ptr<QueryResult> insert_result;
	thread insert([&]() { insert_result = writer.Query("INSERT INTO t VALUES (99999)"); });
	bool insert_held = WaitUntil([&]() { return insert_hold.held.load(); });

	// the insert goes on as soon as the new index is published, while the deleted keys are being collected for it
	unique_ptr<QueryResult> index_result;
	atomic<bool> index_done {false};
	thread index([&]() {
		index_result = owner.Query("CREATE UNIQUE INDEX ux ON t(i)");
		index_done = true;
	});
	WaitWithoutDeadline([&]() { return index_done || indexes.CountBuiltIndexes() == 1; });
	insert_hold.Release();
	insert.join();
	index.join();
	REQUIRE(insert_held);
	REQUIRE_NO_FAIL(*index_result);
	REQUIRE_NO_FAIL(*insert_result);
	RequireValue(owner, "SELECT count(*) FROM t", 2);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(writer.Query("COMMIT"));
	// the deleted keys left the index, the inserted keys are enforced
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (99999)"));
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (100000)"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO t VALUES (0)"));
	RequireValue(owner, "SELECT count(*) FROM t", 3);
}

TEST_CASE("A new unique index of a joined connection stalls only the statements on its table", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE u(i BIGINT PRIMARY KEY)"));
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE c(i BIGINT REFERENCES u(i))"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO u VALUES (1)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM t"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &indexes = GetTable(owner, "t").GetDataTableInfo()->GetIndexes();

	// the first evaluation of the key after the index is published collects the deleted keys and is held
	build_hold.Arm(indexes);
	unique_ptr<QueryResult> index_result;
	atomic<bool> index_done {false};
	thread index([&]() {
		index_result = owner.Query("CREATE UNIQUE INDEX ux ON t(hold_build(i))");
		index_done = true;
	});
	WaitWithoutDeadline([&]() { return build_hold.held || index_done; });
	bool index_published = indexes.CountBuiltIndexes() == 1;
	// constraint checks and deletes of other tables go on while the index of t is incomplete
	unique_ptr<QueryResult> insert_u;
	unique_ptr<QueryResult> insert_c;
	unique_ptr<QueryResult> delete_u;
	atomic<bool> others_done {false};
	thread others([&]() {
		insert_u = writer.Query("INSERT INTO u VALUES (2)");
		insert_c = writer.Query("INSERT INTO c VALUES (1)");
		delete_u = writer.Query("DELETE FROM u WHERE i = 2");
		others_done = true;
	});
	bool others_passed = WaitUntil([&]() { return others_done.load(); });
	build_hold.Release();
	others.join();
	index.join();
	REQUIRE(index_published);
	REQUIRE(others_passed);
	REQUIRE_NO_FAIL(*insert_u);
	REQUIRE_NO_FAIL(*insert_c);
	REQUIRE_NO_FAIL(*delete_u);
	REQUIRE_NO_FAIL(*index_result);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(writer.Query("COMMIT"));
	RequireValue(owner, "SELECT count(*) FROM u", 1);
	RequireValue(owner, "SELECT count(*) FROM c", 1);
	REQUIRE_FAIL(writer.Query("INSERT INTO c VALUES (2)"));
}

TEST_CASE("A DELETE planned before CREATE UNIQUE INDEX gives the new index the keys of the rows it deletes",
          "[api][transaction]") {
	// without a unique index the delete carries no values, with the primary key it carries only the key column
	for (auto create_table : {"CREATE TABLE t(i BIGINT, j BIGINT)", "CREATE TABLE t(i BIGINT PRIMARY KEY, j BIGINT)"}) {
		DuckDB db(nullptr);
		Connection owner(db);
		Connection deleter(db);
		RegisterHolds(owner);
		REQUIRE_NO_FAIL(owner.Query(create_table));
		REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range, range FROM range(100)"));
		REQUIRE_NO_FAIL(owner.Query("BEGIN"));
		auto share_id = ShareTransaction(owner);
		REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));

		// the delete is planned with the indexes of the table at that time and held in its scan
		delete_hold.Arm();
		unique_ptr<QueryResult> delete_result;
		thread deletes([&]() { delete_result = deleter.Query("DELETE FROM t WHERE hold_delete(i) < 50"); });
		bool delete_held = WaitUntil([&]() { return delete_hold.held.load(); });
		auto index_result = owner.Query("CREATE UNIQUE INDEX ux ON t(j)");
		delete_hold.Release();
		deletes.join();
		REQUIRE(delete_held);
		REQUIRE_NO_FAIL(*index_result);
		REQUIRE_NO_FAIL(*delete_result);
		RequireValue(owner, "SELECT count(*) FROM t", 50);
		// the deleted keys are free in the transaction, the remaining keys are enforced
		REQUIRE_NO_FAIL(deleter.Query("INSERT INTO t VALUES (1000, 10)"));
		RequireValue(owner, "SELECT count(*) FROM t", 51);
		REQUIRE_NO_FAIL(owner.Query("COMMIT"));
		REQUIRE_NO_FAIL(deleter.Query("COMMIT"));
		REQUIRE_FAIL(owner.Query("INSERT INTO t VALUES (1001, 10)"));
		REQUIRE_FAIL(owner.Query("INSERT INTO t VALUES (1001, 60)"));
		REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (1001, 20)"));
		RequireValue(owner, "SELECT count(*) FROM t", 52);
	}
}

TEST_CASE("A DELETE planned before ALTER TABLE ADD PRIMARY KEY fails with a transaction conflict",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection deleter(db);
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE p(i BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p SELECT range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));

	// the delete is planned against the table the alter replaces and held in its scan
	delete_hold.Arm();
	unique_ptr<QueryResult> delete_result;
	thread deletes([&]() { delete_result = deleter.Query("DELETE FROM p WHERE hold_delete(i) < 50"); });
	bool delete_held = WaitUntil([&]() { return delete_hold.held.load(); });
	auto alter_result = owner.Query("ALTER TABLE p ADD PRIMARY KEY (i)");
	delete_hold.Release();
	deletes.join();
	REQUIRE(delete_held);
	REQUIRE_NO_FAIL(*alter_result);
	REQUIRE_FAIL(delete_result);
	REQUIRE(StringUtil::Contains(delete_result->GetError(), "Transaction conflict"));
	// the failed delete aborted the transaction
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(deleter.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM p", 100);
	// a delete planned with the key frees its keys
	REQUIRE_NO_FAIL(owner.Query("ALTER TABLE p ADD PRIMARY KEY (i)"));
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM p WHERE i < 50"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p VALUES (10)"));
	REQUIRE_FAIL(owner.Query("INSERT INTO p VALUES (60)"));
	RequireValue(owner, "SELECT count(*) FROM p", 51);
}

TEST_CASE("ALTER TABLE ADD PRIMARY KEY holds the keys the transaction deleted before a joined connection checks a "
          "foreign key",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE p(i BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p SELECT range FROM range(20000)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM p"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &indexes = GetTable(owner, "p").GetDataTableInfo()->GetIndexes();

	// the child table follows the key once its index is published, while the deleted keys are being collected for it
	unique_ptr<QueryResult> alter_result;
	atomic<bool> alter_done {false};
	thread alter([&]() {
		alter_result = owner.Query("ALTER TABLE p ADD PRIMARY KEY (i)");
		alter_done = true;
	});
	WaitWithoutDeadline([&]() { return alter_done || indexes.CountBuiltIndexes() == 1; });
	auto create_result = writer.Query("CREATE TABLE c(i BIGINT REFERENCES p(i))");
	// the insert of a deleted key waits until the new index holds the deleted keys and misses its key
	auto insert_result = writer.Query("INSERT INTO c VALUES (19999)");
	alter.join();
	REQUIRE_NO_FAIL(*alter_result);
	REQUIRE_NO_FAIL(*create_result);
	REQUIRE_FAIL(insert_result);
	REQUIRE(StringUtil::Contains(insert_result->GetError(), "foreign key"));
	// the failed insert aborted the transaction
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(writer.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM p", 20000);
}

TEST_CASE("An UPDATE planned in place fails if an index on an updated column is created before it writes",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	RegisterHolds(owner);
	// the committed and the transaction-local row come in two chunks, so one thread keeps the second behind the hold
	REQUIRE_NO_FAIL(owner.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (1)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (10)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));

	// no index covers i, so the update is planned in place. It is held before it writes.
	update_hold.Arm();
	unique_ptr<QueryResult> update_result;
	thread update([&]() { update_result = writer.Query("UPDATE t SET i = hold_update(i) + 1"); });
	bool update_held = WaitUntil([&]() { return update_hold.held.load(); });
	auto index_result = owner.Query("CREATE UNIQUE INDEX ux ON t(i)");
	update_hold.Release();
	update.join();
	REQUIRE(update_held);
	REQUIRE_NO_FAIL(*index_result);
	REQUIRE_FAIL(update_result);
	REQUIRE(StringUtil::Contains(update_result->GetError(), "created after the UPDATE was planned"));
	// the failed update aborted the transaction
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(writer.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM t", 1);
	RequireValue(owner, "SELECT i FROM t", 1);
	// an update planned with the index rewrites the keys
	REQUIRE_NO_FAIL(owner.Query("CREATE UNIQUE INDEX ux ON t(i)"));
	REQUIRE_NO_FAIL(owner.Query("UPDATE t SET i = i + 1"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (1)"));
	REQUIRE_FAIL(owner.Query("INSERT INTO t VALUES (2)"));
	RequireValue(owner, "SELECT count(*) FROM t", 2);
}

TEST_CASE("An UPDATE that checked its table before ALTER TABLE ADD PRIMARY KEY replaced it fails with a transaction "
          "conflict",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection updater(db);
	RegisterHolds(owner);
	// the check constraint holds the update after it checked the version of its table and before it locks the table
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE p(i BIGINT, j BIGINT CHECK (hold_update(j) >= 0))"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p SELECT range, range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(updater.Query("JOIN TRANSACTION '" + share_id + "'"));

	update_hold.Arm();
	unique_ptr<QueryResult> update_result;
	thread updates([&]() { update_result = updater.Query("UPDATE p SET j = j + 1 WHERE i >= 50"); });
	bool update_held = WaitUntil([&]() { return update_hold.held.load(); });
	// the alter replaces the table under the lock the update takes next
	auto alter_result = owner.Query("ALTER TABLE p ADD PRIMARY KEY (i)");
	update_hold.Release();
	updates.join();
	REQUIRE(update_held);
	REQUIRE_NO_FAIL(*alter_result);
	REQUIRE_FAIL(update_result);
	REQUIRE(StringUtil::Contains(update_result->GetError(), "has been altered by a different transaction"));
	// the failed update aborted the transaction
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(updater.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM p WHERE j = i", 100);
}

TEST_CASE("CREATE UNIQUE INDEX locks the storage of the table before the index is published", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection writer(db);
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT, j BIGINT, g BIGINT GENERATED ALWAYS AS (hold_insert(i)))"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range, range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(writer.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &table = GetTable(owner, "t");
	auto &indexes = table.GetDataTableInfo()->GetIndexes();
	auto &local_storage = LocalStorage::Get(*owner.context, table.db);
	auto &storage_manager = table.db.GetStorageManager();

	// no statement has changed the table in the transaction, so the table has no transaction-local storage
	bool no_storage_before_build = local_storage.GetStorage(table) == nullptr;

	// the build is held while it scans the table, so its entry is in the index list
	build_hold.Arm();
	unique_ptr<QueryResult> index_result;
	thread index([&]() { index_result = owner.Query("CREATE UNIQUE INDEX ux ON t(hold_build(i))"); });
	bool build_held = WaitUntil([&]() { return build_hold.held.load(); });
	shared_ptr<IndexEntry> ux_entry;
	for (auto entry : indexes.IndexEntries()) {
		if (entry->IsBuilding()) {
			ux_entry = entry;
		}
	}

	// the index is published under the commit lock, so the build stops once it has prepared the storage
	auto commit_lock = storage_manager.GetCommitLock();
	build_hold.Release();
	bool storage_before_publication = WaitUntil([&]() { return local_storage.GetStorage(table) != nullptr; });
	bool building_with_storage = ux_entry && ux_entry->IsBuilding();

	// the first insert of the joined connection finds the storage and waits until the index holds every row
	insert_hold.Arm();
	unique_ptr<QueryResult> insert_result;
	thread insert([&]() { insert_result = writer.Query("INSERT INTO t VALUES (100, 100)"); });
	bool insert_held = WaitUntil([&]() { return insert_hold.held.load(); });
	insert_hold.Release();
	commit_lock.unlock();
	insert.join();
	index.join();
	REQUIRE(no_storage_before_build);
	REQUIRE(build_held);
	REQUIRE(ux_entry);
	REQUIRE(storage_before_publication);
	REQUIRE(building_with_storage);
	REQUIRE(insert_held);
	REQUIRE_NO_FAIL(*index_result);
	REQUIRE_NO_FAIL(*insert_result);
	RequireValue(owner, "SELECT count(*) FROM t", 101);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(writer.Query("COMMIT"));
	// the row is in the index once and the index is enforced
	REQUIRE_FAIL(writer.Query("INSERT INTO t VALUES (100, 101)"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO t VALUES (101, 101)"));
	RequireValue(owner, "SELECT count(*) FROM t", 102);
}

TEST_CASE("CREATE UNIQUE INDEX gets the keys a joined connection deletes from committed rows meanwhile",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection owner(db);
	Connection deleter(db);
	RegisterHolds(owner);
	// the key of the first index holds a delete of committed rows while it collects their keys for the delete indexes
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT PRIMARY KEY, j BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range, range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("CREATE UNIQUE INDEX ux_i ON t(hold_delete(i))"));
	// a delete verifies the foreign key index of the child table before it deletes the rows
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE c(i BIGINT REFERENCES t(i))"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	// the new index collects the rows the transaction deleted from the table
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM t WHERE i = 0"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));
	shared_ptr<IndexEntry> fk_entry;
	for (auto entry : GetTable(owner, "c").GetDataTableInfo()->GetIndexes().IndexEntries()) {
		fk_entry = entry;
	}
	REQUIRE(fk_entry);

	delete_hold.Arm();
	unique_ptr<QueryResult> delete_result;
	thread deletes([&]() { delete_result = deleter.Query("DELETE FROM t WHERE i = 50"); });
	bool delete_held = WaitUntil([&]() { return delete_hold.held.load(); });

	// the foreign key index stays locked until the new index is complete, so the held delete cannot delete its row
	// before the new index collected the deleted rows
	auto fk_handle = make_uniq<IndexWriteHandle<BoundIndex>>(fk_entry->GetWriteHandle<BoundIndex>());
	unique_ptr<QueryResult> index_result;
	atomic<bool> index_done {false};
	thread index([&]() {
		index_result = owner.Query("CREATE UNIQUE INDEX ux_j ON t(j)");
		index_done = true;
	});
	// the new index waits for the held delete, so its delete index gets the key of the deleted row from the table
	delete_hold.Release();
	bool index_complete = WaitUntil([&]() { return index_done.load(); });
	fk_handle.reset();
	deletes.join();
	index.join();
	REQUIRE(delete_held);
	REQUIRE(index_complete);
	REQUIRE_NO_FAIL(*delete_result);
	REQUIRE_NO_FAIL(*index_result);
	RequireValue(owner, "SELECT count(*) FROM t", 98);
	// the deleted keys are free in the transaction
	REQUIRE_NO_FAIL(deleter.Query("INSERT INTO t VALUES (50, 50)"));
	RequireValue(owner, "SELECT count(*) FROM t", 99);
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(deleter.Query("COMMIT"));
	// both indexes hold the keys once and are enforced
	REQUIRE_FAIL(deleter.Query("INSERT INTO t VALUES (100, 50)"));
	REQUIRE_FAIL(deleter.Query("INSERT INTO t VALUES (50, 100)"));
	REQUIRE_NO_FAIL(deleter.Query("INSERT INTO t VALUES (100, 100)"));
	RequireValue(owner, "SELECT count(*) FROM t", 100);
}

static vector<column_t> IndexColumnIds(IndexEntry &entry) {
	auto index = entry.GetReadHandle<BoundIndex>();
	return index->GetColumnIds();
}

static idx_t IndexMemorySize(IndexEntry &entry) {
	auto index = entry.GetReadHandle<BoundIndex>();
	return index->GetInMemorySize();
}

TEST_CASE("ALTER TABLE ADD PRIMARY KEY waits for a DELETE of a joined connection that holds the new-index lock",
          "[api][transaction]") {
	ScheduleDatabase schedule;
	auto &owner = *schedule.owner;
	auto &deleter = *schedule.joined;
	RegisterHolds(owner);
	// the delete gives the delete index of the first unique constraint its keys under the lock, then waits for the
	// second one, which the test holds
	REQUIRE_NO_FAIL(
	    owner.Query("CREATE TABLE p(i BIGINT, j BIGINT UNIQUE, k BIGINT UNIQUE, CHECK (hold_alter(j) >= 0))"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p SELECT range, range, range FROM range(100)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	// the first delete creates the storage of the table with its delete indexes
	REQUIRE_NO_FAIL(owner.Query("DELETE FROM p WHERE i = 0"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &table = GetTable(owner, "p");
	auto &local_storage = LocalStorage::Get(*owner.context, table.db);
	auto storage = local_storage.GetStorage(table);
	REQUIRE(storage);
	shared_ptr<IndexEntry> j_entry;
	shared_ptr<IndexEntry> k_entry;
	for (auto entry : storage->GetDeleteIndexes().IndexEntries()) {
		auto column_ids = IndexColumnIds(*entry);
		if (column_ids == vector<column_t> {1}) {
			j_entry = entry;
		} else if (column_ids == vector<column_t> {2}) {
			k_entry = entry;
		}
	}
	REQUIRE(j_entry);
	REQUIRE(k_entry);
	auto j_size_before = IndexMemorySize(*j_entry);
	auto k_handle = make_uniq<IndexWriteHandle<BoundIndex>>(k_entry->GetWriteHandle<BoundIndex>());

	// the delete scans the table before it joins, so it holds no lock of the storage while it waits
	ScheduledStatement deletes(deleter, "DELETE FROM p USING range(10000) r(k) WHERE p.i = r.k AND p.i >= 98");
	bool delete_under_lock = WaitUntil([&]() { return IndexMemorySize(*j_entry) > j_size_before; });

	// the alter is held after it bound the new table, right before it replaces the table under the lock
	alter_hold.Arm();
	ScheduledStatement alter(owner, "ALTER TABLE p ADD PRIMARY KEY (i)");
	bool alter_held = WaitUntil([&]() { return alter_hold.held.load(); });
	alter_hold.Release();
	bool alter_waits = StaysFalse([&]() { return alter.Done(); });
	// the delete finishes, then the alter replaces the table
	k_handle.reset();
	bool finished = schedule.Finish({deletes, alter});
	REQUIRE(delete_under_lock);
	REQUIRE(alter_held);
	REQUIRE(alter_waits);
	REQUIRE(finished);
	REQUIRE_NO_FAIL(*deletes.Result());
	REQUIRE_NO_FAIL(*alter.Result());
	RequireValue(owner, "SELECT count(*) FROM p", 97);
	// the deleted keys are free in the transaction and after the commit
	REQUIRE_NO_FAIL(deleter.Query("INSERT INTO p VALUES (99, 99, 99)"));
	REQUIRE_NO_FAIL(owner.Query("COMMIT"));
	REQUIRE_NO_FAIL(deleter.Query("COMMIT"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p VALUES (0, 0, 0)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p VALUES (98, 98, 98)"));
	REQUIRE_FAIL(owner.Query("INSERT INTO p VALUES (99, 199, 199)"));
	REQUIRE_FAIL(owner.Query("INSERT INTO p VALUES (200, 98, 200)"));
	RequireValue(owner, "SELECT count(*) FROM p", 100);
}

TEST_CASE("A DELETE of a joined connection planned before ALTER TABLE ADD COLUMN fails with a transaction conflict",
          "[api][transaction]") {
	ScheduleDatabase schedule;
	auto &owner = *schedule.owner;
	auto &deleter = *schedule.joined;
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE p(i BIGINT, j BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p SELECT range, range FROM range(100)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));

	// the delete of the appended rows is held after it scanned the table, before it deletes
	delete_hold.Arm();
	ScheduledStatement deletes(
	    deleter, "DELETE FROM p USING range(10000) r(k) WHERE p.i = r.k AND hold_delete(p.i + r.k) >= 100");
	bool delete_held = WaitUntil([&]() { return delete_hold.held.load(); });
	// the alter replaces the table and its storage without the new-index lock, while the delete is held
	ScheduledStatement alter(owner, "ALTER TABLE p ADD COLUMN k INTEGER");
	bool alter_done = WaitUntil([&]() { return alter.Done(); });
	delete_hold.Release();
	bool finished = schedule.Finish({deletes, alter});
	REQUIRE(delete_held);
	REQUIRE(alter_done);
	REQUIRE(finished);
	REQUIRE_NO_FAIL(*alter.Result());
	REQUIRE_FAIL(deletes.Result());
	REQUIRE(StringUtil::Contains(deletes.Result()->GetError(), "Transaction conflict"));
	// the failed delete aborted the transaction and the database stays usable
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(deleter.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM p", 0);
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p VALUES (1, 1)"));
	RequireValue(owner, "SELECT count(*) FROM p", 1);
}

TEST_CASE("A DELETE of committed and transaction-local rows fails with a transaction conflict when ALTER TABLE ADD "
          "COLUMN of a joined connection replaces the table between them",
          "[api][transaction]") {
	ScheduleDatabase schedule;
	auto &owner = *schedule.owner;
	auto &deleter = *schedule.joined;
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT PRIMARY KEY, j BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range, range FROM range(100)"));
	// as an index key, holds the delete while it gives the delete indexes the key of its committed row
	REQUIRE_NO_FAIL(owner.Query("CREATE UNIQUE INDEX ux ON t(hold_delete(i))"));
	// the delete fetches its transaction-local rows to check the foreign key
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE c(i BIGINT REFERENCES t(i))"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t SELECT range, range FROM range(100, 200)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));

	// one chunk holds the committed row 50 and the transaction-local row 150, which are deleted one after the other
	delete_hold.Arm();
	ScheduledStatement deletes(deleter,
	                           "DELETE FROM t USING range(10000) r(k) WHERE t.i = r.k AND (t.i = 50 OR t.i = 150)");
	bool delete_held = WaitUntil([&]() { return delete_hold.held.load(); });
	// the alter replaces the table and moves its storage without the new-index lock, while the delete is held
	ScheduledStatement alter(owner, "ALTER TABLE t ADD COLUMN k INTEGER");
	bool alter_done = WaitUntil([&]() { return alter.Done(); });
	delete_hold.Release();
	bool finished = schedule.Finish({deletes, alter});
	REQUIRE(delete_held);
	REQUIRE(alter_done);
	REQUIRE(finished);
	REQUIRE_NO_FAIL(*alter.Result());
	REQUIRE_FAIL(deletes.Result());
	REQUIRE(StringUtil::Contains(deletes.Result()->GetError(), "altered"));
	// the conflict aborted the transaction and the database stays usable
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(deleter.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM t", 100);
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (100, 100)"));
	RequireValue(owner, "SELECT count(*) FROM t", 101);
}

TEST_CASE("An INSERT of a joined connection planned before ALTER TABLE ADD COLUMN replaces a table without "
          "transaction-local rows fails with a transaction conflict",
          "[api][transaction]") {
	ScheduleDatabase schedule;
	auto &owner = *schedule.owner;
	auto &inserter = *schedule.joined;
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE t(i BIGINT, j BIGINT)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO t VALUES (1, 1)"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(inserter.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &table = GetTable(owner, "t");
	auto &local_storage = LocalStorage::Get(*owner.context, table.db);

	// the insert is held in its projection, before it creates the storage of the table
	insert_hold.Arm();
	ScheduledStatement insert(inserter, "INSERT INTO t SELECT hold_insert(range), range FROM range(5)");
	bool insert_held = WaitUntil([&]() { return insert_hold.held.load(); });
	bool no_storage = local_storage.GetStorage(table) == nullptr;
	// the alter finds no storage to move and replaces the table, so the insert fails instead of appending to a
	// version that is no longer the table
	ScheduledStatement alter(owner, "ALTER TABLE t ADD COLUMN k INTEGER");
	bool alter_done = WaitUntil([&]() { return alter.Done(); });
	insert_hold.Release();
	bool finished = schedule.Finish({insert, alter});
	REQUIRE(insert_held);
	REQUIRE(no_storage);
	REQUIRE(alter_done);
	REQUIRE(finished);
	REQUIRE_NO_FAIL(*alter.Result());
	REQUIRE_FAIL(insert.Result());
	REQUIRE(StringUtil::Contains(insert.Result()->GetError(), "altered"));
	// the conflict aborted the transaction, the rows of the insert are not lost silently and the database is usable
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(inserter.Query("ROLLBACK"));
	RequireValue(owner, "SELECT count(*) FROM t", 1);
	REQUIRE_NO_FAIL(inserter.Query("INSERT INTO t VALUES (2, 2)"));
	RequireValue(owner, "SELECT count(*) FROM t", 2);
}

TEST_CASE("ALTER rejects the old version of a table without transaction-local storage before it replaces it",
          "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE old_table(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE new_table(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	auto &old_table = GetTable(con, "old_table");
	auto &new_table = GetTable(con, "new_table");
	auto &context = con.context->GetContext();
	auto conflict = Catch::Contains("altered concurrently by a connection sharing the transaction");

	// the ALTER finds no storage of the table it replaces
	LocalTableManager manager;
	REQUIRE(manager.GetStorageForAlter(old_table) == nullptr);
	// a statement bound to the old version can neither create nor find a storage of it before the ALTER finishes
	REQUIRE_THROWS_WITH(manager.GetOrCreateStorage(context, old_table), conflict);
	REQUIRE_THROWS_WITH(manager.GetStorage(old_table), conflict);
	manager.ReplaceEntry(old_table, new_table, nullptr);
	REQUIRE_THROWS_WITH(manager.GetStorage(old_table), conflict);
	// the new version starts without a storage and gets one on demand
	REQUIRE(manager.GetStorage(new_table) == nullptr);
	REQUIRE(manager.GetOrCreateStorage(context, new_table) != nullptr);
	REQUIRE(manager.GetStorage(new_table) != nullptr);
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
}

TEST_CASE("A DELETE that checks a foreign key against a table ALTER TABLE SET NOT NULL of a joined connection "
          "replaces meanwhile fails with a transaction conflict",
          "[api][transaction][.]") {
	ScheduleDatabase schedule;
	auto &owner = *schedule.owner;
	auto &deleter = *schedule.joined;
	RegisterHolds(owner);
	REQUIRE_NO_FAIL(owner.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE p(i BIGINT PRIMARY KEY)"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO p SELECT range FROM range(100)"));
	// binding the new version of c holds the alter right before it takes the new-index lock
	REQUIRE_NO_FAIL(owner.Query("CREATE TABLE c(i BIGINT REFERENCES p(i), x BIGINT, CHECK (hold_alter(x) >= 0))"));
	REQUIRE_NO_FAIL(owner.Query("BEGIN"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO c VALUES (1, 1)"));
	auto share_id = ShareTransaction(owner);
	REQUIRE_NO_FAIL(deleter.Query("JOIN TRANSACTION '" + share_id + "'"));
	auto &c_table = GetTable(owner, "c");
	auto c_storage = LocalStorage::Get(*owner.context, c_table.db).GetStorage(c_table);
	REQUIRE(c_storage);

	// the delete is held in its scan, before it looks up c for the foreign key check
	delete_hold.Arm();
	ScheduledStatement deletes(deleter, "DELETE FROM p WHERE hold_delete(i) = 1");
	bool delete_held = WaitUntil([&]() { return delete_hold.held.load(); });
	// the alter takes the new-index lock of c, then verifies the constraint, which waits for the storage lock the test
	// holds. The test cannot see either wait, so the statements get the time to reach them.
	auto c_flush_key = c_storage->flush_lock.GetExclusiveLock();
	alter_hold.Arm();
	ScheduledStatement alter(owner, "ALTER TABLE c ALTER COLUMN x SET NOT NULL");
	bool alter_held = WaitUntil([&]() { return alter_hold.held.load(); });
	alter_hold.Release();
	bool alter_waits = StaysFalse([&]() { return alter.Done(); }, SCHEDULE_REACH_MS);
	// the delete looks up the old version of c, then waits for the new-index lock
	delete_hold.Release();
	bool delete_waits = StaysFalse([&]() { return deletes.Done(); }, SCHEDULE_REACH_MS);
	// the alter replaces c and its storage, then the delete goes on with the old version
	c_flush_key.Reset();
	bool finished = schedule.Finish({deletes, alter});
	REQUIRE(delete_held);
	REQUIRE(alter_held);
	REQUIRE(alter_waits);
	REQUIRE(delete_waits);
	REQUIRE(finished);
	REQUIRE_NO_FAIL(*alter.Result());
	REQUIRE_FAIL(deletes.Result());
	REQUIRE(StringUtil::Contains(deletes.Result()->GetError(), "altered concurrently"));
	// the conflict aborted the transaction, the database stays usable and c keeps no row without a parent
	REQUIRE_NO_FAIL(owner.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(deleter.Query("ROLLBACK"));
	REQUIRE_NO_FAIL(owner.Query("INSERT INTO c VALUES (1, 1)"));
	REQUIRE_FAIL(owner.Query("DELETE FROM p WHERE i = 1"));
	RequireValue(owner, "SELECT count(*) FROM c WHERE i NOT IN (SELECT i FROM p)", 0);
}

static atomic<bool> rebind_update_armed {false};
static string rebind_update_error;

static void ReturnArgument(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(args.data[0]);
}

//! Once armed, binding the function updates p through a connection in the transaction of the binding context
static unique_ptr<FunctionData> UpdateOnBind(BindScalarFunctionInput &input) {
	if (rebind_update_armed.exchange(false)) {
		auto con = Connection::CreateInTransaction(input.GetClientContext());
		auto result = con.Query("UPDATE p SET j = j + 1 WHERE i = 1");
		if (result->HasError()) {
			rebind_update_error = result->GetError();
		}
	}
	return nullptr;
}

TEST_CASE("ALTER TABLE ADD PRIMARY KEY completes when binding the new table writes to it in its transaction",
          "[api][transaction]") {
	// the alter leaves a database behind if it never returns, so the test fails instead of hanging
	auto db = make_uniq<DuckDB>(nullptr);
	auto con = make_uniq<Connection>(*db);
	CreateScalarFunctionInfo info(ScalarFunction("update_on_bind", vector<LogicalType> {LogicalType::BIGINT},
	                                             LogicalType::BIGINT, ReturnArgument, UpdateOnBind));
	con->context->RegisterFunction(info);
	REQUIRE_NO_FAIL(con->Query("CREATE TABLE p(i BIGINT, j BIGINT CHECK (update_on_bind(j) >= 0))"));
	REQUIRE_NO_FAIL(con->Query("INSERT INTO p VALUES (1, 10)"));

	// binding the check constraint of the new table runs the update, in the transaction of the alter
	rebind_update_error.clear();
	rebind_update_armed = true;
	struct AlterState {
		unique_ptr<QueryResult> result;
		atomic<bool> done {false};
	};
	auto alter_state = make_shared_ptr<AlterState>();
	auto alter_con = con.get();
	thread alter([alter_state, alter_con]() {
		alter_state->result = alter_con->Query("ALTER TABLE p ADD PRIMARY KEY (i)");
		alter_state->done = true;
	});
	bool alter_finished = WaitUntil([&]() { return alter_state->done.load(); });
	if (!alter_finished) {
		alter.detach();
		con.release();
		db.release();
	} else {
		alter.join();
	}
	REQUIRE(alter_finished);
	REQUIRE(!rebind_update_armed);
	REQUIRE(rebind_update_error.empty());
	REQUIRE_NO_FAIL(*alter_state->result);
	RequireValue(*con, "SELECT j FROM p WHERE i = 1", 11);
	REQUIRE_FAIL(con->Query("INSERT INTO p VALUES (1, 20)"));
	REQUIRE_NO_FAIL(con->Query("INSERT INTO p VALUES (2, 20)"));
	RequireValue(*con, "SELECT count(*) FROM p", 2);
}
#endif
