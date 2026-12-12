#include "catch.hpp"
#include "duckdb.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/thread.hpp"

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
		static constexpr idx_t ROWS_PER_THREAD = 100;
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
			for (int64_t i = 0; i < 50; i++) {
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
		RequireValue(con1, "SELECT COUNT(*) FROM tmp", 100);
		REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));
		REQUIRE_NO_FAIL(con1.Query("ROLLBACK"));
	}
#endif
	SECTION("the transaction outlives the connection that created it, with optimistic writes to disk") {
		auto path = TestCreatePath("shared_transaction_outlives_owner.db");
		DeleteDatabase(path);
		{
			DuckDB file_db(path);
			auto owner = make_uniq<Connection>(file_db);
			Connection joined(file_db);
			Connection reader(file_db);
			REQUIRE_NO_FAIL(owner->Query("CREATE TABLE big(i BIGINT)"));
			REQUIRE_NO_FAIL(owner->Query("BEGIN TRANSACTION"));
			REQUIRE_NO_FAIL(owner->Query("INSERT INTO big SELECT range FROM range(300000)"));
			auto share_id = ShareTransaction(*owner);
			REQUIRE_NO_FAIL(joined.Query("JOIN TRANSACTION '" + share_id + "'"));
			// the owner commits and goes away, the joined connection keeps using the transaction
			REQUIRE_NO_FAIL(owner->Query("COMMIT"));
			owner.reset();
			REQUIRE_NO_FAIL(joined.Query("INSERT INTO big SELECT range FROM range(300000)"));
			RequireValue(joined, "SELECT COUNT(*) FROM big", 600000);
			RequireValue(reader, "SELECT COUNT(*) FROM big", 0);
			REQUIRE_NO_FAIL(joined.Query("COMMIT"));
			RequireValue(reader, "SELECT COUNT(*) FROM big", 600000);
		}
		DuckDB reopened(path);
		Connection check(reopened);
		RequireValue(check, "SELECT COUNT(*) FROM big", 600000);
	}
#ifndef DUCKDB_NO_THREADS
	SECTION("a read of one connection sees the rows written by another connection grow") {
		REQUIRE_NO_FAIL(con1.Query("CREATE TABLE s(a BIGINT)"));
		REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
		auto share_id = ShareTransaction(con1);
		REQUIRE_NO_FAIL(con2.Query("JOIN TRANSACTION '" + share_id + "'"));
		atomic<bool> done {false};
		atomic<int64_t> failures {0};
		thread writer([&]() {
			for (idx_t i = 0; i < 100; i++) {
				if (con1.Query("INSERT INTO s SELECT * FROM range(20000)")->HasError()) {
					failures++;
				}
			}
			done = true;
		});
		int64_t previous = 0;
		bool monotonic = true;
		while (!done) {
			auto result = con2.Query("SELECT COUNT(*) FROM s");
			if (result->HasError()) {
				failures++;
				break;
			}
			auto count = result->Collection().GetValue(0, 0).GetValue<int64_t>();
			monotonic = monotonic && count >= previous && count <= 100 * 20000;
			previous = count;
		}
		writer.join();
		REQUIRE(failures == 0);
		REQUIRE(monotonic);
		RequireValue(con2, "SELECT COUNT(*) FROM s", 100 * 20000);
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
