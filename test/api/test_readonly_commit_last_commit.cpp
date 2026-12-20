#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

TEST_CASE("Read-only commits do not advance last_commit or allocate commit timestamps", "[transactions]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection con2(db);

	optional_ptr<DuckTransactionManager> transaction_manager;
	con.context->RunFunctionInTransaction([&]() {
		auto &attached = Catalog::GetCatalog(*con.context, "memory").GetAttached();
		transaction_manager = &DuckTransactionManager::Get(attached);
	});
	REQUIRE(transaction_manager);
	REQUIRE(transaction_manager->GetLastCommit() == SYSTEM_TRANSACTION_TIMESTAMP);

	// DDL advances last_commit.
	auto prev = transaction_manager->GetLastCommit();
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(a INTEGER)"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);

	// Append-only INSERT advances last_commit.
	prev = transaction_manager->GetLastCommit();
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1), (2)"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);

	// Read-only auto-commit, explicit read-only commit, and no-op DML do not advance last_commit or start timestamps.
	prev = transaction_manager->GetLastCommit();
	REQUIRE_NO_FAIL(con.Query("SELECT * FROM t"));
	REQUIRE(transaction_manager->GetLastCommit() == prev);

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION READ ONLY"));
	REQUIRE_NO_FAIL(con.Query("SELECT * FROM t"));
	transaction_t next_start_before = 0;
	transaction_t lowest_active_start = 0;
	transaction_manager->GetStartTimes(next_start_before, lowest_active_start);
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	transaction_t next_start_after = 0;
	transaction_manager->GetStartTimes(next_start_after, lowest_active_start);
	REQUIRE(transaction_manager->GetLastCommit() == prev);
	REQUIRE(next_start_after == next_start_before);

	REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE a < 0"));
	REQUIRE(transaction_manager->GetLastCommit() == prev);

	REQUIRE_NO_FAIL(con.Query("UPDATE t SET a = 99 WHERE a < 0"));
	REQUIRE(transaction_manager->GetLastCommit() == prev);

	// Self-canceling local writes and no-op DELETE on a PK table (which initializes empty local storage)
	// also commit without allocating a commit timestamp or advancing last_commit.
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (99)"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE a = 99"));
	transaction_manager->GetStartTimes(next_start_before, lowest_active_start);
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	transaction_manager->GetStartTimes(next_start_after, lowest_active_start);
	REQUIRE(transaction_manager->GetLastCommit() == prev);
	REQUIRE(next_start_after == next_start_before);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t_pk(a INTEGER PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t_pk VALUES (1)"));
	prev = transaction_manager->GetLastCommit();

	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM t_pk WHERE a < 0"));
	transaction_manager->GetStartTimes(next_start_before, lowest_active_start);
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	transaction_manager->GetStartTimes(next_start_after, lowest_active_start);
	REQUIRE(transaction_manager->GetLastCommit() == prev);
	REQUIRE(next_start_after == next_start_before);

	// Rolled-back write does not advance last_commit.
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (42)"));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
	REQUIRE(transaction_manager->GetLastCommit() == prev);

	// In-place UPDATE, DELETE, and sequence usage each advance last_commit.
	REQUIRE_NO_FAIL(con.Query("UPDATE t SET a = 3 WHERE a = 1"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);
	prev = transaction_manager->GetLastCommit();

	REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE a = 2"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);
	prev = transaction_manager->GetLastCommit();

	REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE seq"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);
	prev = transaction_manager->GetLastCommit();

	REQUIRE_NO_FAIL(con.Query("SELECT nextval('seq')"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);
	prev = transaction_manager->GetLastCommit();

	// Read-only commit while another snapshot is active must keep last_commit below LowestVisibilityBound().
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION READ ONLY"));
	REQUIRE_NO_FAIL(con.Query("SELECT * FROM t"));
	REQUIRE(transaction_manager->GetLastCommit() < transaction_manager->LowestVisibilityBound());

	REQUIRE_NO_FAIL(con2.Query("SELECT * FROM t"));
	REQUIRE(transaction_manager->GetLastCommit() == prev);
	REQUIRE(transaction_manager->GetLastCommit() < transaction_manager->LowestVisibilityBound());

	// A concurrent write advances last_commit above the open reader's visibility bound.
	REQUIRE_NO_FAIL(con2.Query("INSERT INTO t VALUES (10)"));
	REQUIRE(transaction_manager->GetLastCommit() > prev);
	REQUIRE(transaction_manager->GetLastCommit() >= transaction_manager->LowestVisibilityBound());

	// Committing the reader advances LowestVisibilityBound() back past last_commit.
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	REQUIRE(transaction_manager->GetLastCommit() < transaction_manager->LowestVisibilityBound());
}
