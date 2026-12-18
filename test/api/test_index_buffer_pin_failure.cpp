#include "catch.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("Test that a failed index buffer pin while a connection closes invalidates the database", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET debug_index_buffer_release = 'WHEN_IDLE'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (k BIGINT PRIMARY KEY, i BIGINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT range, range FROM range(5000)"));
	{
		// The open transaction keeps the deleted rows in use, so their clean-up waits for its end.
		Connection reader(db);
		REQUIRE_NO_FAIL(reader.Query("BEGIN"));
		REQUIRE_NO_FAIL(reader.Query("SELECT count(*) FROM t"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE k < 1000"));
		REQUIRE_NO_FAIL(con.Query("SET debug_fail_index_buffer_pin = 1"));
		// Closing the connection rolls its transaction back, which cleans up the committed delete.
	}
	auto result = con.Query("SELECT count(*) FROM t");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "invalidated"));
}
