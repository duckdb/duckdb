#include "catch.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("Replay ALTER COLUMN TYPE with an extension cast from the main database WAL", "[persistence]") {
	auto db_path = TestCreatePath("wal_extension_cast.db");
	DeleteDatabase(db_path);
	{
		DuckDB db(db_path);
		if (!db.ExtensionIsLoaded("json") || !db.ExtensionIsLoaded("icu")) {
			return;
		}
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("SET wal_autocheckpoint='1TB'"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (j JSON)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES ('{\"k\":1}')"));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE t ALTER COLUMN j TYPE MAP(VARCHAR, INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE l (j JSON[])"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO l VALUES (['{\"c\":2}', '[1]']::JSON[])"));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE l ALTER COLUMN j TYPE VARCHAR"));
		// ICU provides the cast from a named time zone
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE z (ts VARCHAR)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO z VALUES ('2024-01-01 08:00:00 Asia/Shanghai')"));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE z ALTER COLUMN ts TYPE TIMESTAMPTZ"));
	}
	DuckDB db(db_path);
	Connection con(db);
	auto result = con.Query("SELECT (SELECT j::VARCHAR FROM t), (SELECT j FROM l), (SELECT epoch(ts) FROM z)");
	REQUIRE(CHECK_COLUMN(result, 0, {"{k=1}"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"[{\"c\":2}, [1]]"}));
	REQUIRE(CHECK_COLUMN(result, 2, {1704067200.0}));
}
