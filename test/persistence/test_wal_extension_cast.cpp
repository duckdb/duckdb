#include "catch.hpp"
#include "duckdb/main/extension/linked_extension_registry.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("Replay ALTER COLUMN TYPE that needs an extension from the main database WAL", "[persistence]") {
	auto db_path = TestCreatePath("wal_extension_cast.db");
	DeleteDatabase(db_path);
	bool has_core_functions, has_json, has_icu;
	{
		DuckDB db(db_path);
		has_core_functions = db.ExtensionIsLoaded("core_functions");
		has_json = db.ExtensionIsLoaded("json");
		has_icu = db.ExtensionIsLoaded("icu");
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("SET wal_autocheckpoint='1TB'"));
		if (has_core_functions) {
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE s (v VARCHAR)"));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO s VALUES ('abc')"));
			REQUIRE_NO_FAIL(con.Query("ALTER TABLE s ALTER COLUMN v TYPE VARCHAR USING reverse(v)"));
		}
		if (has_json) {
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (j JSON)"));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES ('{\"k\":1}')"));
			REQUIRE_NO_FAIL(con.Query("ALTER TABLE t ALTER COLUMN j TYPE MAP(VARCHAR, INTEGER)"));
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE l (j JSON[])"));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO l VALUES (['{\"c\":2}', '[1]']::JSON[])"));
			REQUIRE_NO_FAIL(con.Query("ALTER TABLE l ALTER COLUMN j TYPE VARCHAR"));
		}
		if (has_icu) {
			// ICU provides the cast from a named time zone
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE z (ts VARCHAR)"));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO z VALUES ('2024-01-01 08:00:00 Asia/Shanghai')"));
			REQUIRE_NO_FAIL(con.Query("ALTER TABLE z ALTER COLUMN ts TYPE TIMESTAMPTZ"));
		}
	}
	DuckDB db(db_path);
	Connection con(db);
	if (has_core_functions) {
		auto result = con.Query("SELECT v FROM s");
		REQUIRE(CHECK_COLUMN(result, 0, {"cba"}));
	}
	if (has_json) {
		auto result = con.Query("SELECT (SELECT j::VARCHAR FROM t), (SELECT j FROM l)");
		REQUIRE(CHECK_COLUMN(result, 0, {"{k=1}"}));
		REQUIRE(CHECK_COLUMN(result, 1, {"[{\"c\":2}, [1]]"}));
	}
	if (has_icu) {
		auto result = con.Query("SELECT epoch(ts) FROM z");
		REQUIRE(CHECK_COLUMN(result, 0, {1704067200.0}));
	}
}

TEST_CASE("A database attached while a linked extension loads is not the main database", "[persistence]") {
	auto db_path = TestCreatePath("linked_extension_attach.db");
	DeleteDatabase(db_path);
	DBConfig config;
	LinkedExtension probe;
	probe.name = "auxiliary_attach_probe";
	probe.load = [](DuckDB &db) {
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS auxiliary"));
	};
	config.linked_extensions.push_back(probe);
	DuckDB db(db_path, &config);
	Connection con(db);
	auto result = con.Query("SELECT current_database()");
	REQUIRE(CHECK_COLUMN(result, 0, {"linked_extension_attach"}));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (i INTEGER)"));
	result = con.Query("SELECT database_name FROM duckdb_tables() WHERE table_name = 'tbl'");
	REQUIRE(CHECK_COLUMN(result, 0, {"linked_extension_attach"}));
}

TEST_CASE("Replay a macro from the main database WAL after a linked extension attaches a database", "[persistence]") {
	auto db_path = TestCreatePath("linked_extension_attach_macro.db");
	DeleteDatabase(db_path);
	{
		DuckDB db(db_path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(con.Query("SET wal_autocheckpoint='1TB'"));
		REQUIRE_NO_FAIL(con.Query("CREATE MACRO startup_inc(x) AS x + 1"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (v INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl VALUES (1)"));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE tbl ALTER COLUMN v TYPE BIGINT USING startup_inc(v)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE replay_default (v VARCHAR)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO replay_default VALUES ('x')"));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE replay_default ALTER COLUMN v TYPE VARCHAR USING current_database()"));
	}
	DBConfig config;
	LinkedExtension probe;
	probe.name = "auxiliary_attach_probe";
	probe.load = [](DuckDB &db) {
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS auxiliary"));
	};
	config.linked_extensions.push_back(probe);
	DuckDB db(db_path, &config);
	Connection con(db);
	auto result = con.Query("SELECT v FROM tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	result = con.Query("SELECT v FROM replay_default");
	REQUIRE(CHECK_COLUMN(result, 0, {"linked_extension_attach_macro"}));
}

TEST_CASE("A database detached in the transaction that modified it is not the default database", "[persistence]") {
	auto db = DuckDB::CreateEmpty();
	Connection con(*db);
	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS a"));
	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS b"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.t (i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("DETACH a"));
	REQUIRE_NO_FAIL(con.Query("DETACH IF EXISTS a"));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
}
