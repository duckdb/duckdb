#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <chrono>
#include <thread>

using namespace duckdb;

TEST_CASE("Test GetTableNames does not alter view columns", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl(id INTEGER, x VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW v AS SELECT * FROM tbl"));

	for (bool qualified : {false, true}) {
		auto table_names = con.GetTableNames("SELECT * FROM v", qualified);
		REQUIRE(table_names.size() == 1);

		// extracting table names must not overwrite the view's cached column info
		auto result = con.Query(
		    "SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = 'v' ORDER BY column_index");
		REQUIRE(CHECK_COLUMN(result, 0, {"id", "x"}));
		REQUIRE(CHECK_COLUMN(result, 1, {"INTEGER", "VARCHAR"}));
	}
}

TEST_CASE("GetTableNames extracts write targets and scoped reads", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE backing(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW source_view AS SELECT * FROM backing"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO source_table() AS TABLE SELECT * FROM backing"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO source_value() AS (SELECT max(a) FROM backing)"));

	struct NameCase {
		const char *sql;
		unordered_set<string> expected;
		bool qualified = false;
	};
	const NameCase cases[] = {
	    {"UPDATE t1 SET a = 1", {"t1"}},
	    {"DELETE FROM t1", {"t1"}},
	    {"INSERT INTO t1 SELECT * FROM t2", {"t1", "t2"}},
	    {"MERGE INTO t1 USING t2 ON t1.a = t2.a WHEN MATCHED THEN DELETE", {"t1", "t2"}},
	    {"INSERT INTO t1 VALUES (1)", {"t1"}},
	    {"INSERT INTO t1 VALUES (1) LIMIT (SELECT count(*) FROM t2)", {"t1", "t2"}},
	    {"WITH c AS (SELECT * FROM t2) INSERT INTO t1 SELECT * FROM c", {"t1", "t2"}},
	    {"WITH t1 AS (SELECT * FROM t2) INSERT INTO t1 SELECT * FROM t1", {"t1", "t2"}},
	    {"INSERT INTO t1 SELECT * FROM source_view", {"t1", "backing"}},
	    {"INSERT INTO t1 SELECT * FROM source_table()", {"t1", "backing"}},
	    {"UPDATE t1 SET a = source_value()", {"t1", "backing"}},
	    {"UPDATE t1 AS dst SET a = (SELECT max(a) FROM t3 WHERE t3.a = dst.a) FROM t2 RETURNING dst.*",
	     {"t1", "t2", "t3"}},
	    {"DELETE FROM t1 USING t2 WHERE EXISTS (SELECT 1 FROM t3)", {"t1", "t2", "t3"}},
	    {"MERGE INTO t1 USING t2 ON true WHEN MATCHED THEN UPDATE SET a = (SELECT max(a) FROM t3)", {"t1", "t2", "t3"}},
	    {"UPDATE t1 SET a = DEFAULT RETURNING *", {"t1"}},
	    {"INSERT INTO t1 AS dst VALUES (DEFAULT) RETURNING *", {"t1"}},
	    {R"(INSERT INTO main."dst.one" SELECT * FROM main."src.two")",
	     {R"(main."dst.one")", R"(main."src.two")"},
	     true},
	    {"WITH changed AS (DELETE FROM t1 RETURNING a) SELECT * FROM changed", {"t1"}},
	    {"WITH changed AS (DELETE FROM t1 RETURNING a) SELECT 1", {"t1"}},
	    {"WITH changed AS (UPDATE t1 SET a = 1 FROM t2 RETURNING *) "
	     "SELECT * FROM changed UNION ALL SELECT a FROM t3",
	     {"t1", "t2", "t3"}},
	    {"WITH changed AS (UPDATE t1 SET a = 1 RETURNING a, a + 1 AS b) "
	     "SELECT * FROM changed UNION ALL SELECT a, a FROM t2",
	     {"t1", "t2"}},
	};

	for (bool target_exists : {false, true}) {
		if (target_exists) {
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE t1(a INTEGER); INSERT INTO t1 VALUES (57)"));
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE t2(a INTEGER); CREATE TABLE t3(a INTEGER)"));
		}
		for (const auto &entry : cases) {
			INFO(entry.sql << " (target exists: " << target_exists << ")");
			CHECK(con.GetTableNames(entry.sql, entry.qualified) == entry.expected);
		}
	}

	// For an existing target, RETURNING * must expose the target's actual column names and width.
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE wide_target(a INTEGER, b INTEGER); CREATE TABLE wide_source(a INTEGER, b INTEGER)"));
	const unordered_set<string> wide_target {"wide_target"};
	const unordered_set<string> wide_tables {"wide_target", "wide_source"};
	CHECK(con.GetTableNames("UPDATE wide_target SET a = 1 RETURNING * EXCLUDE (b)") == wide_target);
	CHECK(con.GetTableNames("WITH changed AS (UPDATE wide_target SET a = 1 RETURNING *) "
	                        "SELECT * FROM changed UNION ALL SELECT a, b FROM wide_source") == wide_tables);

	// Name extraction must preserve the target rows, including for data-modifying CTEs.
	auto result = con.Query("SELECT a FROM t1");
	REQUIRE(CHECK_COLUMN(result, 0, {57}));
	REQUIRE(result->RowCount() == 1);
	// Normal write binding still requires a real target, and the API still requires a single statement.
	REQUIRE(con.Query("UPDATE missing_table SET a = 1")->HasError());
	REQUIRE_THROWS(con.GetTableNames("DELETE FROM t1; DELETE FROM t2"));
}

TEST_CASE("GetTableNames uses target metadata for RETURNING", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE wide_target(a INTEGER, b INTEGER, c INTEGER GENERATED ALWAYS AS (a + b))"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE nested_target(s STRUCT(a INTEGER, b INTEGER))"));
	for (bool qualified : {false, true}) {
		const unordered_set<string> wide_target {"wide_target"};
		const unordered_set<string> nested_target {"nested_target"};
		CHECK(con.GetTableNames("INSERT INTO wide_target VALUES (1, 2) RETURNING COLUMNS('a') + 1", qualified) ==
		      wide_target);
		CHECK(con.GetTableNames("INSERT INTO nested_target DEFAULT VALUES RETURNING s.*", qualified) == nested_target);
		CHECK(con.GetTableNames("UPDATE wide_target SET a = 1 RETURNING COLUMNS('^c$') + 1", qualified) == wide_target);
		CHECK(con.GetTableNames("WITH changed AS (UPDATE wide_target SET a = 1 RETURNING COLUMNS('a') + 1) "
		                        "SELECT * FROM changed",
		                        qualified) == wide_target);
		const unordered_set<string> missing_target {qualified ? "absent_schema.missing_target" : "missing_target"};
		const unordered_set<string> missing_catalog {qualified ? "absent_catalog.absent_schema.missing_target"
		                                                       : "missing_target"};
		const unordered_set<string> union_sources {"wide_target", "missing_source"};
		const unordered_set<string> read_alias {qualified ? "wide_target AS src" : "wide_target"};
		const unordered_set<string> write_alias {qualified ? "main.wide_target" : "wide_target"};
		CHECK(con.GetTableNames("UPDATE absent_schema.missing_target SET a = 1", qualified) == missing_target);
		CHECK(con.GetTableNames("UPDATE absent_schema.missing_target SET a = 1 RETURNING a", qualified) ==
		      missing_target);
		CHECK(con.GetTableNames("INSERT INTO absent_catalog.absent_schema.missing_target VALUES (1) RETURNING a",
		                        qualified) == missing_catalog);
		CHECK(con.GetTableNames("SELECT * FROM wide_target UNION ALL SELECT * FROM missing_source", qualified) ==
		      union_sources);
		CHECK(con.GetTableNames("SELECT * FROM wide_target AS src", qualified) == read_alias);
		CHECK(con.GetTableNames("UPDATE main.wide_target AS dst SET a = 1 RETURNING dst.*", qualified) == write_alias);
	}
	REQUIRE(con.Query("SELECT * FROM wide_target")->RowCount() == 0);
}

TEST_CASE("GetTableNames binds the MERGE action without adding it to RETURNING *", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dst(k INTEGER); CREATE TABLE src(k INTEGER); "
	                          "CREATE TABLE unrelated(v INTEGER); "
	                          "CREATE MACRO pick_dep(x INTEGER) AS (SELECT max(v) FROM unrelated), (x VARCHAR) AS 20"));
	const string merge = "MERGE INTO dst USING src ON dst.k = src.k WHEN MATCHED THEN DELETE RETURNING ";
	const unordered_set<string> tables {"dst", "src"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(merge + "pick_dep('DELETE'::VARCHAR)", qualified) == tables);
		CHECK(con.GetTableNames(merge + "pick_dep(merge_action)", qualified) == tables);
		CHECK(con.GetTableNames(merge + "*", qualified) == tables);
		CHECK(con.GetTableNames(merge + "pick_dep(*COLUMNS(*))", qualified) ==
		      unordered_set<string> {"dst", "src", "unrelated"});
	}
	auto result = con.Query(merge + "*");
	REQUIRE(!result->HasError());
	CHECK(result->ColumnCount() == 1);
	REQUIRE_NO_FAIL(con.Query(merge + "pick_dep(merge_action)"));
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE dst ADD COLUMN merge_action INTEGER"));
	const unordered_set<string> physical {"dst", "src", "unrelated"};
	CHECK(con.GetTableNames(merge + "pick_dep(merge_action)") == physical);
}

TEST_CASE("GetTableNames preserves scalar function types in RETURNING", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE returning_values(id INTEGER, s VARCHAR, b BLOB, items INTEGER[]); "
	                          "INSERT INTO returning_values VALUES (1, 'abc', 'AB'::BLOB, [1, 2]); "
	                          "CREATE TABLE int_dep(v INTEGER); INSERT INTO int_dep VALUES (10); "
	                          "CREATE TABLE text_dep(v INTEGER); INSERT INTO text_dep VALUES (20); "
	                          "CREATE TABLE blob_dep(v INTEGER); INSERT INTO blob_dep VALUES (30); "
	                          "CREATE TABLE list_dep(v INTEGER); INSERT INTO list_dep VALUES (40); "
	                          "CREATE MACRO returning_dependency(p INTEGER) AS p + (SELECT max(v) FROM int_dep), "
	                          "(p VARCHAR) AS length(p) + (SELECT max(v) FROM text_dep), "
	                          "(p BLOB) AS octet_length(p) + (SELECT max(v) FROM blob_dep), "
	                          "(p INTEGER[]) AS len(p) + (SELECT max(v) FROM list_dep)"));

	struct ReturningCase {
		const char *expression;
		const char *dependency;
		int32_t result;
	};
	const ReturningCase cases[] = {{"s || 'x'", "text_dep", 24},
	                               {"b || b", "blob_dep", 34},
	                               {"items || items", "list_dep", 44},
	                               {"upper(s)", "text_dep", 23}};
	for (bool qualified : {false, true}) {
		for (const auto &entry : cases) {
			auto sql = "WITH changed AS (UPDATE returning_values SET id = 7 RETURNING " + string(entry.expression) +
			           " AS output) SELECT returning_dependency(output) FROM changed";
			INFO(sql);
			const unordered_set<string> expected {"returning_values", entry.dependency};
			CHECK(con.GetTableNames(sql, qualified) == expected);
			auto unchanged = con.Query("SELECT id FROM returning_values");
			REQUIRE(CHECK_COLUMN(unchanged, 0, {1}));
			auto result = con.Query(sql);
			REQUIRE(CHECK_COLUMN(result, 0, {entry.result}));
			REQUIRE_NO_FAIL(con.Query("UPDATE returning_values SET id = 1"));
		}
		const unordered_set<string> target {"returning_values"};
		CHECK(con.GetTableNames("UPDATE returning_values SET id = 7 RETURNING items || s", qualified) == target);
		const unordered_set<string> missing {"missing_target"};
		CHECK(con.GetTableNames("UPDATE missing_target SET id = 7 RETURNING s || 'x'", qualified) == missing);
	}
	REQUIRE(con.Query("UPDATE returning_values SET id = 7 RETURNING items || s")->HasError());
}

TEST_CASE("GetTableNames uses target metadata for DML expressions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE dst(id INTEGER PRIMARY KEY, s VARCHAR, n INTEGER, payload STRUCT(x INTEGER)); "
	              "INSERT INTO dst VALUES (1, 'xx', 0, {'x': 7}); "
	              "CREATE TABLE src(id INTEGER); INSERT INTO src VALUES (1); "
	              "CREATE TABLE integer_dependency(v INTEGER); INSERT INTO integer_dependency VALUES (100); "
	              "CREATE TABLE string_dependency(v INTEGER); INSERT INTO string_dependency VALUES (200); "
	              "CREATE MACRO dependency_value(arg INTEGER) AS arg + (SELECT max(v) FROM integer_dependency), "
	              "(arg VARCHAR) AS length(arg) + (SELECT max(v) FROM string_dependency)"));

	const char *update = "UPDATE dst SET n = dependency_value(s) RETURNING n";
	const char *update_from = "UPDATE dst AS target SET n = dependency_value(target.s) "
	                          "FROM missing_src WHERE target.id = missing_src.id";
	const char *update_struct = "UPDATE dst SET n = (SELECT payload.*) RETURNING n";
	const char *delete_using = "DELETE FROM dst AS target USING src WHERE target.id = src.id "
	                           "AND dependency_value(target.s) < 0";
	const char *merge = "MERGE INTO dst AS target USING src ON target.id = src.id "
	                    "AND dependency_value(target.s) > 0 WHEN MATCHED THEN UPDATE SET n = 9";
	const char *upsert = "INSERT INTO dst VALUES (1, 'xx', 0, NULL) ON CONFLICT (id) "
	                     "DO UPDATE SET n = dependency_value(s) RETURNING n";
	const char *upsert_excluded = "INSERT INTO dst AS target VALUES (1, 'text', 0, NULL) ON CONFLICT (id) "
	                              "DO UPDATE SET n = dependency_value(excluded.s) WHERE s IS NOT NULL RETURNING n";
	const char *upsert_filter = "INSERT INTO dst VALUES (1, 'text', 0, NULL) ON CONFLICT (id) "
	                            "DO UPDATE SET n = 5 WHERE dependency_value(excluded.s) > 0";
	const unordered_set<string> target_and_dependency {"dst", "string_dependency"};
	const unordered_set<string> with_source {"dst", "src", "string_dependency"};
	const unordered_set<string> with_missing_source {"dst", "missing_src", "string_dependency"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(update, qualified) == target_and_dependency);
		CHECK(con.GetTableNames(update_from, qualified) == with_missing_source);
		CHECK(con.GetTableNames(update_struct, qualified) == unordered_set<string> {"dst"});
		CHECK(con.GetTableNames(delete_using, qualified) == with_source);
		CHECK(con.GetTableNames(merge, qualified) == with_source);
		CHECK(con.GetTableNames(upsert, qualified) == target_and_dependency);
		CHECK(con.GetTableNames(upsert_excluded, qualified) == target_and_dependency);
		CHECK(con.GetTableNames(upsert_filter, qualified) == target_and_dependency);
	}

	auto updated = con.Query(update);
	REQUIRE(CHECK_COLUMN(updated, 0, {202}));
	auto destructured = con.Query(update_struct);
	REQUIRE(CHECK_COLUMN(destructured, 0, {7}));
	REQUIRE_NO_FAIL(con.Query(delete_using));
	REQUIRE_NO_FAIL(con.Query(merge));
	auto upserted = con.Query(upsert);
	REQUIRE(CHECK_COLUMN(upserted, 0, {202}));
	auto upserted_excluded = con.Query(upsert_excluded);
	REQUIRE(CHECK_COLUMN(upserted_excluded, 0, {204}));
}

TEST_CASE("GetTableNames extracts dependencies when the write target qualifier is ambiguous", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA amb"));
	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS amb"));
	const string sql = "WITH changed AS (UPDATE amb.t SET a = 1) SELECT Count FROM changed";
	const unordered_set<string> names {"t"};
	const unordered_set<string> qualified_names {"amb.t"};
	CHECK(con.GetTableNames(sql) == names);
	CHECK(con.GetTableNames(sql, true) == qualified_names);

	const string returning_sql = "UPDATE amb.t SET a = 1 RETURNING a + (SELECT max(v) FROM src)";
	const unordered_set<string> returning_names {"t", "src"};
	const unordered_set<string> qualified_returning_names {"amb.t", "src"};
	CHECK(con.GetTableNames(returning_sql) == returning_names);
	CHECK(con.GetTableNames(returning_sql, true) == qualified_returning_names);
}

TEST_CASE("GetTableNames distinguishes known and unknown wildcard widths in set operations", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_target(a INT, b INT); INSERT INTO width_target VALUES (7, 8)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_source(a INT, b INT); INSERT INTO width_source VALUES (1, 2)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_order(v INT); INSERT INTO width_order VALUES (5)"));

	struct WidthCase {
		const char *sql;
		unordered_set<string> expected;
	};
	const WidthCase cases[] = {
	    {"WITH changed AS (UPDATE width_target SET a = 1 RETURNING *) "
	     "SELECT * FROM changed UNION ALL SELECT * FROM width_source",
	     {"width_target", "width_source"}},
	    {"WITH changed AS (UPDATE width_target SET a = 1 RETURNING *) "
	     "SELECT * FROM changed UNION ALL SELECT * FROM missing_width_source",
	     {"width_target", "missing_width_source"}},
	    {"WITH changed AS (UPDATE missing_width_target SET a = 1 RETURNING *) "
	     "SELECT * FROM changed UNION ALL SELECT * FROM width_source",
	     {"missing_width_target", "width_source"}},
	    {"SELECT * FROM width_source UNION ALL SELECT * FROM missing_width_source",
	     {"width_source", "missing_width_source"}},
	    {"SELECT * FROM missing_width_source UNION ALL SELECT * FROM width_source ORDER BY b",
	     {"missing_width_source", "width_source"}},
	    {"SELECT * FROM width_source UNION ALL SELECT * FROM missing_width_source "
	     "ORDER BY (SELECT max(v) FROM width_order) LIMIT 1",
	     {"width_source", "missing_width_source", "width_order"}},
	    {"SELECT m.* FROM (SELECT * FROM missing_width_source) m, width_target "
	     "UNION ALL SELECT * FROM width_source",
	     {"missing_width_source", "width_target", "width_source"}},
	    {"WITH unknown_rows AS MATERIALIZED (SELECT * FROM missing_width_source) "
	     "SELECT * FROM unknown_rows UNION ALL SELECT * FROM width_source",
	     {"missing_width_source", "width_source"}},
	    {"SELECT * FROM (SELECT * FROM missing_width_source UNION ALL SELECT * FROM another_missing_source) u "
	     "UNION ALL SELECT * FROM width_source",
	     {"missing_width_source", "another_missing_source", "width_source"}},
	    {"SELECT width_source.* FROM width_source, missing_width_source UNION ALL SELECT * FROM width_target",
	     {"width_source", "missing_width_source", "width_target"}},
	    {"SELECT * FROM width_source INTERSECT SELECT * FROM missing_width_source",
	     {"width_source", "missing_width_source"}},
	    {"SELECT * FROM missing_width_source EXCEPT SELECT * FROM width_source",
	     {"width_source", "missing_width_source"}},
	    {"SELECT * FROM missing_width_source UNION ALL SELECT * FROM another_missing_source ORDER BY 2",
	     {"missing_width_source", "another_missing_source"}},
	    {"SELECT * FROM missing_width_source UNION ALL SELECT * FROM another_missing_source ORDER BY unknown_column",
	     {"missing_width_source", "another_missing_source"}},
	    {"SELECT * FROM missing_width_source UNION ALL SELECT * FROM another_missing_source "
	     "ORDER BY (SELECT max(v) FROM width_order), 2",
	     {"missing_width_source", "another_missing_source", "width_order"}},
	};

	for (bool qualified : {false, true}) {
		for (const auto &entry : cases) {
			INFO(entry.sql << " (qualified: " << qualified << ")");
			CHECK(con.GetTableNames(entry.sql, qualified) == entry.expected);
		}
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT a FROM missing_width_source UNION ALL SELECT a, b FROM width_source", qualified),
		    Catch::Contains("same number of result columns"));
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT * FROM missing_width_source UNION ALL SELECT a, b FROM width_source "
		                      "UNION ALL SELECT a FROM width_target",
		                      qualified),
		    Catch::Contains("same number of result columns"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT * FROM width_target UNION ALL SELECT * FROM missing_width_source "
		                                    "ORDER BY 3",
		                                    qualified),
		                  Catch::Contains("ORDER term out of range"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT * FROM missing_width_source UNION ALL SELECT * FROM width_source "
		                                    "ORDER BY 0",
		                                    qualified),
		                  Catch::Contains("ORDER term out of range"));
	}
	auto unchanged_target = con.Query("SELECT a FROM width_target");
	REQUIRE(CHECK_COLUMN(unchanged_target, 0, {7}));
	auto valid_union = con.Query("SELECT * FROM width_target UNION ALL SELECT * FROM width_source ORDER BY a");
	REQUIRE(CHECK_COLUMN(valid_union, 0, {1, 7}));
	REQUIRE_FAIL(con.Query("SELECT a FROM width_target UNION ALL SELECT * FROM width_source"));
	REQUIRE_FAIL(con.Query("SELECT * FROM width_target UNION ALL SELECT * FROM width_source ORDER BY 3"));
}

TEST_CASE("GetTableNames extracts STAR REPLACE dependencies", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE destination(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE input_table(a INTEGER); INSERT INTO input_table VALUES (1)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); INSERT INTO extra_table VALUES (42)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE shadowed_table(v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO omit_argument(value) AS 7"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_argument(value) AS value"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO second_argument(x, y) AS y"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO window_replace(ignored_arg) AS sum(1) + (SELECT max(v) FROM extra_table)"));

	const char *select_sql = "SELECT * REPLACE ((SELECT max(v) FROM extra_table) AS a) FROM input_table";
	struct NameCase {
		const char *sql;
		unordered_set<string> expected;
	};
	const NameCase cases[] = {
	    {"INSERT INTO destination SELECT * REPLACE ((SELECT max(v) FROM extra_table) AS a) FROM input_table",
	     {"destination", "input_table", "extra_table"}},
	    {select_sql, {"input_table", "extra_table"}},
	    {"SELECT * REPLACE ((SELECT max(v) FROM extra_table) AS a) FROM missing_input",
	     {"missing_input", "extra_table"}},
	    {"WITH scoped AS (SELECT v FROM shadowed_table) "
	     "SELECT (WITH scoped AS (SELECT v FROM extra_table) "
	     "SELECT input_table.* REPLACE ((SELECT max(v) FROM scoped) AS a)) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (sum((SELECT max(v) FROM extra_table)) AS a) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (sum((SELECT max(v) FROM extra_table)) OVER () AS a) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (window_replace((SELECT max(v) FROM shadowed_table)) OVER () AS a) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (window_replace((SELECT max(v) FROM shadowed_table)) OVER () AS a) FROM missing_input",
	     {"missing_input", "extra_table"}},
	    {"SELECT * REPLACE (main.count(*) OVER (PARTITION BY (SELECT max(v) FROM extra_table)) AS a) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (count(input_table.*) OVER (PARTITION BY (SELECT max(v) FROM extra_table)) AS a) "
	     "FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (count(missing_input.*) OVER (PARTITION BY (SELECT max(v) FROM extra_table)) AS a) "
	     "FROM missing_input",
	     {"missing_input", "extra_table"}},
	    {"SELECT * REPLACE (unnest([(SELECT max(v) FROM extra_table)]) AS a) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT (SELECT * REPLACE ((SELECT max(v) FROM extra_table) AS a) FROM input_table)",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE ((SELECT max(v) FROM extra_table) AS a) FROM input_table UNION ALL SELECT 1",
	     {"input_table", "extra_table"}},
	    {"WITH unused AS (SELECT v FROM shadowed_table) "
	     "SELECT * REPLACE (omit_argument((SELECT max(v) FROM extra_table)) AS a) FROM input_table",
	     {"input_table"}},
	    {"SELECT omit_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"input_table"}},
	    {"SELECT keep_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT grouping(a) + COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)) "
	     "FROM input_table GROUP BY ROLLUP(a)",
	     {"input_table", "extra_table"}},
	    {"SELECT grouping(a) + omit_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) "
	     "FROM input_table GROUP BY ROLLUP(a)",
	     {"input_table"}},
	    {"SELECT grouping(a) + COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)) "
	     "FROM missing_source GROUP BY ROLLUP(a)",
	     {"missing_source", "extra_table"}},
	    {"INSERT INTO destination "
	     "SELECT keep_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"destination", "input_table", "extra_table"}},
	    {"SELECT keep_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT omit_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"input_table"}},
	    {"SELECT keep_argument(coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)))) "
	     "FROM missing_input",
	     {"missing_input", "extra_table"}},
	    {"SELECT omit_argument(coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)))) "
	     "FROM missing_input",
	     {"missing_input"}},
	    {"INSERT INTO destination "
	     "SELECT keep_argument(list_value(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)))) "
	     "FROM missing_input",
	     {"destination", "missing_input", "extra_table"}},
	    {"SELECT keep_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)) + 1) FROM missing_input",
	     {"missing_input", "extra_table"}},
	    {"SELECT second_argument(1, *COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM missing_input",
	     {"missing_input", "extra_table"}},
	    {"SELECT second_argument(*COLUMNS(* REPLACE (unknown_scalar() AS a)), 1) FROM missing_input",
	     {"missing_input"}},
	    {"SELECT second_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) "
	     "FROM (VALUES (1)) AS prefix(p), missing_input",
	     {"missing_input", "extra_table"}},
	    {"SELECT second_argument(*COLUMNS(* REPLACE (unknown_scalar() AS a))) "
	     "FROM missing_input, (VALUES (1)) AS suffix(s)",
	     {"missing_input"}},
	    {"SELECT second_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) "
	     "FROM input_table, shadowed_table",
	     {"input_table", "shadowed_table"}},
	    {"SELECT coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) "
	     "FROM (SELECT * FROM input_table) AS t",
	     {"input_table", "extra_table"}},
	    {"SELECT omit_argument(unknown_db.unknown_schema.unknown_call("
	     "COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)))) FROM input_table",
	     {"input_table"}},
	    {"SELECT omit_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) "
	     "+ COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT keep_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) "
	     "FROM (VALUES (1)) AS t(a)",
	     {"extra_table"}},
	    {"SELECT * REPLACE ((SELECT max(v) FROM extra_table) AS a) FROM (VALUES (1)) AS t(a)", {"extra_table"}},
	    {"SELECT a FROM input_table ORDER BY COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))",
	     {"input_table", "extra_table"}},
	    {"SELECT DISTINCT ON (COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) a FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT a FROM input_table WHERE COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a)) > 0",
	     {"input_table", "extra_table"}},
	};

	for (bool qualified : {false, true}) {
		for (const auto &entry : cases) {
			INFO(entry.sql << " (qualified: " << qualified << ")");
			CHECK(con.GetTableNames(entry.sql, qualified) == entry.expected);
		}
		CHECK_THROWS_WITH(con.GetTableNames("SELECT 1 FROM input_table WHERE sum(1) > 0", qualified),
		                  Catch::Contains("WHERE clause cannot contain aggregates"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT 1 FROM input_table WHERE row_number() OVER () > 0", qualified),
		                  Catch::Contains("WHERE clause cannot contain window functions"));
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT * REPLACE (sum(no_such_function((SELECT max(v) FROM extra_table))) AS a) "
		                      "FROM input_table",
		                      qualified),
		    Catch::Contains("no_such_function does not exist"));
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT * REPLACE (no_such_window((SELECT max(v) FROM extra_table)) OVER () AS a) "
		                      "FROM input_table",
		                      qualified),
		    Catch::Contains("no_such_window does not exist"));
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT * REPLACE (no_such_window((SELECT max(v) FROM extra_table)) OVER () AS a) "
		                      "FROM missing_input",
		                      qualified),
		    Catch::Contains("Aggregate Function with name no_such_window does not exist"));
	}

	auto destination_result = con.Query("SELECT count(*) FROM destination");
	REQUIRE_FALSE(destination_result->HasError());
	REQUIRE(CHECK_COLUMN(destination_result, 0, {0}));
	auto normal_result = con.Query(select_sql);
	REQUIRE(CHECK_COLUMN(normal_result, 0, {42}));
	REQUIRE_FAIL(con.Query("SELECT a FROM input_table WHERE sum((SELECT max(v) FROM extra_table)) > 0"));
}

TEST_CASE("GetTableNames preserves unpacked replacements on UNION placeholder names", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); INSERT INTO extra_table VALUES (42)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_argument(x) AS x, (x, y) AS x + y"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO omit_argument(x) AS 7"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_first(x, y) AS x"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_second(x, y, z) AS y; CREATE MACRO keep_third(x, y, z) AS z"));

	const string source = "(SELECT * FROM missing_input UNION ALL SELECT 1 AS fallback_name)";
	const string replacement = "*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))";
	const string coalesce = "SELECT coalesce(" + replacement + ") FROM ";
	const string direct = coalesce + "(SELECT * FROM missing_input UNION ALL SELECT 1 AS a) q";
	const string forwarded = "WITH q AS (SELECT * FROM " + source + " nested) " + coalesce + "q";
	const string aliased_cte = "WITH q(stable) AS (SELECT * FROM " + source + " nested) " + coalesce + "q";
	const string known_prefix = "SELECT keep_first(" + replacement +
	                            ") "
	                            "FROM (SELECT 0 AS stable, * FROM missing_input UNION ALL SELECT 1, 2) q";
	const string expanded =
	    "(SELECT unnest(NULL::STRUCT(first_col INTEGER, second_col INTEGER)), q.* FROM " + source + " q) expanded";
	const string interpolated = "SELECT coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS prefix_a))) "
	                            "FROM (SELECT COLUMNS('^[^s]') AS 'prefix_\\0' FROM (SELECT 0 AS stable, q.* FROM " +
	                            source + " q) projected) renamed";
	const unordered_set<string> input {"missing_input"};
	const unordered_set<string> with_replacement {"missing_input", "extra_table"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(direct, qualified) == with_replacement);
		CHECK(con.GetTableNames(forwarded, qualified) == with_replacement);
		CHECK(con.GetTableNames("SELECT keep_argument(" + replacement + ") FROM " + source + " q", qualified) ==
		      with_replacement);
		CHECK(con.GetTableNames("SELECT omit_argument(" + replacement + ") FROM " + source + " q", qualified) == input);
		CHECK(con.GetTableNames(coalesce + source + " q(stable)", qualified) == input);
		CHECK(con.GetTableNames(aliased_cte, qualified) == input);
		CHECK(con.GetTableNames(known_prefix, qualified) == input);
		CHECK(con.GetTableNames("SELECT keep_second(" + replacement + ") FROM " + expanded, qualified) == input);
		CHECK(con.GetTableNames("SELECT keep_third(" + replacement + ") FROM " + expanded, qualified) ==
		      with_replacement);
		CHECK(con.GetTableNames(interpolated, qualified) == with_replacement);
		CHECK_THROWS_WITH(con.GetTableNames("SELECT #2 FROM " + source + " q", qualified),
		                  Catch::Contains("Positional reference 2 out of range"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(a INTEGER); INSERT INTO missing_input VALUES (2)"));
	auto result = con.Query(direct);
	REQUIRE(CHECK_COLUMN(result, 0, {42, 42}));
	auto renamed = con.Query(interpolated);
	REQUIRE(CHECK_COLUMN(renamed, 0, {42, 42}));
}

TEST_CASE("GetTableNames preserves dependencies through uncertain column names", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); INSERT INTO extra_table VALUES (42); "
	                          "CREATE TABLE known_input(a INTEGER, b INTEGER); "
	                          "CREATE MACRO keep_first(x, y) AS x; CREATE MACRO keep_second(x, y, z) AS y"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO provisional_rows() AS TABLE SELECT *, 0 AS tail FROM missing_input"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW provisional_view AS SELECT *, 0 AS tail FROM missing_input"));
	REQUIRE_NO_FAIL(con.Query("DROP TABLE missing_input"));

	const string replacement = "*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS ";
	const string by_name = "SELECT coalesce(" + replacement +
	                       "a))) FROM (SELECT * FROM (SELECT * FROM missing_input UNION ALL "
	                       "SELECT a, b FROM known_input) q UNION ALL BY NAME SELECT 2 AS c) r";
	const string direct_by_name =
	    "SELECT coalesce(" + replacement + "a))) FROM (SELECT * FROM missing_input UNION ALL BY NAME SELECT 2 AS c) r";
	const string padding = "SELECT keep_first(" + replacement +
	                       "b))) FROM (SELECT * FROM missing_input UNION ALL SELECT 1 AS a, 2 AS b) u";
	const string fixed_prefix =
	    "WITH q AS (SELECT 0 AS stable, * FROM missing_input) SELECT keep_first(" + replacement + "a))) FROM q";
	const string derived_alias = "SELECT keep_second(" + replacement +
	                             "b))) FROM (SELECT * FROM (SELECT *, 0 AS tail FROM missing_input) q(a, b) "
	                             "UNION ALL SELECT 1, 2, 3) u";
	const string macro_alias = "SELECT keep_second(" + replacement +
	                           "b))) FROM (SELECT * FROM provisional_rows() q(a, b) UNION ALL SELECT 1, 2, 3) u";
	const string view_alias = "SELECT keep_second(" + replacement +
	                          "b))) FROM (SELECT * FROM provisional_view q(a, b) UNION ALL SELECT 1, 2, 3) u";
	const char *filtered = "SELECT COLUMNS('^x') FROM (SELECT *, 0 AS x FROM missing_input UNION ALL SELECT 1, 2) q "
	                       "UNION ALL SELECT 3, 4";
	const unordered_set<string> missing {"missing_input"};
	const unordered_set<string> with_dependency {"missing_input", "extra_table"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(by_name, qualified) ==
		      unordered_set<string> {"known_input", "missing_input", "extra_table"});
		CHECK(con.GetTableNames(direct_by_name, qualified) == with_dependency);
		CHECK(con.GetTableNames(padding, qualified) == with_dependency);
		CHECK(con.GetTableNames(fixed_prefix, qualified) == missing);
		CHECK(con.GetTableNames(derived_alias, qualified) == with_dependency);
		CHECK(con.GetTableNames(macro_alias, qualified) == with_dependency);
		CHECK(con.GetTableNames(view_alias, qualified) == with_dependency);
		CHECK(con.GetTableNames(filtered, qualified) == missing);
		CHECK_THROWS_WITH(con.GetTableNames("SELECT coalesce(*COLUMNS(* REPLACE (no_such_function() AS a))) "
		                                    "FROM (SELECT * FROM (SELECT * FROM missing_input UNION ALL "
		                                    "SELECT a, b FROM known_input) q UNION ALL BY NAME SELECT 2 AS c) r",
		                                    qualified),
		                  Catch::Contains("no_such_function"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(a INTEGER, b INTEGER)"));
	CHECK(con.GetTableNames(by_name) == unordered_set<string> {"known_input", "missing_input", "extra_table"});
	REQUIRE_NO_FAIL(con.Query(by_name));
}

TEST_CASE("GetTableNames discovers replacements beyond an aliased wildcard prefix", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query(
	    "CREATE TABLE dest(v INTEGER); CREATE TABLE extra_table(v INTEGER); INSERT INTO extra_table VALUES (77); "
	    "CREATE MACRO keep_arg(x) AS x; CREATE MACRO omit_arg(x) AS 42"));
	const string expr = "coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS b)))";
	const string source = " FROM (SELECT * FROM missing_input) q(a)";
	const unordered_set<string> with_replacement {"extra_table", "missing_input"};
	const unordered_set<string> input_only {"missing_input"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT " + expr + source, qualified) == with_replacement);
		const unordered_set<string> inserted {"dest", "extra_table", "missing_input"};
		CHECK(con.GetTableNames("INSERT INTO dest SELECT " + expr + source, qualified) == inserted);
		CHECK(con.GetTableNames("SELECT keep_arg(" + expr + ")" + source, qualified) == with_replacement);
		CHECK(con.GetTableNames("SELECT omit_arg(" + expr + ")" + source, qualified) == input_only);
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(a INTEGER)"));
	CHECK(con.GetTableNames("SELECT " + expr + source) == input_only);
	CHECK(con.GetTableNames("SELECT keep_arg(" + expr + ")" + source) == input_only);
	REQUIRE_NO_FAIL(
	    con.Query("ALTER TABLE missing_input ADD COLUMN b INTEGER; INSERT INTO missing_input VALUES (NULL, 5)"));
	auto result = con.Query("SELECT keep_arg(" + expr + ")" + source);
	REQUIRE(CHECK_COLUMN(result, 0, {77}));
}

TEST_CASE("GetTableNames preserves the first operand's fixed prefix in UNION BY NAME", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query(
	    "CREATE TABLE dest(v INTEGER); CREATE TABLE extra_table(v INTEGER); CREATE MACRO keep_first(x, y) AS x"));
	const string query = "SELECT keep_first(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS b))) "
	                     "FROM (SELECT 0 AS a UNION ALL BY NAME SELECT * FROM missing_input) u";
	const unordered_set<string> input_only {"missing_input"};
	CHECK(con.GetTableNames(query) == input_only);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(b INTEGER)"));
	CHECK(con.GetTableNames(query) == input_only);
	auto result = con.Query(query);
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

TEST_CASE("GetTableNames preserves macro argument use across uncertain replacement positions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE extra_table(v INTEGER); CREATE TABLE wide(c1 INTEGER, c2 INTEGER, c3 INTEGER); "
	              "CREATE MACRO keep_arg(x) AS x; CREATE MACRO drop_arg(x) AS 42; "
	              "CREATE MACRO keep_last(x, y, z) AS z; CREATE MACRO keep_plus(x) AS x + 0; "
	              "CREATE MACRO drop_plus(x) AS 42 + 0"));
	const string unpack = "*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS c1))";
	const string source = " FROM (SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u";
	const unordered_set<string> with_replacement {"extra_table", "missing_input", "wide"};
	const unordered_set<string> inputs {"missing_input", "wide"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT keep_arg(coalesce(" + unpack + "))" + source, qualified) == with_replacement);
		CHECK(con.GetTableNames("SELECT drop_arg(coalesce(" + unpack + "))" + source, qualified) == inputs);
		CHECK(con.GetTableNames("SELECT keep_plus(coalesce(" + unpack + "))" + source, qualified) == with_replacement);
		CHECK(con.GetTableNames("SELECT drop_plus(coalesce(" + unpack + "))" + source, qualified) == inputs);
		CHECK(con.GetTableNames("SELECT keep_last(" + unpack + ")" + source, qualified) == with_replacement);
	}
}

TEST_CASE("GetTableNames preserves type-dependent COALESCE macro overloads", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); CREATE TABLE wide(c1 INTEGER, c2 BIGINT); "
	                          "CREATE TABLE first_dep(a INTEGER); CREATE TABLE second_dep(b INTEGER); "
	                          "CREATE MACRO choose_arg(x INTEGER) AS (SELECT max(a) FROM first_dep), "
	                          "(x BIGINT) AS (SELECT max(b) FROM second_dep)"));
	const unordered_set<string> tables {"extra_table", "first_dep", "missing_input", "second_dep", "wide"};
	CHECK(con.GetTableNames("SELECT choose_arg(coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS c1)))) "
	                        "FROM (SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u") == tables);
	CHECK(con.GetTableNames(
	          "SELECT abs(choose_arg(coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS c1))))) "
	          "FROM (SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u") == tables);
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO wrap_value(x) AS coalesce(x, 0); CREATE MACRO choose_window(x INTEGER) AS "
	                          "sum(x) + (SELECT max(a) FROM first_dep), "
	                          "(x BIGINT) AS sum(x) + (SELECT max(b) FROM second_dep)"));
	const string window =
	    "SELECT choose_window(coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS c1)))) "
	    "OVER () FROM (SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(window, qualified) == tables);
		CHECK(
		    con.GetTableNames(
		        "SELECT choose_arg(wrap_value(coalesce(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS c1))))) "
		        "FROM (SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u",
		        qualified) == tables);
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(c2 INTEGER, c1 INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(window));
}

TEST_CASE("GetTableNames preserves unpacked macro argument positions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE wide(a INTEGER, b INTEGER GENERATED ALWAYS AS (a + 1))"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO wide VALUES (3)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra(v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO pick_first(x, y := 0) AS x"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO pick_second(x, y) AS y"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO pick_middle(x, y := 0, z := 0) AS y"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_arg(x) AS x"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO omit_arg(x) AS 0"));

	const char *discarded = "SELECT pick_first(*COLUMNS(* REPLACE (no_such_scalar() AS b))) FROM wide";
	auto actual = con.Query(discarded);
	REQUIRE(CHECK_COLUMN(actual, 0, {3}));
	for (bool qualified : {false, true}) {
		const unordered_set<string> only_wide {"wide"};
		const unordered_set<string> with_extra {"wide", "extra"};
		const unordered_set<string> missing_and_wide {"missing", "wide"};
		CHECK(con.GetTableNames("SELECT keep_arg(*COLUMNS(* REPLACE ((SELECT max(a) FROM wide) AS v))) "
		                        "FROM (SELECT * FROM extra) d",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames("SELECT keep_arg(*COLUMNS(* REPLACE ((SELECT max(a) FROM wide) AS v))) "
		                        "FROM missing",
		                        qualified) == missing_and_wide);
		CHECK(con.GetTableNames("SELECT keep_arg(keep_arg(*COLUMNS(* REPLACE ((SELECT max(a) FROM wide) AS v)))) "
		                        "FROM missing",
		                        qualified) == missing_and_wide);
		CHECK(con.GetTableNames("SELECT pick_first(*COLUMNS(* REPLACE (no_such_scalar() AS v))) FROM missing",
		                        qualified) == unordered_set<string> {"missing"});
		CHECK(con.GetTableNames("SELECT omit_arg(*COLUMNS(* REPLACE (no_such_scalar() AS v))) "
		                        "FROM missing",
		                        qualified) == unordered_set<string> {"missing"});
		CHECK(con.GetTableNames("SELECT pick_middle(*COLUMNS(* REPLACE ((SELECT max(v) FROM absent) AS v))) "
		                        "FROM (SELECT * FROM wide) d, extra",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames("SELECT pick_middle(*COLUMNS(* REPLACE ((SELECT max(v) FROM absent) AS v))) "
		                        "FROM (SELECT * FROM wide) d, (VALUES (7)) t(v)",
		                        qualified) == only_wide);
		CHECK(con.GetTableNames("SELECT pick_second(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra) AS b))) "
		                        "FROM (SELECT * FROM wide) d",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames("SELECT pick_first(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra) AS a))) "
		                        "FROM (SELECT * FROM wide) d",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames("SELECT pick_first(*COLUMNS(* REPLACE ((SELECT max(a) FROM wide) AS v))) "
		                        "FROM extra, (VALUES (7)) t(b)",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames(discarded, qualified) == only_wide);
		CHECK(con.GetTableNames("SELECT pick_first(*COLUMNS(* REPLACE ((SELECT max(v) FROM absent) AS b))) FROM wide",
		                        qualified) == only_wide);
		CHECK(con.GetTableNames("SELECT pick_first(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra) AS a))) FROM wide",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames("SELECT pick_second(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra) AS b))) FROM wide",
		                        qualified) == with_extra);
		CHECK(con.GetTableNames("SELECT pick_second(*COLUMNS(* REPLACE (no_such_scalar() AS a))) FROM wide",
		                        qualified) == only_wide);
	}
}

TEST_CASE("GetTableNames preserves trailing columns in a positional UNION", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); INSERT INTO extra_table VALUES (42); "
	                          "CREATE TABLE other_table(v INTEGER); "
	                          "CREATE MACRO keep_second(x, y, z) AS y; CREATE MACRO keep_third(x, y, z) AS z; "
	                          "CREATE MACRO typed_dep(x INTEGER) AS (SELECT max(v) FROM other_table), "
	                          "(x VARCHAR) AS (SELECT max(v) FROM extra_table)"));
	const string cte = "WITH changed AS (UPDATE missing_target SET a = 7 RETURNING *) ";
	const string union_suffix = " UNION ALL SELECT 1, 2, 3) q";
	const string direct = "(SELECT *, 0 AS tail FROM changed" + union_suffix;
	const string forwarded = "(SELECT * FROM (SELECT *, 0 AS tail FROM changed) s" + union_suffix;
	const string conflicting_name = "(SELECT *, 0 AS tail FROM changed UNION ALL SELECT 1 AS x, 2 AS tail, 3 AS z) q";
	const string replacement = "(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS tail))) FROM ";
	const string typed = "(SELECT *, 'tail' AS tail FROM changed" + union_suffix;
	const unordered_set<string> target {"missing_target"};
	const unordered_set<string> with_replacement {"missing_target", "extra_table"};
	for (bool qualified : {false, true}) {
		for (const auto &source : {direct, forwarded, conflicting_name}) {
			CHECK(con.GetTableNames(cte + "SELECT keep_second" + replacement + source, qualified) == target);
			CHECK(con.GetTableNames(cte + "SELECT keep_third" + replacement + source, qualified) == with_replacement);
		}
		CHECK(con.GetTableNames(cte + "SELECT typed_dep(tail) FROM " + typed, qualified) == with_replacement);
	}
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE missing_target(a INTEGER, b INTEGER); INSERT INTO missing_target VALUES (1, 2)"));
	auto result = con.Query(cte + "SELECT keep_third" + replacement + direct);
	REQUIRE(CHECK_COLUMN(result, 0, {42, 42}));
}

TEST_CASE("Test GetTableNames", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	unordered_set<string> table_names;

	// standard
	table_names = con.GetTableNames("SELECT * FROM my_table");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table"));

	// fetch a specific column
	table_names = con.GetTableNames("SELECT col_a FROM my_table");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table"));

	// multiple tables
	table_names = con.GetTableNames("SELECT * FROM my_table1, my_table2, my_table3");
	REQUIRE(table_names.size() == 3);
	REQUIRE(table_names.count("my_table1"));
	REQUIRE(table_names.count("my_table2"));
	REQUIRE(table_names.count("my_table3"));

	// same table is mentioned multiple times
	table_names = con.GetTableNames("SELECT col_a FROM my_table, my_table m2, my_table m3");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table"));

	// cte
	table_names = con.GetTableNames("WITH cte AS (SELECT * FROM my_table) SELECT * FROM cte");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table"));

	// subqueries
	table_names = con.GetTableNames("SELECT * FROM (SELECT * FROM (SELECT * FROM my_table) bla) bla3");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table"));

	// join
	table_names = con.GetTableNames("SELECT col_a FROM my_table JOIN my_table2 ON (my_table.col_b=my_table2.col_d)");
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("my_table"));
	REQUIRE(table_names.count("my_table2"));

	// scalar subquery
	table_names = con.GetTableNames("SELECT (SELECT COUNT(*) FROM my_table)");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table"));

	// set operations
	table_names =
	    con.GetTableNames("SELECT * FROM my_table UNION ALL SELECT * FROM my_table2 INTERSECT SELECT * FROM my_table3");
	REQUIRE(table_names.size() == 3);
	REQUIRE(table_names.count("my_table"));
	REQUIRE(table_names.count("my_table2"));
	REQUIRE(table_names.count("my_table3"));

	// window functions
	table_names = con.GetTableNames("SELECT row_number() OVER (ORDER BY (SELECT i+j FROM my_table2)) FROM my_table");
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("my_table"));
	REQUIRE(table_names.count("my_table2"));

	// views are expanded
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE my_table_for_view(i INT)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW v1 AS SELECT * FROM my_table_for_view"));

	table_names = con.GetTableNames("SELECT col_a FROM v1");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("my_table_for_view"));

	// * exclude
	table_names = con.GetTableNames("select * exclude (x) from df");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("df"));

	// * replace
	table_names = con.GetTableNames("select * replace (42 as x) from df");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("df"));

	// qualified with schema.table and catalog.schema.table
	string query = "SELECT * FROM schema1.table1, catalog2.schema2.table2";
	table_names = con.GetTableNames(query, true);
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("schema1.table1"));
	REQUIRE(table_names.count("catalog2.schema2.table2"));

	// qualified and escaped
	query = "SELECT * FROM schema1.table1, catalog3.\"schema.2\".\"table.2\"";
	table_names = con.GetTableNames(query, true);
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("schema1.table1"));
	REQUIRE(table_names.count("catalog3.\"schema.2\".\"table.2\""));

	// With alias
	query = "SELECT * FROM schema1.table1 alias1, catalog3.\"schema.2\".\"table.2\" alias2";
	table_names = con.GetTableNames(query, true); // qualified
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("schema1.table1 AS alias1"));
	REQUIRE(table_names.count("catalog3.\"schema.2\".\"table.2\" AS alias2"));
	table_names = con.GetTableNames(query); // default
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("table1"));
	REQUIRE(table_names.count("table.2"));

	// generate_series
	table_names = con.GetTableNames("with series_generator as (select * from generate_series(TIMESTAMP '2001-04-10', "
	                                "TIMESTAMP '2001-04-11', INTERVAL 1 HOUR)) select * from series_generator");
	REQUIRE(table_names.empty());

	// table CTA
	table_names = con.GetTableNames("CREATE TABLE some_cataloag.some_schema.some_table (a INT)");
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("some_table"));

	table_names = con.GetTableNames("CREATE TABLE some_cataloag.some_schema.some_table (a INT)", true);
	REQUIRE(table_names.size() == 1);
	REQUIRE(table_names.count("some_cataloag.some_schema.some_table"));

	table_names = con.GetTableNames("CREATE TABLE some_cataloag.some_schema.some_table AS SELECT * FROM my_table");
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("some_table"));
	REQUIRE(table_names.count("my_table"));

	table_names = con.GetTableNames("CREATE TEMP TABLE new_temp_table AS SELECT * FROM my_table");
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("new_temp_table"));
	REQUIRE(table_names.count("my_table"));

	// CREATE TABLE IF NOT EXISTS
	table_names = con.GetTableNames("CREATE TABLE IF NOT EXISTS my_schema.new_table4 AS SELECT * FROM my_table");
	REQUIRE(table_names.size() == 2);
	REQUIRE(table_names.count("new_table4"));
	REQUIRE(table_names.count("my_table"));

	if (!db.ExtensionIsLoaded("tpch")) {
		return;
	}

	// TPCH
	// run all TPC-H queries twice
	// one WITHOUT the tables in the catalog
	// once WITH the tables in the catalog
	for (idx_t i = 0; i < 2; i++) {
		table_names = con.GetTableNames("PRAGMA tpch(1)");
		REQUIRE(table_names.size() == 1);
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(2)");
		REQUIRE(table_names.size() == 5);
		REQUIRE(table_names.count("part"));
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("partsupp"));
		REQUIRE(table_names.count("nation"));
		REQUIRE(table_names.count("region"));

		table_names = con.GetTableNames("PRAGMA tpch(3)");
		REQUIRE(table_names.size() == 3);
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(4)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(5)");
		REQUIRE(table_names.size() == 6);
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("nation"));
		REQUIRE(table_names.count("region"));

		table_names = con.GetTableNames("PRAGMA tpch(6)");
		REQUIRE(table_names.size() == 1);
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(7)");
		REQUIRE(table_names.size() == 5);
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("nation"));

		table_names = con.GetTableNames("PRAGMA tpch(8)");
		REQUIRE(table_names.size() == 7);
		REQUIRE(table_names.count("part"));
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("nation"));
		REQUIRE(table_names.count("region"));

		table_names = con.GetTableNames("PRAGMA tpch(9)");
		REQUIRE(table_names.size() == 6);
		REQUIRE(table_names.count("part"));
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("partsupp"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("nation"));

		table_names = con.GetTableNames("PRAGMA tpch(10)");
		REQUIRE(table_names.size() == 4);
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("nation"));

		table_names = con.GetTableNames("PRAGMA tpch(11)");
		REQUIRE(table_names.size() == 3);
		REQUIRE(table_names.count("partsupp"));
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("nation"));

		table_names = con.GetTableNames("PRAGMA tpch(12)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(13)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("orders"));

		table_names = con.GetTableNames("PRAGMA tpch(14)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("part"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(15)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(16)");
		REQUIRE(table_names.size() == 3);
		REQUIRE(table_names.count("partsupp"));
		REQUIRE(table_names.count("part"));
		REQUIRE(table_names.count("supplier"));

		table_names = con.GetTableNames("PRAGMA tpch(17)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("part"));

		table_names = con.GetTableNames("PRAGMA tpch(18)");
		REQUIRE(table_names.size() == 3);
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(19)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("part"));

		table_names = con.GetTableNames("PRAGMA tpch(20)");
		REQUIRE(table_names.size() == 5);
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("nation"));
		REQUIRE(table_names.count("partsupp"));
		REQUIRE(table_names.count("part"));
		REQUIRE(table_names.count("lineitem"));

		table_names = con.GetTableNames("PRAGMA tpch(21)");
		REQUIRE(table_names.size() == 4);
		REQUIRE(table_names.count("supplier"));
		REQUIRE(table_names.count("lineitem"));
		REQUIRE(table_names.count("orders"));
		REQUIRE(table_names.count("nation"));

		table_names = con.GetTableNames("PRAGMA tpch(22)");
		REQUIRE(table_names.size() == 2);
		REQUIRE(table_names.count("customer"));
		REQUIRE(table_names.count("orders"));

		REQUIRE_NO_FAIL(con.Query("CALL dbgen(sf=0)"));
	}
}

TEST_CASE("GetTableNames extracts both sides of row-valued subquery comparisons", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE wide(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE input_table(a INTEGER)"));
	const unordered_set<string> names {"wide", "input_table"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT ((SELECT max(a) FROM input_table), 2) IN (SELECT * FROM wide)", qualified) ==
		      names);
		CHECK(con.GetTableNames("SELECT 1 FROM (SELECT row(a, 2) AS r FROM input_table) t "
		                        "WHERE r IN (SELECT * FROM wide)",
		                        qualified) == names);
		CHECK(con.GetTableNames("SELECT 1 FROM input_table WHERE (a, 2) >= ALL (SELECT * FROM wide)", qualified) ==
		      names);
		CHECK_THROWS_WITH(con.GetTableNames("SELECT 1 FROM input_table WHERE (no_such_function(a), 2) "
		                                    "IN (SELECT * FROM wide)",
		                                    qualified),
		                  Catch::Contains("no_such_function does not exist"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT NULL IN (SELECT * FROM wide)", qualified),
		                  Catch::Contains("Subquery returns 2 columns - expected 1"));
	}
	REQUIRE_FAIL(con.Query("SELECT (1, 2, 3) IN (SELECT * FROM wide)"));
}

TEST_CASE("GetTableNames preserves positional widths in recursive CTEs", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_source(a INTEGER, b INTEGER)"));
	const unordered_set<string> names {"width_source", "missing_width_source"};
	const char *unknown_recursive =
	    "WITH RECURSIVE r AS (SELECT * FROM width_source UNION ALL "
	    "SELECT missing_width_source.* FROM missing_width_source CROSS JOIN r WHERE false) SELECT r.b FROM r";
	const char *unknown_anchor =
	    "WITH RECURSIVE r AS (SELECT * FROM missing_width_source UNION ALL "
	    "SELECT r.* FROM r CROSS JOIN width_source WHERE false) SELECT * FROM r UNION ALL SELECT * FROM width_source";
	const char *unknown_self_reference =
	    "WITH RECURSIVE r AS (SELECT * FROM missing_width_source UNION ALL "
	    "(SELECT r.* FROM r WHERE false UNION ALL SELECT * FROM width_source WHERE false)) SELECT * FROM r";
	const char *wider_recursive = "WITH RECURSIVE r AS (SELECT * FROM missing_width_source UNION ALL "
	                              "SELECT width_source.* FROM width_source CROSS JOIN r WHERE false) "
	                              "SELECT * FROM r UNION ALL SELECT * FROM width_source";
	const char *incompatible =
	    "WITH RECURSIVE r AS (SELECT * FROM width_source UNION ALL SELECT r.a FROM r WHERE false) SELECT * FROM r";

	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(unknown_recursive, qualified) == names);
		CHECK(con.GetTableNames(unknown_anchor, qualified) == names);
		CHECK(con.GetTableNames(unknown_self_reference, qualified) == names);
		CHECK(con.GetTableNames(wider_recursive, qualified) == names);
		CHECK_THROWS_WITH(
		    con.GetTableNames(incompatible, qualified),
		    Catch::Contains("Set operations can only apply to expressions with the same number of result columns"));
	}

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_width_source(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(unknown_recursive));
	REQUIRE_NO_FAIL(con.Query(unknown_anchor));
	REQUIRE_NO_FAIL(con.Query(unknown_self_reference));
	REQUIRE_NO_FAIL(con.Query(wider_recursive));
	REQUIRE_FAIL(con.Query(incompatible));
}

TEST_CASE("GetTableNames checks known subquery comparison arity", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_source(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE input_table(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO make_pair(x, y) AS row(x, y)"));
	const unordered_set<string> known_names {"width_source"};
	const unordered_set<string> missing_names {"missing_width_source"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT (1, 2) IN (SELECT a, b FROM width_source)", qualified) == known_names);
		CHECK(con.GetTableNames("SELECT make_pair(1, 2) IN (SELECT row(a, b) FROM width_source)", qualified) ==
		      known_names);
		CHECK_THROWS_WITH(con.GetTableNames("SELECT (1, 2, 3) IN (SELECT a, b FROM width_source)", qualified),
		                  Catch::Contains("Subquery returns 2 columns - expected 3"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT a IN (SELECT a, b FROM width_source) FROM input_table", qualified),
		                  Catch::Contains("Subquery returns 2 columns - expected 1"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT (1, 2, 3) >= ALL (SELECT a, b FROM width_source)", qualified),
		                  Catch::Contains("Subquery returns 2 columns - expected 3"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT (1, 2, 3) IN (SELECT row(a, b) FROM width_source)", qualified),
		                  Catch::Contains("Cannot compare"));
		CHECK(con.GetTableNames("SELECT (1, 2) IN (SELECT * FROM missing_width_source)", qualified) == missing_names);
		CHECK(con.GetTableNames("SELECT (1, 2) IN (SELECT a FROM missing_width_source)", qualified) == missing_names);
		CHECK_THROWS_WITH(con.GetTableNames("SELECT (1, 2, 3) IN (SELECT a, b FROM missing_width_source)", qualified),
		                  Catch::Contains("Subquery returns 2 columns - expected 3"));
	}
}

TEST_CASE("GetTableNames defers positional replacement checks for unknown widths", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_source(a INTEGER, b INTEGER)"));
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT * REPLACE (#2 AS a) FROM missing_input", qualified) ==
		      unordered_set<string> {"missing_input"});
		CHECK(con.GetTableNames("SELECT * REPLACE (#4 AS c) FROM width_source, missing_input", qualified) ==
		      unordered_set<string> {"missing_input", "width_source"});
		CHECK(con.GetTableNames("SELECT * REPLACE (#2 AS a) FROM width_source", qualified) ==
		      unordered_set<string> {"width_source"});
		CHECK_THROWS_WITH(con.GetTableNames("SELECT * REPLACE (#3 AS a) FROM width_source", qualified),
		                  Catch::Contains("Positional reference 3 out of range"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT * REPLACE (#3 AS absent_column) FROM width_source", qualified),
		                  Catch::Contains("Positional reference 3 out of range"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("SELECT * REPLACE (#2 AS a) FROM missing_input"));
	REQUIRE_FAIL(con.Query("SELECT * REPLACE (#3 AS a) FROM missing_input"));
}

TEST_CASE("GetTableNames aliases unknown-width CTE references", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE one_column(a INTEGER); CREATE TABLE two_columns(a INTEGER, b INTEGER); "
	                          "CREATE TABLE three_columns(a INTEGER, b INTEGER, c INTEGER)"));
	const unordered_set<string> target {"missing_alias_target"};
	const unordered_set<string> source {"missing_alias_source"};
	const unordered_set<string> mixed_widths {"missing_alias_target", "three_columns"};
	const auto missing_update = "WITH changed AS (UPDATE missing_alias_target SET a = 1 RETURNING *) ";
	const auto known_update = "WITH changed AS (UPDATE one_column SET a = 1 RETURNING *) ";
	const auto known_wide_update = "WITH changed AS (UPDATE two_columns SET a = 1 RETURNING *) ";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(string(missing_update) + "SELECT * FROM changed AS c(a, b)", qualified) == target);
		CHECK(con.GetTableNames(string(missing_update) + "SELECT COLUMNS('^b$') FROM changed AS c(a, b)", qualified) ==
		      target);
		CHECK(con.GetTableNames(string(missing_update) +
		                            "SELECT COLUMNS('^renamed_1$') FROM changed AS c(renamed, renamed)",
		                        qualified) == target);
		CHECK(con.GetTableNames("WITH pending AS (SELECT * FROM missing_alias_source) "
		                        "SELECT COLUMNS('^b$') FROM pending AS c(a, b)",
		                        qualified) == source);
		CHECK(con.GetTableNames(string(missing_update) + "SELECT * FROM changed AS c(a, b) "
		                                                 "UNION ALL SELECT * FROM three_columns",
		                        qualified) == mixed_widths);
		CHECK_THROWS_WITH(con.GetTableNames("WITH changed AS (UPDATE missing_alias_target SET a = 1 RETURNING a) "
		                                    "SELECT * FROM changed AS c(a, b)",
		                                    qualified),
		                  Catch::Contains("has 1 columns available but 2 columns specified"));
		CHECK_THROWS_WITH(con.GetTableNames(string(known_update) + "SELECT * FROM changed AS c(a, b)", qualified),
		                  Catch::Contains("has 1 columns available but 2 columns specified"));
	}
	REQUIRE(con.Query(string(known_update) + "SELECT * FROM changed AS c(a, b)")->HasError());
	REQUIRE_NO_FAIL(con.Query(string(known_wide_update) + "SELECT * FROM changed AS c(a, b)"));
}

TEST_CASE("GetTableNames preserves aliases on unknown-width CTE definitions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE text_dep(v INTEGER); INSERT INTO text_dep VALUES (42); "
	                          "CREATE MACRO alias_dependency(p INTEGER) AS 0, "
	                          "(p VARCHAR) AS (SELECT max(v) FROM text_dep)"));
	const string writable =
	    "WITH changed(a, b) AS (UPDATE missing_target SET a = 1 RETURNING *) SELECT COLUMNS('^b$') FROM changed";
	const string materialized =
	    "WITH pending(a, b) AS MATERIALIZED (SELECT * FROM missing_target) SELECT COLUMNS('^b$') FROM pending";
	const string recursive = "WITH RECURSIVE pending(a, b) AS (SELECT * FROM missing_target UNION ALL "
	                         "SELECT a, COLUMNS('^b$') FROM pending WHERE false) SELECT COLUMNS('^b$') FROM pending";
	const string prelude = "WITH changed AS (UPDATE missing_target SET a = 7 RETURNING *), "
	                       "pending(a, b) AS (SELECT *, 0 AS tail FROM changed) ";
	const string wide_union =
	    prelude + "SELECT COLUMNS('^tail$') FROM (SELECT * FROM pending UNION ALL SELECT 1, 2, 3) u";
	const string narrow_union = prelude + "SELECT COLUMNS('^b$') FROM (SELECT * FROM pending UNION ALL SELECT 1, 2) u";
	const string hidden_tail =
	    prelude + "SELECT COLUMNS('^tail$') FROM (SELECT * FROM pending UNION ALL SELECT 1, 2) u";
	const string reference_tail = "WITH pending AS (SELECT *, 0 AS tail FROM missing_target) "
	                              "SELECT COLUMNS('^tail$') FROM (SELECT * FROM pending p(a, b) "
	                              "UNION ALL SELECT 1, 2, 3) u";
	const string typed_alias = "WITH pending(a, b) AS (SELECT *, 'text' AS tail FROM missing_target) "
	                           "SELECT alias_dependency(b) FROM (SELECT * FROM pending UNION ALL SELECT 1, 2) u";
	const string forwarded_type = "SELECT alias_dependency(tail) FROM (SELECT * FROM "
	                              "(SELECT *, 'text' AS tail FROM missing_target) q UNION ALL SELECT 1, 2) u";
	const string speculative_type = "WITH p(a, b) AS (SELECT l.*, 'text' AS marker, r.*, 0 AS tail "
	                                "FROM missing_left l, missing_right r) SELECT alias_dependency(b) "
	                                "FROM (SELECT * FROM p UNION ALL SELECT 1, 2, 3, 4, 5) u";
	const string duplicate_suffix = "WITH p(a, tail) AS (SELECT *, 0 AS tail, 1 AS tail FROM missing_target) "
	                                "SELECT COLUMNS('^tail_1$') FROM (SELECT * FROM p UNION ALL SELECT 1, 2, 3) u";
	const unordered_set<string> missing_tables {"missing_left", "missing_right"};
	const unordered_set<string> missing {"missing_target"};
	const unordered_set<string> suffix_dependency {"missing_target", "text_dep"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(writable, qualified) == missing);
		CHECK(con.GetTableNames(materialized, qualified) == missing);
		CHECK(con.GetTableNames(recursive, qualified) == missing);
		CHECK(con.GetTableNames(wide_union, qualified) == missing);
		CHECK(con.GetTableNames(narrow_union, qualified) == missing);
		CHECK(con.GetTableNames(reference_tail, qualified) == missing);
		CHECK(con.GetTableNames(typed_alias, qualified) == suffix_dependency);
		CHECK(con.GetTableNames(forwarded_type, qualified) == suffix_dependency);
		const unordered_set<string> expected_tables =
		    qualified ? unordered_set<string> {"missing_left AS l", "missing_right AS r"} : missing_tables;
		CHECK(con.GetTableNames(speculative_type, qualified) == expected_tables);
		CHECK(con.GetTableNames(duplicate_suffix, qualified) == missing);
		CHECK_THROWS_WITH(con.GetTableNames(hidden_tail, qualified), Catch::Contains("No matching columns"));
	}
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE missing_target(a INTEGER, b INTEGER); INSERT INTO missing_target VALUES (9, 10); "
	              "CREATE TABLE only_one(a INTEGER); INSERT INTO only_one VALUES (5)"));
	auto updated = con.Query(writable);
	REQUIRE(CHECK_COLUMN(updated, 0, {10}));
	auto recursive_result = con.Query(recursive);
	REQUIRE(CHECK_COLUMN(recursive_result, 0, {10}));
	auto with_tail = con.Query(wide_union);
	REQUIRE(CHECK_COLUMN(with_tail, 0, {0, 3}));
	auto surplus = con.Query("WITH pending(a, b) AS (SELECT * FROM only_one) SELECT * FROM pending");
	REQUIRE(CHECK_COLUMN(surplus, 0, {5}));
	REQUIRE(surplus->ColumnCount() == 1);
}
TEST_CASE("GetTableNames keeps FILTER replacements inside their macro argument", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE filter_dependency(v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO discard_filter_argument(x) AS 7"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_filter_argument(x) AS x"));

	const unordered_set<string> missing_only {"missing_filter_input"};
	const unordered_set<string> with_dependency {"missing_filter_input", "filter_dependency"};
	const string aggregate =
	    "count(1) FILTER (WHERE COLUMNS(* REPLACE ((SELECT max(v) FROM filter_dependency) AS a)) > 0)";
	const string source = " FROM missing_filter_input";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT discard_filter_argument(" + aggregate + ")" + source, qualified) ==
		      missing_only);
		CHECK(con.GetTableNames("SELECT keep_filter_argument(" + aggregate + ")" + source, qualified) ==
		      with_dependency);
		CHECK(con.GetTableNames("SELECT " + aggregate + " OVER ()" + source, qualified) == with_dependency);
		CHECK(con.GetTableNames("SELECT discard_filter_argument(" + aggregate + " OVER ())" + source, qualified) ==
		      missing_only);
		CHECK(con.GetTableNames("SELECT discard_filter_argument(count(1) FILTER (WHERE "
		                        "COLUMNS(* REPLACE (no_such_filter_function(1) AS a)) > 0))" +
		                            source,
		                        qualified) == missing_only);
	}

	auto result = con.Query("SELECT count(1) FILTER (WHERE COLUMNS(*) > 0) FROM (VALUES (1, 1), (1, 0)) t(a, b)");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("GetTableNames follows applicable DML triggers without executing them", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE trg_target(a INTEGER, b INTEGER); "
	                          "CREATE TABLE trg_lookup(a INTEGER); "
	                          "INSERT INTO trg_lookup VALUES (9); "
	                          "CREATE TABLE trg_audit(a INTEGER); "
	                          "CREATE TABLE trg_tail(a INTEGER); "
	                          "CREATE TABLE trg_updates(a INTEGER); "
	                          "CREATE TABLE trg_rows(a INTEGER); "
	                          "CREATE TABLE trg_row_audit(a INTEGER); "
	                          "CREATE TRIGGER trg_tail_insert AFTER INSERT ON trg_audit FOR EACH "
	                          "STATEMENT "
	                          "INSERT INTO trg_tail VALUES (42); "
	                          "CREATE TRIGGER trg_insert AFTER INSERT ON trg_target "
	                          "REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT "
	                          "INSERT INTO trg_audit SELECT inserted.a + trg_lookup.a FROM inserted, "
	                          "main.trg_lookup; "
	                          "CREATE TRIGGER trg_update BEFORE UPDATE OF b ON trg_target FOR EACH "
	                          "STATEMENT "
	                          "INSERT INTO trg_updates SELECT a FROM main.trg_lookup; "
	                          "CREATE TRIGGER trg_row_insert AFTER INSERT ON trg_rows FOR EACH ROW "
	                          "INSERT INTO trg_row_audit SELECT NEW.a + a FROM main.trg_lookup"));
	const auto insert = "INSERT INTO trg_target VALUES (1, 2)";
	const auto writable_cte = "WITH changed AS (INSERT INTO trg_target VALUES "
	                          "(1, 2) RETURNING a) SELECT * FROM changed";
	const unordered_set<string> target_only {"trg_target"};
	const unordered_set<string> missing_only {"missing_trigger_target"};
	for (bool qualified : {false, true}) {
		const string lookup = qualified ? "main.trg_lookup" : "trg_lookup";
		const unordered_set<string> insert_names {"trg_target", "trg_audit", "trg_tail", lookup};
		const unordered_set<string> update_names {"trg_target", "trg_updates", lookup};
		const unordered_set<string> row_names {"trg_rows", "trg_row_audit", lookup};
		CHECK(con.GetTableNames(insert, qualified) == insert_names);
		CHECK(con.GetTableNames(writable_cte, qualified) == insert_names);
		CHECK(con.GetTableNames("UPDATE trg_target SET b = 7", qualified) == update_names);
		CHECK(con.GetTableNames("UPDATE trg_target SET a = 7", qualified) == target_only);
		CHECK(con.GetTableNames("DELETE FROM trg_target", qualified) == target_only);
		CHECK(con.GetTableNames("INSERT INTO trg_rows VALUES (3)", qualified) == row_names);
		CHECK(con.GetTableNames("INSERT INTO missing_trigger_target VALUES (1)", qualified) == missing_only);
	}
	auto counts = con.Query("SELECT (SELECT count(*) FROM trg_target) + (SELECT count(*) FROM "
	                        "trg_audit) + "
	                        "(SELECT count(*) FROM trg_tail) + (SELECT count(*) FROM trg_updates) + "
	                        "(SELECT count(*) FROM trg_rows) + (SELECT count(*) FROM trg_row_audit)");
	CHECK(CHECK_COLUMN(counts, 0, {0}));
	REQUIRE_NO_FAIL(con.Query(insert));
	auto audit = con.Query("SELECT a FROM trg_audit");
	CHECK(CHECK_COLUMN(audit, 0, {10}));
	auto tail = con.Query("SELECT a FROM trg_tail");
	CHECK(CHECK_COLUMN(tail, 0, {42}));

	REQUIRE_NO_FAIL(con.Query("CREATE MACRO fetch_value() AS (SELECT max(a) FROM trg_lookup); "
	                          "CREATE TRIGGER trg_delete AFTER DELETE ON trg_target FOR EACH STATEMENT "
	                          "INSERT INTO trg_audit VALUES (fetch_value())"));
	const auto shadow = "WITH MACRO fetch_value() AS 0 DELETE FROM trg_target";
	for (bool qualified : {false, true}) {
		const unordered_set<string> delete_names {"trg_target", "trg_audit", "trg_tail", "trg_lookup"};
		CHECK(con.GetTableNames("DELETE FROM trg_target", qualified) == delete_names);
		CHECK(con.GetTableNames(shadow, qualified) == delete_names);
	}
	REQUIRE_NO_FAIL(con.Query(shadow));
	auto fetched = con.Query("SELECT a FROM trg_audit ORDER BY a");
	CHECK(CHECK_COLUMN(fetched, 0, {9, 10}));
}

TEST_CASE("GetTableNames defers ROW arity only for unknown-width unpacked arguments", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE width_source(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE three_fields(a INTEGER, b INTEGER, c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO keep_row_argument(arg) AS arg"));

	const char *comparison = "SELECT row(*COLUMNS(*)) = (1, 2) FROM missing_input";
	const char *subquery = "SELECT row(*COLUMNS(*)) IN (SELECT * FROM "
	                       "width_source) FROM missing_input";
	const char *setop = "SELECT row(*COLUMNS(*)) FROM missing_input UNION ALL SELECT row(1, 2)";
	const char *macro = "SELECT keep_row_argument(row(*COLUMNS(*))) = (1, 2) FROM missing_input";
	for (bool qualified : {false, true}) {
		const unordered_set<string> missing {"missing_input"};
		const unordered_set<string> both {"missing_input", "width_source"};
		CHECK(con.GetTableNames(comparison, qualified) == missing);
		CHECK(con.GetTableNames(subquery, qualified) == both);
		CHECK(con.GetTableNames(setop, qualified) == missing);
		CHECK(con.GetTableNames(macro, qualified) == missing);
		CHECK(con.GetTableNames("SELECT row(*COLUMNS(* REPLACE ((SELECT max(v) "
		                        "FROM extra_table) AS a))) = (1, 2) "
		                        "FROM missing_input",
		                        qualified) == unordered_set<string> {"missing_input", "extra_table"});
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT row(1) IN (SELECT * FROM width_source) FROM missing_input", qualified),
		    Catch::Contains("Subquery returns 2 columns - expected 1"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT row(coalesce(*COLUMNS(*))) IN (SELECT * FROM "
		                                    "width_source) FROM missing_input",
		                                    qualified),
		                  Catch::Contains("Subquery returns 2 columns - expected 1"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT row(*COLUMNS(width_source.*)) IN (SELECT * "
		                                    "FROM three_fields) "
		                                    "FROM width_source, missing_input",
		                                    qualified),
		                  Catch::Contains("Subquery returns 3 columns - expected 2"));
	}

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(comparison));
	REQUIRE_NO_FAIL(con.Query(subquery));
	REQUIRE_NO_FAIL(con.Query(setop));
	REQUIRE_NO_FAIL(con.Query(macro));
}

TEST_CASE("GetTableNames keeps the optional macro limit for unknown-width unpacking", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE macro_dependency(v INTEGER); INSERT INTO macro_dependency VALUES (11); "
	                          "CREATE MACRO keep_all(x, y := 0) AS x + y; "
	                          "CREATE MACRO keep_first(x, y := 0) AS x"));

	const char *keep_all =
	    "SELECT keep_all(*COLUMNS(* REPLACE ((SELECT max(v) FROM macro_dependency) AS a))) FROM macro_input";
	const char *keep_first = "SELECT keep_first(*COLUMNS(* REPLACE (no_such_scalar() AS a))) FROM macro_input";
	const unordered_set<string> input_only {"macro_input"};
	const unordered_set<string> input_and_dependency {"macro_input", "macro_dependency"};

	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(keep_all, qualified) == input_only);
		CHECK(con.GetTableNames(keep_first, qualified) == input_only);
	}

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE macro_input(b INTEGER, a INTEGER); INSERT INTO macro_input VALUES (2, 3)"));
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(keep_all, qualified) == input_and_dependency);
		CHECK(con.GetTableNames(keep_first, qualified) == input_only);
	}
	auto kept = con.Query(keep_all);
	REQUIRE(CHECK_COLUMN(kept, 0, {13}));
	auto discarded = con.Query(keep_first);
	REQUIRE(CHECK_COLUMN(discarded, 0, {2}));
}

TEST_CASE("GetTableNames respects MERGE action scopes", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE numbers(k INTEGER, n INTEGER, payload STRUCT(v INTEGER)); "
	                          "CREATE TABLE strings(k VARCHAR, n INTEGER, payload STRUCT(v INTEGER)); "
	                          "INSERT INTO strings VALUES ('x', 0, {'v': 3}); "
	                          "CREATE TABLE int_dep(v INTEGER); INSERT INTO int_dep VALUES (10); "
	                          "CREATE TABLE text_dep(v INTEGER); INSERT INTO text_dep VALUES (20); "
	                          "CREATE MACRO dep(p INTEGER) AS (SELECT max(v) FROM int_dep), "
	                          "(p VARCHAR) AS (SELECT max(v) FROM text_dep)"));

	const unordered_set<string> tables {"numbers", "strings"};
	const unordered_set<string> text_names {"numbers", "strings", "text_dep"};
	const unordered_set<string> int_names {"numbers", "strings", "int_dep"};
	const unordered_set<string> both_names {"numbers", "strings", "int_dep", "text_dep"};
	const char *insert = "MERGE INTO numbers USING strings ON false WHEN NOT MATCHED AND dep(k) = 20 "
	                     "THEN INSERT (n) VALUES (dep(k)) RETURNING n";
	const char *update = "MERGE INTO strings USING numbers ON false WHEN NOT MATCHED BY SOURCE AND dep(k) = 20 "
	                     "THEN UPDATE SET n = dep(k) RETURNING n";
	const char *expand = "MERGE INTO numbers USING strings ON false WHEN NOT MATCHED THEN INSERT (n) "
	                     "VALUES ((SELECT payload.*)) RETURNING n";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(insert, qualified) == text_names);
		CHECK(con.GetTableNames(update, qualified) == text_names);
		CHECK(con.GetTableNames(expand, qualified) == tables);
		CHECK(con.GetTableNames("MERGE INTO numbers USING strings ON dep(strings.k) = 20 "
		                        "WHEN MATCHED THEN UPDATE SET n = dep(numbers.k)",
		                        qualified) == both_names);
		CHECK(con.GetTableNames("MERGE INTO numbers USING strings ON false WHEN NOT MATCHED "
		                        "THEN INSERT (n) VALUES (1) RETURNING dep(k)",
		                        qualified) == int_names);
	}
	auto inserted = con.Query(insert);
	REQUIRE(CHECK_COLUMN(inserted, 0, {20}));
	auto updated = con.Query(update);
	REQUIRE(CHECK_COLUMN(updated, 0, {20}));
	auto expanded = con.Query(expand);
	REQUIRE(CHECK_COLUMN(expanded, 0, {3}));
}

TEST_CASE("GetTableNames follows MERGE and ON CONFLICT actions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query(
	    "CREATE TABLE dst(id INTEGER PRIMARY KEY, a INTEGER); INSERT INTO dst VALUES (1, 0); "
	    "CREATE TABLE src(id INTEGER, a INTEGER); INSERT INTO src VALUES (1, 2), (2, 3); "
	    "CREATE TABLE cond_t(v INTEGER); CREATE TABLE set_t(v INTEGER); CREATE TABLE ins_t(v INTEGER); "
	    "CREATE TABLE conflict_dst(id INTEGER PRIMARY KEY, a INTEGER); INSERT INTO conflict_dst VALUES (1, 0); "
	    "CREATE TABLE conflict_set(v INTEGER); INSERT INTO conflict_set VALUES (7); "
	    "CREATE TABLE conflict_cond(v INTEGER); INSERT INTO conflict_cond VALUES (1); "
	    "CREATE MACRO conflict_value() AS (SELECT max(v) FROM conflict_set); "
	    "CREATE MACRO conflict_filter() AS (SELECT count(*) FROM conflict_cond) > 0"));

	const char *merge = "MERGE INTO dst USING src ON dst.id = src.id "
	                    "WHEN MATCHED AND (SELECT count(*) FROM cond_t) = 0 "
	                    "THEN UPDATE SET a = (SELECT coalesce(max(v), 9) FROM set_t) "
	                    "WHEN NOT MATCHED THEN INSERT VALUES (src.id, (SELECT coalesce(max(v), 8) FROM ins_t))";
	const char *upsert = "INSERT INTO conflict_dst VALUES (1, 2) ON CONFLICT (id) "
	                     "DO UPDATE SET a = conflict_value() WHERE conflict_filter()";
	const unordered_set<string> merge_names {"cond_t", "dst", "ins_t", "set_t", "src"};
	const unordered_set<string> upsert_names {"conflict_cond", "conflict_dst", "conflict_set"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(merge, qualified) == merge_names);
		CHECK(con.GetTableNames(upsert, qualified) == upsert_names);
	}
	auto before_merge = con.Query("SELECT a FROM dst ORDER BY id");
	REQUIRE(CHECK_COLUMN(before_merge, 0, {0}));
	auto before_upsert = con.Query("SELECT a FROM conflict_dst ORDER BY id");
	REQUIRE(CHECK_COLUMN(before_upsert, 0, {0}));

	REQUIRE_NO_FAIL(con.Query(merge));
	auto merged = con.Query("SELECT a FROM dst ORDER BY id");
	REQUIRE(CHECK_COLUMN(merged, 0, {9, 8}));
	REQUIRE_NO_FAIL(con.Query(upsert));
	auto upserted = con.Query("SELECT a FROM conflict_dst ORDER BY id");
	REQUIRE(CHECK_COLUMN(upserted, 0, {7}));
}

TEST_CASE("GetTableNames discovers dependencies in DML clauses with execution restrictions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query(
	    "CREATE TABLE policy_target(id INTEGER PRIMARY KEY, a INTEGER); INSERT INTO policy_target VALUES (1, 0); "
	    "CREATE TABLE policy_src(a INTEGER); INSERT INTO policy_src VALUES (4); "
	    "CREATE MACRO policy_value() AS (SELECT max(a) FROM policy_src)"));
	const char *returning_subquery = "UPDATE policy_target SET a = a RETURNING a + (SELECT max(a) FROM policy_src)";
	const char *returning_aggregate = "UPDATE policy_target SET a = a RETURNING count(a)";
	const char *returning_window = "UPDATE policy_target SET a = a RETURNING row_number() OVER ()";
	const char *upsert_subquery = "INSERT INTO policy_target VALUES (1, 0) ON CONFLICT (id) "
	                              "DO UPDATE SET a = (SELECT max(a) FROM policy_src)";
	const char *upsert_macro = "INSERT INTO policy_target VALUES (1, 0) ON CONFLICT (id) "
	                           "DO UPDATE SET a = policy_value()";
	const unordered_set<string> only_target {"policy_target"};
	const unordered_set<string> with_source {"policy_src", "policy_target"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(returning_subquery, qualified) == with_source);
		CHECK(con.GetTableNames(returning_aggregate, qualified) == only_target);
		CHECK(con.GetTableNames(returning_window, qualified) == only_target);
		CHECK(con.GetTableNames(upsert_subquery, qualified) == with_source);
		CHECK(con.GetTableNames(upsert_macro, qualified) == with_source);
	}

	auto subquery = con.Query(returning_subquery);
	REQUIRE_FAIL(subquery);
	CHECK_THAT(subquery->GetError(), Catch::Contains("SUBQUERY is not supported in returning statements"));
	auto aggregate = con.Query(returning_aggregate);
	REQUIRE_FAIL(aggregate);
	CHECK_THAT(aggregate->GetError(), Catch::Contains("Aggregate functions are not supported here"));
	auto window = con.Query(returning_window);
	REQUIRE_FAIL(window);
	CHECK_THAT(window->GetError(), Catch::Contains("Window functions are not supported here"));
	auto upsert = con.Query(upsert_subquery);
	REQUIRE_FAIL(upsert);
	CHECK_THAT(upsert->GetError(), Catch::Contains("DO UPDATE SET clause cannot contain a subquery"));

	REQUIRE_NO_FAIL(con.Query(upsert_macro));
	auto upserted = con.Query("SELECT a FROM policy_target");
	REQUIRE(CHECK_COLUMN(upserted, 0, {4}));
}

TEST_CASE("GetTableNames defers positional checks for every unknown-width reference", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE two(a INTEGER, b INTEGER)"));
	const char *matched_replacement = "SELECT * REPLACE (#5 AS a) FROM two, missing_src";
	const char *direct_reference = "SELECT #2 FROM missing_src";
	const char *after_unknown = "SELECT #2 < row(1, 2) FROM missing_src, two";
	const char *known_prefix = "SELECT #2 < row(1, 2) FROM two t(a, ''), missing_src";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(matched_replacement, qualified) == unordered_set<string> {"missing_src", "two"});
		CHECK(con.GetTableNames(direct_reference, qualified) == unordered_set<string> {"missing_src"});
		CHECK(con.GetTableNames(after_unknown, qualified) == unordered_set<string> {"missing_src", "two"});
		CHECK_THROWS_WITH(con.GetTableNames(known_prefix, qualified), Catch::Contains("Cannot compare values"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT #3 FROM two", qualified),
		                  Catch::Contains("Positional reference 3 out of range"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_src(a INTEGER, b ROW(x INTEGER, y INTEGER), c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(matched_replacement));
	REQUIRE_NO_FAIL(con.Query(direct_reference));
	REQUIRE_NO_FAIL(con.Query(after_unknown));
	REQUIRE_FAIL(con.Query(known_prefix));
	REQUIRE_FAIL(con.Query("SELECT #3 FROM two"));
}

TEST_CASE("GetTableNames honors leading aliases of missing tables", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); CREATE MACRO keep_first(x, y) AS x; "
	                          "CREATE MACRO keep_second(x, y) AS y"));
	const string unpack = "(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS b))) "
	                      "FROM (SELECT * FROM missing_input AS m(a) UNION ALL SELECT 0 AS x, 0 AS y) u";
	for (bool qualified : {false, true}) {
		const string input = qualified ? "missing_input AS m(a)" : "missing_input";
		CHECK(con.GetTableNames("SELECT keep_first" + unpack, qualified) == unordered_set<string> {input});
		CHECK(con.GetTableNames("SELECT keep_second" + unpack, qualified) ==
		      unordered_set<string> {input, "extra_table"});
	}
	CHECK(con.GetTableNames("SELECT COLUMNS('^b$') FROM missing_input AS m(a, b)") ==
	      unordered_set<string> {"missing_input"});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(z INTEGER, b INTEGER); DROP TABLE extra_table"));
	REQUIRE_NO_FAIL(con.Query("SELECT keep_first" + unpack));
}

TEST_CASE("GetTableNames keeps the fixed prefix of an unknown-width UNION BY NAME operand", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); INSERT INTO extra_table VALUES (77); "
	                          "CREATE MACRO keep_first(x, y) AS x; CREATE MACRO keep_second(x, y) AS y"));
	const string unpack = "(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS b))) "
	                      "FROM (SELECT 0 AS a, * FROM missing_input UNION ALL BY NAME SELECT 1 AS a) u";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT keep_first" + unpack, qualified) == unordered_set<string> {"missing_input"});
		CHECK(con.GetTableNames("SELECT keep_second" + unpack, qualified) ==
		      unordered_set<string> {"missing_input", "extra_table"});
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(b INTEGER); INSERT INTO missing_input VALUES (2)"));
	auto result = con.Query("SELECT keep_first" + unpack + " ORDER BY 1");
	REQUIRE(CHECK_COLUMN(result, 0, {0, 1}));
}

TEST_CASE("GetTableNames resolves MERGE USING keys in matched actions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE ta(k INTEGER, n INTEGER); INSERT INTO ta VALUES (1, 0); "
	                          "CREATE TABLE tv(k VARCHAR, n INTEGER); INSERT INTO tv VALUES ('1', 0); "
	                          "CREATE TABLE sa(k VARCHAR, n INTEGER); INSERT INTO sa VALUES ('1', 0); "
	                          "CREATE TABLE int_dep(v INTEGER); INSERT INTO int_dep VALUES (10); "
	                          "CREATE TABLE text_dep(v INTEGER); INSERT INTO text_dep VALUES (20); "
	                          "CREATE MACRO dep(p INTEGER) AS (SELECT max(v) FROM int_dep), "
	                          "(p VARCHAR) AS (SELECT max(v) FROM text_dep)"));

	auto check = [&](const string &target, const string &key, const string &actions, const string &dependency,
	                 int32_t expected) {
		auto sql = "MERGE INTO " + target + " USING sa USING (k) WHEN MATCHED THEN UPDATE SET n = dep(" + key + ")" +
		           actions + " RETURNING n";
		const unordered_set<string> tables {target, "sa", dependency};
		for (bool qualified : {false, true}) {
			CHECK(con.GetTableNames(sql, qualified) == tables);
		}
		auto result = con.Query(sql);
		REQUIRE(CHECK_COLUMN(result, 0, {expected}));
	};
	const string by_source = " WHEN NOT MATCHED BY SOURCE THEN DELETE";
	const string by_target = " WHEN NOT MATCHED BY TARGET THEN INSERT VALUES (sa.k, 0)";
	check("ta", "k", "", "text_dep", 20);
	check("ta", "k", by_target, "text_dep", 20);
	check("ta", "k", by_source, "int_dep", 10);
	check("tv", "k", by_source + by_target, "text_dep", 20);
	check("ta", "ta.k", "", "int_dep", 10);
	check("ta", "sa.k", by_source, "text_dep", 20);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE sb(k INTEGER); INSERT INTO sb VALUES (1)"));
	const string chained = "MERGE INTO ta USING (sb RIGHT JOIN sa USING (k)) USING (k) "
	                       "WHEN MATCHED THEN UPDATE SET n = dep(k) RETURNING n";
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(chained, qualified) == unordered_set<string> {"ta", "sb", "sa", "text_dep"});
	}
	auto result = con.Query(chained);
	REQUIRE(CHECK_COLUMN(result, 0, {20}));
}

TEST_CASE("GetTableNames replays unpacked replacements beyond a derived table alias list", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extra_table(v INTEGER); CREATE MACRO drop_arg(x) AS 42; "
	                          "CREATE MACRO keep_arg(x) AS x"));
	const string unpack = "*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS b))";
	const string source = " FROM (SELECT * FROM missing_input) q(a)";
	const unordered_set<string> both {"missing_input", "extra_table"};
	const unordered_set<string> input {"missing_input"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT list_value(" + unpack + ")" + source, qualified) == both);
		CHECK(con.GetTableNames("SELECT abs(coalesce(" + unpack + ")) + 1" + source, qualified) == both);
		CHECK(con.GetTableNames("SELECT 1" + source + " WHERE coalesce(" + unpack + ") > 0", qualified) == both);
		CHECK(con.GetTableNames("SELECT sum(coalesce(" + unpack + ")) FILTER (WHERE true)" + source, qualified) ==
		      both);
		CHECK(con.GetTableNames("SELECT sum(coalesce(" + unpack + ")) OVER ()" + source, qualified) == both);
		CHECK(con.GetTableNames("SELECT drop_arg(list_value(" + unpack + "))" + source, qualified) == input);
		CHECK(con.GetTableNames("SELECT keep_arg(" + unpack + ")" + source, qualified) == input);
	}
}

TEST_CASE("GetTableNames treats positional UNION types with missing inputs as provisional", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE sink(v VARCHAR); CREATE TABLE extra_table(v INTEGER); "
	                          "CREATE TABLE wide(c1 INTEGER, c2 INTEGER, c3 INTEGER)"));
	const string query = "SELECT coalesce(c2, (SELECT max(v)::VARCHAR FROM extra_table)) FROM ";
	const string source = "(SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u";
	const string reversed = "(SELECT * FROM wide UNION ALL SELECT * FROM missing_input) u";
	const unordered_set<string> tables {"extra_table", "missing_input", "wide"};
	const vector<string> projections {"*",
	                                  "c1, c2, c3",
	                                  "c2",
	                                  "u.c2, c3, c1",
	                                  "* EXCLUDE (c3)",
	                                  "* REPLACE (1 AS c1)",
	                                  "c1, c3 AS c2",
	                                  "* REPLACE (c2 AS c2)",
	                                  "* REPLACE (c1 AS c2)",
	                                  "* REPLACE ('v'::VARCHAR AS c2)",
	                                  "* REPLACE (c2::VARCHAR AS c2)"};
	const string insert = "INSERT INTO sink " + query;
	const string forwarded = "(SELECT * REPLACE (c2 AS c2) FROM " + reversed + ") q";
	const string collision =
	    "SELECT * REPLACE (1 AS c2) FROM " + source + ", (SELECT 2 AS c2) v UNION ALL SELECT 1, 2, 3, 4";
	const unordered_set<string> insert_tables {"sink", "extra_table", "missing_input", "wide"};
	const string case_query = "SELECT CASE WHEN true THEN c2 ELSE (SELECT max(v)::VARCHAR FROM extra_table) END FROM ";
	const string suffix = "SELECT coalesce(q.c3, (SELECT max(v)::VARCHAR FROM extra_table)) "
	                      "FROM (SELECT m.*, u.* FROM missing2 m, " +
	                      reversed + ") q";
	const string padded = suffix + "(a, b)";
	for (bool qualified : {false, true}) {
		const unordered_set<string> padded_tables {"extra_table", "missing_input",
		                                           qualified ? "missing2 AS m" : "missing2", "wide"};
		CHECK(con.GetTableNames(case_query + source, qualified) == tables);
		CHECK(con.GetTableNames("SELECT CASE 1 WHEN 1 THEN (SELECT max(v)::VARCHAR FROM extra_table) ELSE c2 END "
		                        "FROM (SELECT c3 AS c2, c1 FROM " +
		                            reversed + ") q",
		                        qualified) == tables);
		CHECK_THROWS_WITH(con.GetTableNames("SELECT CASE WHEN true THEN c2 WHEN false THEN 1::INTEGER "
		                                    "ELSE (SELECT max(v)::VARCHAR FROM extra_table) END FROM " +
		                                        source,
		                                    qualified),
		                  Catch::Contains("Cannot mix values"));
		CHECK(con.GetTableNames(suffix, qualified) == padded_tables);
		CHECK(con.GetTableNames(padded, qualified) == padded_tables);
		CHECK_THROWS_WITH(con.GetTableNames(case_query + "wide", qualified), Catch::Contains("Cannot mix values"));
		CHECK(con.GetTableNames(query + source, qualified) == tables);
		for (auto &projection : projections) {
			CAPTURE(projection);
			auto projected = "(SELECT " + projection + " FROM " + source + ") q";
			CHECK(con.GetTableNames(query + projected, qualified) == tables);
			CHECK(con.GetTableNames(insert + projected, qualified) == insert_tables);
		}
		CHECK_THROWS_WITH(
		    con.GetTableNames(query + "(SELECT c1, c2::INTEGER AS c2, c3 FROM " + source + ") q", qualified),
		    Catch::Contains("Cannot mix values"));
		CHECK_THROWS_WITH(
		    con.GetTableNames(query + "(SELECT * REPLACE (1::INTEGER AS c2) FROM " + source + ") q", qualified),
		    Catch::Contains("Cannot mix values"));
		CHECK_THROWS_WITH(
		    con.GetTableNames(
		        query +
		            "(SELECT c1 AS c2 FROM (SELECT 1 AS c1, * FROM missing_input UNION ALL SELECT * FROM wide) u) q",
		        qualified),
		    Catch::Contains("Cannot mix values"));
		CHECK(con.GetTableNames(collision, qualified) == unordered_set<string> {"missing_input", "wide"});
		CHECK(con.GetTableNames(query + reversed, qualified) == tables);
		CHECK(con.GetTableNames(query + forwarded, qualified) == tables);
		CHECK(con.GetTableNames(insert + forwarded, qualified) == insert_tables);
		CHECK_THROWS_WITH(con.GetTableNames(query + "wide", qualified), Catch::Contains("Cannot mix values"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(c1 VARCHAR, c2 VARCHAR, c3 VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing2(x INTEGER, y INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(case_query + source));
	REQUIRE_NO_FAIL(con.Query(padded));
	REQUIRE_NO_FAIL(con.Query(query + source));
	REQUIRE_NO_FAIL(con.Query(insert + forwarded));
	for (auto &projection : projections) {
		REQUIRE_NO_FAIL(con.Query(insert + "(SELECT " + projection + " FROM " + source + ") q"));
	}
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE missing_input RENAME COLUMN c2 TO other_name"));
	REQUIRE_NO_FAIL(con.Query(collision));
}

TEST_CASE("GetTableNames defers conflicting set operation types only for missing columns", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE extra_table(v INTEGER); CREATE TABLE wide(c1 INTEGER, c2 INTEGER, c3 INTEGER)"));
	const string value = "(SELECT max(v)::VARCHAR FROM extra_table)";
	const string source = " FROM (SELECT * FROM wide UNION ALL SELECT * FROM missing_input) u";
	const unordered_set<string> expected {"extra_table", "missing_input", "wide"};
	const vector<string> queries {
	    "SELECT coalesce(#1, " + value + ")" + source,
	    "SELECT c2 < " + value + source,
	    "SELECT coalesce(c2, " + value +
	        ") FROM (SELECT c2 FROM (SELECT * FROM missing_input) m(c1, c2) UNION ALL SELECT c2 FROM wide) u",
	    "SELECT c2 BETWEEN " + value + " AND " + value + source,
	    "SELECT c2 IN " + value + source,
	    "SELECT coalesce(max(c2), " + value + ")" + source,
	    "SELECT coalesce(v, " + value + ") FROM (SELECT #2 AS v" + source + ") p",
	    "SELECT coalesce(v, " + value + ") FROM (SELECT max(c2) AS v" + source + ") p",
	    "SELECT coalesce(c2, " + value +
	        ") FROM (SELECT c2 FROM missing_input UNION ALL BY NAME SELECT c2 FROM wide) u",
	    "SELECT coalesce(c2, " + value + ") FROM (SELECT c2 FROM missing_input UNION ALL SELECT c2 FROM wide) u",
	    "SELECT coalesce(u.c2, " + value +
	        ") FROM (SELECT * FROM wide UNION ALL BY NAME SELECT * FROM missing_input) u",
	    "SELECT coalesce(c2, " + value +
	        ") FROM ((SELECT * FROM missing_input UNION ALL SELECT * FROM missing_input) UNION ALL SELECT * FROM wide) "
	        "u"};
	for (bool qualified : {false, true}) {
		CHECK_THROWS_WITH(con.GetTableNames("SELECT coalesce(u.c2, " + value +
		                                        ") FROM (SELECT 1::INTEGER AS c2, * FROM missing_input "
		                                        "UNION ALL BY NAME SELECT c2 FROM wide) u",
		                                    qualified),
		                  Catch::Contains("Cannot mix values"));
		CHECK_THROWS(con.GetTableNames("SELECT c2 < " + value + " FROM wide", qualified));
		CHECK_THROWS(con.GetTableNames("SELECT c2 IN " + value + " FROM wide", qualified));
		CHECK_THROWS(con.GetTableNames("SELECT c2 BETWEEN 1::INTEGER AND " + value + source, qualified));
		CHECK_THROWS(con.GetTableNames("SELECT coalesce(count(c2), " + value + ")" + source, qualified));
	}
	for (auto &sql : queries) {
		CAPTURE(sql);
		for (bool qualified : {false, true}) {
			CHECK(con.GetTableNames(sql, qualified) == expected);
		}
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(c1 VARCHAR, c2 VARCHAR, c3 VARCHAR)"));
	for (auto &sql : queries) {
		REQUIRE_NO_FAIL(con.Query(sql));
	}
}

TEST_CASE("GetTableNames respects missing column names in star filters", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE wide(c1 INTEGER, c2 INTEGER, c3 INTEGER)"));
	const string scalar =
	    "SELECT (SELECT * EXCLUDE (c1, c3) FROM (SELECT * FROM missing_input UNION ALL SELECT * FROM wide) u)";
	const string regex = "SELECT COLUMNS('^c$') FROM missing_input AS m(a, b)";
	const string derived = "SELECT COLUMNS('^c$') FROM (SELECT * FROM missing_input) m(a, b)";
	const string cte = "WITH m(a, b) AS (SELECT * FROM missing_input) SELECT COLUMNS('^c$') FROM m";
	for (bool qualified : {false, true}) {
		const unordered_set<string> names {"missing_input", "wide"};
		CHECK(con.GetTableNames(scalar, qualified) == names);
		CHECK(con.GetTableNames(regex, qualified) ==
		      unordered_set<string> {qualified ? "missing_input AS m(a, b)" : "missing_input"});
		CHECK(con.GetTableNames(derived, qualified) == unordered_set<string> {"missing_input"});
		CHECK(con.GetTableNames(cte, qualified) == unordered_set<string> {"missing_input"});
		CHECK_THROWS(con.GetTableNames("SELECT COLUMNS('^c$') FROM wide", qualified));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing_input(c1 INTEGER, c3 INTEGER, c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(scalar));
	REQUIRE_NO_FAIL(con.Query(regex));
	REQUIRE_NO_FAIL(con.Query(derived));
	REQUIRE_NO_FAIL(con.Query(cte));
}

TEST_CASE("GetTableNames selects typed row trigger macro dependencies", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query(
	    "CREATE TABLE t(v VARCHAR); CREATE TABLE audit(v BIGINT); CREATE TABLE real_dep(v INTEGER); "
	    "CREATE TABLE wrong_dep(v INTEGER); CREATE MACRO choose_dep(x INTEGER) AS x + (SELECT max(v) FROM wrong_dep), "
	    "(x VARCHAR) AS length(x) + (SELECT max(v) FROM real_dep); "
	    "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW INSERT INTO audit SELECT choose_dep(NEW.v); "
	    "CREATE TRIGGER td AFTER DELETE ON t FOR EACH ROW INSERT INTO audit SELECT choose_dep(OLD.v)"));
	const unordered_set<string> names {"audit", "t", "real_dep"};
	const unordered_set<string> shadowed {"wrong_dep"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames("SELECT (SELECT choose_dep(new.v) FROM (VALUES (1)) AS new(v)) "
		                        "FROM (VALUES ('x')) AS new(v)",
		                        qualified) == shadowed);
	}
	for (auto sql : {"INSERT INTO t VALUES ('x')", "DELETE FROM t"}) {
		for (bool qualified : {false, true}) {
			CHECK(con.GetTableNames(sql, qualified) == names);
		}
		REQUIRE_NO_FAIL(con.Query(sql));
	}
}

TEST_CASE("GetTableNames keeps inferred types through reordered nullable projections", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE w(c BIGINT); CREATE TABLE dep(v INTEGER); CREATE TABLE other(v INTEGER); "
	                          "CREATE MACRO pick(x INTEGER) AS (SELECT max(v) FROM other), "
	                          "(x BIGINT) AS (SELECT max(v) FROM dep)"));
	const string source = " FROM (SELECT c FROM m UNION ALL SELECT c FROM w) u";
	const string projected = " FROM (SELECT 1::INTEGER, coalesce(c, NULL)" + source + ") q(fixed, inferred)";
	const string outer = "SELECT coalesce(inferred, (SELECT max(v)::VARCHAR FROM dep))";
	const string conflicting = outer + projected;
	const string searched = outer + " FROM (SELECT CASE WHEN true THEN c END" + source + ") q(inferred)";
	const string simple = outer + " FROM (SELECT CASE 1 WHEN 1 THEN NULL ELSE c END" + source + ") q(inferred)";
	const string fallback = outer + " FROM (SELECT coalesce(c, 1::BIGINT)" + source + ") q(inferred)";
	const unordered_set<string> expected {"m", "w", "dep"};
	for (bool qualified : {false, true}) {
		CHECK(con.GetTableNames(conflicting, qualified) == expected);
		CHECK(con.GetTableNames(searched, qualified) == expected);
		CHECK(con.GetTableNames(simple, qualified) == expected);
		CHECK_THROWS_WITH(con.GetTableNames(fallback, qualified), Catch::Contains("Cannot mix values"));
		CHECK(con.GetTableNames("SELECT pick(inferred)" + projected, qualified) == expected);
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT coalesce(fixed, (SELECT max(v)::VARCHAR FROM dep))" + projected, qualified),
		    Catch::Contains("Cannot mix values"));
		CHECK_THROWS_WITH(
		    con.GetTableNames("SELECT coalesce(inferred::BIGINT, (SELECT max(v)::VARCHAR FROM dep))" + projected,
		                      qualified),
		    Catch::Contains("Cannot mix values"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE m(c VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query(conflicting));
	REQUIRE_NO_FAIL(con.Query(searched));
	REQUIRE_NO_FAIL(con.Query(simple));
}

TEST_CASE("GetTableNames preserves scalar arity after excluding placeholder names", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE wide(c INTEGER, k INTEGER, j INTEGER)"));
	const string source = " FROM (SELECT * FROM m UNION ALL SELECT * FROM wide) u";
	const string one = "SELECT (SELECT * EXCLUDE (c, j)" + source + ")";
	const string unknown = "SELECT (SELECT * EXCLUDE (c, j) FROM m)";
	const string multiple = "SELECT (SELECT * EXCLUDE (c, j)" + source + ", (SELECT 1 AS j) v)";
	const string anchored =
	    "SELECT (SELECT * EXCLUDE (z, b) FROM (SELECT 1 AS a, *, 2 AS b FROM absent UNION ALL SELECT * FROM wide) u)";
	const vector<string> invalid {
	    "SELECT (SELECT * EXCLUDE (c)" + source + ")", "SELECT (SELECT u.* EXCLUDE (c)" + source + ")",
	    "SELECT (SELECT * EXCLUDE (z) FROM (SELECT 1 AS a, 2 AS b, * FROM absent UNION ALL SELECT * FROM wide) u)",
	    "SELECT (SELECT 42, * EXCLUDE (c, j)" + source + ")"};
	const string error = "Subquery returns 2 columns - expected 1";
	for (bool qualified : {false, true}) {
		const unordered_set<string> names {"m", "wide"};
		CHECK(con.GetTableNames(one, qualified) == names);
		CHECK(con.GetTableNames(multiple, qualified) == names);
		const unordered_set<string> anchored_names {"absent", "wide"};
		CHECK(con.GetTableNames(anchored, qualified) == anchored_names);
		CHECK(con.GetTableNames(unknown, qualified) == unordered_set<string> {"m"});
		for (auto &sql : invalid) {
			CAPTURE(sql);
			CHECK_THROWS_WITH(con.GetTableNames(sql, qualified), Catch::Contains(error));
		}
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE m(c INTEGER, k INTEGER, j INTEGER); CREATE TABLE absent(z INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(one));
	REQUIRE_NO_FAIL(con.Query(multiple));
	REQUIRE_NO_FAIL(con.Query(anchored));
	REQUIRE_NO_FAIL(con.Query(unknown));
	for (auto &sql : invalid) {
		CAPTURE(sql);
		auto result = con.Query(sql);
		REQUIRE(result->HasError());
		CHECK_THAT(result->GetError(), Catch::Contains(error));
	}
}

TEST_CASE("GetTableNames tracks provisional types through expression binding", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE w(c INTEGER, k BIGINT, j INTEGER); CREATE TABLE dep(v VARCHAR); "
	                          "CREATE MACRO id_value(x) AS x; CREATE MACRO fixed_value(x) AS 1; "
	                          "CREATE MACRO typed_value(x) RETURNS INTEGER AS x"));
	const string source = " FROM (SELECT c FROM m UNION ALL SELECT c FROM w) u";
	const unordered_set<string> expected {"dep", "m", "w"};
	vector<string> queries;
	for (auto expr : {"id_value(c)",
	                  "nullif(c, c)",
	                  "first(c)",
	                  "any_value(c)",
	                  "mode(c)",
	                  "quantile_disc(c, 0.5)",
	                  "arg_max(c, 1)",
	                  "argmax(c, 1)",
	                  "argmin(c, 1)",
	                  "min_by(c, 1)",
	                  "max_by(c, 1)",
	                  "arg_min_nulls_last(c, 1)",
	                  "arg_max_nulls_last(c, 1)",
	                  "median(c)",
	                  "median(c) OVER ()",
	                  "argmax(c, 1) OVER ()",
	                  "max(c) OVER ()",
	                  "lag(c) OVER ()",
	                  "lead(c, 1, NULL) OVER ()",
	                  "TRY(c)"}) {
		queries.push_back("SELECT coalesce(" + string(expr) + ", (SELECT v FROM dep))" + source);
	}
	queries.push_back("SELECT 1" + source + " GROUP BY ALL HAVING coalesce(c, (SELECT v FROM dep)) IS NOT NULL");
	queries.push_back("SELECT coalesce(histogram(c), (SELECT histogram(v) FROM dep))" + source);
	queries.push_back("SELECT coalesce(c, (SELECT v FROM dep))" + source + " GROUP BY c");
	queries.push_back("SELECT coalesce(c, (SELECT v FROM dep))" + source + " GROUP BY ROLLUP(c)");
	for (auto expr : {"list(c)", "array_agg(c) OVER ()", "max(c, 2)", "list(c) OVER ()"}) {
		queries.push_back("SELECT coalesce(" + string(expr) + ", (SELECT list(v) FROM dep))" + source);
	}
	queries.push_back("SELECT coalesce((SELECT c" + source + " LIMIT 1), (SELECT v FROM dep))");
	queries.push_back("SELECT first(TRY_CAST(c AS INTEGER)), coalesce(first(c), (SELECT v FROM dep))" + source);
	queries.push_back("SELECT CASE c WHEN < (SELECT v FROM dep) THEN 1 WHEN > (SELECT v FROM dep) THEN 2 END" + source);
	queries.push_back("SELECT CASE (SELECT v FROM dep) WHEN < c THEN 1 WHEN > c THEN 2 END" + source);
	queries.push_back("SELECT coalesce(v, (SELECT v FROM dep)) FROM (SELECT * EXCLUDE (c, j) FROM "
	                  "(SELECT * FROM m UNION ALL SELECT * FROM w) u UNION ALL SELECT 1::INTEGER) q(v)");
	for (bool qualified : {false, true}) {
		for (auto &sql : queries) {
			CAPTURE(sql);
			CHECK(con.GetTableNames(sql, qualified) == expected);
		}
		CHECK_THROWS_WITH(con.GetTableNames("SELECT coalesce(count(k), (SELECT v FROM dep)) FROM "
		                                    "(SELECT k FROM m UNION ALL SELECT k FROM w) u",
		                                    qualified),
		                  Catch::Contains("Cannot mix values"));
		for (auto expr : {"fixed_value(c)", "typed_value(c)", "count(c)", "count(c) OVER ()", "arg_max(1, c)",
		                  "argmax(1, c)", "median(c::INTEGER)", "id_value(c::INTEGER)", "first(c::INTEGER)"}) {
			CAPTURE(expr);
			CHECK_THROWS_WITH(
			    con.GetTableNames("SELECT coalesce(" + string(expr) + ", (SELECT v FROM dep))" + source, qualified),
			    Catch::Contains("Cannot mix values"));
		}
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE m(c VARCHAR, k VARCHAR, j VARCHAR)"));
	for (auto &sql : queries) {
		CAPTURE(sql);
		REQUIRE_NO_FAIL(con.Query(sql));
	}
}

TEST_CASE("GetTableNames distinguishes discovery placeholders from fixed columns and literals", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dep(v VARCHAR)"));
	const string order = "SELECT * FROM missing AS m(a, b) ORDER BY COLUMNS('^c$')";
	const string distinct = "SELECT DISTINCT ON (COLUMNS('^c$')) * FROM missing AS m(a, b)";
	const string outer = "SELECT coalesce(s.b, (SELECT v FROM dep)) FROM ";
	const string suffix = outer + "(SELECT *, 1 AS b FROM missing) s";
	const unordered_set<string> names {"dep", "missing"};
	for (bool qualified : {false, true}) {
		const unordered_set<string> aliased {qualified ? "missing AS m(a, b)" : "missing"};
		CHECK(con.GetTableNames(order, qualified) == aliased);
		CHECK(con.GetTableNames(distinct, qualified) == aliased);
		CHECK(con.GetTableNames(suffix, qualified) == names);
		CHECK_THROWS_WITH(con.GetTableNames(outer + "(SELECT 1 AS b, * FROM missing) s", qualified),
		                  Catch::Contains("Cannot mix values"));
		CHECK_THROWS_WITH(con.GetTableNames("SELECT * FROM missing ORDER BY NULL", qualified),
		                  Catch::Contains("non-integer literal"));
	}
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE missing(x VARCHAR, b VARCHAR, c VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query(order));
	REQUIRE_NO_FAIL(con.Query(distinct));
	REQUIRE_NO_FAIL(con.Query(suffix));
}
