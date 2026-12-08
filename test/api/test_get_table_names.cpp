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
	    {"SELECT * REPLACE (main.count(*) OVER (PARTITION BY (SELECT max(v) FROM extra_table)) AS a) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT * REPLACE (count(input_table.*) OVER (PARTITION BY (SELECT max(v) FROM extra_table)) AS a) "
	     "FROM input_table",
	     {"input_table", "extra_table"}},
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
	    {"INSERT INTO destination "
	     "SELECT keep_argument(COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"destination", "input_table", "extra_table"}},
	    {"SELECT keep_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"input_table", "extra_table"}},
	    {"SELECT omit_argument(*COLUMNS(* REPLACE ((SELECT max(v) FROM extra_table) AS a))) FROM input_table",
	     {"input_table"}},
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
	}

	auto destination_result = con.Query("SELECT count(*) FROM destination");
	REQUIRE_FALSE(destination_result->HasError());
	REQUIRE(CHECK_COLUMN(destination_result, 0, {0}));
	auto normal_result = con.Query(select_sql);
	REQUIRE(CHECK_COLUMN(normal_result, 0, {42}));
	REQUIRE_FAIL(con.Query("SELECT a FROM input_table WHERE sum((SELECT max(v) FROM extra_table)) > 0"));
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
