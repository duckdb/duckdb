
#include "catch.hpp"
#include "duckdb/main/appender.hpp"
#include "test_helpers.hpp"

#include <stdexcept>
#include <vector>

using namespace duckdb;

TEST_CASE("Query appender parses with connection settings", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE result(value DOUBLE)"));
	REQUIRE_NO_FAIL(con.Query("SET integer_division = true"));

	duckdb::vector<LogicalType> types {LogicalType::INTEGER};
	duckdb::vector<Identifier> names {"value"};
	QueryAppender appender(con, "INSERT INTO result SELECT value / 2 FROM appended_data", types, names);
	appender.AppendRow(3);
	appender.Flush();
	auto result = con.Query("SELECT value FROM result");
	REQUIRE(CHECK_COLUMN(result, 0, {1.0}));
}

TEST_CASE("Test UPSERT through the query appender", "[appender]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl(i INTEGER PRIMARY KEY, value VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl VALUES (1, 'hello')"));

	duckdb::vector<LogicalType> types;
	types.push_back(LogicalType::INTEGER);
	types.push_back(LogicalType::VARCHAR);

	QueryAppender appender(con, "INSERT OR REPLACE INTO tbl FROM appended_data", types);
	appender.AppendRow(1, "world");
	appender.AppendRow(2, "again");
	appender.Flush();

	result = con.Query("SELECT * FROM tbl ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	REQUIRE(CHECK_COLUMN(result, 1, {"world", "again"}));
}

TEST_CASE("Test custom column + table names in the query appender", "[appender]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl(i INTEGER PRIMARY KEY, value VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl VALUES (1, 'hello')"));

	duckdb::vector<LogicalType> types;
	types.push_back(LogicalType::INTEGER);
	types.push_back(LogicalType::VARCHAR);

	duckdb::vector<duckdb::Identifier> column_names;
	column_names.push_back("i");
	column_names.push_back("value");

	QueryAppender appender(
	    con, "MERGE INTO tbl USING my_appended_data USING (i) WHEN MATCHED THEN UPDATE WHEN NOT MATCHED THEN INSERT",
	    types, column_names, duckdb::Identifier("my_appended_data"));
	appender.BeginRow();
	appender.Append<int32_t>(1);
	appender.Append("world");
	appender.EndRow();

	appender.BeginRow();
	appender.Append<int32_t>(2);
	appender.Append("again");
	appender.EndRow();

	appender.Flush();

	result = con.Query("SELECT * FROM tbl ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	REQUIRE(CHECK_COLUMN(result, 1, {"world", "again"}));
}

TEST_CASE("Test various error conditions of the query appender", "[appender]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl(i INTEGER PRIMARY KEY, value VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tbl VALUES (1, 'hello')"));

	duckdb::vector<LogicalType> types;
	types.push_back(LogicalType::INTEGER);
	types.push_back(LogicalType::VARCHAR);

	SECTION("Unsupported query type") {
		QueryAppender appender(con, "SELECT * FROM appended_data", types);
		appender.AppendRow(1, "world");
		REQUIRE_THROWS(appender.Flush());
	}
	SECTION("Multiple queries") {
		QueryAppender appender(con, "INSERT INTO tbl FROM appended_data; INSERT INTO tbl FROM appended_data;", types);
		appender.AppendRow(1, "world");
		REQUIRE_THROWS(appender.Flush());
	}
	SECTION("Parser error in query") {
		QueryAppender appender(con, "INSERT INTO tbl FROM", types);
		appender.AppendRow(1, "world");
		REQUIRE_THROWS(appender.Flush());
	}
	SECTION("Run-time error in query") {
		QueryAppender appender(con, "INSERT INTO tbl SELECT col2::INTEGER, col2 FROM appended_data", types);
		appender.AppendRow(1, "world");
		REQUIRE_THROWS(appender.Flush());
	}
}

TEST_CASE("QueryAppender destructor flushes buffered rows via RAII", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl(i INTEGER PRIMARY KEY, value VARCHAR)"));

	duckdb::vector<LogicalType> types {LogicalType::INTEGER, LogicalType::VARCHAR};

	SECTION("Scope exit flushes without explicit Flush or Close") {
		{
			QueryAppender appender(con, "INSERT INTO tbl FROM appended_data", types);
			appender.AppendRow(1, "hello");
			appender.AppendRow(2, "world");
		}
		auto result = con.Query("SELECT * FROM tbl ORDER BY i");
		REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
		REQUIRE(CHECK_COLUMN(result, 1, {"hello", "world"}));
	}

	SECTION("Stack unwinding on exception skips flush") {
		try {
			QueryAppender appender(con, "INSERT INTO tbl FROM appended_data", types);
			appender.AppendRow(1, "should_not_flush");
			throw std::runtime_error("abort scope");
		} catch (const std::runtime_error &) {
		}
		auto result = con.Query("SELECT count(*) FROM tbl");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
	}

	SECTION("Destructor after closed connection does not throw") {
		{
			auto temp_con = make_uniq<Connection>(db);
			QueryAppender appender(*temp_con, "INSERT INTO tbl FROM appended_data", types);
			appender.AppendRow(1, "dropped_con");
			temp_con.reset();
		}
		auto result = con.Query("SELECT count(*) FROM tbl");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
	}
}
