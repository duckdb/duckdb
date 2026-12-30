#include "catch.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/appender.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

void AppendValue(Connection &con, const string &catalog, const string &schema, const string &table, int32_t value) {
	Appender appender(con, Identifier(catalog), Identifier(schema), Identifier(table));
	appender.AppendRow(value);
	appender.Close();
}

void AppendDescribed(Connection &con, TableDescription &description, int32_t value) {
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
	chunk.data[0].Append(Value::INTEGER(value));
	chunk.SetChildCardinality(1);
	ColumnDataCollection collection(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
	collection.Append(chunk);
	con.Append(description, collection);
}

void CheckTable(Connection &con, const string &table, const duckdb::vector<Value> &values) {
	INFO(table);
	auto result = con.Query("SELECT i FROM " + table + " ORDER BY i");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == values.size());
	REQUIRE(CHECK_COLUMN(result, 0, values));
}

} // namespace

TEST_CASE("Test appender on tables in nested schemas", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b.c"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.c.t(i INTEGER)"));

	SECTION("The innermost schema and the table also exist at the top level") {
		REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
		REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA c"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE b.t(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE c.t(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));

		REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b'"));
		AppendValue(con, "", "", "t", 1);
		REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b.c'"));
		AppendValue(con, "", "", "t", 2);
		REQUIRE_NO_FAIL(con.Query("SET search_path = 'memory.a.b'"));
		AppendValue(con, "memory", "", "t", 3);

		AppendValue(con, "", "b", "t", 4);
		AppendValue(con, "memory", "c", "t", 5);
		AppendValue(con, "", "main", "t", 6);

		CheckTable(con, "memory.a.b.t", {1, 3});
		CheckTable(con, "memory.a.b.c.t", {2});
		CheckTable(con, "memory.b.t", {4});
		CheckTable(con, "memory.c.t", {5});
		CheckTable(con, "memory.main.t", {6});
	}
	SECTION("The table exists only in the nested schemas") {
		REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b'"));
		AppendValue(con, "", "", "t", 1);
		REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b.c'"));
		AppendValue(con, "", "", "t", 2);

		CheckTable(con, "memory.a.b.t", {1});
		CheckTable(con, "memory.a.b.c.t", {2});
	}
	SECTION("The search path changes between opening and flushing") {
		REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE b.t(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b'"));
		Appender appender(con, "", "", "t");
		appender.AppendRow(1);
		appender.Flush();
		REQUIRE_NO_FAIL(con.Query("SET search_path = 'b'"));
		appender.AppendRow(2);
		appender.Close();

		CheckTable(con, "memory.a.b.t", {1, 2});
		CheckTable(con, "memory.b.t", {});
	}
}

TEST_CASE("Test appender on nested schemas with quoted names", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA \"a.b\""));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA \"a.b\".\"sel\"\"ect\""));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE \"a.b\".\"sel\"\"ect\".\"My Table\"(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b.\"sel\"\"ect\""));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.\"sel\"\"ect\".\"My Table\"(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA \"sel\"\"ect\""));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE \"sel\"\"ect\".\"My Table\"(i INTEGER)"));

	REQUIRE_NO_FAIL(con.Query("USE \"a.b\".\"sel\"\"ect\""));
	AppendValue(con, "", "", "My Table", 1);
	REQUIRE_NO_FAIL(con.Query("USE a.b.\"sel\"\"ect\""));
	AppendValue(con, "", "", "my table", 2);

	CheckTable(con, "memory.\"a.b\".\"sel\"\"ect\".\"My Table\"", {1});
	CheckTable(con, "memory.a.b.\"sel\"\"ect\".\"My Table\"", {2});
	CheckTable(con, "memory.\"sel\"\"ect\".\"My Table\"", {});
}

TEST_CASE("Test appender on temporary tables and nested schemas", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b'"));

	REQUIRE_NO_FAIL(con.Query("CREATE TEMPORARY TABLE t(i INTEGER)"));
	AppendValue(con, "", "", "t", 1);
	CheckTable(con, "temp.main.t", {1});
	CheckTable(con, "memory.a.b.t", {});

	REQUIRE_NO_FAIL(con.Query("DROP TABLE temp.main.t"));
	AppendValue(con, "", "", "t", 2);
	CheckTable(con, "memory.a.b.t", {2});
}

TEST_CASE("Test appender on nested schemas of attached databases", "[appender]") {
	auto path = TestCreatePath("appender_nested_attach.db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS other (STORAGE_VERSION 'latest')"));
	for (auto catalog : {"memory", "other"}) {
		for (auto schema : {".a", ".a.b", ".b"}) {
			REQUIRE_NO_FAIL(con.Query(string("CREATE SCHEMA ") + catalog + schema));
		}
		REQUIRE_NO_FAIL(con.Query(string("CREATE TABLE ") + catalog + ".a.b.t(i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query(string("CREATE TABLE ") + catalog + ".b.t(i INTEGER)"));
	}

	REQUIRE_NO_FAIL(con.Query("SET search_path = 'other.a.b'"));
	AppendValue(con, "", "", "t", 1);
	AppendValue(con, "other", "", "t", 2);
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'memory.a.b,other.a.b'"));
	AppendValue(con, "", "", "t", 3);
	AppendValue(con, "other", "", "t", 4);

	CheckTable(con, "other.a.b.t", {1, 2, 4});
	CheckTable(con, "memory.a.b.t", {3});
	CheckTable(con, "other.b.t", {});
	CheckTable(con, "memory.b.t", {});

	REQUIRE_NO_FAIL(con.Query("USE memory.main"));
	REQUIRE_NO_FAIL(con.Query("DETACH other"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS other (READ_ONLY)"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'other.a.b'"));
	REQUIRE_THROWS_WITH(AppendValue(con, "", "", "t", 5), Catch::Contains("Cannot append to a readonly database"));
	CheckTable(con, "other.a.b.t", {1, 2, 4});
}

TEST_CASE("Test appending to the description of a table in a nested schema", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE b.t(i INTEGER)"));

	REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b'"));
	auto info = con.TableInfo("", "", "t");
	REQUIRE(info);
	REQUIRE_NO_FAIL(con.Query("RESET search_path"));

	AppendDescribed(con, *info, 1);
	TableDescription full_name(QualifiedName({"memory", "a", "b"}, "t"));
	AppendDescribed(con, full_name, 2);
	TableDescription without_catalog(QualifiedName({"a", "b"}, "t"));
	AppendDescribed(con, without_catalog, 3);
	TableDescription top_level(QualifiedName({"b"}, "t"));
	AppendDescribed(con, top_level, 4);

	CheckTable(con, "memory.a.b.t", {1, 2, 3});
	CheckTable(con, "memory.b.t", {4});
}

TEST_CASE("Test appender with column defaults in a nested schema", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
	REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE a.b.seq START 100"));
	REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE b.seq START 200"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE a.b.t(i INTEGER, j INTEGER DEFAULT 1, k INTEGER DEFAULT nextval('a.b.seq'))"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE b.t(i INTEGER, j INTEGER DEFAULT 2, k INTEGER DEFAULT nextval('b.seq'))"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'a.b'"));

	Appender appender(con, "", "", "t");
	appender.AddColumn("i");
	appender.AppendRow(1);
	appender.AddColumn("j");
	appender.BeginRow();
	appender.Append<int32_t>(2);
	appender.AppendDefault();
	appender.EndRow();
	appender.Close();

	auto result = con.Query("SELECT i, j, k FROM memory.a.b.t ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	REQUIRE(CHECK_COLUMN(result, 1, {1, 1}));
	REQUIRE(CHECK_COLUMN(result, 2, {100, 101}));
	CheckTable(con, "memory.b.t", {});
}
