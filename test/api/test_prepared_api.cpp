#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/arrow/arrow_format.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/multi_statement.hpp"
#include "duckdb/parser/statement/prepare_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

using namespace duckdb;

TEST_CASE("Test prepared statements API", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	// prepare no statements
	REQUIRE_FAIL(con.Prepare(""));

	// PrepareAndExecute with no values
	duckdb::vector<Value> values;
	REQUIRE_FAIL(con.Submit("", values));

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a (i TINYINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO a VALUES (11), (12), (13)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE strings(s VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO strings VALUES (NULL), ('test')"));

	// query using a prepared statement
	// integer:
	result = con.Query("SELECT COUNT(*) FROM a WHERE i=$1", 12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	// strings:
	result = con.Query("SELECT COUNT(*) FROM strings WHERE s=$1", "test");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	// multiple parameters
	result = con.Query("SELECT COUNT(*) FROM a WHERE i>$1 AND i<$2", 10, 13);
	REQUIRE(CHECK_COLUMN(result, 0, {2}));

	// test various integer types
	result = con.Query("SELECT COUNT(*) FROM a WHERE i=$1", (int8_t)12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = con.Query("SELECT COUNT(*) FROM a WHERE i=$1", (int16_t)12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = con.Query("SELECT COUNT(*) FROM a WHERE i=$1", (int32_t)12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = con.Query("SELECT COUNT(*) FROM a WHERE i=$1", (int64_t)12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	// create a prepared statement and use it to query
	auto prepare = con.Prepare("SELECT COUNT(*) FROM a WHERE i=$1");

	result = prepare->Execute(12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = prepare->Execute(13);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(prepare->GetParameterCount() == 1);
}

TEST_CASE("Test type resolution of function with parameter expressions", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	duckdb::unique_ptr<QueryResult> result;

	// can deduce type of prepared parameter here
	auto prepared = con.Prepare("select 1 + $1");
	REQUIRE(!prepared->HasError());

	result = prepared->Execute(1);
	REQUIRE(CHECK_COLUMN(result, 0, {2}));

	// no prepared statement
	REQUIRE_FAIL(con.Query("SELECT ?"));
}

TEST_CASE("Test prepared EXPLAIN ANALYZE", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto prepared = con.Prepare("EXPLAIN ANALYZE SELECT 42");
	REQUIRE(!prepared->HasError());
	// run another query between preparing and executing, and execute more than once
	REQUIRE_NO_FAIL(con.Query("SELECT 1"));
	for (idx_t i = 0; i < 2; i++) {
		auto result = prepared->Execute();
		REQUIRE_NO_FAIL(*result);
		auto plan = result->Collection().GetValue(1, 0).ToString();
		REQUIRE(!StringUtil::Contains(plan, "Query profiling is disabled"));
		REQUIRE(StringUtil::Contains(plan, "Total Time"));
	}
}

TEST_CASE("Test prepared statements and dependencies", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db), con2(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a(i TINYINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO a VALUES (11), (12), (13)"));

	// query using a prepared statement in con1
	result = con.Query("SELECT COUNT(*) FROM a WHERE i=$1", 12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	// now delete the table in con2
	REQUIRE_NO_FAIL(con2.Query("DROP TABLE a"));

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a(i TINYINT)"));

	// keep a prepared statement around
	auto prepare = con.Prepare("SELECT COUNT(*) FROM a WHERE i=$1");

	// we can drop the table
	REQUIRE_NO_FAIL(con2.Query("DROP TABLE a"));

	// now the prepared statement fails when executing
	REQUIRE_FAIL(prepare->Execute(11));
}

TEST_CASE("Prepared temp table insert is invalidated after drop", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TEMP TABLE t(i INTEGER)"));
	auto prepared = con.Prepare("INSERT INTO t VALUES (42)");
	REQUIRE(!prepared->HasError());

	REQUIRE_NO_FAIL(con.Query("DROP TABLE t"));

	auto result = prepared->Execute();
	REQUIRE(result->HasError());
	REQUIRE(result->GetError().find("does not exist") != string::npos);
}

TEST_CASE("Writes to temporary objects register a modification of the temp catalog", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TEMP TABLE t(i INTEGER PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TEMP TABLE audit(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TEMP SEQUENCE s"));

	auto read = con.Prepare("SELECT * FROM t");
	REQUIRE(!read->HasError());
	REQUIRE(read->GetStatementProperties().modified_databases.empty());

	vector<string> writes {
	    "INSERT INTO t VALUES (1)",
	    "UPDATE t SET i = 2",
	    "DELETE FROM t",
	    "INSERT OR REPLACE INTO t VALUES (1)",
	    "MERGE INTO t USING (SELECT 1 AS i) s ON t.i = s.i WHEN NOT MATCHED THEN INSERT VALUES (s.i)",
	    "CREATE TEMP TABLE t2(i INTEGER)",
	    "CREATE TEMP VIEW v AS SELECT 42",
	    "CREATE TRIGGER trg AFTER INSERT ON t FOR EACH STATEMENT INSERT INTO audit VALUES (1)",
	    "CREATE INDEX t_i ON t(i)",
	    "ALTER TABLE t RENAME TO t3",
	    "COMMENT ON TABLE t IS 'c'",
	    "DROP TABLE t",
	    "SELECT nextval('s')",
	};
	for (auto &write : writes) {
		INFO(write);
		auto prepared = con.Prepare(write);
		REQUIRE(!prepared->HasError());
		auto &modified = prepared->GetStatementProperties().modified_databases;
		REQUIRE(modified.size() == 1);
		REQUIRE(modified.count(Identifier::TempCatalog()) == 1);
	}
}

TEST_CASE("Dropping connection with prepared statement resets dependencies", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	auto con = make_uniq<Connection>(db);
	Connection con2(db);

	REQUIRE_NO_FAIL(con->Query("CREATE TABLE a(i TINYINT)"));
	REQUIRE_NO_FAIL(con->Query("INSERT INTO a VALUES (11), (12), (13)"));

	auto prepared = con->Prepare("SELECT COUNT(*) FROM a WHERE i=$1");
	result = prepared->Execute(12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	// we can drop the table
	REQUIRE_NO_FAIL(con2.Query("DROP TABLE a"));

	// after the table is dropped, the prepared statement no longer succeeds when run
	REQUIRE_FAIL(prepared->Execute(12));
	REQUIRE_FAIL(prepared->Execute(12));
}

TEST_CASE("Alter table and prepared statements", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	auto con = make_uniq<Connection>(db);
	Connection con2(db);

	REQUIRE_NO_FAIL(con->Query("CREATE TABLE a(i TINYINT)"));
	REQUIRE_NO_FAIL(con->Query("INSERT INTO a VALUES (11), (12), (13)"));

	auto prepared = con->Prepare("SELECT * FROM a WHERE i=$1");
	result = prepared->Execute(12);
	REQUIRE(CHECK_COLUMN(result, 0, {12}));

	REQUIRE(prepared->ColumnCount() == 1);
	REQUIRE(prepared->GetStatementType() == StatementType::SELECT_STATEMENT);
	REQUIRE(prepared->GetTypes()[0].id() == LogicalTypeId::TINYINT);
	REQUIRE(prepared->GetNames()[0] == "i");

	// we can alter the type of the column
	REQUIRE_NO_FAIL(con2.Query("ALTER TABLE a ALTER i TYPE BIGINT USING i"));

	// after the table is altered, the return types change, but the rebind is still successful
	result = prepared->Execute(12);
	REQUIRE(CHECK_COLUMN(result, 0, {12}));
}

TEST_CASE("Test that prepared statements live in the client context", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto prepared_statement_count = [&con]() {
		auto result = con.Query("SELECT count(*) FROM duckdb_prepared_statements()");
		return result->Collection().GetValue(0, 0).GetValue<int64_t>();
	};
	REQUIRE(prepared_statement_count() == 0);

	auto prepared = con.Prepare("SELECT $1::INTEGER");
	REQUIRE(!prepared->HasError());
	// the statement is prepared under a generated name in the client context
	REQUIRE(prepared_statement_count() == 1);
	REQUIRE(StringUtil::StartsWith(prepared->GetName(), "duckdb_prepare_internal_"));
	auto names = con.Query("SELECT name FROM duckdb_prepared_statements()");
	REQUIRE(CHECK_COLUMN(names, 0, {Value(prepared->GetName())}));

	auto result = prepared->Execute(42);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));

	// destroying the prepared statement deallocates it again
	prepared.reset();
	REQUIRE(prepared_statement_count() == 0);
}

TEST_CASE("Test destructors of prepared statements", "[api]") {
	duckdb::unique_ptr<DuckDB> db;
	duckdb::unique_ptr<Connection> con;
	duckdb::unique_ptr<PreparedStatement> prepare;
	duckdb::unique_ptr<QueryResult> result;

	// test destruction of connection
	db = make_uniq<DuckDB>(nullptr);
	con = make_uniq<Connection>(*db);
	// create a prepared statement
	prepare = con->Prepare("SELECT $1::INTEGER+$2::INTEGER");
	// we can execute it
	result = prepare->Execute(3, 5);
	REQUIRE(CHECK_COLUMN(result, 0, {8}));
	// now destroy the connection
	con.reset();
	// the prepared statement lives in the connection - it can no longer be executed
	REQUIRE_FAIL(prepare->Execute(3, 5));
	// destroying the prepared statement is fine
	prepare.reset();

	// test destruction of db
	// create a connection and prepared statement again
	con = make_uniq<Connection>(*db);
	prepare = con->Prepare("SELECT $1::INTEGER+$2::INTEGER");
	// we can execute it
	result = prepare->Execute(3, 5);
	REQUIRE(CHECK_COLUMN(result, 0, {8}));
	// destroy the db
	db.reset();
	// we can still use the prepared statement
	REQUIRE_NO_FAIL(prepare->Execute(3, 5));
	// and the connection
	REQUIRE_NO_FAIL(con->Query("SELECT 42"));
	// we can also prepare new statements
	prepare = con->Prepare("SELECT $1::INTEGER+$2::INTEGER");
	REQUIRE(!prepare->HasError());
}

TEST_CASE("Test incorrect usage of prepared statements API", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a (i TINYINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO a VALUES (11), (12), (13)"));

	// this fails if there is a mismatch between number of arguments in prepare and in variadic
	// too few:
	REQUIRE_FAIL(con.Query("SELECT COUNT(*) FROM a WHERE i=$1 AND i>$2", 11));
	// too many:
	REQUIRE_FAIL(con.Query("SELECT COUNT(*) FROM a WHERE i=$1 AND i>$2", 11, 13, 17));

	// prepare an SQL string with a parse error
	auto prepare = con.Prepare("SELEC COUNT(*) FROM a WHERE i=$1");
	// we cannot execute this prepared statement
	REQUIRE(prepare->HasError());
	REQUIRE_FAIL(prepare->Execute(12));

	// cannot prepare multiple statements at once
	prepare = con.Prepare("SELECT COUNT(*) FROM a WHERE i=$1; SELECT 42+$2;");
	REQUIRE(prepare->HasError());
	REQUIRE_FAIL(prepare->Execute(12));

	// also not in the Query syntax
	REQUIRE_FAIL(con.Query("SELECT COUNT(*) FROM a WHERE i=$1; SELECT 42+$2", 11));
}

TEST_CASE("Test multiple prepared statements", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a (i TINYINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO a VALUES (11), (12), (13)"));

	// test that we can have multiple open prepared statements at a time
	auto prepare = con.Prepare("SELECT COUNT(*) FROM a WHERE i=$1");
	auto prepare2 = con.Prepare("SELECT COUNT(*) FROM a WHERE i>$1");

	result = prepare->Execute(12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = prepare2->Execute(11);
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
}

TEST_CASE("Test prepared statements and transactions", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	// create prepared statements in a transaction
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a (i TINYINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO a VALUES (11), (12), (13)"));

	auto prepare = con.Prepare("SELECT COUNT(*) FROM a WHERE i=$1");
	auto prepare2 = con.Prepare("SELECT COUNT(*) FROM a WHERE i>$1");

	result = prepare->Execute(12);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	result = prepare2->Execute(11);
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	// now if we rollback our prepared statements are invalidated
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	REQUIRE_FAIL(prepare->Execute(12));
	REQUIRE_FAIL(prepare2->Execute(11));
}

TEST_CASE("Test prepared statement parameter counting", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	auto p0 = con.Prepare("SELECT 42");
	REQUIRE(!p0->HasError());
	REQUIRE(p0->GetNamedParameterMap().empty());

	auto p1 = con.Prepare("SELECT $1::int");
	REQUIRE(!p1->HasError());
	REQUIRE(p1->GetParameterCount() == 1);

	p1 = con.Prepare("SELECT ?::int");
	REQUIRE(!p1->HasError());
	REQUIRE(p1->GetParameterCount() == 1);

	auto p2 = con.Prepare("SELECT $1::int");
	REQUIRE(!p2->HasError());
	REQUIRE(p2->GetParameterCount() == 1);

	auto p3 = con.Prepare("SELECT ?::int, ?::string");
	REQUIRE(!p3->HasError());
	REQUIRE(p3->GetParameterCount() == 2);

	auto p4 = con.Prepare("SELECT $1::int, $2::string");
	REQUIRE(!p4->HasError());
	REQUIRE(p4->GetParameterCount() == 2);
}

TEST_CASE("Test ANALYZE", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	// ANALYZE runs without errors, note that ANALYZE is actually just ignored
	REQUIRE_NO_FAIL(con.Query("ANALYZE"));
	REQUIRE_NO_FAIL(con.Query("VACUUM"));

	auto prep = con.Prepare("ANALYZE");
	REQUIRE(!prep->HasError());
	auto res = prep->Execute();
	REQUIRE(!res->HasError());

	prep = con.Prepare("VACUUM");
	REQUIRE(!prep->HasError());
	res = prep->Execute();
	REQUIRE(!res->HasError());
}

TEST_CASE("Test DECIMAL with PreparedStatement", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	auto ps = con.Prepare("SELECT $1::DECIMAL(4,1), $2::DECIMAL(9,1), $3::DECIMAL(18,3), $4::DECIMAL(38,8)");
	result = ps->Execute(1.1, 100.1, 1401.123, "12481204981084098124.12398");
	REQUIRE(CHECK_COLUMN(result, 0, {1.1}));
	REQUIRE(CHECK_COLUMN(result, 1, {100.1}));
	REQUIRE(CHECK_COLUMN(result, 2, {1401.123}));
	REQUIRE(CHECK_COLUMN(result, 3, {12481204981084098124.12398}));
}

TEST_CASE("Test BLOB with PreparedStatement", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	// Creating a blob buffer with almost ALL ASCII chars
	uint8_t num_chars = 256 - 5; // skipping: '\0', '\n', '\15', ',', '\32'
	auto blob_chars = make_unsafe_uniq_array<char>(num_chars);
	char ch = '\0';
	idx_t buf_idx = 0;
	for (idx_t i = 0; i < 255; ++i, ++ch) {
		// skip chars: '\0', new line, shift in, comma, and crtl+Z
		if (ch == '\0' || ch == '\n' || ch == '\15' || ch == ',' || ch == '\32') {
			continue;
		}
		blob_chars[buf_idx] = ch;
		++buf_idx;
	}

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE blobs (b BYTEA);"));

	// Insert blob values through a PreparedStatement
	Value blob_val = Value::BLOB(const_data_ptr_cast(blob_chars.get()), num_chars);
	duckdb::unique_ptr<PreparedStatement> ps = con.Prepare("INSERT INTO blobs VALUES (?::BYTEA)");
	ps->Execute(blob_val);
	REQUIRE(!ps->HasError());
	ps.reset();

	// Testing if the bytes are stored correctly
	result = con.Query("SELECT OCTET_LENGTH(b) FROM blobs");
	REQUIRE(CHECK_COLUMN(result, 0, {num_chars}));

	result = con.Query("SELECT count(b) FROM blobs");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	result = con.Query("SELECT b FROM blobs");
	REQUIRE(CHECK_COLUMN(result, 0, {blob_val}));

	blob_chars.reset();
}

TEST_CASE("PREPARE for INSERT with dates", "[prepared]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	// prepared DATE insert
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dates(d DATE)"));
	REQUIRE_NO_FAIL(con.Query("PREPARE s1 AS INSERT INTO dates VALUES ($1)"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE s1 (DATE '1992-01-01')"));

	result = con.Query("SELECT * FROM dates");
	REQUIRE(CHECK_COLUMN(result, 0, {Value::DATE(1992, 1, 1)}));

	REQUIRE_NO_FAIL(con.Query("DELETE FROM dates"));

	auto prepared = con.Prepare("INSERT INTO dates VALUES ($1)");
	REQUIRE_NO_FAIL(prepared->Execute(Value::DATE(1992, 1, 3)));

	result = con.Query("SELECT * FROM dates");
	REQUIRE(CHECK_COLUMN(result, 0, {Value::DATE(1992, 1, 3)}));
}

TEST_CASE("PREPARE multiple statements", "[prepared]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	string query = "SELECT $1::INTEGER; SELECT $1::INTEGER;";
	// cannot prepare multiple statements like this
	auto prepared = con.Prepare(query);
	REQUIRE(prepared->HasError());
	// we can use ExtractStatements to execute the individual statements though
	auto statements = con.ExtractStatements(query);
	for (auto &statement : statements) {
		string stmt = query.substr(statement->stmt_location.offset, statement->stmt_location.length);
		prepared = con.Prepare(stmt);
		REQUIRE(!prepared->HasError());

		result = prepared->Execute(1);
		REQUIRE(CHECK_COLUMN(result, 0, {1}));
	}
}

static duckdb::unique_ptr<QueryResult> TestExecutePrepared(Connection &con, string query) {
	auto prepared = con.Prepare(query);
	REQUIRE(!prepared->HasError());
	return prepared->Execute();
}

TEST_CASE("Prepare all types of statements", "[prepared]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = db.GetFileSystem();

	string csv_path = TestCreatePath("prepared_files");
	if (fs.DirectoryExists(csv_path)) {
		fs.RemoveDirectory(csv_path);
	}

	// TRANSACTION
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "BEGIN TRANSACTION"));
	// SELECT
	result = TestExecutePrepared(con, "SELECT 42");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	// CREATE_SCHEMA
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "CREATE SCHEMA test"));
	// CREATE_TABLE
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "CREATE TABLE test.a(i INTEGER)"));
	// CREATE_TABLE
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "CREATE TABLE b(i INTEGER)"));
	// CREATE_INDEX
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "CREATE INDEX i_index ON test.a(i)"));
	// CREATE_VIEW
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "CREATE VIEW v1 AS SELECT * FROM test.a WHERE i=2"));
	// CREATE_SEQUENCE
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "CREATE SEQUENCE seq"));
	// PRAGMA
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "PRAGMA table_info('b')"));
	// EXPLAIN
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "EXPLAIN SELECT 42"));
	// COPY
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "COPY test.a TO '" + csv_path + "'"));
	// INSERT
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "INSERT INTO test.a VALUES (1), (2), (3)"));
	// UPDATE
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "UPDATE test.a SET i=i+1"));
	// DELETE
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "DELETE FROM test.a WHERE i<4"));
	// PREPARE
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "PREPARE p1 AS SELECT * FROM test.a"));
	// EXECUTE
	result = TestExecutePrepared(con, "EXECUTE p1");
	REQUIRE(CHECK_COLUMN(result, 0, {4}));
	// DROP
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "DROP SEQUENCE seq"));
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "DROP VIEW v1"));
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "DROP TABLE test.a CASCADE"));
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "DROP SCHEMA test CASCADE"));

	// TRANSACTION
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "COMMIT"));
}

TEST_CASE("Test ambiguous prepared statement parameter types", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	result = con.Query("SELECT ?", 42);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));

	result = con.Query("SELECT ?", "hello");
	REQUIRE(CHECK_COLUMN(result, 0, {"hello"}));

	auto prep = con.Prepare("SELECT ?");
	result = prep->Execute(42);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));

	result = prep->Execute("hello");
	REQUIRE(CHECK_COLUMN(result, 0, {"hello"}));
}

TEST_CASE("Test prepared statements with SET", "[api]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	// create a prepared statement and use it to query
	auto prepare = con.Prepare("SET default_null_order=$1");
	REQUIRE(!prepare->HasError());

	// too many parameters
	REQUIRE_FAIL(prepare->Execute("xxx", "yyy"));
	// too few parameters
	REQUIRE_FAIL(prepare->Execute());
	// unsupported setting
	REQUIRE_FAIL(prepare->Execute("unsupported_mode"));
	// this works
	REQUIRE_NO_FAIL(prepare->Execute("NULLS FIRST"));
}

TEST_CASE("Test prepared statements that require rebind", "[api]") {
	DuckDB db(nullptr);
	Connection con1(db);

	auto prepared = con1.Prepare("DROP TABLE IF EXISTS t1");

	Connection con2(db);
	REQUIRE_NO_FAIL(con2.Query("CREATE OR REPLACE TABLE t1 (c1 varchar)"));
	REQUIRE_NO_FAIL(prepared->Execute());
}

TEST_CASE("EXECUTE sees inserts after an API-prepared PREPARE", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT 0 AS i"));
	REQUIRE_NO_FAIL(TestExecutePrepared(con, "PREPARE p AS SELECT count(*) FROM t WHERE i = 1"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1)"));
	auto result = con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("API-prepared EXECUTE follows a re-PREPARE of its statement", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT 1"));
	auto prepared = con.Prepare("EXECUTE p");
	auto result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT 2"));
	result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT 'three'"));
	result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {"three"}));
	REQUIRE_NO_FAIL(con.Query("DEALLOCATE p"));
	REQUIRE_FAIL(prepared->Execute());
}

TEST_CASE("API-prepared PREPARE fails after its table is dropped", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	auto prepared = con.Prepare("PREPARE p AS SELECT i FROM t");
	REQUIRE(!prepared->HasError());
	REQUIRE_NO_FAIL(prepared->Execute());
	REQUIRE_NO_FAIL(con.Query("DROP TABLE t"));
	auto result = prepared->Execute();
	REQUIRE(result->HasError());
	REQUIRE(result->GetError().find("does not exist") != string::npos);
}

TEST_CASE("API-prepared COPY FROM DATABASE copies tables created after the prepare", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS src"));
	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS dst"));
	auto prepared = con.Prepare("COPY FROM DATABASE src TO dst (SCHEMA)");
	REQUIRE(!prepared->HasError());
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE src.t(i INTEGER)"));
	REQUIRE_NO_FAIL(prepared->Execute());
	auto result = con.Query("SELECT table_name FROM duckdb_tables() WHERE database_name = 'dst'");
	REQUIRE(CHECK_COLUMN(result, 0, {"t"}));
}

TEST_CASE("Prepared PRAGMA show_tables follows schema changes", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a.b"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE a.b.nested_table(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE b.top_table(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("USE a.b"));

	auto prepared = con.Prepare("PRAGMA show_tables");
	REQUIRE(!prepared->HasError());
	auto result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {"nested_table"}));

	REQUIRE_NO_FAIL(con.Query("USE b"));
	result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {"top_table"}));

	REQUIRE_NO_FAIL(con.Query("USE a.b"));
	result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {"nested_table"}));
}

class TestExtensionState : public ClientContextState {
public:
	bool CanRequestRebind() override {
		return true;
	}
};

TEST_CASE("Test prepared statements with extension that can request a rebind", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE OR REPLACE TABLE t1 (c1 INTEGER)"));

	// https://github.com/duckdb/duckdb/pull/11096
	con.context->GetContext().GetRegisteredState().Insert("test_extension", make_shared_ptr<TestExtensionState>());

	// SelectStatement
	REQUIRE_NO_FAIL(con.Prepare("SELECT ?")->Execute(42));

	// InsertStatement
	REQUIRE_NO_FAIL(con.Prepare("INSERT INTO t1 VALUES(?)")->Execute(42));

	// UpdateStatement
	REQUIRE_NO_FAIL(con.Prepare("UPDATE t1 SET c1 = ?")->Execute(43));

	// SetVariableStatement
	REQUIRE_NO_FAIL(con.Prepare("SET VARIABLE test_var = ?")->Execute(42));
}

static atomic<idx_t> execute_pre_binds {0};
static atomic<idx_t> post_binds {0};

static void CountExecutePreBind(PlannerExtensionInput &input, SQLStatement &statement) {
	if (statement.type == StatementType::EXECUTE_STATEMENT) {
		execute_pre_binds++;
	}
}

static void CountPostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	post_binds++;
}

TEST_CASE("Planner extension hooks run for EXECUTE", "[api]") {
	DBConfig config;
	PlannerExtension extension;
	extension.pre_bind_function = CountExecutePreBind;
	extension.post_bind_function = CountPostBind;
	PlannerExtension::Register(config, extension);
	DuckDB db(nullptr, &config);
	Connection con(db);

	// a statement without a data source re-uses its cached plan: only the pre-bind hook sees the EXECUTE
	REQUIRE_NO_FAIL(con.Query("PREPARE constant AS SELECT $1::INTEGER + 1"));
	execute_pre_binds = 0;
	post_binds = 0;
	auto result = con.Query("EXECUTE constant(41)");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(execute_pre_binds == 1);
	REQUIRE(post_binds == 0);

	auto prepared = con.Prepare("SELECT $1::INTEGER + 1");
	REQUIRE(!prepared->HasError());
	execute_pre_binds = 0;
	post_binds = 0;
	result = prepared->Execute(41);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(execute_pre_binds == 1);
	REQUIRE(post_binds == 0);

	// a statement reading a table is planned again: the post-bind hooks see the re-planned statement and the EXECUTE
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (42)"));
	REQUIRE_NO_FAIL(con.Query("PREPARE scan AS SELECT i FROM t"));
	execute_pre_binds = 0;
	post_binds = 0;
	result = con.Query("EXECUTE scan");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(execute_pre_binds == 1);
	REQUIRE(post_binds == 2);
}

class RetryOnceState : public ClientContextState {
public:
	bool CanRequestRebind() override {
		return true;
	}
	RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared_statement,
	                                  PreparedStatementMode mode) override {
		if (!retry) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		retry = false;
		post_binds = 0;
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}

public:
	//! Rejects the next planning attempt once
	bool retry = false;
};

TEST_CASE("Prepared statements rebind only when the search path changes", "[api]") {
	DBConfig config;
	PlannerExtension extension;
	extension.post_bind_function = CountPostBind;
	PlannerExtension::Register(config, extension);
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s1"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW main.v AS SELECT 0 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s1.v AS SELECT 1 AS i"));
	auto prepared = con.Prepare("SELECT i FROM v");

	// a replaced search path object is compared by its paths
	auto &client_data = ClientData::Get(*con.context);
	duckdb::vector<CatalogSearchEntry> s1_path {CatalogSearchEntry("memory", "s1")};
	client_data.catalog_search_path = make_uniq<CatalogSearchPath>(*con.context, s1_path);
	auto result = prepared->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {1}));

	// going back to the path it was prepared with before the next execution does not rebind
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	prepared = con.Prepare("SELECT i FROM v");
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	post_binds = 0;
	result = prepared->Execute();
	REQUIRE(post_binds == 0);

	// after a search path change, the statement is prepared again and later executions reuse that plan
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s2"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s2.v AS SELECT 2 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE main.t AS SELECT 3 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s3"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s3.v AS SELECT i FROM main.t"));
	prepared = con.Prepare("SELECT i + $1::INTEGER FROM v");
	struct SchemaView {
		string schema;
		int32_t view_value;
	};
	duckdb::vector<SchemaView> schema_views {{"s2", 2}, {"s1", 1}};
	for (const auto &schema_view : schema_views) {
		REQUIRE_NO_FAIL(con.Query("SET schema = '" + schema_view.schema + "'"));
		result = prepared->Execute(10);
		REQUIRE(CHECK_COLUMN(result, 0, {schema_view.view_value + 10}));
		post_binds = 0;
		result = prepared->Execute(20);
		REQUIRE(CHECK_COLUMN(result, 0, {schema_view.view_value + 20}));
		REQUIRE(post_binds == 0);
	}

	// a binding that reads a table has no plan to keep, but going back to s1 reuses a plan again
	REQUIRE_NO_FAIL(con.Query("SET schema = 's3'"));
	result = prepared->Execute(10);
	REQUIRE(CHECK_COLUMN(result, 0, {13}));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(prepared->Execute(10));
	post_binds = 0;
	REQUIRE_NO_FAIL(prepared->Execute(20));
	REQUIRE(post_binds == 0);

	// an execution on the statement prepared again has its result names and types
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s1.w AS SELECT 1 AS a"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s2.w AS SELECT 'x' AS b"));
	prepared = con.Prepare("SELECT * FROM w WHERE $1::INTEGER IS NOT NULL");
	REQUIRE_NO_FAIL(con.Query("SET schema = 's2'"));
	result = prepared->Execute(1);
	REQUIRE(result->ColumnName(0) == "b");
	REQUIRE(result->GetTypes()[0] == LogicalType::VARCHAR);
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));

	// a path that would type a parameter differently binds it with its type once, so going back reuses a plan
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s1.t (i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s2.t (i VARCHAR)"));
	auto insert = con.Prepare("INSERT INTO t VALUES ($1)");
	REQUIRE_NO_FAIL(insert->Execute(1));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's2'"));
	post_binds = 0;
	REQUIRE_NO_FAIL(insert->Execute(2));
	REQUIRE(post_binds == 2);
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(insert->Execute(3));
	post_binds = 0;
	REQUIRE_NO_FAIL(insert->Execute(4));
	REQUIRE(post_binds == 0);

	// a planning attempt that a client context state rejects leaves the prepared statement for the next attempt
	auto retry_state = make_shared_ptr<RetryOnceState>();
	con.context->GetContext().GetRegisteredState().Insert("retry_once", retry_state);
	prepared = con.Prepare("SELECT i + $1::INTEGER FROM v");
	REQUIRE_NO_FAIL(con.Query("SET schema = 's2'"));
	retry_state->retry = true;
	REQUIRE_NO_FAIL(prepared->Execute(10));
	REQUIRE(post_binds == 2);
}

TEST_CASE("An EXECUTE after a search path change binds the statement once", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	// the PREPARE consumes a sequence value at bind time, which needs an explicit transaction
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA other"));
	REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE main.s START 1"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE main.t AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT count(*) FROM main.t CROSS JOIN range(nextval('main.s'))"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'other'"));
	auto result = con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));

	// a function that needs a constant argument gets the value of the execution
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s1"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s1.make_type(x) AS 's1-' || x"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE main.one_row AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q AS SELECT make_type($1::VARCHAR) FROM main.one_row"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	result = con.Query("EXECUTE q('INTEGER')");
	REQUIRE(CHECK_COLUMN(result, 0, {"INTEGER"}));

	// the statement kept for later executions has the type of a parameter, but not the value of this execution
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s1.one AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE main.one AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_value AS SELECT length($1::VARCHAR) + i FROM one"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_value('abc')"));
	auto stored = ClientData::Get(*con.context).prepared_statements.Find(Identifier("q_value"));
	REQUIRE(stored);
	auto &slot = *stored->value_map[Identifier("1")];
	REQUIRE(slot.GetValue().IsNull());

	// after filter pushdown invalidated its parameter the statement keeps no plan and no value either
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s1.duckdb_tables() AS TABLE SELECT 'x' AS table_name"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(
	    con.Query("PREPARE q_pushed AS SELECT count(*) FROM duckdb_tables() WHERE table_name = $1::VARCHAR"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_pushed('x')"));
	auto pushed = ClientData::Get(*con.context).prepared_statements.Find(Identifier("q_pushed"));
	REQUIRE(pushed);
	REQUIRE(!pushed->physical_plan);
	REQUIRE(pushed->value_map[Identifier("1")]->GetValue().IsNull());
}

TEST_CASE("An EXECUTE after a search path change prunes the scan by its values", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s1"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s1.t AS SELECT 1::BIGINT AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE main.t AS SELECT range AS i FROM range(3 * 122880)"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q AS SELECT count(*) FROM t WHERE i = $1::BIGINT"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));
	auto result = con.Query("EXECUTE q(300000::BIGINT)");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(StringUtil::Contains(QueryProfiler::Get(*con.context).ToString(), "Row Groups Scanned: 1 / 3"));

	// a filter without a column keeps its parameter, so the volatile predicate in front of it still runs
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(
	    con.Query("PREPARE q_volatile AS SELECT count(*) FROM t WHERE error('expected')::BOOLEAN AND $1::BOOLEAN"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	result = con.Query("EXECUTE q_volatile(false)");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "expected"));
}

static atomic<idx_t> needs_constant_binds {0};

static unique_ptr<FunctionData> NeedsConstantBind(BindScalarFunctionInput &input) {
	needs_constant_binds++;
	if (!input.GetArguments()[0]->IsFoldable()) {
		throw InvalidInputException("needs_constant requires a constant");
	}
	return nullptr;
}

static unique_ptr<FunctionData> NeedsConstantFatalBind(BindScalarFunctionInput &input) {
	if (!input.GetArguments()[0]->IsFoldable()) {
		throw FatalException("needs_constant_fatal requires a constant");
	}
	return nullptr;
}

static unique_ptr<FunctionData> NeedsConstantInternalBind(BindScalarFunctionInput &input) {
	if (!input.GetArguments()[0]->IsFoldable()) {
		throw InternalException("needs_constant_internal requires a constant");
	}
	return nullptr;
}

static atomic<bool> interrupt_prepares {false};
static atomic<idx_t> optimized_prepares {0};

static void InspectPrepare(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (plan->type != LogicalOperatorType::LOGICAL_PREPARE) {
		return;
	}
	optimized_prepares++;
	if (interrupt_prepares) {
		throw InterruptException();
	}
}

TEST_CASE("An EXECUTE after a search path change keeps the statement it cannot prepare again", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	ScalarFunction needs_constant("needs_constant", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                              ScalarFunction::NopFunction, NeedsConstantBind);
	ScalarFunction needs_constant_fatal("needs_constant_fatal", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                    ScalarFunction::NopFunction, NeedsConstantFatalBind);
	ScalarFunction needs_constant_internal("needs_constant_internal", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                       ScalarFunction::NopFunction, NeedsConstantInternalBind);
	for (auto &function : {needs_constant, needs_constant_fatal, needs_constant_internal}) {
		CreateScalarFunctionInfo info(function);
		con.context->RunFunctionInTransaction(
		    [&]() { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
	}
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s1"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s1.needs_constant(x) AS 's1-' || x"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q AS SELECT needs_constant($1::VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	auto result = con.Query("EXECUTE q('a')");
	REQUIRE(CHECK_COLUMN(result, 0, {"a"}));
	// later executions bind the statement once with their values, as a direct query does
	needs_constant_binds = 0;
	REQUIRE_NO_FAIL(con.Query("SELECT needs_constant('b')"));
	auto direct_binds = needs_constant_binds.load();
	needs_constant_binds = 0;
	REQUIRE_NO_FAIL(con.Query("EXECUTE q('b')"));
	REQUIRE(needs_constant_binds == direct_binds);
	// the statement kept for that path records it, so going back to the path of the PREPARE prepares it there again
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_back AS SELECT needs_constant($1::VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_back('a')"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_back('b')"));
	result = con.Query("SELECT result_types::VARCHAR FROM duckdb_prepared_statements() WHERE name = 'q_back'");
	REQUIRE(CHECK_COLUMN(result, 0, {"[VARCHAR]"}));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	// the kept statement does not need the databases of its old binding
	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS db1"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO db1.needs_constant(x) AS 'db1-' || x"));
	REQUIRE_NO_FAIL(con.Query("USE db1"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_db AS SELECT needs_constant($1::VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("USE memory"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_db('a')"));
	REQUIRE_NO_FAIL(con.Query("DETACH db1"));
	result = con.Query("EXECUTE q_db('b')");
	REQUIRE(CHECK_COLUMN(result, 0, {"b"}));
	// without arguments, binding on the new path is the bind of the execution, so its error is not retried
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_none AS SELECT needs_constant(random()::VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	needs_constant_binds = 0;
	REQUIRE_FAIL(con.Query("SELECT needs_constant(random()::VARCHAR)"));
	auto failing_binds = needs_constant_binds.load();
	needs_constant_binds = 0;
	result = con.Query("EXECUTE q_none");
	REQUIRE(StringUtil::Contains(result->GetError(), "needs_constant requires a constant"));
	REQUIRE(needs_constant_binds == failing_binds);
	// a statement that cannot be planned with parameter slots on the new path runs with its values
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE main.t AS SELECT 'x' AS s"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s1.v_sample AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s1.v_cross AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW main.v_sample AS SELECT 2 AS i USING SAMPLE bernoulli(1 ROWS)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW main.v_cross AS SELECT 2 AS i FROM (SELECT 1) x, (SELECT 2) y"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_sample AS SELECT i FROM v_sample LIMIT $1::INTEGER"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_cross AS SELECT i FROM v_cross LIMIT $1::INTEGER"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_sample(0)"));
	result = con.Query("EXECUTE q_sample(1)");
	REQUIRE(StringUtil::Contains(result->GetError(), "cannot be used with a discrete sample count"));
	REQUIRE_NO_FAIL(con.Query("SET debug_force_no_cross_product = true"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_cross(0)"));
	REQUIRE_NO_FAIL(con.Query("RESET debug_force_no_cross_product"));
	result = con.Query("EXECUTE q_cross(1)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	// an interrupt while binding or optimizing with parameter slots ends the execution
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_optimize AS SELECT $1::VARCHAR"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	OptimizerExtension inspect_prepare;
	inspect_prepare.optimize_function = InspectPrepare;
	OptimizerExtension::Register(DBConfig::GetConfig(*con.context), std::move(inspect_prepare));
	interrupt_prepares = true;
	result = con.Query("EXECUTE q_optimize('a')");
	interrupt_prepares = false;
	REQUIRE(result->GetErrorType() == ExceptionType::INTERRUPT);
	// a binding that binds again at every execution is optimized for the execution it runs
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s1.current_name() AS 's1'"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO main.current_name() AS current_schema()"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_schema AS SELECT current_name() || $1::VARCHAR"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	optimized_prepares = 0;
	REQUIRE_NO_FAIL(con.Query("EXECUTE q_schema('!')"));
	REQUIRE(optimized_prepares == 1);
#ifndef DUCKDB_CRASH_ON_ASSERT
	// an internal error is not hidden by binding with the values, InternalException aborts in crash-on-assert builds
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s1.needs_constant_internal(x) AS 's1-' || x"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_internal AS SELECT needs_constant_internal($1::VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	result = con.Query("EXECUTE q_internal('a')");
	REQUIRE(StringUtil::Contains(result->GetError(), "needs_constant_internal requires a constant"));
#endif
	// an error that invalidates the database is not hidden
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s1.needs_constant_fatal(x) AS 's1-' || x"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 's1'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q_fatal AS SELECT needs_constant_fatal($1::VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'main'"));
	result = con.Query("EXECUTE q_fatal('a')");
	REQUIRE(StringUtil::Contains(result->GetError(), "needs_constant_fatal requires a constant"));
}

static void AddColumn(PlannerExtensionInput &input, BoundStatement &statement) {
	if (input.binder.GetStatementProperties().return_type != StatementReturnType::QUERY_RESULT) {
		return;
	}
	auto projection = LogicalProjection::CreateIdentity(input.binder.GenerateTableIndex(), std::move(statement.plan));
	projection->expressions.push_back(make_uniq<BoundConstantExpression>(Value("added")));
	projection->ResolveOperatorTypes();
	statement.plan = std::move(projection);
	statement.names.push_back("added");
	statement.types.push_back(LogicalType::VARCHAR);
}

class RequestRebindState : public ClientContextState {
public:
	RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                          RebindQueryInfo current_rebind) override {
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
};

TEST_CASE("An EXECUTE after a search path change caches the plan a PREPARE creates", "[api]") {
	DBConfig config;
	PlannerExtension extension;
	extension.post_bind_function = AddColumn;
	PlannerExtension::Register(config, extension);
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA c"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW main.v AS SELECT 41 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW c.v AS SELECT 42 AS i"));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT i FROM v"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'c'"));
	// this execution runs on the statement prepared again, which has the hook's column once
	REQUIRE_NO_FAIL(con.Query("EXECUTE p"));
	auto result = con.Query("SELECT result_types::VARCHAR FROM duckdb_prepared_statements() WHERE name = 'p'");
	REQUIRE(CHECK_COLUMN(result, 0, {"[INTEGER, VARCHAR]"}));

	// an execution that a client context state asks to plan again binds with its values and runs the hook
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA d"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW d.v AS SELECT 43 AS i"));
	REQUIRE_NO_FAIL(con.Query("PREPARE q AS SELECT i FROM v"));
	con.context->GetContext().GetRegisteredState().Insert("request_rebind", make_shared_ptr<RequestRebindState>());
	REQUIRE_NO_FAIL(con.Query("SET schema = 'd'"));
	result = con.Query("EXECUTE q");
	REQUIRE(result->ColumnCount() == 3);
	// such an execution binds once and leaves preparing the statement again to a later execution
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE main.seq"));
	REQUIRE_NO_FAIL(con.Query("PREPARE r AS SELECT count(*) AS n FROM range(nextval('main.seq'))"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'c'"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE r"));
	result = con.Query("SELECT currval('main.seq')");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
}

static void ReplacePreparedPlan(PlannerExtensionInput &input, BoundStatement &statement) {
	if (!statement.plan || statement.plan->type != LogicalOperatorType::LOGICAL_PREPARE) {
		return;
	}
	if (!input.binder.GetParameters()) {
		throw InvalidInputException("a PREPARE binds with a parameter map");
	}
	// replaces the bound prepare with a new one whose plan returns no rows
	auto &prepare = statement.plan->Cast<LogicalPrepare>();
	PrepareStatement copy;
	copy.name = prepare.name;
	copy.statement = prepare.prepared->unbound_statement->Copy();
	auto replacement = input.binder.Bind(static_cast<SQLStatement &>(copy));
	auto &child = replacement.plan->children[0];
	child = make_uniq<LogicalEmptyResult>(std::move(child));
	statement = std::move(replacement);
}

static void WrapPrepare(PlannerExtensionInput &input, BoundStatement &statement) {
	if (!statement.plan || statement.plan->type != LogicalOperatorType::LOGICAL_PREPARE) {
		return;
	}
	auto wrapper = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(1), BoundLimitNode());
	wrapper->children.push_back(std::move(statement.plan));
	statement.plan = std::move(wrapper);
}

static void AddConstantToPrepare(PlannerExtensionInput &input, SQLStatement &statement) {
	if (statement.type != StatementType::PREPARE_STATEMENT) {
		return;
	}
	auto &select = statement.Cast<PrepareStatement>().statement->Cast<SelectStatement>();
	select.node->Cast<SelectNode>().select_list.push_back(ConstantExpression::Integer(7));
}

TEST_CASE("An EXECUTE after a search path change runs the planner extensions of a PREPARE", "[api]") {
	DBConfig config;
	PlannerExtension extension;
	extension.pre_bind_function = AddConstantToPrepare;
	extension.post_bind_function = ReplacePreparedPlan;
	PlannerExtension::Register(config, extension);
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s"));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT 42"));
	// the pre-bind rewrite is part of the stored statement and is not applied again
	REQUIRE_NO_FAIL(con.Query("SET schema = 's'"));
	auto result = con.Query("EXECUTE p");
	REQUIRE(result->RowCount() == 0);
	REQUIRE(result->ColumnCount() == 2);

	// a hook that wraps the prepare leaves no plan to keep, so the execution binds with its values
	DBConfig wrap_config;
	PlannerExtension wrap_extension;
	wrap_extension.post_bind_function = WrapPrepare;
	PlannerExtension::Register(wrap_config, wrap_extension);
	DuckDB wrap_db(nullptr, &wrap_config);
	Connection wrap_con(wrap_db);
	REQUIRE_NO_FAIL(wrap_con.Query("CREATE SCHEMA s"));
	REQUIRE_NO_FAIL(wrap_con.Query("CREATE VIEW main.v AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(wrap_con.Query("CREATE VIEW s.v AS SELECT 2 AS i"));
	REQUIRE_NO_FAIL(wrap_con.Query("PREPARE p AS SELECT i FROM v"));
	REQUIRE_NO_FAIL(wrap_con.Query("SET schema = 's'"));
	result = wrap_con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	auto wrapped = wrap_con.Prepare("SELECT 42");
	REQUIRE(!wrapped->HasError());
	result = wrapped->Execute();
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
}

class ExecutionObserver : public ClientContextState {
public:
	using ClientContextState::QueryEnd;
	using ClientContextState::StatementEnd;
	void QueryBegin(ClientContext &context) override {
		events.push_back("QueryBegin");
	}
	void StatementBegin(ClientContext &context) override {
		events.push_back("StatementBegin");
	}
	void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		events.push_back(error ? "StatementEnd error" : "StatementEnd");
	}
	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		events.push_back(error ? "QueryEnd error" : "QueryEnd");
	}
	void OnTaskStart(Context &context) override {
		tasks++;
	}
	void Reset() {
		events.clear();
		tasks = 0;
	}

	duckdb::vector<string> events;
	atomic<idx_t> tasks {0};
};

static shared_ptr<ExecutionObserver> ObserveExecution(Connection &con) {
	auto observer = make_shared_ptr<ExecutionObserver>();
	con.context->GetContext().GetRegisteredState().Insert("execution_observer", observer);
	return observer;
}

static idx_t RegisteredStatements(Connection &con) {
	return ClientData::Get(*con.context).prepared_statements.Snapshot().size();
}

TEST_CASE("A PREPARE is one query that runs no tasks", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	auto observer = ObserveExecution(con);
	const duckdb::vector<string> success {"QueryBegin", "StatementBegin", "StatementEnd", "QueryEnd"};
	const duckdb::vector<string> failure {"QueryBegin", "StatementBegin", "StatementEnd error", "QueryEnd error"};

	for (auto &query : {"INSERT INTO t VALUES (?)", "SELECT i FROM t WHERE i = ?", "SELECT ?", "ROLLBACK"}) {
		observer->Reset();
		auto prepared = con.Prepare(query);
		REQUIRE(!prepared->HasError());
		REQUIRE(observer->events == success);
		REQUIRE(observer->tasks == 0);
		REQUIRE(RegisteredStatements(con) == 1);
		REQUIRE(!con.HasActiveTransaction());
	}
	observer->Reset();
	REQUIRE(con.Prepare("SELECT i FROM nonexistent")->HasError());
	REQUIRE(observer->events == failure);
	REQUIRE(RegisteredStatements(con) == 0);
	REQUIRE(!con.HasActiveTransaction());

	observer->Reset();
	auto result = con.Query("PREPARE p AS SELECT 42");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(observer->events == success);
	REQUIRE(observer->tasks == 0);
	REQUIRE(!result->IsOpen());
	REQUIRE(result->GetStatementType() == StatementType::PREPARE_STATEMENT);
	REQUIRE(result->GetStatementProperties().return_type == StatementReturnType::NOTHING);
	REQUIRE(result->ColumnName(0) == "Success");
	REQUIRE(result->GetTypes() == duckdb::vector<LogicalType> {LogicalType::BOOLEAN});
	REQUIRE(result->RowCount() == 0);
	auto arrow = con.Query("PREPARE q AS SELECT 43", make_shared_ptr<ArrowFormat>(STANDARD_VECTOR_SIZE));
	REQUIRE_NO_FAIL(*arrow);
	REQUIRE(arrow->FormatState<ArrowFormat>().Schema().n_children == 1);
	REQUIRE(!arrow->Fetch<ArrowFormat>());
	REQUIRE(observer->tasks == 0);

	result = con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(observer->tasks > 0);
	result = con.Query("EXECUTE q");
	REQUIRE(CHECK_COLUMN(result, 0, {43}));
}

TEST_CASE("A PREPARE whose result needs an executor registers its statement", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto observer = ObserveExecution(con);
	SECTION("a stream") {
		QueryResultStream<> stream(con.Submit("PREPARE p AS SELECT 42"));
		REQUIRE(!stream.Fetch());
	}
	SECTION("a custom result collector") {
		duckdb::vector<StatementType> collected;
		auto &config = ClientConfig::GetConfig(*con.context);
		config.get_result_collector = [&](ClientContext &context,
		                                  PreparedStatementData &data) -> unique_ptr<PhysicalOperator> {
			collected.push_back(data.statement_type);
			return PhysicalResultCollector::GetResultCollector(context, data);
		};
		auto result = con.Query("PREPARE p AS SELECT 42");
		config.get_result_collector = nullptr;
		REQUIRE_NO_FAIL(*result);
		REQUIRE(collected == duckdb::vector<StatementType> {StatementType::PREPARE_STATEMENT});
	}
	SECTION("a statement that expands into several") {
		auto multi = make_uniq<MultiStatement>();
		Parser parser(*con.context);
		parser.ParseQuery("PREPARE p AS SELECT 42; SELECT 43");
		multi->statements = std::move(parser.statements);
		auto result = con.context->Query(std::move(multi), QueryParameters());
		REQUIRE(CHECK_COLUMN(result, 0, {43}));
	}
	REQUIRE(observer->tasks > 0);
	auto result = con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
}

static atomic<bool> interrupt_binds {false};

static void InterruptBind(PlannerExtensionInput &input, BoundStatement &statement) {
	if (interrupt_binds) {
		input.context.Interrupt();
	}
}

TEST_CASE("An interrupt while a statement is planned cancels its PREPARE", "[api]") {
	DBConfig config;
	PlannerExtension extension;
	extension.post_bind_function = InterruptBind;
	PlannerExtension::Register(config, extension);
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT 42 AS i"));
	for (auto &query : {"SELECT i FROM t", "SELECT 42"}) {
		interrupt_binds = true;
		auto interrupted = con.Prepare(query);
		interrupt_binds = false;
		REQUIRE(interrupted->HasError());
		REQUIRE(interrupted->GetErrorObject().Type() == ExceptionType::INTERRUPT);
		REQUIRE(RegisteredStatements(con) == 0);
		REQUIRE(!con.HasActiveTransaction());

		auto prepared = con.Prepare(query);
		REQUIRE(!prepared->HasError());
		auto result = prepared->Execute();
		REQUIRE(CHECK_COLUMN(result, 0, {42}));
	}
}

TEST_CASE("Preparing a statement in an explicit transaction", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Prepare("INSERT INTO t VALUES (?)")->Execute(1));
	REQUIRE_NO_FAIL(con.Query("PREPARE insert_two AS INSERT INTO t VALUES (2)"));
	REQUIRE_NO_FAIL(con.Query("EXECUTE insert_two"));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM t"));
	REQUIRE_FAIL(con.Query("SELECT error('invalidate')"));
	REQUIRE_FAIL(con.Query("SELECT 42"));

	auto rollback = con.Prepare("ROLLBACK");
	REQUIRE(!rollback->HasError());
	REQUIRE_NO_FAIL(rollback->Execute());
	auto result = con.Query("SELECT i FROM t ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));

	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (3)"));
	REQUIRE(con.Prepare("SELECT i FROM nonexistent")->HasError());
	REQUIRE_FAIL(con.Query("SELECT 42"));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
	result = con.Query("SELECT i FROM t ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
}

TEST_CASE("A prepared statement keeps the parameters of a plan the optimizer copies", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i BIGINT, s VARCHAR)"));
	auto select = con.Prepare("WITH c AS (SELECT $1::INTEGER AS x) SELECT a.x + b.x FROM c a, c b");
	auto insert = con.Prepare("WITH c AS (SELECT $1::BIGINT AS i, $2::VARCHAR AS s) "
	                          "INSERT INTO t SELECT i, s FROM c UNION ALL SELECT i + 100, s FROM c");
	REQUIRE(!select->HasError());
	REQUIRE(!insert->HasError());
	for (int32_t i = 1; i < 4; i++) {
		auto result = select->Execute(i);
		REQUIRE(CHECK_COLUMN(result, 0, {2 * i}));
		REQUIRE_NO_FAIL(insert->Execute(int64_t(i), "row " + to_string(i)));
	}
	auto result = con.Query("SELECT i, s FROM t ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2, 3, 101, 102, 103}));
	REQUIRE(CHECK_COLUMN(result, 1, {"row 1", "row 2", "row 3", "row 1", "row 2", "row 3"}));
}

static void InstallCorrelatedChild(PlannerExtensionInput &input, BoundStatement &statement) {
	if (!statement.plan || statement.plan->type != LogicalOperatorType::LOGICAL_PREPARE ||
	    statement.plan->children.empty()) {
		return;
	}
	Parser parser(input.context);
	parser.ParseQuery("SELECT (SELECT v.i) FROM (VALUES (7)) v(i)");
	statement.plan->children[0] = input.binder.Bind(*parser.statements[0]).plan;
}

TEST_CASE("An EXECUTE after a search path change plans the output of the planner extensions as a PREPARE", "[api]") {
	DBConfig config;
	PlannerExtension extension;
	extension.post_bind_function = InstallCorrelatedChild;
	PlannerExtension::Register(config, extension);
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s"));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT 42"));
	// the hook's subquery is decorrelated as after the hooks of a PREPARE
	REQUIRE_NO_FAIL(con.Query("SET schema = 's'"));
	auto result = con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {7}));
}

TEST_CASE("An EXECUTE after a search path change checks the depth of the statement it prepares again", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA b"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW main.v AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW b.v AS SELECT DISTINCT i FROM (VALUES (2)) t(i)"));
	REQUIRE_NO_FAIL(con.Query("SET max_expression_depth = 7"));
	REQUIRE_NO_FAIL(con.Query("PREPARE p AS SELECT * FROM v"));
	REQUIRE_NO_FAIL(con.Query("SET schema = 'b'"));
	// the statement is as deep as the limit allows, which the prepare around it must not count
	auto result = con.Query("EXECUTE p");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
}

TEST_CASE("Test PhysicalExpressionScan chunk sizing with VALUES", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);

	SECTION("Re-executed prepared 1-row VALUES with long list") {
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE fl (id INTEGER, l BIGINT[])"));
		auto prepared = con.Prepare("INSERT INTO fl VALUES ($1, range($2))");
		REQUIRE(!prepared->HasError());
		REQUIRE_NO_FAIL(prepared->Execute(1, int64_t(5000)));
		REQUIRE_NO_FAIL(prepared->Execute(2, int64_t(5001)));

		auto result = con.Query("SELECT id, len(l), l[len(l)] FROM fl ORDER BY id");
		REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
		REQUIRE(CHECK_COLUMN(result, 1, {5000, 5001}));
		REQUIRE(CHECK_COLUMN(result, 2, {4999, 5000}));
	}
}

TEST_CASE("Test PhysicalExpressionScan non-foldable VALUES at 2048 and 2049 rows", "[api][.]") {
	DuckDB db(nullptr);
	Connection con(db);

	for (idx_t row_count : {idx_t(2048), idx_t(2049)}) {
		string sql = "SELECT COUNT(*), SUM(v) FROM (VALUES ";
		for (idx_t i = 0; i < row_count; i++) {
			if (i > 0) {
				sql += ", ";
			}
			sql += "(" + std::to_string(i) + " + CAST(random() * 0 AS BIGINT))";
		}
		sql += ") AS t(v)";

		auto result = con.Query(sql);
		int64_t expected_sum = static_cast<int64_t>(row_count * (row_count - 1) / 2);
		REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(static_cast<int64_t>(row_count))}));
		REQUIRE(CHECK_COLUMN(result, 1, {Value::HUGEINT(expected_sum)}));
	}
}

TEST_CASE("Test dropping a prepared statement handle while its submitted query is in flight", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	// PhysicalPrepare, PhysicalDrop and duckdb_prepared_statements() touch ClientData::prepared_statements from
	// pipeline worker threads, while ~PreparedStatement erases the handle's own registration from the client
	// thread with the submitted query still in flight; all must serialize on the map's lock.
	// The plain run rarely hits the window; a ThreadSanitizer build reports the race reliably.
	// With a single worker thread the race cannot occur, so set the thread count explicitly.
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	for (idx_t i = 0; i < 500; i++) {
		auto prepare = con.Prepare("PREPARE p AS SELECT ?::INT IS NULL");
		REQUIRE(!prepare->HasError());
		duckdb::identifier_map_t<BoundParameterData> values;
		QueryParameters parameters;
		auto result = prepare->Submit(values, parameters);
		// dropping the handle does not end the submitted query
		prepare.reset();
		result->Complete();
		REQUIRE(!result->HasError());
		REQUIRE_NO_FAIL(con.Query("EXECUTE p(1)"));
	}
	for (idx_t i = 0; i < 50; i++) {
		REQUIRE_NO_FAIL(con.Query("PREPARE q AS SELECT 1"));
		for (auto &sql : {"DEALLOCATE q", "SELECT count(*) FROM duckdb_prepared_statements()"}) {
			auto submitted = con.Prepare(sql);
			// the victim's destructor races the submitted query's map access
			auto victim = con.Prepare("SELECT 42");
			REQUIRE(!submitted->HasError());
			REQUIRE(!victim->HasError());
			duckdb::identifier_map_t<BoundParameterData> values;
			QueryParameters parameters;
			auto result = submitted->Submit(values, parameters);
			victim.reset();
			result->Complete();
			REQUIRE(!result->HasError());
		}
	}
}
