#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

//! The query nodes pushed into the remote catalog
vector<string> pushed_nodes;

//! A local catalog that accepts query node pushdown and answers every pushed node with a single "pushed" row
class TestQueryPushdownCatalog : public DuckCatalog {
public:
	explicit TestQueryPushdownCatalog(AttachedDatabase &db) : DuckCatalog(db) {
	}

public:
	using DuckCatalog::RemoteExecute;

	bool Supports(RemoteCapability capability) const override {
		return capability == RemoteCapability::IS_REMOTE || capability == RemoteCapability::EXECUTE_QUERY_NODE;
	}

	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) override {
		pushed_nodes.push_back(node->ToString());
		auto result = make_uniq<SelectNode>();
		result->select_list.push_back(ConstantExpression::String("pushed"));
		result->from_table = make_uniq<EmptyTableRef>();
		auto select = make_uniq<SelectStatement>();
		select->node = std::move(result);
		return make_uniq<SubqueryRef>(std::move(select));
	}
};

struct TestQueryPushdownStorageExtension : StorageExtension {
	TestQueryPushdownStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			return make_uniq_base<Catalog, TestQueryPushdownCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

//! Replaces a call with a subquery that has a TABLESAMPLE of its own
unique_ptr<TableRef> SampledReplacement(ClientContext &context) {
	Parser parser(context);
	parser.ParseQuery("SELECT * FROM (SELECT * FROM sample_input) TABLESAMPLE 2 ROWS");
	auto &statement = parser.statements[0]->Cast<SelectStatement>();
	return std::move(statement.node->Cast<SelectNode>().from_table);
}

void RequirePushed(Connection &con, const string &sql) {
	pushed_nodes.clear();
	auto result = con.Query(sql);
	INFO(sql);
	REQUIRE(CHECK_COLUMN(result, 0, {"pushed"}));
	REQUIRE(pushed_nodes.size() == 1);
}

//! The pushed SQL must parse, since remote catalogs may run it as text
void RequirePushedParses(Connection &con, const string &sql) {
	RequirePushed(con, sql);
	INFO(pushed_nodes[0]);
	Parser parser(*con.context);
	REQUIRE_NOTHROW(parser.ParseQuery(pushed_nodes[0]));
}

void RequireNotPushed(Connection &con, const string &sql, const vector<Value> &expected) {
	pushed_nodes.clear();
	auto result = con.Query(sql);
	INFO(sql);
	REQUIRE(CHECK_COLUMN(result, 0, expected));
	REQUIRE(pushed_nodes.empty());
}

void RequireErrorNotPushed(Connection &con, const string &sql, const string &error) {
	pushed_nodes.clear();
	auto result = con.Query(sql);
	INFO(sql);
	REQUIRE(result->HasError());
	REQUIRE_THAT(result->GetError(), Catch::Matchers::Contains(error));
	REQUIRE(pushed_nodes.empty());
}

} // namespace

TEST_CASE("A query() call over a remote catalog is pushed down", "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_query_pushdown", make_shared_ptr<TestQueryPushdownStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_query_pushdown)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.tbl AS SELECT range AS i FROM range(5)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE local_tbl AS SELECT range AS i FROM range(5)"));

	// the query the string would expand to is pushed down
	RequirePushed(con, "SELECT i, count(*) FROM s.tbl GROUP BY i");
	RequirePushed(con, "FROM query('SELECT i, count(*) FROM s.tbl GROUP BY i')");
	RequirePushed(con, "SELECT * FROM query('SELECT count(*) FROM s.tbl') ORDER BY 1");

	// qualified, aliased, and with an argument that only becomes a constant after folding
	RequirePushed(con, "SELECT q.* FROM system.main.query('SELECT i, count(*) FROM s.tbl GROUP BY i') q");
	RequirePushed(con, "FROM system.query('SELECT count(*) FROM s.tbl')");
	RequirePushed(con, "FROM main.query('SELECT count(*) FROM s.tbl')");
	RequirePushed(con, "SELECT q.* FROM system.main.query('SELECT count(*) FROM s.tbl'::VARCHAR) q");
	RequirePushed(con, "SELECT q.* FROM query(CAST('SELECT count(*) FROM s.tbl' AS TEXT)) q");
	RequirePushed(con, "FROM query('SELECT count(*) ' || 'FROM s.tbl')");
	RequirePushed(con, "SELECT a FROM query('SELECT i FROM s.tbl') t(a)");
	REQUIRE_THAT(pushed_nodes[0], Catch::Matchers::Contains("t(a)"));

	// an argument that reads a variable folds to a constant as well
	REQUIRE_NO_FAIL(con.Query("SET VARIABLE q = 'SELECT i, count(*) FROM s.tbl GROUP BY i'"));
	RequirePushed(con, "FROM query(getvariable('q'))");

	// a CTE of the outer query is visible inside the string, like it is to the binder
	RequirePushed(con, "WITH c AS (SELECT * FROM s.tbl) FROM query('SELECT i, count(*) FROM c GROUP BY i')");
	RequireNotPushed(con, "WITH tbl AS (SELECT 42 AS i) FROM query('SELECT i FROM tbl')", {42});

	// TABLESAMPLE moves to the subquery, where the remote catalog decides whether it is pushed down
	RequirePushedParses(con, "SELECT * FROM query('SELECT i FROM s.tbl') TABLESAMPLE 2 ROWS");
	REQUIRE_THAT(pushed_nodes[0], Catch::Matchers::Contains("TABLESAMPLE"));
	RequireNotPushed(con, "SELECT count(*) FROM query('SELECT i FROM local_tbl') TABLESAMPLE 2 ROWS", {2});

	// a TABLESAMPLE of the replacement itself is kept, also when the call has one
	TableFunction sampled("probe_sampled", vector<LogicalType> {}, nullptr, nullptr);
	sampled.bind_replace = [](ClientContext &context, TableFunctionBindInput &) {
		return SampledReplacement(context);
	};
	sampled.constant_replace = [](ClientContext &context, const vector<Value> &) {
		return SampledReplacement(context);
	};
	con.context->RunFunctionInTransaction([&]() {
		CreateTableFunctionInfo info(sampled);
		Catalog::GetSystemCatalog(*con.context).CreateTableFunction(*con.context, info);
	});
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE sample_input AS SELECT range AS i FROM range(5)"));
	RequireNotPushed(con, "SELECT count(*) FROM probe_sampled()", {2});
	RequireNotPushed(con, "SELECT count(*) FROM probe_sampled() TABLESAMPLE 1 ROWS", {1});
	RequireNotPushed(con, "SELECT count(a) FROM probe_sampled() t(a) TABLESAMPLE 4 ROWS", {2});

	// nested query() calls
	RequirePushed(con, "FROM query('FROM query(''SELECT count(*) FROM s.tbl'')')");

	// a call that references an earlier FROM item keeps LATERAL in the pushed SQL
	RequirePushedParses(con, "SELECT q.i FROM s.tbl AS t, LATERAL query('SELECT t.i') AS q");
	REQUIRE_THAT(pushed_nodes[0], Catch::Matchers::Contains("LATERAL (SELECT t.i)"));

	// a query() over local tables, or mixing local and remote tables, stays local
	RequireNotPushed(con, "FROM query('SELECT count(*) FROM local_tbl')", {5});
	RequireNotPushed(con, "SELECT count(*) FROM local_tbl, query('SELECT i FROM s.tbl')", {25});
	RequireNotPushed(con, "FROM query('SELECT count(*) FROM s.tbl JOIN local_tbl USING (i)')", {5});

	// a set operation in the string is not pushed child by child, since a child may reference an earlier FROM item
	RequireNotPushed(con,
	                 "SELECT count(*) FROM s.tbl t, query('SELECT i FROM s.tbl u WHERE u.i = t.i UNION ALL SELECT i "
	                 "FROM local_tbl') q",
	                 {30});

	// column aliases keep working when the query is not pushed down
	RequireNotPushed(con, "SELECT a FROM query('SELECT i FROM local_tbl ORDER BY i LIMIT 2') t(a)", {0, 1});

	// with the optimizer disabled the result is the same
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	RequireNotPushed(con, "FROM query('SELECT count(*) FROM s.tbl')", {5});
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
}

TEST_CASE("query() calls that cannot be inlined are left to the binder", "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_query_pushdown", make_shared_ptr<TestQueryPushdownStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_query_pushdown)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.tbl AS SELECT range AS i FROM range(5)"));

	// invalid arguments report the same errors as before
	RequireErrorNotPushed(con, "FROM query('SELECT 1; SELECT 2')", "Expected a single SELECT statement");
	RequireErrorNotPushed(con, "FROM query('CREATE TABLE x (i INTEGER)')", "Expected a single SELECT statement");
	RequireErrorNotPushed(con, "FROM query('SELEC count(*) FROM s.tbl')", "Parser Error");
	RequireErrorNotPushed(con, "FROM query(NULL)", "Cannot use NULL as function argument");
	RequireErrorNotPushed(con, "FROM query(42)", "No function matches");

	// a query() argument that is not a constant is not inlined
	REQUIRE_NO_FAIL(con.Query("PREPARE p1 AS SELECT * FROM query($1)"));
	RequireNotPushed(con, "EXECUTE p1('SELECT count(*) FROM s.tbl')", {5});

	// a parameter that only appears inside the string is still rejected
	auto prepared = con.Prepare("SELECT * FROM query('SELECT count(*) FROM s.tbl WHERE i < $1')");
	REQUIRE(prepared->HasError());
	REQUIRE_THAT(prepared->GetError(), Catch::Matchers::Contains("only appears inside query()"));

	// WITH ORDINALITY is not inlined
	pushed_nodes.clear();
	REQUIRE_NO_FAIL(con.Query("FROM query('SELECT count(*) FROM s.tbl') WITH ORDINALITY"));
	REQUIRE(pushed_nodes.empty());

	// a user-defined table macro named query shadows the built-in function
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO query(x) AS TABLE SELECT 'macro' AS v"));
	RequireNotPushed(con, "FROM query('SELECT count(*) FROM s.tbl')", {"macro"});
	REQUIRE_NO_FAIL(con.Query("DROP MACRO TABLE query"));
	RequirePushed(con, "FROM query('SELECT count(*) FROM s.tbl')");
	// so does a table macro named query in a WITH clause
	RequireNotPushed(con, "WITH MACRO query(x) AS TABLE (SELECT 'macro') FROM query('SELECT count(*) FROM s.tbl')",
	                 {"macro"});

	// a string that expands to itself reports the depth error instead of inlining without bound
	REQUIRE_NO_FAIL(con.Query("SET max_expression_depth = 50"));
	REQUIRE_NO_FAIL(con.Query("SET VARIABLE q = 'FROM query(getvariable(''q''))'"));
	RequireErrorNotPushed(con, "FROM query(getvariable('q'))", "Max expression depth limit of 50 exceeded");
	// a string that calls itself twice stops as well, instead of expanding exponentially
	REQUIRE_NO_FAIL(
	    con.Query("SET VARIABLE q2 = 'SELECT * FROM query(getvariable(''q2'')), query(getvariable(''q2''))'"));
	RequireErrorNotPushed(con, "SELECT * FROM query(getvariable('q2'))", "Max expression depth limit of 50 exceeded");
	REQUIRE_NO_FAIL(con.Query("RESET max_expression_depth"));

	// a prepared statement picks up a replaced macro that the argument folds through
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO sql_text() AS 'SELECT 1 AS v'"));
	REQUIRE_NO_FAIL(con.Query("PREPARE p2 AS SELECT * FROM query(sql_text())"));
	RequireNotPushed(con, "EXECUTE p2", {1});
	REQUIRE_NO_FAIL(con.Query("CREATE OR REPLACE MACRO sql_text() AS 'SELECT 2 AS v'"));
	RequireNotPushed(con, "EXECUTE p2", {2});

	// a table macro named query in a remote catalog in the search path shadows the built-in function
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s.query(x) AS TABLE SELECT 'remote macro' AS v"));
	REQUIRE_NO_FAIL(con.Query("USE s"));
	RequireNotPushed(con, "FROM query('SELECT 42 AS v')", {"remote macro"});
	RequireNotPushed(con, "FROM query('SELECT count(*) AS v FROM tbl')", {"remote macro"});
	REQUIRE_NO_FAIL(con.Query("USE memory"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 's.main'"));
	RequireNotPushed(con, "FROM query('SELECT count(*) AS v FROM tbl')", {"remote macro"});
	REQUIRE_NO_FAIL(con.Query("RESET search_path"));
	RequirePushed(con, "FROM query('SELECT count(*) FROM s.tbl')");
	// so does a table macro named query in another schema of the search path
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA sch"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO sch.query(x) AS TABLE SELECT 'local macro' AS v"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'sch'"));
	RequireNotPushed(con, "FROM query('SELECT 42 AS v')", {"local macro"});
	REQUIRE_NO_FAIL(con.Query("RESET search_path"));
	RequirePushed(con, "FROM query('SELECT count(*) FROM s.tbl')");
}
