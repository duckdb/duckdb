#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/column_origin.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

//! The query nodes pushed into the remote catalog
vector<string> binding_pushed_nodes;

//! A local catalog that accepts query node pushdown, rejects MAP values, and answers every pushed node with
//! a single "pushed" row
class BindingTestCatalog : public DuckCatalog {
public:
	explicit BindingTestCatalog(AttachedDatabase &db) : DuckCatalog(db) {
	}

public:
	using DuckCatalog::RemoteExecute;
	using DuckCatalog::SupportsPushdown;

	bool Supports(RemoteCapability capability) const override {
		return capability == RemoteCapability::IS_REMOTE || capability == RemoteCapability::EXECUTE_QUERY_NODE ||
		       capability == RemoteCapability::EXECUTE_STATEMENT;
	}

	bool SupportsPushdown(const ParsedExpression &expression) override {
		return !StringUtil::Contains(StringUtil::Lower(expression.ToString()), "map");
	}

	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) override {
		binding_pushed_nodes.push_back("STATEMENT: " + statement->ToString());
		return PushedResult();
	}

	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) override {
		binding_pushed_nodes.push_back(node->ToString());
		return PushedResult();
	}

	static unique_ptr<TableRef> PushedResult() {
		auto result = make_uniq<SelectNode>();
		result->select_list.push_back(ConstantExpression::String("pushed"));
		result->from_table = make_uniq<EmptyTableRef>();
		auto select = make_uniq<SelectStatement>();
		select->node = std::move(result);
		return make_uniq<SubqueryRef>(std::move(select));
	}
};

struct BindingTestStorageExtension : StorageExtension {
	BindingTestStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			return make_uniq_base<Catalog, BindingTestCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

//! A local catalog that accepts time travel and ignores the requested version
class TimeTravelTestCatalog : public DuckCatalog {
public:
	explicit TimeTravelTestCatalog(AttachedDatabase &db) : DuckCatalog(db) {
	}

	bool SupportsTimeTravel() const override {
		return true;
	}
};

struct TimeTravelTestStorageExtension : StorageExtension {
	TimeTravelTestStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			return make_uniq_base<Catalog, TimeTravelTestCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

struct QueryOutcome {
	string result;
	vector<string> pushed;
};

QueryOutcome RunQuery(Connection &con, const string &sql) {
	binding_pushed_nodes.clear();
	auto result = con.Query(sql);
	QueryOutcome outcome;
	outcome.result = result->HasError() ? "ERROR: " + result->GetError() : result->ToString();
	outcome.pushed = binding_pushed_nodes;
	return outcome;
}

//! A statement together with the remote queries that are expected to be pushed down for it
struct ExpectedPushdown {
	string sql;
	vector<string> pushed;
	bool error;
};

} // namespace

// The expectations below are the statements pushed down before the pushdown moved from an optimizer pre-pass into the
// binder. Statements that mix remote and local tables must stay local, so nothing is pushed for them
static const vector<ExpectedPushdown> EXPECTED_PUSHDOWN = {
    {R"SQL(SELECT * FROM s.tbl)SQL",
     {
         R"SQL(SELECT * FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT i + 1 FROM s.tbl WHERE i > 1 ORDER BY i LIMIT 2)SQL",
     {
         R"SQL(SELECT (i + 1) FROM tbl WHERE (i > 1) ORDER BY i LIMIT 2)SQL",
     },
     false},
    {R"SQL(SELECT a.i FROM s.tbl a JOIN s.tbl2 b ON a.i = b.i)SQL",
     {
         R"SQL(SELECT a.i FROM (tbl AS a INNER JOIN tbl2 AS b ON ((a.i = b.i))))SQL",
     },
     false},
    {R"SQL(SELECT a.i FROM s.tbl a, s.tbl2 b WHERE a.i = b.i)SQL",
     {
         R"SQL(SELECT a.i FROM tbl AS a , tbl2 AS b WHERE (a.i = b.i))SQL",
     },
     false},
    {R"SQL(SELECT * FROM (SELECT i FROM s.tbl) t WHERE i > 1)SQL",
     {
         R"SQL(SELECT * FROM (SELECT i FROM tbl) AS t WHERE (i > 1))SQL",
     },
     false},
    {R"SQL(SELECT i, count(*) FROM s.tbl GROUP BY i HAVING count(*) > 0)SQL",
     {
         R"SQL(SELECT i, count_star() FROM tbl GROUP BY i HAVING (count_star() > 0))SQL",
     },
     false},
    {R"SQL(SELECT DISTINCT i FROM s.tbl)SQL",
     {
         R"SQL(SELECT DISTINCT i FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl WHERE i = 1 + 1)SQL",
     {
         R"SQL(SELECT * FROM tbl WHERE (i = 2))SQL",
     },
     false},
    {R"SQL(SELECT i, 1 + 1, now() IS NOT NULL FROM s.tbl)SQL",
     {
         R"SQL(SELECT i, 2 AS "(1 + 1)", true AS "(now() IS NOT NULL)" FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT 1, (SELECT 2) FROM s.tbl)SQL",
     {
         R"SQL(SELECT 1, (SELECT 2) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl, local_tbl)SQL", {}, false},
    {R"SQL(SELECT * FROM s.tbl a JOIN local_tbl b ON a.i = b.i)SQL", {}, false},
    {R"SQL(SELECT * FROM (SELECT i FROM s.tbl) t, local_tbl)SQL", {}, false},
    {R"SQL(SELECT MAP {1: 2} FROM s.tbl)SQL", {}, false},
    {R"SQL(SELECT * FROM s.tbl WHERE i IN (SELECT i FROM s.tbl2))SQL",
     {
         R"SQL(SELECT * FROM tbl WHERE (i = ANY(SELECT i FROM tbl2)))SQL",
     },
     false},
    {R"SQL(SELECT 1)SQL", {}, false},
    {R"SQL(SELECT * FROM local_tbl WHERE i > 0)SQL", {}, false},
    {R"SQL(WITH c AS (SELECT * FROM s.tbl) SELECT * FROM c)SQL",
     {
         R"SQL(WITH c AS (SELECT * FROM tbl) SELECT * FROM c)SQL",
     },
     false},
    {R"SQL(WITH c AS (SELECT * FROM s.tbl) SELECT * FROM c, local_tbl)SQL", {}, false},
    {R"SQL(WITH c AS (SELECT * FROM local_tbl) SELECT * FROM c, s.tbl)SQL", {}, false},
    {R"SQL(WITH c AS MATERIALIZED (SELECT * FROM s.tbl) SELECT * FROM c a JOIN c b USING (i))SQL",
     {
         R"SQL(WITH c AS MATERIALIZED (SELECT * FROM tbl) SELECT * FROM (c AS a INNER JOIN c AS b USING (i)))SQL",
     },
     false},
    {R"SQL(WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 3) SELECT * FROM r, s.tbl)SQL",
     {
         R"SQL(WITH RECURSIVE r (x) AS ((SELECT 1) UNION ALL (SELECT (x + 1) FROM r WHERE (x < 3))) SELECT * FROM r , tbl)SQL",
     },
     false},
    // without a schema, the pushed reference would bind to a CTE of the same name on the remote
    {R"SQL(WITH tbl AS (SELECT 99 AS i) SELECT i FROM s.tbl)SQL", {}, false},
    {R"SQL(WITH tbl AS (SELECT * FROM s.tbl WHERE i > 2) SELECT count(*) FROM s.tbl)SQL", {}, false},
    {R"SQL(WITH tbl AS (SELECT 99 AS i) SELECT (SELECT max(i) FROM s.tbl))SQL", {}, false},
    // a written schema is kept, so the CTE does not capture it
    {R"SQL(WITH tbl AS (SELECT 99 AS i) SELECT i FROM s.main.tbl)SQL",
     {
         R"SQL(WITH tbl AS (SELECT 99 AS i) SELECT i FROM main.tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl UNION ALL SELECT * FROM s.tbl2)SQL",
     {
         R"SQL((SELECT * FROM tbl) UNION ALL (SELECT * FROM tbl2))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl UNION ALL SELECT * FROM local_tbl)SQL",
     {
         R"SQL(SELECT * FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM local_tbl UNION SELECT * FROM s.tbl ORDER BY 1)SQL", {}, false},
    {R"SQL(SELECT i + 1 FROM s.tbl UNION ALL SELECT i FROM local_tbl ORDER BY 1)SQL", {}, false},
    {R"SQL(SELECT * FROM (SELECT * FROM s.tbl UNION ALL SELECT * FROM s.tbl2) t)SQL",
     {
         R"SQL(SELECT * FROM ((SELECT * FROM tbl) UNION ALL (SELECT * FROM tbl2)) AS t)SQL",
     },
     false},
    {R"SQL(SELECT * FROM (SELECT * FROM s.tbl EXCEPT SELECT * FROM s.tbl2) t, local_tbl)SQL", {}, false},
    {R"SQL(SELECT i, row_number() OVER (ORDER BY i) FROM s.tbl)SQL",
     {
         R"SQL(SELECT i, row_number() OVER (ORDER BY i) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT i, sum(i) OVER (PARTITION BY i % 2 ORDER BY i) FROM s.tbl QUALIFY i > 1)SQL",
     {
         R"SQL(SELECT i, sum(i) OVER (PARTITION BY (i % 2) ORDER BY i) FROM tbl QUALIFY (i > 1))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl, range(3))SQL",
     {
         R"SQL(SELECT * FROM tbl , "range"(3))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a, LATERAL (SELECT a.i + 1) t(x))SQL",
     {
         R"SQL(SELECT * FROM tbl AS a , LATERAL (SELECT (a.i + 1)) AS t(x))SQL",
     },
     false},
    {R"SQL(SELECT * FROM (VALUES (1), (2)) t(x), s.tbl)SQL",
     {
         R"SQL(SELECT * FROM (SELECT * FROM (VALUES (1), (2)) AS valueslist) AS t(x) , tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl WHERE i IN (SELECT i FROM local_tbl))SQL", {}, false},
    {R"SQL(SELECT * FROM local_tbl WHERE i IN (SELECT i FROM s.tbl))SQL", {}, false},
    {R"SQL(SELECT * FROM s.tbl a WHERE EXISTS (SELECT 1 FROM s.tbl2 b WHERE b.i = a.i))SQL",
     {
         R"SQL(SELECT * FROM tbl AS a WHERE EXISTS(SELECT 1 FROM tbl2 AS b WHERE (b.i = a.i)))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a WHERE EXISTS (SELECT 1 FROM local_tbl b WHERE b.i = a.i))SQL", {}, false},
    {R"SQL(SELECT * FROM local_tbl a WHERE EXISTS (SELECT 1 FROM s.tbl b WHERE b.i = a.i))SQL", {}, false},
    // a branch that is correlated with a local table is not pushed alone
    {R"SQL(SELECT a.i FROM local_tbl a WHERE EXISTS (SELECT b.i FROM s.tbl b WHERE b.i = a.i + 100 UNION ALL SELECT i FROM local_tbl WHERE false))SQL",
     {},
     false},
    {R"SQL(SELECT l.i, t.i AS j FROM local_tbl l, LATERAL (SELECT i FROM s.tbl2 WHERE tbl2.i = l.i + 1 UNION ALL SELECT i FROM local_tbl WHERE false) t)SQL",
     {},
     false},
    // every subquery and join side has its own CTE scope
    {R"SQL(SELECT * FROM (WITH a AS (SELECT 1 AS x) SELECT * FROM a) s1, (WITH b AS (SELECT 2 AS y) SELECT * FROM b) s2)SQL",
     {},
     false},
    {R"SQL(SELECT (SELECT count(*) FROM local_tbl) AS n FROM (WITH local_tbl AS (SELECT * FROM s.tbl) SELECT * FROM local_tbl) r)SQL",
     {},
     false},
    {R"SQL(SELECT (SELECT max(i) FROM s.tbl2 b WHERE b.i <= a.i) FROM s.tbl a)SQL",
     {
         R"SQL(SELECT (SELECT max(i) FROM tbl2 AS b WHERE (b.i <= a.i)) FROM tbl AS a)SQL",
     },
     false},
    {R"SQL(SELECT (SELECT max(i) FROM s.tbl2 b WHERE b.i <= a.i) FROM local_tbl a)SQL", {}, false},
    {R"SQL(SELECT * FROM s.tbl TABLESAMPLE (50 PERCENT))SQL",
     {
         R"SQL(SELECT * FROM tbl TABLESAMPLE System(50.0 PERCENT))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a ASOF JOIN s.tbl2 b ON a.i >= b.i)SQL",
     {
         R"SQL(SELECT * FROM (tbl AS a ASOF INNER JOIN tbl2 AS b ON ((a.i >= b.i))))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a POSITIONAL JOIN s.tbl2 b)SQL",
     {
         R"SQL(SELECT * FROM (tbl AS a POSITIONAL JOIN tbl2 AS b))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a LEFT JOIN s.tbl2 b ON a.i = b.i AND b.i > 1)SQL",
     {
         R"SQL(SELECT * FROM (tbl AS a LEFT JOIN tbl2 AS b ON (((a.i = b.i) AND (b.i > 1)))))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a SEMI JOIN s.tbl2 b ON a.i = b.i)SQL",
     {
         R"SQL(SELECT * FROM (tbl AS a SEMI JOIN tbl2 AS b ON ((a.i = b.i))))SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl a NATURAL JOIN s.tbl2 b)SQL",
     {
         R"SQL(SELECT * FROM (tbl AS a NATURAL INNER JOIN tbl2 AS b))SQL",
     },
     false},
    {R"SQL(SELECT * EXCLUDE (i) , 1 AS one FROM s.tbl)SQL",
     {
         R"SQL(SELECT * EXCLUDE (i), 1 AS one FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT t.* FROM s.tbl AS t(j))SQL",
     {
         R"SQL(SELECT t.* FROM tbl AS t(j))SQL",
     },
     false},
    {R"SQL(PIVOT s.tbl ON i USING count(*))SQL", {}, false},
    {R"SQL(SELECT unnest([1, 2, 3]) FROM s.tbl)SQL",
     {
         R"SQL(SELECT unnest("system".main.list_value(1, 2, 3)) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT i FROM s.tbl ORDER BY i DESC NULLS LAST LIMIT 2 OFFSET 1)SQL",
     {
         R"SQL(SELECT i FROM tbl ORDER BY i DESC NULLS LAST LIMIT 2 OFFSET 1)SQL",
     },
     false},
    {R"SQL(SELECT DISTINCT ON (i % 2) i FROM s.tbl ORDER BY i % 2, i)SQL",
     {
         R"SQL(SELECT DISTINCT ON ((i % 2)) i FROM tbl ORDER BY (i % 2), i)SQL",
     },
     false},
    {R"SQL(SELECT i, count(*) FROM s.tbl GROUP BY ALL ORDER BY ALL)SQL",
     {
         R"SQL(SELECT i, count_star() FROM tbl GROUP BY ALL ORDER BY COLUMNS(*))SQL",
     },
     false},
    {R"SQL(SELECT i, count(*) FROM s.tbl GROUP BY GROUPING SETS ((i), ()))SQL",
     {
         R"SQL(SELECT i, count_star() FROM tbl GROUP BY GROUPING SETS ((i),()))SQL",
     },
     false},
    {R"SQL(SELECT now() - now(), current_setting('threads') > 0, random() < 2 FROM s.tbl)SQL",
     {
         R"SQL(SELECT "system".main."add"("system".main."add"("system".main.to_months(0), "system".main.to_days(0)), "system".main.to_microseconds(CAST(0 AS BIGINT))) AS "(now() - now())", true AS "(current_setting('threads') > 0)", (random() < 2) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT list_transform([1, 2], x -> x + i) FROM s.tbl)SQL",
     {
         R"SQL(SELECT list_transform("system".main.list_value(1, 2), (x -> (x + i))) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT i::VARCHAR, CAST(i AS BIGINT), TRY_CAST(i AS TINYINT) FROM s.tbl)SQL",
     {
         R"SQL(SELECT CAST(i AS VARCHAR), CAST(i AS BIGINT), TRY_CAST(i AS TINYINT) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT CASE WHEN i > 1 THEN 'a' ELSE 'b' END, i BETWEEN 1 AND 2, i IS NULL, i IN (1, 2) FROM s.tbl)SQL",
     {
         R"SQL(SELECT CASE  WHEN ((i > 1)) THEN ('a') ELSE 'b' END, (i BETWEEN 1 AND 2), (i IS NULL), (i IN (1, 2)) FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.tbl WHERE i > 1 AND i < 4 OR i = 0)SQL",
     {
         R"SQL(SELECT * FROM tbl WHERE (((i > 1) AND (i < 4)) OR (i = 0)))SQL",
     },
     false},
    {R"SQL(SELECT s.tbl.i FROM s.tbl)SQL",
     {
         R"SQL(SELECT tbl.i FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT tbl.i FROM s.tbl)SQL",
     {
         R"SQL(SELECT tbl.i FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT s.tbl.* FROM s.tbl)SQL", {}, true},
    {R"SQL(SELECT memory.main.local_tbl.i FROM memory.main.local_tbl, s.tbl)SQL", {}, false},
    {R"SQL(SELECT * FROM s.main.tbl)SQL",
     {
         R"SQL(SELECT * FROM main.tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM memory.main.local_tbl)SQL", {}, false},
    {R"SQL(SELECT * FROM local_view)SQL", {}, false},
    {R"SQL(SELECT * FROM s.remote_view)SQL",
     {
         R"SQL(SELECT * FROM remote_view)SQL",
     },
     false},
    {R"SQL(SELECT m(i), m2(i), mt.x FROM s.tbl, mt(3))SQL", {}, true},
    {R"SQL(SELECT * FROM mt(3), s.tbl)SQL", {}, false},
    {R"SQL(SELECT * FROM s.tbl WHERE i > $1)SQL", {}, true},
    {R"SQL(SELECT * FROM s.tbl AT (VERSION => 1))SQL",
     {
         R"SQL(SELECT * FROM tbl AT (VERSION => 1))SQL",
     },
     false},
    {R"SQL(SELECT * FROM 'does_not_exist.csv', s.tbl)SQL", {}, true},
    {R"SQL(SELECT * FROM s.tbl a, s.tbl2 b, local_tbl c WHERE a.i = b.i AND b.i = c.i)SQL", {}, false},
    {R"SQL(SELECT * FROM (SELECT * FROM s.tbl) a JOIN (SELECT * FROM local_tbl) b USING (i))SQL", {}, false},
    {R"SQL(SELECT * FROM (SELECT * FROM s.tbl) a JOIN (SELECT * FROM s.tbl2) b USING (i))SQL",
     {
         R"SQL(SELECT * FROM ((SELECT * FROM tbl) AS a INNER JOIN (SELECT * FROM tbl2) AS b USING (i)))SQL",
     },
     false},
    {R"SQL(SELECT summary FROM (SUMMARIZE s.tbl))SQL", {}, true},
    {R"SQL(SELECT * FROM s.tbl; )SQL",
     {
         R"SQL(SELECT * FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM s.does_not_exist)SQL", {}, true},
    {R"SQL(SELECT nope FROM s.tbl)SQL",
     {
         R"SQL(SELECT nope FROM tbl)SQL",
     },
     false},
    // DML, DDL and EXPLAIN
    {R"SQL(INSERT INTO s.tbl VALUES (1))SQL",
     {
         R"SQL(INSERT INTO tbl (VALUES (1)))SQL",
     },
     false},
    {R"SQL(INSERT INTO s.tbl SELECT i FROM local_tbl)SQL", {}, false},
    {R"SQL(UPDATE s.tbl SET i = i + 1 WHERE i > 2)SQL",
     {
         R"SQL(UPDATE tbl SET i = (i + 1) WHERE (i > 2))SQL",
     },
     false},
    {R"SQL(DELETE FROM s.tbl WHERE i = 1)SQL",
     {
         R"SQL(DELETE FROM tbl WHERE (i = 1))SQL",
     },
     false},
    {R"SQL(CREATE TABLE s.new_tbl AS SELECT * FROM s.tbl)SQL",
     {
         R"SQL(STATEMENT: CREATE TABLE new_tbl AS SELECT * FROM tbl)SQL",
     },
     false},
    {R"SQL(EXPLAIN SELECT * FROM s.tbl)SQL",
     {
         R"SQL(SELECT * FROM tbl)SQL",
     },
     false},
    // an INSERT nested in a CTE loses the catalog alias as well
    {R"SQL(WITH ins AS (INSERT INTO s.tbl VALUES (42) RETURNING i) SELECT * FROM ins)SQL",
     {
         R"SQL(WITH ins AS (INSERT INTO tbl (VALUES (42)) RETURNING i) SELECT * FROM ins)SQL",
     },
     false},
    {R"SQL(WITH ins AS (INSERT INTO s.main.tbl VALUES (42) RETURNING i) SELECT * FROM ins)SQL",
     {
         R"SQL(WITH ins AS (INSERT INTO main.tbl (VALUES (42)) RETURNING i) SELECT * FROM ins)SQL",
     },
     false},
};

// resolved through the search path of the remote database
static const vector<ExpectedPushdown> EXPECTED_UNQUALIFIED_PUSHDOWN = {
    {R"SQL(SELECT * FROM tbl)SQL",
     {
         R"SQL(SELECT * FROM tbl)SQL",
     },
     false},
    {R"SQL(SELECT * FROM tbl a JOIN tbl2 b USING (i))SQL",
     {
         R"SQL(SELECT * FROM (tbl AS a INNER JOIN tbl2 AS b USING (i)))SQL",
     },
     false},
    {R"SQL(SELECT * FROM tbl, local_tbl)SQL", {}, true},
};

TEST_CASE("The binder pushes down remote statements", "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_binding", make_shared_ptr<BindingTestStorageExtension>());
	StorageExtension::Register(config, "test_time_travel", make_shared_ptr<TimeTravelTestStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE local_tbl AS SELECT range AS i FROM range(3)"));
	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_binding)"));
	// the setup statements must run on the attached database instead of being pushed down
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.tbl AS SELECT range AS i FROM range(5)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.tbl2 AS SELECT range AS i FROM range(5)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW local_view AS SELECT * FROM local_tbl"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW s.remote_view AS SELECT * FROM s.tbl"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO m(x) AS x + 1"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO m2(x) AS (SELECT max(i) FROM s.tbl2) + x"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO mt(n) AS TABLE SELECT range AS x FROM range(n)"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));

	auto check = [&](const ExpectedPushdown &expected) {
		INFO(expected.sql);
		// every statement runs in a transaction that is rolled back, so all statements see the same data
		REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
		auto outcome = RunQuery(con, expected.sql);
		con.Query("ROLLBACK");
		REQUIRE(outcome.pushed == expected.pushed);
		REQUIRE(StringUtil::StartsWith(outcome.result, "ERROR") == expected.error);
	};
	idx_t pushed_statements = 0;
	for (auto &expected : EXPECTED_PUSHDOWN) {
		check(expected);
		pushed_statements += !expected.pushed.empty();
	}
	// guard against the expectations silently degrading to "nothing is pushed"
	REQUIRE(pushed_statements > 30);

	// the pushed statements are really executed by the remote catalog instead of locally
	auto result = con.Query("SELECT * FROM s.tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {"pushed"}));
	result = con.Query("SELECT * FROM s.tbl, local_tbl");
	REQUIRE(result->RowCount() == 15);

	// unqualified names resolve through the search path
	REQUIRE_NO_FAIL(con.Query("USE s"));
	for (auto &expected : EXPECTED_UNQUALIFIED_PUSHDOWN) {
		check(expected);
	}
	// a table found outside the default schema of the remote is not pushed as an unqualified reference
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s.myschema"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.myschema.t3 AS SELECT 42 AS k"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.main.both_t AS SELECT 1 AS k"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.myschema.both_t AS SELECT 2 AS k"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s.frontier"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.frontier.x AS SELECT 3 AS k"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	REQUIRE_NO_FAIL(con.Query("USE s.myschema"));
	check({"SELECT * FROM t3", {}, false});
	// "s.t3" names the catalog and no schema: the pushed "t3" would resolve in the default schema of the remote
	check({"SELECT * FROM s.t3", {}, false});
	check({"SELECT * FROM s.both_t", {}, false});
	check({"INSERT INTO s.t3 VALUES (1)", {}, false});
	check({"UPDATE s.t3 SET k = 1", {}, false});
	check({"DELETE FROM s.t3", {}, false});
	// a schema that is written is pushed along
	check({"SELECT * FROM s.myschema.t3", {"SELECT * FROM myschema.t3"}, false});
	// a schema named frontier is an ordinary schema outside a trampoline: its catalog is stripped as any other
	check({"SELECT * FROM s.frontier.x", {"SELECT * FROM frontier.x"}, false});
	REQUIRE_NO_FAIL(con.Query("USE s"));

	// the default table of a catalog, referenced by the name of the catalog, is not pushed as a table of that name
	REQUIRE_NO_FAIL(con.Query("ATTACH 'test3' AS r (TYPE test_binding, DEFAULT_TABLE 'actual')"));
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE r.actual AS SELECT 7 AS k"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	check({"SELECT * FROM r", {}, false});
	check({"SELECT * FROM r.actual", {"SELECT * FROM actual"}, false});

	// the remote catalog can be bypassed by disabling the optimizer
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	result = con.Query("SELECT count(*) FROM tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {5}));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));

	// prepared statements
	binding_pushed_nodes.clear();
	auto prepared = con.Prepare("SELECT * FROM s.tbl WHERE i > ?");
	REQUIRE(!prepared->HasError());
	// the remote receives the parameter as a placeholder, at prepare time
	REQUIRE(binding_pushed_nodes == vector<string> {"SELECT * FROM tbl WHERE (i > $1)"});
	for (int32_t value : {1, 3}) {
		result = prepared->Execute(value);
		REQUIRE(CHECK_COLUMN(result, 0, {"pushed"}));
	}

	// a nested schema named like the default schema is not pushed as an unqualified reference
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s.parent"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s.parent.main"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.main.both_n AS SELECT 'top-level main' AS k"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.parent.main.both_n AS SELECT 'nested parent.main' AS k"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.parent.main.only_nested AS SELECT 42 AS k"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	REQUIRE_NO_FAIL(con.Query("USE s.parent.main"));
	check({"SELECT * FROM only_nested", {}, false});
	check({"SELECT * FROM both_n", {}, false});
	check({"UPDATE both_n SET k = 'updated'", {}, false});
	REQUIRE_NO_FAIL(con.Query("USE s"));

	// an unqualified remote macro is only pushed into the catalog that defines it
	REQUIRE_NO_FAIL(con.Query("ATTACH 'r1' AS r1 (TYPE test_binding)"));
	REQUIRE_NO_FAIL(con.Query("ATTACH 'r2' AS r2 (TYPE test_binding)"));
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE r1.main.t AS SELECT 1 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO r1.main.m(x) AS x + 1"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO r2.main.m(x) AS x + 100"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'r2.main,r1.main'"));
	check({"SELECT m(i) AS v FROM t", {}, false});
	check({"SELECT r2.main.m(i) AS v FROM t", {}, false});
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'r1.main,r2.main'"));
	check({"SELECT m(i) AS v FROM t", {"SELECT m(i) AS v FROM t"}, false});
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("DROP MACRO r1.main.m"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'r2.main,r1.main'"));
	check({"SELECT m(i) AS v FROM t", {}, false});

	// an unqualified table resolves to the first match in the search path
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE memory.main.tbl AS SELECT range + 10 AS i FROM range(2)"));
	REQUIRE_NO_FAIL(con.Query("SET search_path = 's.main,memory.main'"));
	check({"SELECT * FROM tbl ORDER BY i", {"SELECT * FROM tbl ORDER BY i"}, false});
	REQUIRE_NO_FAIL(con.Query("SET search_path = 'memory.main,s.main'"));
	check({"SELECT * FROM tbl ORDER BY i", {}, false});
	result = con.Query("SELECT * FROM tbl ORDER BY i");
	REQUIRE(CHECK_COLUMN(result, 0, {10, 11}));

	// an unqualified remote macro is only pushed when the remote resolves it in its default schema
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA s.alt"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s.main.mm(x) AS x + 100"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s.alt.mm(x) AS x + 1"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s.alt.only_alt(x) AS x"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	REQUIRE_NO_FAIL(con.Query("USE s.alt"));
	check({"SELECT mm(i) AS v FROM (VALUES (1)) AS t(i)", {}, false});
	check({"SELECT only_alt(i) AS v FROM (VALUES (1)) AS t(i)", {}, false});
	REQUIRE_NO_FAIL(con.Query("USE s"));
	check({"SELECT mm(i) AS v FROM (VALUES (1)) AS t(i)",
	       {"SELECT mm(i) AS v FROM (SELECT * FROM (VALUES (1)) AS valueslist) AS t(i)"},
	       false});

	// the AT clause is pushed as written, and binds with the casts of the macros it calls
	REQUIRE_NO_FAIL(con.Query("ATTACH 'tt' AS tt (TYPE test_time_travel)"));
	REQUIRE_NO_FAIL(con.Query("SET disabled_optimizers = 'remote_pushdown'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tt.att AS SELECT 1 AS k"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO memory.main.narrow() RETURNS SMALLINT AS 100000"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO s.main.cutoff() RETURNS DATE AS TIMESTAMP '2024-01-02 15:00:00'"));
	REQUIRE_NO_FAIL(con.Query("RESET disabled_optimizers"));
	check({"SELECT * FROM tt.att AT (VERSION => memory.main.narrow())", {}, true});
	check({"SELECT * FROM s.tbl AT (TIMESTAMP => s.main.cutoff())",
	       {"SELECT * FROM tbl AT (TIMESTAMP => main.cutoff())"},
	       false});
}

TEST_CASE("Time travel scans cannot prove that a column has the current table's complete key domain",
          "[api][optimizer]") {
	DBConfig config;
	StorageExtension::Register(config, "test_time_travel", make_shared_ptr<TimeTravelTestStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("ATTACH 'tt' AS tt (TYPE test_time_travel)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tt.keys AS SELECT i AS k FROM range(4) t(i)"));

	auto current = TestExtractPlan(con, "SELECT k FROM tt.keys");
	auto historical = TestExtractPlan(con, "SELECT k FROM tt.keys AT (VERSION => 1)");
	REQUIRE(ColumnOriginHelper::GetTableColumnOrigin(*current, 0));
	REQUIRE_FALSE(ColumnOriginHelper::GetTableColumnOrigin(*historical, 0));
}
