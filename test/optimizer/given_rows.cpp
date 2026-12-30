#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"

using namespace duckdb;

struct OptimizedPlan : OptimizerExtensionInfo {
	idx_t scanned_columns = 0;
	vector<idx_t> estimates;
	bool has_types = true;

	void Inspect(LogicalOperator &op) {
		has_types = has_types && op.types.size() == op.GetColumnBindings().size();
		if (op.has_estimated_cardinality) {
			estimates.push_back(op.estimated_cardinality);
		}
		if (op.type == LogicalOperatorType::LOGICAL_CHUNK_GET) {
			scanned_columns = op.Cast<LogicalColumnDataGet>().GetColumnIds().size();
		}
		for (auto &child : op.children) {
			Inspect(*child);
		}
	}

	static void Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		OptimizedPlan result;
		result.Inspect(*plan);
		if (result.scanned_columns > 0) {
			static_cast<OptimizedPlan &>(*input.info) = std::move(result);
		}
	}
};

static void CheckQuery(Connection &con, ColumnDataCollection &rows, const string &query, int64_t join_order_runs) {
	auto statements = con.ExtractStatements(query);
	auto &statement = *statements[0];
	auto &select = statement.type == StatementType::INSERT_STATEMENT
	                   ? *statement.Cast<InsertStatement>().node->select_statement
	                   : statement.Cast<SelectStatement>();
	auto &from_table = select.node->Cast<SelectNode>().from_table;
	from_table = make_uniq<ColumnDataRef>(rows, vector<Identifier> {"a", "b"});
	from_table->alias = "rows";

	REQUIRE_NO_FAIL(con.Query("CALL truncate_duckdb_logs()"));
	REQUIRE_NO_FAIL(con.Query(std::move(statements[0])));
	auto result = con.Query("SELECT count(*) FILTER (metric = 'query.sql'), "
	                        "count(*) FILTER (metric = 'optimizer.join_order') FROM duckdb_logs_parsed('Metrics') "
	                        "WHERE query_id IN (SELECT query_id FROM duckdb_logs_parsed('Metrics') "
	                        "WHERE metric = 'query.sql' AND contains(value, 'FROM rows'))");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BIGINT(join_order_runs)}));
}

TEST_CASE("Plans that only pass the rows of a collection on skip the optimizers that choose operators", "[optimizer]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto rows = con.Query("SELECT i::INTEGER, i::VARCHAR FROM range(3000) t(i)");
	REQUIRE_NO_FAIL(*rows);
	auto collection = rows->TakeCollection();

	auto plan = make_shared_ptr<OptimizedPlan>();
	OptimizerExtension extension;
	extension.optimizer_info = plan;
	extension.optimize_function = OptimizedPlan::Optimize;
	OptimizerExtension::Register(DBConfig::GetConfig(*con.context), std::move(extension));

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (a INTEGER, b VARCHAR, c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CALL enable_logging('Metrics')"));
	REQUIRE_NO_FAIL(con.Query("SET tracked_metrics = ['query.sql', 'optimizer.join_order']"));
	REQUIRE_NO_FAIL(con.Query("SET profiling_coverage = 'ALL'"));
	REQUIRE_NO_FAIL(con.Query("SET enable_profiling = 'no_output'"));

	CheckQuery(con, *collection, "INSERT INTO t (b, a) SELECT b, a FROM rows", 0);
	REQUIRE(plan->scanned_columns == 2);
	REQUIRE(plan->estimates == vector<idx_t> {3000, 3000});
	REQUIRE(plan->has_types);

	CheckQuery(con, *collection, "SELECT b, a, 42 FROM rows", 0);
	REQUIRE(plan->scanned_columns == 2);
	REQUIRE(plan->estimates == vector<idx_t> {3000, 3000});

	CheckQuery(con, *collection, "SELECT b FROM rows", 1);
	REQUIRE(plan->scanned_columns == 1);
	CheckQuery(con, *collection, "INSERT INTO t (a, c) SELECT a, a FROM rows", 1);
	REQUIRE(plan->scanned_columns == 1);
	REQUIRE(plan->estimates == vector<idx_t> {3000, 3000});
	REQUIRE(plan->has_types);

	CheckQuery(con, *collection, "INSERT INTO t (b, a) SELECT a, b FROM rows", 1);

	auto result = con.Query("SELECT count(*), sum(a), sum(b::INTEGER), sum(c) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {9000}));
	REQUIRE(CHECK_COLUMN(result, 1, {3 * 4498500}));
	REQUIRE(CHECK_COLUMN(result, 2, {2 * 4498500}));
	REQUIRE(CHECK_COLUMN(result, 3, {4498500}));
}
