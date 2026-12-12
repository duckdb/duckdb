#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"

using namespace duckdb;

#ifndef DUCKDB_NO_THREADS

namespace {

//! The outer query has no result collector yet. Count the rows of the nested plan directly.
class NestedCountSink : public PhysicalOperator {
public:
	NestedCountSink(PhysicalPlan &plan, PhysicalOperator &child, atomic<idx_t> &rows_p)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 0), rows(rows_p) {
		children.push_back(child);
	}
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		rows += chunk.size();
		return SinkResultType::NEED_MORE_INPUT;
	}

private:
	atomic<idx_t> &rows;
};

struct NestedPlan : public OptimizerExtensionInfo {
	string sql;
	atomic<idx_t> rows {0};
	bool started = false;
};

void RunNestedPlan(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &) {
	auto &info = static_cast<NestedPlan &>(*input.info);
	// Optimizing the nested query invokes this hook again.
	if (info.started) {
		return;
	}
	info.started = true;

	Parser parser(input.context);
	parser.ParseQuery(info.sql);
	Planner planner(input.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	planner.Optimize();
	auto plan = PhysicalPlanGenerator(input.context).Plan(std::move(planner.plan));
	auto &sink = plan->Make<NestedCountSink>(plan->Root(), info.rows);
	Executor executor(input.context);
	try {
		executor.Initialize(sink);
		while (true) {
			auto state = executor.ExecuteTask();
			if (IsTerminal(state)) {
				break;
			}
			if (state == QueryResultState::NO_TASKS_AVAILABLE || state == QueryResultState::BLOCKED) {
				executor.WaitForTask();
			}
		}
		if (executor.HasError()) {
			executor.ThrowException();
		}
	} catch (...) {
		executor.CancelTasks();
		throw;
	}
	executor.CancelTasks();
}

void CheckNestedPlan(Connection &con, const string &sql, idx_t expected_rows) {
	auto info = make_shared_ptr<NestedPlan>();
	info->sql = sql;
	OptimizerExtension extension;
	extension.optimizer_info = info;
	extension.optimize_function = RunNestedPlan;
	OptimizerExtension::Register(DBConfig::GetConfig(*con.context), std::move(extension));

	auto result = con.Query("SELECT 42");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(info->rows.load() == expected_rows);
}

} // namespace

TEST_CASE("A parallel hash join runs on a separate executor during optimization",
          "[optimizer][nested_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	REQUIRE_NO_FAIL(con.Query("PRAGMA verify_parallelism"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT range AS k FROM range(10000)"));
	CheckNestedPlan(con, "SELECT a.k FROM t a JOIN t b ON a.k = b.k", 10000);
}

TEST_CASE("An NDJSON scan crosses buffers on a separate executor during optimization",
          "[optimizer][nested_executor]") {
	DuckDB db(nullptr);
	if (ExtensionHelper::LoadExtension(db, "json") != ExtensionLoadResult::LOADED_EXTENSION) {
		SKIP_TEST("require json");
	}
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));

	// Cross two 16 MiB buffer boundaries without relying on schema inference.
	auto path = "'" + StringUtil::Replace(TestCreatePath("nested.ndjson"), "'", "''") + "'";
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT i AS k, repeat('x', 1024) AS s FROM range(36000) t(i)) TO " + path +
	                          " (FORMAT JSON)"));
	CheckNestedPlan(con, "SELECT k FROM read_ndjson(" + path + ", columns = {k: 'BIGINT', s: 'VARCHAR'})", 36000);
}

#endif
