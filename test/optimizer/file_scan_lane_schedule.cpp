#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline_schedule.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("Grouped file readers share one lane policy", "[scan_lane_schedule]") {
	DuckDB db(nullptr);
	if (!db.ExtensionIsLoaded("parquet")) {
		return;
	}
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=8"));

	string memory_limit = "4GB";
	idx_t row_group_size = 2000000;
	idx_t max_width = 8;
	bool mixed = false;
	bool expect_parallel = true;
	SECTION("Eight single-row-group Parquet scans share lanes") {
	}
	SECTION("A tighter memory budget reduces the Parquet lane width") {
		memory_limit = "2GB";
		max_width = 7;
	}
	SECTION("CSV and Parquet siblings share the same lanes") {
		mixed = true;
	}
	SECTION("Parquet scans without a single-worker hint retain the serial chain") {
		row_group_size = 250000;
		expect_parallel = false;
	}

	REQUIRE_NO_FAIL(con.Query("SET memory_limit='" + memory_limit + "'"));
	const auto parquet = "'" + StringUtil::Replace(TestCreatePath("scan_lane_schedule.parquet"), "'", "''") + "'";
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT i AS k, md5(i::VARCHAR) AS v FROM range(1000000) t(i)) TO " + parquet +
	                          " (ROW_GROUP_SIZE " + to_string(row_group_size) + ")"));
	const auto parquet_scan = "SELECT k FROM read_parquet(" + parquet + ")";
	vector<string> scans(8, parquet_scan);
	const idx_t csv_rows = 40000;
	if (mixed) {
		const auto csv = "'" + StringUtil::Replace(TestCreatePath("file_scan_lane_schedule.csv"), "'", "''") + "'";
		REQUIRE_NO_FAIL(
		    con.Query("COPY (SELECT i AS k FROM range(" + to_string(csv_rows) + ") t(i)) TO " + csv + " (HEADER)"));
		for (idx_t i = 0; i < scans.size(); i += 2) {
			scans[i] = "SELECT k FROM read_csv(" + csv +
			           ", header=true, auto_detect=false, columns={'k':'BIGINT'}, buffer_size=2097152)";
		}
	}

	const auto expected_matches = mixed ? "CASE WHEN k < " + to_string(csv_rows) + " THEN 8 ELSE 4 END" : "8";
	const auto sql = "SELECT count(*) FROM (SELECT k FROM (" + StringUtil::Join(scans, " UNION ALL ") +
	                 ") GROUP BY k HAVING count(*) = " + expected_matches + ") groups";
	auto result = con.Query(sql);
	REQUIRE_FALSE(result->HasError());
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(1000000));

	auto &context = *con.context;
	context.RunFunctionInTransaction([&]() {
		Parser parser(context);
		parser.ParseQuery(sql);
		Planner planner(context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, context);
		PhysicalPlanGenerator generator(context);
		auto plan = generator.Plan(optimizer.Optimize(std::move(planner.plan)));

		Executor executor(context);
		PipelineBuildState state;
		auto root = make_shared_ptr<MetaPipeline>(executor, state, nullptr);
		root->Build(plan->Root());
		vector<shared_ptr<MetaPipeline>> meta_pipelines;
		root->GetMetaPipelines(meta_pipelines, true, true);
		auto schedule = state.ResolveExternalInputs(meta_pipelines, true);
		if (!schedule) {
			schedule = BuildPipelineSchedule(meta_pipelines);
		}

		vector<idx_t> execute_stages;
		for (idx_t i = 0; i < schedule->stages.size(); i++) {
			const auto &stage = schedule->stages[i];
			if (stage.type != PipelineScheduleStageType::EXECUTE) {
				continue;
			}
			auto source = stage.pipeline->GetSource();
			auto sink = stage.pipeline->GetSink();
			if (source && source->type == PhysicalOperatorType::TABLE_SCAN && sink &&
			    sink->type == PhysicalOperatorType::HASH_GROUP_BY) {
				execute_stages.push_back(i);
			}
		}

		REQUIRE(execute_stages.size() == scans.size());
		REQUIRE_FALSE(schedule->HasCycle());
		idx_t width = 1;
		while (width < execute_stages.size() && !schedule->DependsOn(execute_stages[width], execute_stages[0])) {
			width++;
		}
		REQUIRE((width > 1) == expect_parallel);
		REQUIRE(width <= max_width);
		for (idx_t i = 1; i < execute_stages.size(); i++) {
			for (idx_t j = 0; j < i; j++) {
				CAPTURE(i, j, width);
				REQUIRE(schedule->DependsOn(execute_stages[i], execute_stages[j]) == ((i - j) % width == 0));
			}
		}
	});
}
