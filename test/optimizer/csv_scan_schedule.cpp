#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline_schedule.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

struct WideTestScanState : public GlobalTableFunctionState {
	idx_t MaxThreads() const override {
		return MAX_THREADS;
	}
};

TEST_CASE("Grouped CSV scans use concurrent execute dependencies when memory permits", "[csv_scan_schedule]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = "'" + StringUtil::Replace(TestCreatePath("csv_scan_schedule.csv"), "'", "''") + "'";
	REQUIRE_NO_FAIL(con.Query("SET threads=8"));

	idx_t rows = 56000;
	idx_t expected_width = 1;
	bool reject_metadata_callback = false;
	string prefix;
	unique_ptr<Connection> competing_connection;
	unique_ptr<TemporaryMemoryState> reservation;
	SECTION("2 GB gives independent CSV pipelines concurrent execute stages") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='2GB'"));
		expected_width = 8;
	}
	SECTION("2 GB with four workers orders both scans in each lane") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='2GB'"));
		REQUIRE_NO_FAIL(con.Query("SET threads=4"));
		expected_width = 4;
	}
	SECTION("Scheduling reads the bound scan hint without calling for metadata") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='2GB'"));
		expected_width = 8;
		reject_metadata_callback = true;
	}
	SECTION("48 MB keeps the serial execute dependencies") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='48MB'"));
	}
	SECTION("48 MB keeps the serial execute dependencies when only scan buffers fit") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='48MB'"));
		rows = 44000;
	}
	SECTION("2 GB keeps the serial execute dependencies with a DML dependency") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='2GB'"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE csv_lane_side_effect(i INTEGER)"));
		prefix = "WITH ins AS MATERIALIZED (INSERT INTO csv_lane_side_effect VALUES (1) RETURNING i) ";
	}
	SECTION("2 GB keeps the serial execute dependencies when temporary memory is reserved") {
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='2GB'"));
		competing_connection = make_uniq<Connection>(db);
		auto &competing_context = competing_connection->context->GetContext();
		const auto budget = competing_context.GetBufferManager().GetMaxMemory();
		reservation = TemporaryMemoryManager::Get(competing_context).Register(competing_context);
		// Occupy the shared reservation budget without allocating physical memory.
		reservation->SetMinimumReservation(budget);
		reservation->SetRemainingSizeAndUpdateReservation(competing_context, budget);
		REQUIRE(reservation->GetReservation() == budget);
	}
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT md5(i::VARCHAR) AS k FROM range(" + to_string(rows) + ") t(i)) TO " + path +
	                          " (HEADER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW file_keys AS SELECT k FROM read_csv(" + path +
	                          ", header=true, auto_detect=false, columns={'k':'VARCHAR'}, buffer_size=2097152)"));

	auto &context = *con.context;
	context.RunFunctionInTransaction([&]() {
		Parser parser(context);
		parser.ParseQuery(prefix + "SELECT count(*) FROM (SELECT k FROM ("
		                           "SELECT k FROM file_keys UNION ALL SELECT k FROM file_keys UNION ALL "
		                           "SELECT k FROM file_keys UNION ALL SELECT k FROM file_keys UNION ALL "
		                           "SELECT k FROM file_keys UNION ALL SELECT k FROM file_keys UNION ALL "
		                           "SELECT k FROM file_keys UNION ALL SELECT k FROM file_keys"
		                           ") scans GROUP BY k HAVING count(*)=8) groups");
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
		if (reject_metadata_callback) {
			for (auto &meta_pipeline : meta_pipelines) {
				vector<shared_ptr<Pipeline>> pipelines;
				meta_pipeline->GetPipelines(pipelines, false);
				for (auto &pipeline : pipelines) {
					auto source = pipeline->GetSource();
					if (source && source->type == PhysicalOperatorType::TABLE_SCAN) {
						source->Cast<PhysicalTableScan>().function.get_bind_info =
						    [](TableFunctionGetBindInfoInput &) -> BindInfo {
							throw InternalException("Unexpected scan metadata callback during scheduling");
						};
					}
				}
			}
		}
		auto schedule = state.ResolveExternalInputs(meta_pipelines, true);
		if (!schedule) {
			schedule = BuildPipelineSchedule(meta_pipelines);
		}

		vector<idx_t> csv_execute_stages;
		for (idx_t i = 0; i < schedule->stages.size(); i++) {
			const auto &stage = schedule->stages[i];
			if (stage.type != PipelineScheduleStageType::EXECUTE) {
				continue;
			}
			auto source = stage.pipeline->GetSource();
			auto sink = stage.pipeline->GetSink();
			if (source && source->type == PhysicalOperatorType::TABLE_SCAN && sink &&
			    sink->type == PhysicalOperatorType::HASH_GROUP_BY) {
				csv_execute_stages.push_back(i);
			}
		}

		REQUIRE(csv_execute_stages.size() == 8);
		REQUIRE_FALSE(schedule->HasCycle());
		for (idx_t i = 1; i < csv_execute_stages.size(); i++) {
			for (idx_t j = 0; j < i; j++) {
				CAPTURE(i, j, expected_width);
				const auto same_lane = (i - j) % expected_width == 0;
				REQUIRE(schedule->DependsOn(csv_execute_stages[i], csv_execute_stages[j]) == same_lane);
			}
		}

		if (expected_width > 1) {
			auto &pipeline = *schedule->stages[csv_execute_stages.front()].pipeline;
			auto &scan = pipeline.GetSource()->Cast<PhysicalTableScan>();
			// Simulate a source that requests more workers at execution than its admission hint allowed.
			scan.function.init_global = [](ClientContext &,
			                               TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
				return make_uniq<WideTestScanState>();
			};
			pipeline.ResetSource(true);
			REQUIRE(pipeline.GetMaxThreads() == 1);
		}
	});
}
