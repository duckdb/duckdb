#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_profiler.hpp"

using namespace duckdb;

static void CollectNodes(ProfilingNode &node, reference_set_t<ProfilingNode> &nodes) {
	nodes.insert(node);
	for (idx_t i = 0; i < node.GetChildCount(); i++) {
		CollectNodes(*node.GetChild(i), nodes);
	}
}

// compares addresses only, so an entry left pointing at a freed node fails here without being read
static void RequireTreeMapPointsIntoTree(QueryProfiler &profiler) {
	reference_set_t<ProfilingNode> nodes;
	profiler.GetRootUnderLock([&](optional_ptr<ProfilingNode> root) {
		if (root) {
			CollectNodes(*root, nodes);
		}
	});
	REQUIRE(!nodes.empty());
	bool has_secure_view = false;
	for (auto &entry : profiler.GetTreeMap()) {
		auto type = entry.first.get().type;
		INFO("tree map entry outside the collapsed tree: " << EnumUtil::ToString(type));
		REQUIRE(nodes.find(entry.second) != nodes.end());
		has_secure_view = has_secure_view || type == PhysicalOperatorType::SECURE_VIEW;
	}
	// the boundary of the view is part of the plan and stays
	REQUIRE(has_secure_view);
}

static void RequireCollapseCleansTreeMap(Connection &con, const string &query, idx_t expected_rows) {
	// the plan is freed by the last fetch of its result, so keep the result to read the profile of a live plan
	auto result = con.Submit(query);
	REQUIRE(!result->HasError());

	auto &profiler = QueryProfiler::Get(*con.context);
	// collapsing the view onto its boundary node happens here, and frees the nodes of the operators it hides
	profiler.FinalizeMetrics();
	RequireTreeMapPointsIntoTree(profiler);

	// the operators of the view flush now, after they were dropped from the tree map
	REQUIRE(result->RowCount() == expected_rows);
	REQUIRE(!result->HasError());
}

TEST_CASE("Test that the profiler tree map does not expose the operators of a secure view", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("PRAGMA enable_profiling = 'no_output'"));
	REQUIRE_NO_FAIL(con.Query("SET profiling_coverage = 'ALL'"));
	// with one thread a submitted query only runs when its result is read, so every flush comes after the collapse
	REQUIRE_NO_FAIL(con.Query("SET threads = 1"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE hidden_table AS SELECT i, i % 10 AS j FROM range(10000) t(i)"));

	SECTION("plain view") {
		REQUIRE_NO_FAIL(con.Query("CREATE SECURE VIEW secure_view AS SELECT j, count(*) AS c FROM hidden_table "
		                          "WHERE j <> 7 GROUP BY j"));
		RequireCollapseCleansTreeMap(con, "SELECT * FROM secure_view WHERE c > 0", 9);
	}
	SECTION("view reading a materialized CTE twice") {
		// each CTE scan has a second tree map entry, keyed by the source it reads from
		REQUIRE_NO_FAIL(con.Query("CREATE SECURE VIEW secure_view AS "
		                          "WITH c AS MATERIALIZED (SELECT j, count(*) AS n FROM hidden_table GROUP BY j) "
		                          "SELECT a.j, a.n + b.n AS c FROM c a JOIN c b ON a.j = b.j"));
		RequireCollapseCleansTreeMap(con, "SELECT * FROM secure_view WHERE c > 0", 10);
	}
}
