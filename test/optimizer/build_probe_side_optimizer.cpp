#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"

using namespace duckdb;

static optional_ptr<LogicalOperator> FindBuildProbeOperator(LogicalOperator &op, LogicalOperatorType type) {
	if (op.type == type) {
		return op;
	}
	for (auto &child : op.children) {
		auto result = FindBuildProbeOperator(*child, type);
		if (result) {
			return result;
		}
	}
	return nullptr;
}

static unique_ptr<LogicalOperator> PlanBuildProbeQuery(Connection &connection, const string &query) {
	Parser parser(*connection.context);
	parser.ParseQuery(query);
	REQUIRE(parser.statements.size() == 1);
	Planner planner(*connection.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	return std::move(planner.plan);
}

static void SetAsymmetricCrossProductEstimates(LogicalOperator &cross_product) {
	REQUIRE(cross_product.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	cross_product.children[0]->SetEstimatedCardinality(1);
	cross_product.children[1]->SetEstimatedCardinality(1000);
}

TEST_CASE("Build/probe optimization preserves correlated recursive domain build sides",
          "[optimizer][build_probe_side]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();

	const string correlated_query = R"(
		SELECT c.v, (
			SELECT count(*) FROM (
				WITH RECURSIVE t(i) AS (
					SELECT i FROM (VALUES (0)) a(i), range(1000) b(j)
					UNION ALL
					SELECT i + 1 FROM t WHERE i < c.v
				)
				SELECT * FROM t
			)
		)
		FROM (VALUES (2), (3)) c(v)
	)";
	auto recursive_plan = PlanBuildProbeQuery(connection, correlated_query);
	auto recursive_cte = FindBuildProbeOperator(*recursive_plan, LogicalOperatorType::LOGICAL_RECURSIVE_CTE);
	REQUIRE(recursive_cte);
	REQUIRE(recursive_cte->Cast<LogicalCTE>().correlated_columns.size() == 1);
	recursive_plan->ResolveOperatorTypes();
	auto anchor = std::move(recursive_cte->children[0]);
	auto anchor_cross = anchor.get();
	REQUIRE(anchor_cross->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	auto nested_cross = FindBuildProbeOperator(*anchor_cross->children[0], LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	REQUIRE(nested_cross);
	auto anchor_bindings = anchor_cross->GetColumnBindings();
	REQUIRE(anchor_bindings.size() == anchor_cross->types.size());
	vector<unique_ptr<Expression>> projection_expressions;
	for (idx_t column_idx = 0; column_idx < anchor_bindings.size(); column_idx++) {
		projection_expressions.push_back(
		    make_uniq<BoundColumnRefExpression>(anchor_cross->types[column_idx], anchor_bindings[column_idx]));
	}
	auto anchor_projection = make_uniq<LogicalProjection>(TableIndex(1000), std::move(projection_expressions));
	anchor_projection->children.push_back(std::move(anchor));
	recursive_cte->children[0] = std::move(anchor_projection);

	SetAsymmetricCrossProductEstimates(*anchor_cross);
	SetAsymmetricCrossProductEstimates(*nested_cross);
	auto anchor_domain = anchor_cross->children[1].get();
	auto nested_left = nested_cross->children[0].get();
	BuildProbeSideOptimizer recursive_optimizer(*connection.context, *recursive_plan);
	recursive_optimizer.VisitOperator(*recursive_plan);
	REQUIRE(anchor_cross->children[1].get() == anchor_domain);
	REQUIRE(nested_cross->children[1].get() == nested_left);
	auto correlated_result = connection.Query(correlated_query);
	REQUIRE_NO_FAIL(*correlated_result);
	CHECK_COLUMN(correlated_result, 0, {2, 3});
	CHECK_COLUMN(correlated_result, 1, {3000, 4000});

	const string recursive_query = R"(
		WITH RECURSIVE t(i, j) AS (
			SELECT i, j FROM (VALUES (1)) a(i), range(1000) b(j)
			UNION ALL
			SELECT i, j FROM t WHERE false
		)
		SELECT * FROM t
	)";
	auto uncorrelated_plan = PlanBuildProbeQuery(connection, recursive_query);
	auto uncorrelated_cte = FindBuildProbeOperator(*uncorrelated_plan, LogicalOperatorType::LOGICAL_RECURSIVE_CTE);
	REQUIRE(uncorrelated_cte);
	auto uncorrelated_cross =
	    FindBuildProbeOperator(*uncorrelated_cte->children[0], LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	REQUIRE(uncorrelated_cross);
	SetAsymmetricCrossProductEstimates(*uncorrelated_cross);
	auto uncorrelated_left = uncorrelated_cross->children[0].get();
	BuildProbeSideOptimizer uncorrelated_optimizer(*connection.context, *uncorrelated_plan);
	uncorrelated_optimizer.VisitOperator(*uncorrelated_plan);
	REQUIRE(uncorrelated_cross->children[1].get() == uncorrelated_left);

	auto ordinary_plan = PlanBuildProbeQuery(connection, "SELECT * FROM (VALUES (1)) a(i), range(1000) b(j)");
	auto ordinary_cross = FindBuildProbeOperator(*ordinary_plan, LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	REQUIRE(ordinary_cross);
	SetAsymmetricCrossProductEstimates(*ordinary_cross);
	auto ordinary_left = ordinary_cross->children[0].get();
	BuildProbeSideOptimizer ordinary_optimizer(*connection.context, *ordinary_plan);
	ordinary_optimizer.VisitOperator(*ordinary_plan);
	REQUIRE(ordinary_cross->children[1].get() == ordinary_left);

	connection.Rollback();
}

TEST_CASE("Build/probe optimization preserves positional column order under unprojected materialized CTEs",
          "[optimizer][build_probe_side]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();

	const string cte_cross_query = R"(
		WITH cte AS MATERIALIZED (
			SELECT a.i, b.j FROM (VALUES (1)) a(i), range(1000) b(j)
		)
		SELECT * FROM cte
	)";

	// With a LogicalProjection barrier, BuildProbeSideOptimizer can still flip the cross product below it.
	auto projected_plan = PlanBuildProbeQuery(connection, cte_cross_query);
	auto projected_cte = FindBuildProbeOperator(*projected_plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE);
	REQUIRE(projected_cte);
	REQUIRE(projected_cte->children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto projected_cross =
	    FindBuildProbeOperator(*projected_cte->children[0], LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	REQUIRE(projected_cross);
	SetAsymmetricCrossProductEstimates(*projected_cross);
	auto projected_left = projected_cross->children[0].get();
	BuildProbeSideOptimizer projected_optimizer(*connection.context, *projected_plan);
	projected_optimizer.VisitOperator(*projected_plan);
	REQUIRE(projected_cross->children[1].get() == projected_left);

	// Without a LogicalProjection barrier, flipping would reorder the materialized CTE's positional columns.
	auto unprojected_plan = PlanBuildProbeQuery(connection, cte_cross_query);
	auto unprojected_cte = FindBuildProbeOperator(*unprojected_plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE);
	REQUIRE(unprojected_cte);
	REQUIRE(unprojected_cte->children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto unwrapped = std::move(unprojected_cte->children[0]->children[0]);
	REQUIRE(unwrapped->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	unprojected_cte->children[0] = std::move(unwrapped);
	auto unprojected_cross = unprojected_cte->children[0].get();
	SetAsymmetricCrossProductEstimates(*unprojected_cross);
	auto unprojected_left = unprojected_cross->children[0].get();
	BuildProbeSideOptimizer unprojected_optimizer(*connection.context, *unprojected_plan);
	unprojected_optimizer.VisitOperator(*unprojected_plan);
	REQUIRE(unprojected_cross->children[0].get() == unprojected_left);

	// Flipping SEMI -> RIGHT_SEMI preserves output column order, so it remains allowed directly under a CTE.
	const string cte_semi_query = R"(
		WITH cte AS MATERIALIZED (
			SELECT a.i FROM (VALUES (1)) a(i) SEMI JOIN range(1000) b(j) ON a.i = b.j
		)
		SELECT * FROM cte
	)";
	auto semi_plan = PlanBuildProbeQuery(connection, cte_semi_query);
	auto semi_cte = FindBuildProbeOperator(*semi_plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE);
	REQUIRE(semi_cte);
	REQUIRE(semi_cte->children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto semi_join_ptr = std::move(semi_cte->children[0]->children[0]);
	REQUIRE(semi_join_ptr->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
	semi_cte->children[0] = std::move(semi_join_ptr);
	auto &semi_join = semi_cte->children[0]->Cast<LogicalComparisonJoin>();
	REQUIRE(semi_join.join_type == JoinType::SEMI);
	semi_join.children[0]->SetEstimatedCardinality(1);
	semi_join.children[1]->SetEstimatedCardinality(1000);
	BuildProbeSideOptimizer semi_optimizer(*connection.context, *semi_plan);
	semi_optimizer.VisitOperator(*semi_plan);
	REQUIRE(semi_join.join_type == JoinType::RIGHT_SEMI);

	connection.Rollback();
}
