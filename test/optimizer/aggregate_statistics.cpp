#include "duckdb/function/aggregate_state.hpp"
#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "test_exception_matcher.hpp"

using namespace duckdb;

TEST_CASE("Mapped adaptive predicates preserve errors across sibling proofs", "[optimizer][aggregate_statistics]") {
	const auto copied = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE adaptive_errors(a INTEGER,b VARCHAR,c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO adaptive_errors VALUES (0,'bad',1)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT * FROM adaptive_errors");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto root = std::move(planner.plan->children[0]);
	auto &get = root->Cast<LogicalGet>();
	auto child = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    BoundCastExpression::AddCastToType(
	        *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL), LogicalType::INTEGER),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	auto adaptive = CreateSelectivityOptionalFilterExpression(std::move(child), LogicalType::VARCHAR, 0.9f, 6);
	// Keep one private argument while making the scan program depend on both declared inputs.
	adaptive->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] = make_uniq<BoundOperatorExpression>(
	    ExpressionType::OPERATOR_COALESCE, LogicalType::VARCHAR,
	    make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL),
	    BoundCastExpression::AddCastToType(
	        *con.context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL), LogicalType::VARCHAR));
	REQUIRE(adaptive->CanThrow());
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    std::move(adaptive), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}));
	auto impossible = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    std::move(impossible), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(2)}));
	root->ResolveOperatorTypes();
	if (copied) {
		root = root->Copy(*con.context);
	}
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator statistics(optimizer, root);
	statistics.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	const auto &expression =
	    *root->Cast<LogicalGet>().table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr;
	REQUIRE(expression.CanThrow());
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::VARCHAR, LogicalType::INTEGER});
	input.data[0].Append(Value("bad"));
	input.data[1].Append(Value::INTEGER(0));
	input.CheckCardinality(1);
	SelectionVector selection(STANDARD_VECTOR_SIZE);
	ExpressionExecutor executor(*con.context, expression);
	// A provider may evaluate this predicate before its nonthrowing sibling.
	REQUIRE_THROWS_MATCHES(executor.SelectExpression(input, selection), std::exception,
	                       ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("bad")));
	con.Rollback();
}

TEST_CASE("Metadata aggregates preserve active mapped adaptive filters", "[optimizer][aggregate_statistics]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE adaptive_inputs AS SELECT i,i%7 unused FROM range(100)t(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	for (bool aggregate : {false, true}) {
		for (bool copied : {false, true}) {
			Parser parser(*con.context);
			parser.ParseQuery(aggregate ? "SELECT count(*) FROM adaptive_inputs" : "SELECT i FROM adaptive_inputs");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			optional_ptr<LogicalOperator> node = *planner.plan;
			while (node->type != LogicalOperatorType::LOGICAL_GET) {
				REQUIRE(node->children.size() == 1);
				node = *node->children[0];
			}
			auto &get = node->Cast<LogicalGet>();
			auto input = get.AddColumnId(0);
			auto unused = get.AddColumnId(1);
			auto predicate = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
			    make_uniq<BoundConstantExpression>(Value::BIGINT(49)));
			auto adaptive =
			    CreateSelectivityOptionalFilterExpression(std::move(predicate), LogicalType::BIGINT, 0.9f, 6);
			adaptive->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BIGINT,
			                                       make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
			                                       make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL));
			get.table_filters.PushFilter(
			    make_uniq<ExpressionFilter>(std::move(adaptive), vector<ProjectionIndex> {input, unused}));
			if (copied) {
				planner.plan = planner.plan->Copy(*con.context);
			}
			planner.plan->ResolveOperatorTypes();
			auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
			REQUIRE_NO_FAIL(*result);
			if (aggregate) {
				REQUIRE(result->RowCount() == 1);
				REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(50));
			} else {
				REQUIRE(result->RowCount() == 50);
				REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(50));
			}
		}
	}
	con.Rollback();
}

TEST_CASE("Aggregate overflow proofs use guaranteed bounds and can be withdrawn", "[optimizer][aggregate_statistics]") {
	DuckDB db;
	Connection con(db);
	for (const auto &type_name : {"HUGEINT", "DECIMAL(38,2)"}) {
		REQUIRE_NO_FAIL(con.Query("CREATE OR REPLACE TABLE bounds_input(v " + string(type_name) + ")"));
		con.BeginTransaction();
		for (const auto &function_name : {"sum", "avg"}) {
			INFO(type_name << " " << function_name);
			Parser parser(*con.context);
			parser.ParseQuery("SELECT " + string(function_name) + "(v) FROM bounds_input");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			optional_ptr<LogicalOperator> node = *planner.plan;
			while (node->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				REQUIRE(node->children.size() == 1);
				node = *node->children[0];
			}
			auto &aggregate = node->Cast<LogicalAggregate>().expressions[0]->Cast<BoundAggregateExpression>();
			REQUIRE(aggregate.Function().GetCallbacks().HasStatisticsCallback());
			auto callback = aggregate.Function().GetCallbacks().GetStatisticsCallback();
			vector<BaseStatistics> child_stats;
			child_stats.push_back(BaseStatistics::CreateUnknown(aggregate.GetChildren()[0]->GetReturnType()));
			NodeStatistics rows(2U, 2U);
			AggregateStatisticsInput input(aggregate.BindInfoMutable(), child_stats, rows);
			auto set_range = [&](hugeint_t minimum, hugeint_t maximum) {
				NumericStats::SetMin(child_stats[0], Value::HUGEINT(minimum));
				NumericStats::SetMax(child_stats[0], Value::HUGEINT(maximum));
				callback(*con.context, aggregate, input);
			};

			REQUIRE(aggregate.CanThrow());
			set_range(-10, 20);
			REQUIRE_FALSE(aggregate.CanThrow());

			rows.has_max_cardinality = false;
			callback(*con.context, aggregate, input);
			REQUIRE(aggregate.CanThrow());
			rows.has_max_cardinality = true;

			// Decimal SUM has a narrower final result than AVG's HUGEINT accumulator.
			const auto large_value = Hugeint::POWERS_OF_TEN[37] * hugeint_t(6);
			for (const auto &value : {large_value, -large_value}) {
				set_range(value, value);
				const bool decimal_sum = string(type_name) == "DECIMAL(38,2)" && string(function_name) == "sum";
				REQUIRE(aggregate.CanThrow() == decimal_sum);
			}

			const auto overflowing_value = Hugeint::POWERS_OF_TEN[37] * hugeint_t(9);
			set_range(overflowing_value, overflowing_value);
			REQUIRE(aggregate.CanThrow());
			set_range(-overflowing_value, -overflowing_value);
			REQUIRE(aggregate.CanThrow());

			set_range(1, 2);
			REQUIRE_FALSE(aggregate.CanThrow());
			child_stats[0] = BaseStatistics::CreateUnknown(child_stats[0].GetType());
			callback(*con.context, aggregate, input);
			REQUIRE(aggregate.CanThrow());
		}
		con.Rollback();
	}
}
