#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/optimizer/column_lifetime_analyzer.hpp"
#include "duckdb/optimizer/common_subplan_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

static optional_ptr<LogicalOperator> FindCommonSubplanOperator(LogicalOperator &op, LogicalOperatorType type) {
	if (op.type == type) {
		return op;
	}
	for (auto &child : op.children) {
		auto result = FindCommonSubplanOperator(*child, type);
		if (result) {
			return result;
		}
	}
	return nullptr;
}

static void ClearCommonSubplanProjectionMaps(LogicalOperator &op) {
	for (idx_t i = 0; i < op.children.size(); i++) {
		auto projection_map = LogicalOperatorVisitor::GetProjectionMap(op, i);
		if (projection_map) {
			projection_map->clear();
		}
		ClearCommonSubplanProjectionMaps(*op.children[i]);
	}
}

TEST_CASE("Common subplan consumers retain column pruning", "[optimizer][common_subplan]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE f AS SELECT i::BIGINT k, (i+1)::BIGINT v FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE d AS SELECT i::BIGINT k FROM range(10) t(i)"));
	const string query = R"(
		SELECT sum(a.v+b.v)
		FROM (SELECT f.k, f.v FROM f JOIN d USING (k)) a
		JOIN (SELECT f.k, f.v FROM f JOIN d USING (k)) b ON a.k=b.k
	)";
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetRows().GetValue(0, 0) == Value::HUGEINT(110));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery(query);
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	Optimizer optimizer(*planner.binder, *con.context);
	auto plan = optimizer.Optimize(std::move(planner.plan));
	auto cte = FindCommonSubplanOperator(*plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE);
	REQUIRE(cte);
	auto join = FindCommonSubplanOperator(*cte->children[1], LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
	REQUIRE(join);
	REQUIRE(join->GetColumnBindings().size() == 2);

	// Statistics can remove expressions and require the final column-lifetime pass to rebuild the maps.
	ClearCommonSubplanProjectionMaps(*plan);
	ColumnLifetimeAnalyzer column_lifetime(optimizer, *plan, true);
	column_lifetime.VisitOperator(*plan);
	REQUIRE(join->GetColumnBindings().size() == 2);
	con.Rollback();
}

static void CollectCommonSubplanScans(LogicalOperator &op, vector<reference<LogicalGet>> &scans) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		scans.emplace_back(op.Cast<LogicalGet>());
	}
	for (auto &child : op.children) {
		CollectCommonSubplanScans(*child, scans);
	}
}

TEST_CASE("Common subplan signatures ignore private optional predicate metadata", "[optimizer][common_subplan]") {
	const string mode = GENERATE("unary", "mapped", "adaptive");
	const bool equal_predicates = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE signature_inputs(a INTEGER, b INTEGER)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT lhs.s, rhs.s "
	                  "FROM (SELECT sum(a+b) s FROM signature_inputs) lhs "
	                  "CROSS JOIN (SELECT sum(a+b) s FROM signature_inputs) rhs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	vector<reference<LogicalGet>> scans;
	CollectCommonSubplanScans(*planner.plan, scans);
	REQUIRE(scans.size() == 2);
	struct Metadata {
		reference<const Expression> expression;
		Identifier alias;
		QueryLocation location;
		optional_idx input;
	};
	vector<Metadata> metadata;
	vector<cow_ptr<FunctionData>> original_bindings;
	for (idx_t i = 0; i < scans.size(); i++) {
		auto &get = scans[i].get();
		auto a = get.TryGetProjectionIndex(0);
		auto b = get.TryGetProjectionIndex(1);
		REQUIRE(a.IsValid());
		REQUIRE(b.IsValid());
		const bool different = !equal_predicates && i == 1;
		unique_ptr<Expression> right;
		auto comparison = ExpressionType::COMPARE_GREATERTHAN;
		if (mode == "mapped") {
			right = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL);
			comparison = different ? ExpressionType::COMPARE_LESSTHANOREQUALTO : ExpressionType::COMPARE_LESSTHAN;
		} else {
			right = make_uniq<BoundConstantExpression>(Value::INTEGER(different ? 2 : 1));
		}
		auto predicate = BoundComparisonExpression::Create(
		    comparison, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), std::move(right));
		ExpressionIterator::EnumerateExpression(predicate, [&](Expression &expression) {
			expression.SetAlias(i == 0 ? "first" : "second");
			expression.SetQueryLocation(QueryLocation(20 + i * 100, 7 + i));
		});
		unique_ptr<ExpressionFilter> filter;
		if (mode == "mapped") {
			filter = ExpressionFilter::CreateOptionalFilter(std::move(predicate), vector<ProjectionIndex> {b, a});
		} else {
			auto expression =
			    mode == "adaptive"
			        ? CreateSelectivityOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER, 0.5f, 6)
			        : CreateOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER);
			filter = make_uniq<ExpressionFilter>(std::move(expression), vector<ProjectionIndex> {b});
		}
		auto &function = filter->expr->Cast<BoundFunctionExpression>();
		auto &data = function.BindInfoMutable().write();
		auto &private_predicate = mode == "adaptive"
		                              ? data.Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr
		                              : data.Cast<OptionalFilterFunctionData>().child_filter_expr;
		ExpressionIterator::EnumerateExpression(private_predicate, [&](Expression &expression) {
			auto input = expression.GetExpressionClass() == ExpressionClass::BOUND_REF
			                 ? optional_idx(expression.Cast<BoundReferenceExpression>().Index())
			                 : optional_idx();
			metadata.push_back({expression, expression.GetAlias(), expression.GetQueryLocation(), input});
		});
		original_bindings.push_back(function.BindInfo());
		get.table_filters.PushFilter(std::move(filter));
	}
	planner.plan->ResolveOperatorTypes();
	Optimizer optimizer(*planner.binder, *con.context);
	CommonSubplanOptimizer common_subplan(optimizer);
	auto plan = common_subplan.Optimize(std::move(planner.plan));
	REQUIRE(bool(FindCommonSubplanOperator(*plan, LogicalOperatorType::LOGICAL_MATERIALIZED_CTE)) == equal_predicates);
	for (auto &entry : metadata) {
		REQUIRE(entry.expression.get().GetAlias() == entry.alias);
		REQUIRE(entry.expression.get().GetQueryLocation() == entry.location);
		if (entry.input.IsValid()) {
			REQUIRE(entry.expression.get().Cast<BoundReferenceExpression>().Index() == entry.input.GetIndex());
		}
	}
	scans.clear();
	CollectCommonSubplanScans(*plan, scans);
	REQUIRE(scans.size() == (equal_predicates ? 1 : 2));
	for (auto &scan : scans) {
		auto entries = scan.get().table_filters.GetFilters();
		REQUIRE(entries.size() == 1);
		const auto &function = entries[0]->Cast<ExpressionFilter>().expr->Cast<BoundFunctionExpression>();
		REQUIRE((function.BindInfo().shares_with(original_bindings[0]) ||
		         function.BindInfo().shares_with(original_bindings[1])));
	}
	con.Rollback();
}
