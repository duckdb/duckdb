#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/planner.hpp"

using namespace duckdb;

TEST_CASE("Inner join pushdown preserves projected columns when the join disappears", "[optimizer][filter_pushdown]") {
	string predicate;
	SECTION("One-sided predicate pushed below a cross product") {
		predicate = "l.i > 0";
	}
	SECTION("IN predicate deferred above a cross product") {
		predicate = "(l.i + r.i) IN (0, 2, 4, 6, 8, 10, 12, 14)";
	}

	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT l.i, l.s, r.i, " + predicate +
	                  " FROM (VALUES (1, 'left'), (0, 'rejected')) l(i,s) CROSS JOIN (VALUES (3)) r(i)");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &project = *planner.plan;
	REQUIRE(project.type == LogicalOperatorType::LOGICAL_PROJECTION);
	REQUIRE(project.children[0]->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
	auto join = make_uniq<LogicalAnyJoin>(JoinType::INNER);
	join->condition = std::move(project.expressions[3]);
	join->children = std::move(project.children[0]->children);
	join->left_projection_map = {ProjectionIndex(1), ProjectionIndex(0)};
	join->ResolveOperatorTypes();
	const auto bindings = join->GetColumnBindings();
	const auto types = join->types;

	Optimizer optimizer(*planner.binder, *con.context);
	FilterPushdown pushdown(optimizer);
	auto rewritten = pushdown.Rewrite(std::move(join));
	rewritten->ResolveOperatorTypes();
	CAPTURE(rewritten->GetName(), LogicalOperator::ColumnBindingsToString(rewritten->GetColumnBindings()),
	        LogicalOperator::ColumnBindingsToString(bindings));
	CHECK(rewritten->GetColumnBindings() == bindings);
	REQUIRE(rewritten->types == types);
	con.Query("SET enable_optimizer = false")->ThrowIfError();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(rewritten)));
	result->ThrowIfError();
	REQUIRE(result->RowCount() == 1);
	auto row = result->Fetch();
	REQUIRE(row->GetValue(0, 0) == Value("left"));
	REQUIRE(row->GetValue(1, 0) == Value::INTEGER(1));
	REQUIRE(row->GetValue(2, 0) == Value::INTEGER(3));
}

TEST_CASE("Pushdown partitions outer predicates at a fallible filter", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	con.Query("CREATE TABLE input (k INTEGER, s VARCHAR, t VARCHAR)")->ThrowIfError();
	con.Query("INSERT INTO input VALUES (2, '7', '8')")->ThrowIfError();
	bool volatile_inner = false;
	SECTION("The safe outer predicate can prevent an inner cast error") {
		con.Query("INSERT INTO input VALUES (1, 'bad', 'bad'), (2, '0', 'bad')")->ThrowIfError();
	}
	SECTION("The throwing outer predicate stays above the inner filter") {
		con.Query("INSERT INTO input VALUES (2, '0', 'bad')")->ThrowIfError();
	}
	SECTION("The volatile inner predicate evaluates rows the safe outer predicate rejects") {
		con.Query("CREATE SEQUENCE filter_count")->ThrowIfError();
		con.Query("INSERT INTO input VALUES (1, '7', '8')")->ThrowIfError();
		volatile_inner = true;
	}
	con.BeginTransaction();
	Parser parser(*con.context);
	string select = "SELECT k, CAST(s AS INTEGER) > 1, k = 2, CAST(t AS INTEGER) > 1";
	if (volatile_inner) {
		select += ", nextval('filter_count') > 0";
	}
	parser.ParseQuery(select + " FROM input");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &project = *planner.plan;
	REQUIRE(project.type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto inner = make_uniq<LogicalFilter>(std::move(project.expressions[1]));
	if (volatile_inner) {
		inner->expressions.push_back(std::move(project.expressions[4]));
	}
	inner->children.push_back(std::move(project.children[0]));
	auto outer = make_uniq<LogicalFilter>();
	outer->expressions.push_back(std::move(project.expressions[2]));
	outer->expressions.push_back(std::move(project.expressions[3]));
	outer->children.push_back(std::move(inner));
	project.children[0] = std::move(outer);
	project.expressions.resize(1);

	Optimizer optimizer(*planner.binder, *con.context);
	FilterPushdown pushdown(optimizer);
	auto rewritten = pushdown.Rewrite(std::move(planner.plan));
	rewritten->ResolveOperatorTypes();
	con.Query("SET enable_optimizer = false")->ThrowIfError();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(rewritten)));
	result->ThrowIfError();
	REQUIRE(result->RowCount() == 1);
	auto row = result->Fetch();
	REQUIRE(row->GetValue(0, 0) == Value::INTEGER(2));
	if (volatile_inner) {
		auto sequence = con.Query("SELECT currval('filter_count')");
		sequence->ThrowIfError();
		REQUIRE(sequence->Fetch()->GetValue(0, 0) == Value::BIGINT(2));
	}
}

TEST_CASE("DELIM MARK preserves volatile predicate calls", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	Settings::Set<DelimJoinAsCteSetting>(*con.context, SetScope::SESSION, Value::BOOLEAN(false));
	con.Query("CREATE SEQUENCE calls")->ThrowIfError();
	con.Query("CREATE TABLE probe(k INTEGER); INSERT INTO probe VALUES (1), (2), (3)")->ThrowIfError();
	con.Query("CREATE TABLE matches(k INTEGER); INSERT INTO matches VALUES (2)")->ThrowIfError();
	auto result = con.Query("SELECT count(*) FROM probe WHERE nextval('calls') > 0 AND "
	                        "EXISTS (SELECT 1 FROM matches WHERE matches.k = probe.k)");
	result->ThrowIfError();
	REQUIRE(result->Fetch()->GetValue(0, 0) == Value::BIGINT(1));
	auto calls = con.Query("SELECT currval('calls')");
	calls->ThrowIfError();
	REQUIRE(calls->Fetch()->GetValue(0, 0) == Value::BIGINT(3));
}
