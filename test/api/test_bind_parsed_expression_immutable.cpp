#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/check_constraint.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder.hpp"

using namespace duckdb;

//! The text, alias and query location of every node of the expression
static string Describe(const ParsedExpression &expr) {
	auto location = expr.GetQueryLocation();
	auto &alias = expr.GetAlias();
	auto result = expr.ToString() + " alias=" + (alias.IsSet() ? alias.GetIdentifierName() : "unset") +
	              " location=" + to_string(location.offset) + "+" + to_string(location.length) + " [";
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { result += Describe(child) + "; "; });
	return result + "]";
}

TEST_CASE("Binding a parsed expression leaves it unchanged", "[api][binder]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO add_one(x) AS x + 1"));

	Parser parser(*con.context);
	auto expressions = parser.ParseExpressionList("add_one(41) + length('abc'.upper()) + (SELECT 42 AS answer) + "
	                                              "CASE WHEN has_error('x'::INTEGER) THEN 1 ELSE 0 END AS total");
	REQUIRE(expressions.size() == 1);
	auto &expr = *expressions[0];
	const auto original = Describe(expr);
	REQUIRE(expr.GetAlias() == "total");

	con.context->RunFunctionInTransaction([&]() {
		for (idx_t i = 0; i < 2; i++) {
			auto binder = Binder::CreateBinder(*con.context);
			ExpressionBinder expression_binder(*binder, *con.context);
			auto bound = expression_binder.Bind(expr);
			REQUIRE(bound);
			REQUIRE(Describe(expr) == original);
		}
	});
}

TEST_CASE("Binding CHECK and DEFAULT leaves the catalog entry unchanged", "[api][binder]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO add_one(x) AS x + 1"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t("
	                          "a INTEGER DEFAULT add_one(1) + 'ab'.length() "
	                          "CHECK (add_one(a) > 0 AND NOT has_error(a::VARCHAR::INTEGER)), "
	                          "b VARCHAR DEFAULT 'x'.upper() CHECK (lower(b) <> 'forbidden'), "
	                          "c AS (add_one(a) * 2))"));

	auto snapshot = [&]() {
		vector<string> result;
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(Identifier("t")));
			for (auto &column : table.GetColumns().Logical()) {
				if (column.HasDefaultValue()) {
					result.push_back(Describe(column.DefaultValue()));
				}
				if (column.Generated()) {
					result.push_back(Describe(column.GeneratedExpression()));
				}
			}
			for (auto &constraint : table.GetConstraints()) {
				if (constraint->type == ConstraintType::CHECK) {
					result.push_back(Describe(*constraint->Cast<CheckConstraint>().expression));
				}
			}
		});
		return result;
	};
	const auto original = snapshot();
	REQUIRE(original.size() == 5);

	for (idx_t i = 0; i < 2; i++) {
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t (a) VALUES (1)"));
		REQUIRE(snapshot() == original);
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t DEFAULT VALUES"));
		REQUIRE(snapshot() == original);
		REQUIRE_NO_FAIL(con.Query("UPDATE t SET a = a + 1, b = DEFAULT"));
		REQUIRE(snapshot() == original);
	}
	auto result = con.Query("SELECT count(*) FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {4}));
}
