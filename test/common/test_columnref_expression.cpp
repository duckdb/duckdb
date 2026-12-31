#include "catch.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"

using namespace duckdb;

TEST_CASE("Column references own their supplied name vector", "[parse_expression]") {
	duckdb::vector<Identifier> names {"catalog", "schema", "table", "column"};

	SECTION("Moving transfers the backing storage") {
		const auto original_storage = names.data();
		ColumnRefExpression expression(std::move(names));

		REQUIRE(expression.ColumnNames().data() == original_storage);
		REQUIRE(expression.ColumnNames().size() == 4);
		REQUIRE(expression.ColumnNames()[0].GetIdentifierName() == "catalog");
		REQUIRE(expression.ColumnNames()[1].GetIdentifierName() == "schema");
		REQUIRE(expression.ColumnNames()[2].GetIdentifierName() == "table");
		REQUIRE(expression.GetColumnName().GetIdentifierName() == "column");
	}

	SECTION("Passing an lvalue preserves an independent copy") {
		ColumnRefExpression expression(names);

		REQUIRE(expression.ColumnNames().data() != names.data());
		REQUIRE(expression.ColumnNames() == names);
		names.back() = Identifier("other_column");
		REQUIRE(expression.GetColumnName().GetIdentifierName() == "column");
		REQUIRE(names.back().GetIdentifierName() == "other_column");
	}
}
