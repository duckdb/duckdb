#include "catch.hpp"
#include "duckdb/planner/table_binding.hpp"
#include "test_exception_matcher.hpp"

using namespace duckdb;

TEST_CASE("Bindings own their supplied column metadata", "[binding]") {
	duckdb::vector<LogicalType> types {LogicalType::INTEGER, LogicalType::VARCHAR};
	duckdb::vector<Identifier> names {"Number", "Text"};

	SECTION("Moving transfers the backing storage") {
		const auto original_types = types.data();
		const auto original_names = names.data();
		Binding binding(BindingType::BASE, BindingAlias("t"), std::move(types), std::move(names), TableIndex(1));

		REQUIRE(binding.GetColumnTypes().data() == original_types);
		REQUIRE(binding.GetColumnNames().data() == original_names);
		REQUIRE(binding.GetColumnCount() == 2);
		REQUIRE(binding.GetColumnTypes()[1] == LogicalType::VARCHAR);
		REQUIRE(binding.GetColumnNames()[0].GetIdentifierName() == "Number");
		REQUIRE(binding.GetBindingIndex("number") == 0);
		REQUIRE(binding.GetBindingIndex("TEXT") == 1);
	}

	SECTION("Passing lvalues preserves independent copies") {
		Binding binding(BindingType::BASE, BindingAlias("t"), types, names, TableIndex(1));

		REQUIRE(binding.GetColumnTypes().data() != types.data());
		REQUIRE(binding.GetColumnNames().data() != names.data());
		types[0] = LogicalType::BIGINT;
		names[0] = Identifier("Changed");
		REQUIRE(binding.GetColumnTypes()[0] == LogicalType::INTEGER);
		REQUIRE(binding.GetColumnNames()[0].GetIdentifierName() == "Number");
		REQUIRE(binding.GetBindingIndex("number") == 0);
		REQUIRE_FALSE(binding.HasMatchingBinding("Changed"));
	}

	SECTION("Duplicate names remain case-insensitive errors") {
		names[1] = Identifier("NUMBER");
		REQUIRE_THROWS_MATCHES(
		    Binding(BindingType::BASE, BindingAlias("t"), std::move(types), std::move(names), TableIndex(1)),
		    std::exception,
		    ExceptionMatches(ExceptionType::BINDER, Catch::Matchers::Contains("duplicate column name")));
	}
}
