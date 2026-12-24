#include "catch.hpp"
#include "duckdb/common/types/value.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// SQL only passes entries read out of a MAP vector or built with the map's types, so this calls the constructor
TEST_CASE("Value::MAP over entries keeps the entries whose key and value have its types", "[value]") {
	auto entry_at = [](const Value &map, idx_t index) {
		return MapValue::GetChildren(map)[index];
	};
	auto key_at = [&](const Value &map, idx_t index) {
		return StructValue::GetChildren(entry_at(map, index))[0];
	};
	auto value_at = [&](const Value &map, idx_t index) {
		return StructValue::GetChildren(entry_at(map, index))[1];
	};

	// entries with the map's key and value types are kept and get its entry type in place of their names and alias
	auto named_type =
	    LogicalType::STRUCT({{"k", LogicalType::INTEGER}, {"v", LogicalType::VARCHAR}}).WithAlias("entry");
	auto map = Value::MAP(named_type, {Value::STRUCT(named_type, {Value::INTEGER(1), Value("a")}),
	                                   Value::STRUCT(named_type, {Value::INTEGER(2), Value("b")})});
	REQUIRE(map.type() == LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR));
	REQUIRE(map.ToString() == "{1=a, 2=b}");
	auto &entry_type = ListType::GetChildType(map.type());
	for (idx_t i = 0; i < 2; i++) {
		REQUIRE(entry_at(map, i).type() == entry_type);
		REQUIRE(!entry_at(map, i).type().HasAlias());
	}

	auto child_type = LogicalType::STRUCT({{"key", LogicalType::INTEGER}, {"value", LogicalType::INTEGER}});
#ifndef DUCKDB_CRASH_ON_ASSERT
	// a value of another type in the second entry is refused
	REQUIRE_THROWS_WITH(
	    Value::MAP(child_type, {Value::STRUCT({{"key", Value::INTEGER(1)}, {"value", Value::INTEGER(2)}}),
	                            Value::STRUCT({{"key", Value::INTEGER(3)}, {"value", Value("4")}})}),
	    Catch::Contains("has type VARCHAR, expected INTEGER"));

	// the type of the key decides, not the type of the entry, so a VARCHAR key in a retyped entry is refused
	auto retyped = Value::STRUCT({{"key", Value("1")}, {"value", Value::INTEGER(2)}}).WithType(child_type);
	REQUIRE_THROWS_WITH(Value::MAP(child_type, {retyped}), Catch::Contains("has type VARCHAR, expected INTEGER"));
#endif

	// entries built with the map's key and value types are kept
	map = Value::MAP(child_type, {Value::STRUCT({{"key", Value::INTEGER(3)}, {"value", Value::INTEGER(4)}})});
	REQUIRE(key_at(map, 0) == Value::INTEGER(3));
	REQUIRE(value_at(map, 0) == Value::INTEGER(4));
}
