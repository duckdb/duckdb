#include "catch.hpp"
#include "duckdb/common/types/value.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// SQL cannot hand Value::MAP an entry whose key or value type differs from the key or value type of the MAP in a way
// that shows in a result: the entries it passes are read out of a MAP vector or built with the types of the MAP.
// Only a caller of the constructor separates entries that are kept from entries that are cast.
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

	// every key and value has the type of the MAP: the entries are kept, with the entry type of the MAP in place of
	// their own, which differs from it in the field names and the alias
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

	// a value of another type in the second entry: the keys and the values are cast
	auto child_type = LogicalType::STRUCT({{"key", LogicalType::INTEGER}, {"value", LogicalType::INTEGER}});
	map = Value::MAP(child_type, {Value::STRUCT({{"key", Value::INTEGER(1)}, {"value", Value::INTEGER(2)}}),
	                              Value::STRUCT({{"key", Value::INTEGER(3)}, {"value", Value("4")}})});
	REQUIRE(value_at(map, 1).type() == LogicalType::INTEGER);
	REQUIRE(value_at(map, 1) == Value::INTEGER(4));

	// a key of another type in an entry whose own type is the entry type: the key decides, not the type of the entry
	auto retyped = Value::STRUCT({{"key", Value("1")}, {"value", Value::INTEGER(2)}}).WithType(child_type);
	map = Value::MAP(child_type, {retyped});
	REQUIRE(key_at(map, 0).type() == LogicalType::INTEGER);
	REQUIRE(key_at(map, 0) == Value::INTEGER(1));
}
