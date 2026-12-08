// Value::MAP over entries checks the keys as given, and the cast keys if a key has another type than the key type.
// This is a C++ test because it needs keys and values that do not have the types of the MAP, and the order in
// which Value::MAP reports their errors. SQL reaches Value::MAP only with keys and values that already have them.

#include "catch.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/value.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

static Value MapEntry(Value key, Value value) {
	return Value::STRUCT({{"key", std::move(key)}, {"value", std::move(value)}});
}

static string MapErrorString(std::exception &ex) {
	ErrorData error(ex);
	return Exception::ExceptionTypeToString(error.Type()) + ": " + error.RawMessage();
}

//! The error of Value::MAP over the entries as "<exception type>: <message>", or the MAP as a string
static string MapOfEntries(const LogicalType &key_type, const LogicalType &value_type, duckdb::vector<Value> entries) {
	try {
		auto entry_type = LogicalType::STRUCT({{"key", key_type}, {"value", value_type}});
		return Value::MAP(entry_type, std::move(entries)).ToString();
	} catch (std::exception &ex) {
		return MapErrorString(ex);
	}
}

//! Value::MAP over entries of an INTEGER to VARCHAR map
static string IntegerKeyMap(duckdb::vector<Value> entries) {
	return MapOfEntries(LogicalType::INTEGER, LogicalType::VARCHAR, std::move(entries));
}

//! Value::MAP over entries of an INTEGER to INTEGER map
static string IntegerValueMap(duckdb::vector<Value> entries) {
	return MapOfEntries(LogicalType::INTEGER, LogicalType::INTEGER, std::move(entries));
}

static const char *const NULL_KEY = "Invalid Input: Map keys can not be NULL.";
static const char *const DUPLICATE_KEY = "Invalid Input: Map keys must be unique.";
static const char *const FAILED_CAST = "Invalid Input: Failed to cast value: Could not convert string 'abc' to INT32";

TEST_CASE("Value::MAP over entries checks keys of the key type", "[value]") {
	auto entry_type = LogicalType::STRUCT({{"key", LogicalType::INTEGER}, {"value", LogicalType::VARCHAR}});
	auto map =
	    Value::MAP(entry_type, {MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(2), Value("b"))});
	REQUIRE(map.type() == LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR));
	REQUIRE(map.ToString() == "{1=a, 2=b}");

	// the first NULL or duplicate key of the list is reported
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(1), Value("b"))}) ==
	        DUPLICATE_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value(LogicalType::INTEGER), Value("b")),
	                       MapEntry(Value::INTEGER(1), Value("c"))}) == NULL_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(1), Value("b")),
	                       MapEntry(Value(LogicalType::INTEGER), Value("c"))}) == DUPLICATE_KEY);
}

TEST_CASE("Value::MAP over entries checks the cast keys if a key has another type", "[value]") {
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value("2"), Value("b"))}) == "{1=a, 2=b}");

	// distinct keys that are equal after the cast
	REQUIRE(IntegerKeyMap({MapEntry(Value::DOUBLE(1.2), Value("a")), MapEntry(Value::DOUBLE(1.4), Value("b"))}) ==
	        DUPLICATE_KEY);
	// a cast key equal to a key of the key type, in front of it and behind it
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value("1"), Value("b"))}) ==
	        DUPLICATE_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value("1"), Value("a")), MapEntry(Value::INTEGER(1), Value("b"))}) ==
	        DUPLICATE_KEY);
	// the keys to cast are the first or the last of the list
	REQUIRE(IntegerKeyMap({MapEntry(Value::DOUBLE(1.2), Value("a")), MapEntry(Value::DOUBLE(1.4), Value("b")),
	                       MapEntry(Value::INTEGER(2), Value("c"))}) == DUPLICATE_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(2), Value("a")), MapEntry(Value::DOUBLE(1.2), Value("b")),
	                       MapEntry(Value::DOUBLE(1.4), Value("c"))}) == DUPLICATE_KEY);
	// the first key of another type is the third, so two keys are entered into the set before it
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(2), Value("b")),
	                       MapEntry(Value("2"), Value("c"))}) == DUPLICATE_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(2), Value("b")),
	                       MapEntry(Value("1"), Value("c"))}) == DUPLICATE_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(2), Value("b")),
	                       MapEntry(Value("3"), Value("c"))}) == "{1=a, 2=b, 3=c}");

	// the key type is compared as a whole: 1.04 and 1.01 as DECIMAL(4,2) are both 1.0 as DECIMAL(4,1)
	REQUIRE(MapOfEntries(LogicalType::DECIMAL(4, 1), LogicalType::VARCHAR,
	                     {MapEntry(Value::DECIMAL(int16_t(104), 4, 2), Value("a")),
	                      MapEntry(Value::DECIMAL(int16_t(101), 4, 2), Value("b"))}) == DUPLICATE_KEY);
}

TEST_CASE("Value::MAP over entries checks the keys as given before it casts", "[value]") {
	// a key and a value that fail to cast
	REQUIRE(IntegerKeyMap({MapEntry(Value("abc"), Value("a"))}) == FAILED_CAST);
	REQUIRE(IntegerValueMap({MapEntry(Value::INTEGER(1), Value("abc"))}) == FAILED_CAST);

	// a NULL or duplicate key behind them is reported first
	REQUIRE(IntegerKeyMap({MapEntry(Value("abc"), Value("a")), MapEntry(Value(LogicalType::VARCHAR), Value("b"))}) ==
	        NULL_KEY);
	REQUIRE(IntegerKeyMap({MapEntry(Value("1"), Value("a")), MapEntry(Value("abc"), Value("b")),
	                       MapEntry(Value("1"), Value("c"))}) == DUPLICATE_KEY);
	REQUIRE(IntegerValueMap({MapEntry(Value::INTEGER(1), Value("abc")),
	                         MapEntry(Value(LogicalType::INTEGER), Value("2"))}) == NULL_KEY);
	REQUIRE(IntegerValueMap({MapEntry(Value::INTEGER(1), Value("abc")), MapEntry(Value::INTEGER(1), Value("2"))}) ==
	        DUPLICATE_KEY);

	// keys that collide only after the cast are found entry by entry, behind the value of the first entry
	REQUIRE(IntegerValueMap({MapEntry(Value::DOUBLE(1.2), Value("abc")), MapEntry(Value::DOUBLE(1.4), Value("2"))}) ==
	        FAILED_CAST);
	REQUIRE(IntegerValueMap({MapEntry(Value::DOUBLE(1.2), Value("1")), MapEntry(Value::DOUBLE(1.4), Value("abc"))}) ==
	        DUPLICATE_KEY);
}

TEST_CASE("Value::MAP over keys and values checks the cast keys", "[value]") {
	auto map_of = [](duckdb::vector<Value> keys) {
		duckdb::vector<Value> values(keys.size(), Value("v"));
		try {
			return Value::MAP(LogicalType::INTEGER, LogicalType::VARCHAR, std::move(keys), std::move(values))
			    .ToString();
		} catch (std::exception &ex) {
			return MapErrorString(ex);
		}
	};
	REQUIRE(map_of({Value::INTEGER(1), Value::INTEGER(1)}) == DUPLICATE_KEY);
	REQUIRE(map_of({Value::INTEGER(1), Value(LogicalType::INTEGER)}) == NULL_KEY);
	// this overload does not look at the keys behind a key that fails to cast
	REQUIRE(map_of({Value("abc"), Value(LogicalType::VARCHAR)}) == FAILED_CAST);
}
