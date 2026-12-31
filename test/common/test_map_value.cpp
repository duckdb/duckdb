// Value::MAP over entries checks the keys as given, and the cast keys if a key has another type than the key type.
// This is a C++ test because it needs keys and values that do not have the types of the MAP, and the order in
// which Value::MAP reports their errors. SQL reaches Value::MAP only with keys and values that already have them.

#include "catch.hpp"
#include "duckdb/common/types/value.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

static Value MapEntry(Value key, Value value) {
	return Value::STRUCT({{"key", std::move(key)}, {"value", std::move(value)}});
}

//! Value::MAP over the entries of a map from the key type to the value type
static Value MapOfEntries(const LogicalType &key_type, const LogicalType &value_type, duckdb::vector<Value> entries) {
	auto entry_type = LogicalType::STRUCT({{"key", key_type}, {"value", value_type}});
	return Value::MAP(entry_type, std::move(entries));
}

//! Value::MAP over entries of an INTEGER to VARCHAR map
static Value IntegerKeyMap(duckdb::vector<Value> entries) {
	return MapOfEntries(LogicalType::INTEGER, LogicalType::VARCHAR, std::move(entries));
}

//! Value::MAP over entries of an INTEGER to INTEGER map
static Value IntegerValueMap(duckdb::vector<Value> entries) {
	return MapOfEntries(LogicalType::INTEGER, LogicalType::INTEGER, std::move(entries));
}

//! Matches an Invalid Input error with exactly this message
static ExceptionMatcher<Catch::Matchers::StdString::EqualsMatcher> MapError(const char *message) {
	return ExceptionMatches(ExceptionType::INVALID_INPUT, Catch::Equals(message));
}

static const char *const NULL_KEY = "Map keys can not be NULL.";
static const char *const DUPLICATE_KEY = "Map keys must be unique.";
static const char *const FAILED_CAST = "Failed to cast value: Could not convert string 'abc' to INT32";

TEST_CASE("Value::MAP over entries checks keys of the key type", "[value]") {
	auto map = IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(2), Value("b"))});
	REQUIRE(map.type() == LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR));
	REQUIRE(map.ToString() == "{1=a, 2=b}");

	// the first NULL or duplicate key of the list is reported
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(1), Value("b"))}),
	    std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value(LogicalType::INTEGER), Value("b")),
	                   MapEntry(Value::INTEGER(1), Value("c"))}),
	    std::exception, MapError(NULL_KEY));
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(1), Value("b")),
	                   MapEntry(Value(LogicalType::INTEGER), Value("c"))}),
	    std::exception, MapError(DUPLICATE_KEY));
}

TEST_CASE("Value::MAP over entries checks the cast keys if a key has another type", "[value]") {
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value("2"), Value("b"))}).ToString() ==
	        "{1=a, 2=b}");

	// distinct keys that are equal after the cast
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value::DOUBLE(1.2), Value("a")), MapEntry(Value::DOUBLE(1.4), Value("b"))}),
	    std::exception, MapError(DUPLICATE_KEY));
	// a cast key equal to a key of the key type, in front of it and behind it
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value("1"), Value("b"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value("1"), Value("a")), MapEntry(Value::INTEGER(1), Value("b"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
	// the keys to cast are the first or the last of the list
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value::DOUBLE(1.2), Value("a")), MapEntry(Value::DOUBLE(1.4), Value("b")),
	                   MapEntry(Value::INTEGER(2), Value("c"))}),
	    std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value::INTEGER(2), Value("a")), MapEntry(Value::DOUBLE(1.2), Value("b")),
	                   MapEntry(Value::DOUBLE(1.4), Value("c"))}),
	    std::exception, MapError(DUPLICATE_KEY));
	// the first key of another type is the third, so two keys are entered into the set before it
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")),
	                                      MapEntry(Value::INTEGER(2), Value("b")), MapEntry(Value("2"), Value("c"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")),
	                                      MapEntry(Value::INTEGER(2), Value("b")), MapEntry(Value("1"), Value("c"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
	REQUIRE(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")), MapEntry(Value::INTEGER(2), Value("b")),
	                       MapEntry(Value("3"), Value("c"))})
	            .ToString() == "{1=a, 2=b, 3=c}");

	// the key type is compared as a whole: 1.04 and 1.01 as DECIMAL(4,2) are both 1.0 as DECIMAL(4,1)
	REQUIRE_THROWS_MATCHES(MapOfEntries(LogicalType::DECIMAL(4, 1), LogicalType::VARCHAR,
	                                    {MapEntry(Value::DECIMAL(int16_t(104), 4, 2), Value("a")),
	                                     MapEntry(Value::DECIMAL(int16_t(101), 4, 2), Value("b"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
}

TEST_CASE("Value::MAP over entries checks the keys as given before it casts", "[value]") {
	// a key and a value that fail to cast
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value("abc"), Value("a"))}), std::exception, MapError(FAILED_CAST));
	REQUIRE_THROWS_MATCHES(IntegerValueMap({MapEntry(Value::INTEGER(1), Value("abc"))}), std::exception,
	                       MapError(FAILED_CAST));

	// a NULL or duplicate key behind them is reported first
	REQUIRE_THROWS_MATCHES(
	    IntegerKeyMap({MapEntry(Value("abc"), Value("a")), MapEntry(Value(LogicalType::VARCHAR), Value("b"))}),
	    std::exception, MapError(NULL_KEY));
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value("1"), Value("a")), MapEntry(Value("abc"), Value("b")),
	                                      MapEntry(Value("1"), Value("c"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(
	    IntegerValueMap({MapEntry(Value::INTEGER(1), Value("abc")), MapEntry(Value(LogicalType::INTEGER), Value("2"))}),
	    std::exception, MapError(NULL_KEY));
	REQUIRE_THROWS_MATCHES(
	    IntegerValueMap({MapEntry(Value::INTEGER(1), Value("abc")), MapEntry(Value::INTEGER(1), Value("2"))}),
	    std::exception, MapError(DUPLICATE_KEY));

	// keys that collide only after the cast are found entry by entry, behind the value of the first entry
	REQUIRE_THROWS_MATCHES(
	    IntegerValueMap({MapEntry(Value::DOUBLE(1.2), Value("abc")), MapEntry(Value::DOUBLE(1.4), Value("2"))}),
	    std::exception, MapError(FAILED_CAST));
	REQUIRE_THROWS_MATCHES(
	    IntegerValueMap({MapEntry(Value::DOUBLE(1.2), Value("1")), MapEntry(Value::DOUBLE(1.4), Value("abc"))}),
	    std::exception, MapError(DUPLICATE_KEY));
}

TEST_CASE("Value::MAP over keys and values checks the cast keys", "[value]") {
	auto map_of = [](duckdb::vector<Value> keys) {
		duckdb::vector<Value> values(keys.size(), Value("v"));
		return Value::MAP(LogicalType::INTEGER, LogicalType::VARCHAR, std::move(keys), std::move(values));
	};
	REQUIRE_THROWS_MATCHES(map_of({Value::INTEGER(1), Value::INTEGER(1)}), std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(map_of({Value::INTEGER(1), Value(LogicalType::INTEGER)}), std::exception,
	                       MapError(NULL_KEY));
	// this overload does not look at the keys behind a key that fails to cast
	REQUIRE_THROWS_MATCHES(map_of({Value("abc"), Value(LogicalType::VARCHAR)}), std::exception, MapError(FAILED_CAST));
}
