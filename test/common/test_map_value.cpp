// Value::MAP checks the keys for NULLs and duplicates, and refuses keys and values that do not have the types of the
// MAP. This is a C++ test because it needs keys and values of other types and the order in which Value::MAP reports
// its errors. SQL reaches Value::MAP only with keys and values that already have the types of the MAP.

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

#ifndef DUCKDB_CRASH_ON_ASSERT
//! Value::MAP over entries of an INTEGER to INTEGER map
static Value IntegerValueMap(duckdb::vector<Value> entries) {
	return MapOfEntries(LogicalType::INTEGER, LogicalType::INTEGER, std::move(entries));
}
#endif

//! Matches an Invalid Input error with exactly this message
static ExceptionMatcher<Catch::Matchers::StdString::EqualsMatcher> MapError(const char *message) {
	return ExceptionMatches(ExceptionType::INVALID_INPUT, Catch::Equals(message));
}

#ifndef DUCKDB_CRASH_ON_ASSERT
//! Matches the internal error of a key or value that does not have the type of the MAP
static ExceptionMatcher<Catch::Matchers::StdString::ContainsMatcher> WrongType() {
	return ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("expected"));
}
#endif

static const char *const NULL_KEY = "Map keys can not be NULL.";
static const char *const DUPLICATE_KEY = "Map keys must be unique.";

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

TEST_CASE("Value::MAP refuses keys and values of another type", "[value]") {
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value("1"), Value("a"))}), std::exception, WrongType());
	REQUIRE_THROWS_MATCHES(IntegerValueMap({MapEntry(Value::INTEGER(1), Value("2"))}), std::exception, WrongType());
#endif
	// a NULL or duplicate key is reported before the type of a key
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value::INTEGER(1), Value("a")),
	                                      MapEntry(Value::INTEGER(1), Value("b")), MapEntry(Value("3"), Value("c"))}),
	                       std::exception, MapError(DUPLICATE_KEY));
}

TEST_CASE("Value::MAP over keys and values checks the keys", "[value]") {
	auto map_of = [](duckdb::vector<Value> keys) {
		duckdb::vector<Value> values(keys.size(), Value("v"));
		return Value::MAP(LogicalType::INTEGER, LogicalType::VARCHAR, std::move(keys), std::move(values));
	};
	REQUIRE(map_of({Value::INTEGER(1), Value::INTEGER(2)}).ToString() == "{1=v, 2=v}");
	REQUIRE_THROWS_MATCHES(map_of({Value::INTEGER(1), Value::INTEGER(1)}), std::exception, MapError(DUPLICATE_KEY));
	REQUIRE_THROWS_MATCHES(map_of({Value::INTEGER(1), Value(LogicalType::INTEGER)}), std::exception,
	                       MapError(NULL_KEY));
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(map_of({Value("1")}), std::exception, WrongType());
#endif
}

#ifndef DUCKDB_CRASH_ON_ASSERT
//! Matches an internal error that contains this message
static ExceptionMatcher<Catch::Matchers::StdString::ContainsMatcher> InternalError(const char *message) {
	return ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains(message));
}
#endif

TEST_CASE("Value::MAP accepts key and value types borrowed from the keys and values", "[value]") {
	duckdb::vector<Value> keys {Value::DECIMAL(int16_t(10), 4, 1), Value::DECIMAL(int16_t(20), 4, 1)};
	duckdb::vector<Value> values {Value::DECIMAL(int16_t(30), 4, 2), Value::DECIMAL(int16_t(40), 4, 2)};
	auto &key_type = keys[0].type();
	auto &value_type = values[0].type();
	auto map = Value::MAP(key_type, value_type, std::move(keys), std::move(values));
	REQUIRE(map.type().ToString() == "MAP(DECIMAL(4,1), DECIMAL(4,2))");
	REQUIRE(map.ToString() == "{1.0=0.30, 2.0=0.40}");
}

TEST_CASE("Value::MAP names the key or value of another type", "[value]") {
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(IntegerKeyMap({MapEntry(Value("1"), Value("a"))}), std::exception,
	                       InternalError("Value::MAP key has type VARCHAR, expected INTEGER"));
	REQUIRE_THROWS_MATCHES(Value::MAP(LogicalType::BIGINT, LogicalType::VARCHAR, {Value::INTEGER(1)}, {Value("a")}),
	                       std::exception, InternalError("Value::MAP key has type INTEGER, expected BIGINT"));
	REQUIRE_THROWS_MATCHES(
	    Value::MAP(LogicalType::INTEGER, LogicalType::BIGINT, {Value::INTEGER(1)}, {Value::INTEGER(2)}), std::exception,
	    InternalError("Value::MAP value has type INTEGER, expected BIGINT"));
#endif
}

TEST_CASE("Value::STRUCT, LIST and ARRAY refuse children of another type", "[value]") {
	auto struct_type = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}});
	REQUIRE(Value::STRUCT(struct_type, {Value::INTEGER(1), Value("x")}).type() == struct_type);
	REQUIRE(Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value(LogicalType::INTEGER)}).ToString() ==
	        "[1, NULL]");
	REQUIRE(Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(1), Value::INTEGER(2)}).ToString() == "[1, 2]");
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(Value::STRUCT(struct_type, {Value::BIGINT(1), Value("x")}), std::exception,
	                       InternalError("Value::STRUCT child 0 has type BIGINT, expected INTEGER"));
	REQUIRE_THROWS_MATCHES(Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value("2")}), std::exception,
	                       InternalError("Value::LIST child has type VARCHAR, expected INTEGER"));
	REQUIRE_THROWS_MATCHES(Value::LIST({Value::INTEGER(1), Value::BIGINT(2)}), std::exception,
	                       InternalError("Value::LIST child has type BIGINT, expected INTEGER"));
	REQUIRE_THROWS_MATCHES(Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(1), Value::DOUBLE(2)}), std::exception,
	                       InternalError("Value::ARRAY child has type DOUBLE, expected INTEGER"));
#endif
}
