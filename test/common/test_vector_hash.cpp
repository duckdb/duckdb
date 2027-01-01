#include "catch.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

#include <limits>

namespace duckdb {

static void CheckCombineIntoConstantHashes(const Vector &input, idx_t hashes_size, const vector<idx_t> &positions) {
	constexpr hash_t SEED = 123;
	SelectionVector sel(positions.size());
	for (idx_t i = 0; i < positions.size(); i++) {
		sel.set_index(i, positions[i]);
	}
	Vector expected(LogicalType::HASH);
	{
		auto writer = FlatVector::Writer<hash_t>(expected, hashes_size + 1);
		for (idx_t i = 0; i <= hashes_size; i++) {
			writer.WriteValue(SEED);
		}
	}
	VectorOperations::CombineHash(expected, input, sel, positions.size());

	Vector actual(Value::HASH(SEED), count_t(hashes_size));
	VectorOperations::CombineHash(actual, input, sel, positions.size());
	REQUIRE(actual.GetVectorType() == VectorType::FLAT_VECTOR);
	auto actual_hashes = FlatVector::GetData<hash_t>(actual);
	auto expected_hashes = FlatVector::GetData<hash_t>(expected);
	for (auto position : positions) {
		REQUIRE(actual_hashes[position] == expected_hashes[position]);
	}
}

TEST_CASE("Combining a nested key into constant hashes covers every selected row", "[vector_hash]") {
	if (STANDARD_VECTOR_SIZE < 4) {
		// the shapes below need vectors of at least four rows
		return;
	}
	const auto list = Value::LIST(LogicalType::INTEGER, {Value::INTEGER(5), Value(LogicalType::INTEGER)});
	const auto array = Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(5), Value::INTEGER(6)});
	child_list_t<Value> struct_values;
	struct_values.emplace_back("k", list);
	const auto struct_value = Value::STRUCT(std::move(struct_values));
	for (auto &key : {list, array, struct_value}) {
		Vector constant_input(key, count_t(3));
		Vector flat_input(key, count_t(3));
		flat_input.Flatten();
		for (auto input : {&constant_input, &flat_input}) {
			// a join drops the NULL key rows first, so the selection is not a prefix of the chunk
			CheckCombineIntoConstantHashes(*input, 2, {1, 2});
			// a constant hash vector may hold one physical slot for all of its rows
			CheckCombineIntoConstantHashes(*input, 3, {0, 2});
		}
	}
}

static hash_t VectorHashForValue(const Value &val) {
	Vector input(val, count_t(1));
	Vector result(LogicalType::HASH, 1);
	VectorOperations::Hash(input, result);
	if (result.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		return *ConstantVector::GetData<hash_t>(result);
	}
	return FlatVector::GetData<hash_t>(result)[0];
}

TEST_CASE("Value::Hash matches VectorOperations::Hash across all types", "[vector_hash]") {
	REQUIRE(Value().Hash() == 0);
	REQUIRE(Value(LogicalType::INTEGER).Hash() == 0);
	REQUIRE(Value(LogicalType::VARCHAR).Hash() == 0);
	REQUIRE(Value(LogicalType::TYPE()).Hash() == 0);
	REQUIRE(Value(LogicalType::LIST(LogicalType::INTEGER)).Hash() == 0);

	Vector enum_dict(LogicalType::VARCHAR, 2);
	{
		auto writer = FlatVector::Writer<string_t>(enum_dict, 2);
		writer.WriteValue(string_t("alpha"));
		writer.WriteValue(string_t("beta"));
	}
	auto enum_type = LogicalType::ENUM(enum_dict, 2);

	vector<Value> values;
	values.push_back(Value::BOOLEAN(false));
	values.push_back(Value::BOOLEAN(true));
	values.push_back(Value::TINYINT(0));
	values.push_back(Value::TINYINT(-1));
	values.push_back(Value::TINYINT(NumericLimits<int8_t>::Minimum()));
	values.push_back(Value::TINYINT(NumericLimits<int8_t>::Maximum()));
	values.push_back(Value::SMALLINT(0));
	values.push_back(Value::SMALLINT(-1));
	values.push_back(Value::SMALLINT(NumericLimits<int16_t>::Minimum()));
	values.push_back(Value::SMALLINT(NumericLimits<int16_t>::Maximum()));
	values.push_back(Value::INTEGER(0));
	values.push_back(Value::INTEGER(-1));
	values.push_back(Value::INTEGER(NumericLimits<int32_t>::Minimum()));
	values.push_back(Value::INTEGER(NumericLimits<int32_t>::Maximum()));
	values.push_back(Value::BIGINT(0));
	values.push_back(Value::BIGINT(-1));
	values.push_back(Value::BIGINT(NumericLimits<int64_t>::Minimum()));
	values.push_back(Value::BIGINT(NumericLimits<int64_t>::Maximum()));
	values.push_back(Value::UTINYINT(0));
	values.push_back(Value::UTINYINT(NumericLimits<uint8_t>::Maximum()));
	values.push_back(Value::USMALLINT(0));
	values.push_back(Value::USMALLINT(NumericLimits<uint16_t>::Maximum()));
	values.push_back(Value::UINTEGER(0));
	values.push_back(Value::UINTEGER(NumericLimits<uint32_t>::Maximum()));
	values.push_back(Value::UBIGINT(0));
	values.push_back(Value::UBIGINT(NumericLimits<uint64_t>::Maximum()));
	values.push_back(Value::HUGEINT(hugeint_t(-1)));
	values.push_back(Value::HUGEINT(hugeint_t(123456789LL, 987654321ULL)));
	values.push_back(Value::UHUGEINT(uhugeint_t(123456789ULL, 987654321ULL)));
	values.push_back(Value::UUID("550e8400-e29b-41d4-a716-446655440000"));
	values.push_back(Value::FLOAT(0.0f));
	values.push_back(Value::FLOAT(-0.0f));
	values.push_back(Value::FLOAT(3.5f));
	values.push_back(Value::FLOAT(std::numeric_limits<float>::infinity()));
	values.push_back(Value::FLOAT(-std::numeric_limits<float>::infinity()));
	values.push_back(Value::FLOAT(std::numeric_limits<float>::quiet_NaN()));
	values.push_back(Value::FLOAT(-std::numeric_limits<float>::quiet_NaN()));
	values.push_back(Value::DOUBLE(0.0));
	values.push_back(Value::DOUBLE(-0.0));
	values.push_back(Value::DOUBLE(-42.25));
	values.push_back(Value::DOUBLE(std::numeric_limits<double>::infinity()));
	values.push_back(Value::DOUBLE(-std::numeric_limits<double>::infinity()));
	values.push_back(Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()));
	values.push_back(Value::DOUBLE(-std::numeric_limits<double>::quiet_NaN()));
	values.push_back(Value::DECIMAL(int16_t(-123), 4, 2));
	values.push_back(Value::DECIMAL(int32_t(-123456), 9, 3));
	values.push_back(Value::DECIMAL(int64_t(-123456789012LL), 18, 4));
	values.push_back(Value::DECIMAL(hugeint_t(-123456789012LL), 38, 6));
	values.push_back(Value::DECIMAL(hugeint_t(-123456789012LL), 50, 6));
	values.push_back(Value::DATE(date_t(19000)));
	values.push_back(Value::TIME(dtime_t(12345678)));
	values.push_back(Value::TIME_NS(dtime_ns_t(12345678901LL)));
	values.push_back(Value::TIMETZ(dtime_tz_t(dtime_t(12345678), 3600)));
	values.push_back(Value::TIMESTAMP(timestamp_t(1700000000000000LL)));
	values.push_back(Value::TIMESTAMPSEC(timestamp_sec_t(1700000000LL)));
	values.push_back(Value::TIMESTAMPMS(timestamp_ms_t(1700000000000LL)));
	values.push_back(Value::TIMESTAMPNS(timestamp_ns_t(1700000000000000000LL)));
	values.push_back(Value::TIMESTAMPTZ(timestamp_tz_t(1700000000000000LL)));
	values.push_back(Value::TIMESTAMPTZNS(timestamp_tz_ns_t(1700000000000000000LL)));
	values.push_back(Value::INTERVAL(1, 2, 3000));
	values.push_back(Value::INTERVAL(0, 1, 0));
	values.push_back(Value::INTERVAL(0, 0, IntervalConstants::MICROS_PER_DAY));
	values.push_back(Value::POINTER(uintptr_t(0x12345678)));
	values.push_back(Value::HASH(hash_t(0xdeadbeefULL)));
	values.push_back(Value::ENUM(1, enum_type));
	values.push_back(Value(""));
	values.push_back(Value("a"));
	values.push_back(Value("1234567"));
	values.push_back(Value("12345678"));
	values.push_back(Value("123456789"));
	values.push_back(Value("123456789012"));
	values.push_back(Value("1234567890123"));
	values.push_back(Value("1234567890123456"));
	values.push_back(Value("a much longer string that spans multiple 8-byte hash blocks"));
	values.push_back(Value::BLOB_RAW(string("\0a\0b\0", 5)));
	values.push_back(Value::BLOB_RAW(string("\0a\0b\0c\0d\0e\0f\0g\0", 15)));
	values.push_back(Value::BIT("0101101"));
	values.push_back(Value::BIGINT(123456).DefaultCastAs(LogicalType::BIGNUM));
	values.push_back(Value::TYPE(LogicalType::INTEGER));
	values.push_back(Value::TYPE(LogicalType::LIST(LogicalType::VARCHAR)));
	values.push_back(
	    Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value(LogicalType::INTEGER), Value::INTEGER(2)}));
	values.push_back(Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(3), Value::INTEGER(4)}));
	values.push_back(Value::STRUCT({{"a", Value::INTEGER(1)}, {"b", Value("hello")}}));
	values.push_back(Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER, {Value("k1"), Value("k2")},
	                            {Value::INTEGER(1), Value::INTEGER(2)}));

	for (const auto &val : values) {
		REQUIRE(val.Hash() == VectorHashForValue(val));
	}

	REQUIRE(Value::FLOAT(-0.0f).Hash() == Value::FLOAT(0.0f).Hash());
	REQUIRE(Value::DOUBLE(-0.0).Hash() == Value::DOUBLE(0.0).Hash());
	REQUIRE(Value::FLOAT(std::numeric_limits<float>::quiet_NaN()).Hash() ==
	        Value::FLOAT(-std::numeric_limits<float>::quiet_NaN()).Hash());
	REQUIRE(Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()).Hash() ==
	        Value::DOUBLE(-std::numeric_limits<double>::quiet_NaN()).Hash());
	REQUIRE(Value::INTERVAL(0, 1, 0).Hash() == Value::INTERVAL(0, 0, IntervalConstants::MICROS_PER_DAY).Hash());
}

} // namespace duckdb
