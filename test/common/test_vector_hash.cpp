#include "catch.hpp"
#include "duckdb/common/types/value.hpp"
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

TEST_CASE("Value::Hash matches the vector hash of the same value", "[vector_hash]") {
	Vector enum_dictionary(LogicalType::VARCHAR, 3);
	{
		auto writer = FlatVector::Writer<string_t>(enum_dictionary, 3);
		writer.WriteValue(string_t("red"));
		writer.WriteValue(string_t("green"));
		writer.WriteValue(string_t("blue"));
	}
	const auto enum_type = LogicalType::ENUM(enum_dictionary, 3);

	child_list_t<Value> struct_values;
	struct_values.emplace_back("a", Value::INTEGER(42));
	struct_values.emplace_back("b", Value("hello"));

	const vector<Value> values {
	    Value::BOOLEAN(true),
	    Value::BOOLEAN(false),
	    Value::TINYINT(-5),
	    Value::SMALLINT(-12345),
	    Value::INTEGER(42),
	    Value::INTEGER(0),
	    Value::BIGINT(-9876543210LL),
	    Value::UTINYINT(250),
	    Value::USMALLINT(65000),
	    Value::UINTEGER(4000000000U),
	    Value::UBIGINT(18000000000000000000ULL),
	    Value::HUGEINT(hugeint_t(123456789, 987654321)),
	    Value::UHUGEINT(uhugeint_t(123456789, 987654321)),
	    Value::FLOAT(1.5f),
	    Value::FLOAT(-0.0f),
	    Value::FLOAT(std::numeric_limits<float>::quiet_NaN()),
	    Value::DOUBLE(3.25),
	    Value::DOUBLE(-0.0),
	    Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),
	    Value::DECIMAL(int16_t(123), 4, 1),
	    Value::DECIMAL(int32_t(1234567), 9, 2),
	    Value::DECIMAL(int64_t(123456789012LL), 18, 3),
	    Value::DECIMAL(hugeint_t(1, 2), 38, 10),
	    Value::DATE(2020, 1, 2),
	    Value::TIME(12, 34, 56, 789),
	    Value::TIMESTAMP(2020, 1, 2, 3, 4, 5, 6),
	    Value::TIMESTAMPTZ(timestamp_tz_t(1577934245000006LL)),
	    Value::INTERVAL(1, 2, 3),
	    Value::UUID("12345678-1234-5678-1234-567812345678"),
	    Value::ENUM(1, enum_type),
	    Value(""),
	    Value("short"),
	    Value("a string that is too long to be inlined in a string_t"),
	    Value::BLOB("\\x00\\x01binary"),
	    Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value(LogicalType::INTEGER), Value::INTEGER(3)}),
	    Value::STRUCT(std::move(struct_values)),
	    Value::ARRAY(LogicalType::VARCHAR, {Value("x"), Value("y")}),
	};
	for (auto &value : values) {
		INFO(value.type().ToString() << " " << value.ToString());
		Vector input(value, count_t(3));
		input.Flatten();
		Vector hashes(LogicalType::HASH, 3);
		VectorOperations::Hash(input, hashes, 3);
		hashes.Flatten();
		auto hash_data = FlatVector::GetData<hash_t>(hashes);
		REQUIRE(hash_data[0] == hash_data[2]);
		REQUIRE(value.Hash() == hash_data[2]);
		REQUIRE(Value(value).Hash() == value.Hash());
	}
	const vector<LogicalType> null_types {LogicalType::BOOLEAN, LogicalType::INTEGER,
	                                      LogicalType::BIGINT,  LogicalType::DOUBLE,
	                                      LogicalType::VARCHAR, LogicalType::LIST(LogicalType::INTEGER)};
	for (auto &type : null_types) {
		REQUIRE(Value(type).Hash() == 0);
	}
	REQUIRE(Value("abc").Hash() != Value("abd").Hash());
}

} // namespace duckdb
