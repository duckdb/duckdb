#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/compression_function.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

//! Row counts of the vectors analyzed in a row. The short first one makes the 2048-value groups start inside vectors
vector<idx_t> BitpackingVectorCounts() {
	return {STANDARD_VECTOR_SIZE / 2 + 1, STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE};
}

//! Row 5200 is in the last vector and the second-to-last group. Read in the reverse order it lands in the last group,
//! which is shorter, so its wide value changes the estimate.
constexpr idx_t BITPACKING_WIDE_ROW = 5200;

//! The value of a row: steps of 7 below 1000, one wide value, and a NULL every 11th row if with_nulls is set
Value BitpackingRowValue(idx_t row, bool with_nulls) {
	if (with_nulls && row % 11 == 0) {
		return Value(LogicalType::INTEGER);
	}
	return Value::INTEGER(row == BITPACKING_WIDE_ROW ? 1 << 20 : NumericCast<int32_t>(row * 7 % 1000));
}

//! A flat vector of count rows, row i holding the value of row first + i * step
Vector BitpackingFlatVector(idx_t first, int64_t step, idx_t count, bool with_nulls) {
	Vector result(LogicalType::INTEGER, count);
	auto writer = FlatVector::Writer<int32_t>(result, count);
	for (idx_t i = 0; i < count; i++) {
		auto value = BitpackingRowValue(NumericCast<idx_t>(int64_t(first) + int64_t(i) * step), with_nulls);
		if (value.IsNull()) {
			writer.WriteNull();
		} else {
			writer.WriteValue(value.GetValue<int32_t>());
		}
	}
	return result;
}

//! Analyzes INTEGER vectors with the bitpacking compression function
struct BitpackingAnalyzer {
	explicit BitpackingAnalyzer(Connection &con)
	    : function(DBConfig::GetConfig(DatabaseInstance::GetDatabase(*con.context))
	                   .GetCompressionFunction(CompressionType::COMPRESSION_BITPACKING, PhysicalType::INT32)
	                   .get()) {
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1)"));
		REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
		auto &table =
		    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"))
		        .Cast<DuckTableEntry>();
		column = table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0);
	}

	//! Size estimate for the vectors in the current force_bitpacking_mode, or INVALID_INDEX if the mode cannot store
	//! them
	idx_t Estimate(const vector<Vector> &vectors) {
		auto state = function.init_analyze(*column, function.data_type);
		for (auto &vector : vectors) {
			if (!function.analyze(*state, vector)) {
				return DConstants::INVALID_INDEX;
			}
		}
		return function.final_analyze(*state);
	}

	const CompressionFunction &function;
	optional_ptr<ColumnData> column;
};

vector<string> BitpackingModes() {
	return {"auto", "for", "delta_for", "constant_delta", "constant"};
}

} // namespace

TEST_CASE("Bitpacking analyzes dictionary vectors like the same rows in flat vectors", "[storage]") {
	if (STANDARD_VECTOR_SIZE != 2048) {
		return;
	}
	DuckDB db(nullptr);
	Connection con(db);
	BitpackingAnalyzer analyzer(con);
	for (auto &mode : BitpackingModes()) {
		REQUIRE_NO_FAIL(con.Query("SET force_bitpacking_mode='" + mode + "'"));
		for (bool with_nulls : {false, true}) {
			vector<Vector> flat;
			vector<Vector> dictionary;
			idx_t first = 0;
			for (auto count : BitpackingVectorCounts()) {
				flat.push_back(BitpackingFlatVector(first, 1, count, with_nulls));
				// the rows in reverse order, selected back into their order
				auto reversed = BitpackingFlatVector(first + count - 1, -1, count, with_nulls);
				SelectionVector sel(count);
				for (idx_t i = 0; i < count; i++) {
					sel.set_index(i, count - 1 - i);
				}
				dictionary.emplace_back(reversed, sel, count);
				REQUIRE(dictionary.back().GetVectorType() == VectorType::DICTIONARY_VECTOR);
				first += count;
			}
			auto estimate = analyzer.Estimate(flat);
			REQUIRE(estimate != DConstants::INVALID_INDEX);
			REQUIRE(analyzer.Estimate(dictionary) == estimate);
		}
	}
}

TEST_CASE("Bitpacking analyzes constant vectors like the same rows in flat vectors", "[storage]") {
	DuckDB db(nullptr);
	Connection con(db);
	BitpackingAnalyzer analyzer(con);
	for (auto &mode : BitpackingModes()) {
		REQUIRE_NO_FAIL(con.Query("SET force_bitpacking_mode='" + mode + "'"));
		for (auto &value : {Value::INTEGER(42), Value(LogicalType::INTEGER)}) {
			vector<Vector> flat;
			vector<Vector> constant;
			for (auto count : BitpackingVectorCounts()) {
				Vector repeated(LogicalType::INTEGER, count);
				{
					auto writer = FlatVector::Writer<int32_t>(repeated, count);
					for (idx_t i = 0; i < count; i++) {
						if (value.IsNull()) {
							writer.WriteNull();
						} else {
							writer.WriteValue(value.GetValue<int32_t>());
						}
					}
				}
				flat.push_back(std::move(repeated));
				constant.emplace_back(value, count_t(count));
				REQUIRE(constant.back().GetVectorType() == VectorType::CONSTANT_VECTOR);
			}
			auto estimate = analyzer.Estimate(flat);
			// a group of only NULLs needs a mode that stores the group as one value
			REQUIRE((estimate != DConstants::INVALID_INDEX || value.IsNull()));
			REQUIRE(analyzer.Estimate(constant) == estimate);
		}
	}
}
