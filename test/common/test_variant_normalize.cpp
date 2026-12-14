#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/vector/variant_vector.hpp"

using namespace duckdb;

namespace {

//! The keys, children, values and data of each row of the VARIANT column a query returns
duckdb::vector<duckdb::vector<Value>> VariantLayout(Connection &con, const string &query) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	duckdb::vector<duckdb::vector<Value>> rows;
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		auto &variant = chunk->data[0];
		for (idx_t row = 0; row < chunk->size(); row++) {
			rows.push_back(
			    {VariantVector::GetKeys(variant).GetValue(row), VariantVector::GetChildren(variant).GetValue(row),
			     VariantVector::GetValues(variant).GetValue(row), VariantVector::GetData(variant).GetValue(row)});
		}
	}
	return rows;
}

} // namespace

TEST_CASE("variant_normalize writes the same layout for shredded and unshredded input", "[variant]") {
	auto path = TestCreatePath("variant_normalize_layout.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET variant_minimum_shredding_size = 0"));
	REQUIRE_NO_FAIL(
	    con.Query("SET force_variant_shredding = 'STRUCT(a STRUCT(x INTEGER, y INTEGER), b INTEGER, c INTEGER[])'"));
	// nested objects with typed, missing, VARIANT_NULL and leftover keys, at the root and in typed objects
	REQUIRE_NO_FAIL(con.Query(R"(
		CREATE TABLE shredded AS SELECT * FROM (VALUES
			(1, {'a': {'x': 1}, 'b': 2}::VARIANT),
			(2, {'b': 2, 'a': {'y': 3, 'x': 1, 'z': 'leftover'}, 'c': [1, 2], 'd': {'f': {'g': 1}, 'e': 2}}::VARIANT),
			(3, {'a': NULL, 'c': [], 'z': [{'k': 1, 'j': 2}::VARIANT, {'j': {'x': 3}}::VARIANT]}::VARIANT),
			(4, {'a': {'y': 4}, 'b': 'not an integer'}::VARIANT),
			(5, {'0': {'x': 1}, 'a': {'x': 2}, 'b': 3}::VARIANT),
			(6, [{'b': 1, 'a': 2}::VARIANT, {'a': {'x': 5}}::VARIANT]::VARIANT),
			(7, 42::VARIANT)
		) t(id, v)
	)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	REQUIRE_NO_FAIL(con.Query("SET variant_minimum_shredding_size = -1"));
	REQUIRE_NO_FAIL(con.Query("RESET force_variant_shredding"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE unshredded AS SELECT * FROM shredded"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));

	auto vector_types = con.Query("SELECT DISTINCT vector_type(v) FROM shredded");
	REQUIRE(CHECK_COLUMN(vector_types, 0, {"SHREDDED_VECTOR"}));
	vector_types = con.Query("SELECT DISTINCT vector_type(v) FROM unshredded");
	REQUIRE(CHECK_COLUMN(vector_types, 0, {"FLAT_VECTOR"}));

	auto from_shredded = VariantLayout(con, "SELECT variant_normalize(v) FROM shredded ORDER BY id");
	auto from_unshredded = VariantLayout(con, "SELECT variant_normalize(v) FROM unshredded ORDER BY id");
	REQUIRE(from_shredded.size() == 7);
	REQUIRE(from_unshredded.size() == from_shredded.size());
	for (idx_t row = 0; row < from_shredded.size(); row++) {
		for (idx_t component = 0; component < from_shredded[row].size(); component++) {
			INFO("row " << row + 1 << ", component " << component << ": " << from_shredded[row][component].ToString()
			            << " vs " << from_unshredded[row][component].ToString());
			REQUIRE(Value::NotDistinctFrom(from_shredded[row][component], from_unshredded[row][component]));
		}
	}
}
