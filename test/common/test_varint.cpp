#include "catch.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/varint.hpp"

using namespace duckdb;

TEST_CASE("Varint decoding stops at the end of the data", "[serializer]") {
	data_t buffer[16];
	for (auto value : {uint32_t(0), uint32_t(127), uint32_t(128), NumericLimits<uint32_t>::Maximum()}) {
		const auto size = VarintEncode(value, buffer);

		const_data_ptr_t ptr = buffer;
		REQUIRE(VarintDecode<uint32_t>(ptr, buffer + size) == value);
		REQUIRE(ptr == buffer + size);

		// every truncated prefix is rejected without reading the bytes behind it
		for (idx_t truncated_size = 0; truncated_size < size; truncated_size++) {
			ptr = buffer;
			REQUIRE_THROWS_WITH(VarintDecode<uint32_t>(ptr, buffer + truncated_size),
			                    Catch::Contains("reached the end of the data"));
			REQUIRE(ptr == buffer + truncated_size);
		}
	}
}
