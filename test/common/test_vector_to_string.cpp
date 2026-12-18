#include "catch.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"

using namespace duckdb; // NOLINT

TEST_CASE("ToString on vectors without a buffer", "[vector]") {
	Vector vector(LogicalType::INTEGER, buffer_ptr<VectorBuffer>());
	REQUIRE(vector.ToString() == "FLAT INTEGER: 0 = [ ]");

	// DataChunk::InitializeEmpty leaves every column without a buffer, as the index replay chunk does
	DataChunk chunk;
	chunk.InitializeEmpty({LogicalType::INTEGER, LogicalType::VARCHAR});
	REQUIRE_NOTHROW(chunk.ToString());
}
