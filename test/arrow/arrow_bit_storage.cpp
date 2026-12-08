#include "catch.hpp"

#include "arrow/arrow_test_helper.hpp"
#include "duckdb/common/adbc/single_batch_array_stream.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_result.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// the unity build puts the arrow tests in one translation unit, so the helpers are named
namespace arrow_bit_storage_test {

// Stack-allocated structs need a no-op release.
void NoopReleaseSchema(ArrowSchema *s) {
	s->release = nullptr;
}
void NoopReleaseArray(ArrowArray *a) {
	a->release = nullptr;
}

// A binary column carrying the metadata of the registered DuckDB.bit extension type, which
// ArrowBit::GetType maps to LogicalType::BIT. The bytes are copied through as they arrive.
struct BitColumn {
	BitColumn(const char *data, const int32_t *offsets, int64_t length, const char *name = "b")
	    : metadata(ArrowSchemaMetadata::NonCanonicalType("bit", "DuckDB").SerializeMetadata()) {
		buffers[1] = offsets;
		buffers[2] = data;
		schema.format = "z";
		schema.name = name;
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.metadata = metadata.get();
		schema.release = NoopReleaseSchema;
		array.length = length;
		array.n_buffers = 3;
		array.buffers = buffers;
		array.release = NoopReleaseArray;
	}
	BitColumn(const BitColumn &) = delete;

	unsafe_unique_array<char> metadata;
	const void *buffers[3] = {nullptr, nullptr, nullptr};
	ArrowSchema schema {};
	ArrowArray array {};
};

// The stream keeps pointers into the record batch, so both live in one object.
struct BitColumnStream {
	BitColumnStream(ArrowSchema &col_schema, ArrowArray &col_array) {
		schema_children[0] = &col_schema;
		record_schema.format = "+s";
		record_schema.n_children = 1;
		record_schema.children = schema_children;
		record_schema.release = NoopReleaseSchema;
		array_children[0] = &col_array;
		record_array.length = col_array.length;
		record_array.n_buffers = 1;
		record_array.buffers = buffers;
		record_array.n_children = 1;
		record_array.children = array_children;
		record_array.release = NoopReleaseArray;
		AdbcError err {};
		REQUIRE(duckdb_adbc::BatchToArrayStream(&record_array, &record_schema, &stream, &err) == ADBC_STATUS_OK);
	}
	BitColumnStream(const BitColumnStream &) = delete;

	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	const void *buffers[1] = {nullptr};
	ArrowSchema record_schema {};
	ArrowArray record_array {};
	ArrowArrayStream stream {};
};

void RequireScanRejects(ArrowSchema &col_schema, ArrowArray &col_array) {
	DuckDB db(nullptr);
	Connection con(db);
	BitColumnStream scanned(col_schema, col_array);
	auto result = con.Query(ArrowTestHelper::ArrowScanSelect(ArrowTestHelper::ConstructArrowScan(scanned.stream)));
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "Invalid BIT detected in Arrow conversion"));
}

// B'10101' is five bits: a padding header of 3, then those three padding bits set and 10101.
// B'0' is one bit: a padding header of 7, then seven padding bits set and 0.
const char VALID_BITS[] = {0x03, '\xF5', 0x07, '\xFE'};
const int32_t VALID_OFFSETS[] = {0, 2, 4};

// An int8-indexed dictionary of two BIT values, where every row selects the first one.
struct BitDictionaryColumn {
	explicit BitDictionaryColumn(BitColumn &dict_p) : dict(dict_p) {
		schema.format = "c";
		schema.name = "b";
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.dictionary = &dict.schema;
		schema.release = NoopReleaseSchema;
		array.length = 3;
		array.n_buffers = 2;
		array.buffers = buffers;
		array.dictionary = &dict.array;
		array.release = NoopReleaseArray;
	}
	BitDictionaryColumn(const BitDictionaryColumn &) = delete;

	BitColumn &dict;
	int8_t indices[3] = {0, 0, 0};
	const void *buffers[2] = {nullptr, indices};
	ArrowSchema schema {};
	ArrowArray array {};
};

} // namespace arrow_bit_storage_test

// the Noop helpers are not imported: a sibling test file declares the same names
using arrow_bit_storage_test::BitColumn;
using arrow_bit_storage_test::BitColumnStream;
using arrow_bit_storage_test::BitDictionaryColumn;
using arrow_bit_storage_test::RequireScanRejects;
using arrow_bit_storage_test::VALID_BITS;
using arrow_bit_storage_test::VALID_OFFSETS;

TEST_CASE("Arrow scan of a DuckDB.bit column", "[arrow]") {
	BitColumn col(VALID_BITS, VALID_OFFSETS, 2);
	DuckDB db(nullptr);
	Connection con(db);
	BitColumnStream scanned(col.schema, col.array);
	REQUIRE(ArrowTestHelper::RunArrowComparison(con, "SELECT * FROM (VALUES ('10101'::BIT), ('0'::BIT)) t(b)",
	                                            scanned.stream));
}

// A value without the data byte that the padding header describes makes Bit::BitToNumeric write
// below the destination integer, and Bit::BitLength underflow for the VARCHAR cast and the shifts.
TEST_CASE("Arrow scan of a DuckDB.bit column without a data byte", "[arrow]") {
	const char header_only[] = {0x00};
	const int32_t offsets[] = {0, 1};
	BitColumn col(header_only, offsets, 1);
	RequireScanRejects(col.schema, col.array);
}

// A padding header of 8 or more shifts by a negative amount in Bit::GetFirstByte.
TEST_CASE("Arrow scan of a DuckDB.bit column with an out-of-range padding header", "[arrow]") {
	const char padding_eight[] = {0x08, '\xFF'};
	const int32_t offsets[] = {0, 2};
	BitColumn col(padding_eight, offsets, 1);
	RequireScanRejects(col.schema, col.array);
}

// The dictionary is cached across chunks and the indices of a later chunk select into it, so it is
// checked whole - including the entry that no row of this chunk references.
TEST_CASE("Arrow scan of a dict-encoded DuckDB.bit column", "[arrow]") {
	const char dict_bits[] = {0x03, '\xF5', 0x00};
	const int32_t dict_offsets[] = {0, 2, 3};
	BitColumn dict(dict_bits, dict_offsets, 2, nullptr);
	BitDictionaryColumn col(dict);
	RequireScanRejects(col.schema, col.array);
}
