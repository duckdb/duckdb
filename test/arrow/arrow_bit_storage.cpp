#include "catch.hpp"

#include "arrow/arrow_test_helper.hpp"
#include "duckdb/common/adbc/single_batch_array_stream.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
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

// Scans the column through the projection and compares it against the query.
void RequireScanYields(ArrowSchema &col_schema, ArrowArray &col_array, const string &projection, const string &query) {
	DuckDB db(nullptr);
	Connection con(db);
	BitColumnStream scanned(col_schema, col_array);
	auto arrow_scan = ArrowTestHelper::ArrowScanSelect(ArrowTestHelper::ConstructArrowScan(scanned.stream));
	auto &select_node = arrow_scan->node->Cast<SelectNode>();
	select_node.select_list = Parser(*con.context).ParseExpressionList(projection);
	select_node.aggregate_handling = AggregateHandling::NO_AGGREGATES_ALLOWED;
	auto result = con.Query(std::move(arrow_scan));
	REQUIRE_FALSE(result->HasError());
	REQUIRE(result->Equals(*con.Query(query)));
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

// A list over an arbitrary child column, with the validity and offsets of its rows.
struct BitListColumn {
	BitListColumn(ArrowSchema &child_schema, ArrowArray &child_array, const uint8_t *validity, const int32_t *offsets,
	              int64_t length, int64_t null_count) {
		schema_children[0] = &child_schema;
		schema.format = "+l";
		schema.name = "b";
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = NoopReleaseSchema;
		buffers[0] = validity;
		buffers[1] = offsets;
		array_children[0] = &child_array;
		array.length = length;
		array.null_count = null_count;
		array.n_buffers = 2;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = NoopReleaseArray;
	}
	BitListColumn(const BitListColumn &) = delete;

	const void *buffers[2] = {nullptr, nullptr};
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	ArrowSchema schema {};
	ArrowArray array {};
};

// A list view over an arbitrary child column: unlike a list, its rows can point at overlapping ranges.
struct BitListViewColumn {
	BitListViewColumn(ArrowSchema &child_schema, ArrowArray &child_array, const uint8_t *validity,
	                  const int32_t *offsets, const int32_t *sizes, int64_t length, int64_t null_count) {
		schema_children[0] = &child_schema;
		schema.format = "+vl";
		schema.name = "b";
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = NoopReleaseSchema;
		buffers[0] = validity;
		buffers[1] = offsets;
		buffers[2] = sizes;
		array_children[0] = &child_array;
		array.length = length;
		array.null_count = null_count;
		array.n_buffers = 3;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = NoopReleaseArray;
	}
	BitListViewColumn(const BitListViewColumn &) = delete;

	const void *buffers[3] = {nullptr, nullptr, nullptr};
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	ArrowSchema schema {};
	ArrowArray array {};
};

// A fixed-size list of one element over an arbitrary child column, with the validity of its rows.
struct BitArrayColumn {
	BitArrayColumn(ArrowSchema &child_schema, ArrowArray &child_array, const uint8_t *validity, int64_t length,
	               int64_t null_count) {
		schema_children[0] = &child_schema;
		schema.format = "+w:1";
		schema.name = "c";
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = NoopReleaseSchema;
		buffers[0] = validity;
		array_children[0] = &child_array;
		array.length = length;
		array.null_count = null_count;
		array.n_buffers = 1;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = NoopReleaseArray;
	}
	BitArrayColumn(const BitArrayColumn &) = delete;

	const void *buffers[1] = {nullptr};
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	ArrowSchema schema {};
	ArrowArray array {};
};

// A struct of one field over an arbitrary child column, with the validity of its rows.
struct BitStructColumn {
	BitStructColumn(ArrowSchema &child_schema, ArrowArray &child_array, const uint8_t *validity, int64_t length,
	                int64_t null_count) {
		schema_children[0] = &child_schema;
		schema.format = "+s";
		schema.name = "c";
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = NoopReleaseSchema;
		buffers[0] = validity;
		array_children[0] = &child_array;
		array.length = length;
		array.null_count = null_count;
		array.n_buffers = 1;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = NoopReleaseArray;
	}
	BitStructColumn(const BitStructColumn &) = delete;

	const void *buffers[1] = {nullptr};
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	ArrowSchema schema {};
	ArrowArray array {};
};

// A sparse UNION(i int32, <member>): both members hold a slot per row, and the type ids pick one.
struct BitUnionColumn {
	BitUnionColumn(ArrowSchema &member_schema, ArrowArray &member_array, const int8_t *type_ids, const int32_t *ints,
	               int64_t length, const char *name = "u") {
		int_schema.format = "i";
		int_schema.name = "i";
		int_schema.flags = 2; // ARROW_FLAG_NULLABLE
		int_schema.release = NoopReleaseSchema;
		schema_children[0] = &int_schema;
		schema_children[1] = &member_schema;
		schema.format = "+us:0,1";
		schema.name = name;
		schema.n_children = 2;
		schema.children = schema_children;
		schema.release = NoopReleaseSchema;
		int_buffers[1] = ints;
		int_array.length = length;
		int_array.n_buffers = 2;
		int_array.buffers = int_buffers;
		int_array.release = NoopReleaseArray;
		array_children[0] = &int_array;
		array_children[1] = &member_array;
		buffers[0] = type_ids;
		array.length = length;
		array.n_buffers = 1;
		array.buffers = buffers;
		array.n_children = 2;
		array.children = array_children;
		array.release = NoopReleaseArray;
	}
	BitUnionColumn(const BitUnionColumn &) = delete;

	const void *int_buffers[2] = {nullptr, nullptr};
	const void *buffers[1] = {nullptr};
	ArrowSchema *schema_children[2];
	ArrowArray *array_children[2];
	ArrowSchema int_schema {};
	ArrowSchema schema {};
	ArrowArray int_array {};
	ArrowArray array {};
};

} // namespace arrow_bit_storage_test

// the Noop helpers are not imported: a sibling test file declares the same names
using arrow_bit_storage_test::BitArrayColumn;
using arrow_bit_storage_test::BitColumn;
using arrow_bit_storage_test::BitColumnStream;
using arrow_bit_storage_test::BitDictionaryColumn;
using arrow_bit_storage_test::BitListColumn;
using arrow_bit_storage_test::BitListViewColumn;
using arrow_bit_storage_test::BitStructColumn;
using arrow_bit_storage_test::BitUnionColumn;
using arrow_bit_storage_test::RequireScanRejects;
using arrow_bit_storage_test::RequireScanYields;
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
// below the destination integer, and Bit::GetFirstByte read past the value.
TEST_CASE("Arrow scan of a DuckDB.bit column without a data byte", "[arrow]") {
	const char header_only[] = {0x00};
	const int32_t offsets[] = {0, 1};
	BitColumn col(header_only, offsets, 1);
	RequireScanRejects(col.schema, col.array);

	// a nonzero header counts out bits the value does not have, which underflows Bit::BitLength
	const char nonzero_header[] = {0x03};
	BitColumn counts_out_more(nonzero_header, offsets, 1);
	RequireScanRejects(counts_out_more.schema, counts_out_more.array);
}

// The padding header counts leading bits of the first data byte, so it is 0-7: at 8 Bit::BitLength
// reaches 0, and above 8 it underflows and Bit::GetFirstByte shifts by a negative amount.
TEST_CASE("Arrow scan of a DuckDB.bit column with an out-of-range padding header", "[arrow]") {
	const int32_t offsets[] = {0, 2};
	const char padding_eight[] = {0x08, '\xFF'};
	BitColumn col(padding_eight, offsets, 1);
	RequireScanRejects(col.schema, col.array);

	const char padding_nine[] = {0x09, '\xFF'};
	BitColumn shifts_negative(padding_nine, offsets, 1);
	RequireScanRejects(shifts_negative.schema, shifts_negative.array);
}

// The padding bits are part of the storage the engine compares: ART keys and Bit::BitCount read the
// raw bytes, so a value with them clear is a second encoding of a bit string that is already there.
TEST_CASE("Arrow scan of a DuckDB.bit column with its padding bits clear", "[arrow]") {
	const char padding_bits_clear[] = {0x03, 0x15};
	const int32_t offsets[] = {0, 2};
	BitColumn col(padding_bits_clear, offsets, 1);
	RequireScanRejects(col.schema, col.array);
}

// The child range of a NULL list entry is never selected, and Arrow allows any bytes there.
TEST_CASE("Arrow scan of a list of DuckDB.bit with an unreferenced child entry", "[arrow]") {
	const char child_bits[] = {0x00, 0x03, '\xF5'};
	const int32_t child_offsets[] = {0, 1, 3};
	BitColumn child(child_bits, child_offsets, 2, "item");
	// the first row is NULL, so only the second entry of the child is reachable
	const uint8_t validity[] = {0x02};
	const int32_t offsets[] = {0, 1, 2};
	BitListColumn col(child.schema, child.array, validity, offsets, 2, 1);
	RequireScanYields(col.schema, col.array, "b::VARCHAR AS v", "SELECT * FROM (VALUES (NULL), ('[10101]')) t(v)");
}

// A sparse union gives every member a slot per row, and the tag selects one of them.
TEST_CASE("Arrow scan of a union of DuckDB.bit with an unselected member slot", "[arrow]") {
	const char bits[] = {0x03, '\xF5'};
	// the first slot is empty: the row selects the int32 member instead
	const int32_t bit_offsets[] = {0, 0, 2};
	BitColumn bits_col(bits, bit_offsets, 2);
	const int8_t type_ids[] = {0, 1};
	const int32_t ints[] = {7, 0};
	BitUnionColumn col(bits_col.schema, bits_col.array, type_ids, ints, 2);
	RequireScanYields(col.schema, col.array, "u::VARCHAR AS v", "SELECT * FROM (VALUES ('7'), ('10101')) t(v)");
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

// A union member is converted for every row, including the rows an enclosing tag does not select.
TEST_CASE("Arrow scan of a nested union of DuckDB.bit with an unselected member slot", "[arrow]") {
	const char header_only[] = {0x00};
	const int32_t bit_offsets[] = {0, 1};
	BitColumn bits(header_only, bit_offsets, 1);
	// the inner union picks the BIT member, and the outer union picks its int32 member instead
	const int8_t inner_type_ids[] = {1};
	const int32_t inner_ints[] = {0};
	BitUnionColumn inner(bits.schema, bits.array, inner_type_ids, inner_ints, 1, "n");
	const int8_t type_ids[] = {0};
	const int32_t ints[] = {7};
	BitUnionColumn col(inner.schema, inner.array, type_ids, ints, 1);
	RequireScanYields(col.schema, col.array, "u::VARCHAR AS v", "SELECT * FROM (VALUES ('7')) t(v)");
}

// The child range of a NULL list entry is never selected, including the member slots of a union in it.
TEST_CASE("Arrow scan of a list of unions of DuckDB.bit with an unreferenced child entry", "[arrow]") {
	const char header_only[] = {0x00};
	// the first entry holds the one-byte value, and the second is the empty slot of the int32 member
	const int32_t bit_offsets[] = {0, 1, 1};
	BitColumn bits(header_only, bit_offsets, 2, "item_b");
	const int8_t type_ids[] = {1, 0};
	const int32_t ints[] = {0, 7};
	BitUnionColumn child(bits.schema, bits.array, type_ids, ints, 2, "item");
	// the first row is NULL, so only the second entry of the child is reachable
	const uint8_t validity[] = {0x02};
	const int32_t offsets[] = {0, 1, 2};
	BitListColumn col(child.schema, child.array, validity, offsets, 2, 1);
	RequireScanYields(col.schema, col.array, "b::VARCHAR AS v", "SELECT * FROM (VALUES (NULL), ('[7]')) t(v)");
}

// A union member is converted from its own validity alone, so the NULL rows of an enclosing struct or
// array have to be carried into the union: without them the row is valid again and its slot is read.
TEST_CASE("Arrow scan of a struct of unions of DuckDB.bit under a NULL struct", "[arrow]") {
	const char bits[] = {0x00, 0x03, '\xF5'};
	const int32_t bit_offsets[] = {0, 1, 3};
	BitColumn bits_col(bits, bit_offsets, 2);
	const int8_t type_ids[] = {1, 1};
	const int32_t ints[] = {0, 0};
	BitUnionColumn child(bits_col.schema, bits_col.array, type_ids, ints, 2);
	// the first row is NULL, so the one-byte value of its union slot is not reachable
	const uint8_t validity[] = {0x02};
	BitStructColumn col(child.schema, child.array, validity, 2, 1);
	RequireScanYields(col.schema, col.array, "c::VARCHAR AS v",
	                  "SELECT * FROM (VALUES (NULL), ('{''u'': 10101}')) t(v)");
}

TEST_CASE("Arrow scan of an array of unions of DuckDB.bit under a NULL array", "[arrow]") {
	const char bits[] = {0x09, '\xFF', 0x03, '\xF5'};
	const int32_t bit_offsets[] = {0, 2, 4};
	BitColumn bits_col(bits, bit_offsets, 2, "item_b");
	const int8_t type_ids[] = {1, 1};
	const int32_t ints[] = {0, 0};
	BitUnionColumn child(bits_col.schema, bits_col.array, type_ids, ints, 2, "item");
	// the first row is NULL, so the out-of-range padding header of its union slot is not reachable
	const uint8_t validity[] = {0x02};
	BitArrayColumn col(child.schema, child.array, validity, 2, 1);
	RequireScanYields(col.schema, col.array, "c::VARCHAR AS v", "SELECT * FROM (VALUES (NULL), ('[10101]')) t(v)");
}

// The rows of a list view can point at overlapping child ranges, which are merged before they are
// walked: the merged range still covers every child a row reaches, and only those.
TEST_CASE("Arrow scan of a list view of DuckDB.bit with overlapping child ranges", "[arrow]") {
	const char child_bits[] = {0x03, '\xF5', 0x07, '\xFE', 0x09, '\xFF'};
	const int32_t child_offsets[] = {0, 2, 4, 6};
	BitColumn child(child_bits, child_offsets, 3, "item");
	// the rows overlap on the second entry, and the third one is only reached by the second row
	const int32_t offsets[] = {0, 1};
	const int32_t sizes[] = {2, 2};
	BitListViewColumn col(child.schema, child.array, nullptr, offsets, sizes, 2, 0);
	RequireScanRejects(col.schema, col.array);

	const uint8_t validity[] = {0x01};
	BitListViewColumn second_row_null(child.schema, child.array, validity, offsets, sizes, 2, 1);
	RequireScanYields(second_row_null.schema, second_row_null.array, "b::VARCHAR AS v",
	                  "SELECT * FROM (VALUES ('[10101, 0]'), (NULL)) t(v)");
}
