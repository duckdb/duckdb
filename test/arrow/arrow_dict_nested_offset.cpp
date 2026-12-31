// Arrow scans of dictionary-encoded children of LIST/ARRAY/STRUCT with nonzero child offsets,
// as produced by e.g. pyarrow slicing.

#include "catch.hpp"

#include "arrow/arrow_test_helper.hpp"
#include "duckdb/common/adbc/single_batch_array_stream.hpp"

#include <string>
#include <vector>

using namespace duckdb;

namespace {

// Stack-allocated Arrow structs need a no-op release.
void ReleaseSchema(ArrowSchema *s) {
	s->release = nullptr;
}
void ReleaseArray(ArrowArray *a) {
	a->release = nullptr;
}

const int32_t DICT_VALUES[3] = {10, 20, 30};

// Dict-encoded int32 child: slot j holds 10 * (j % 3 + 1), NULL at the given slots.
struct DictChild {
	DictChild(idx_t len, const std::vector<idx_t> &null_slots)
	    // padded so GetValidityMask's realignment branch (reads one extra byte) stays in bounds
	    : indices(len), validity((len + 7) / 8 + 2, 0xFF) {
		for (idx_t j = 0; j < len; j++) {
			indices[j] = int32_t(j % 3);
		}
		for (auto slot : null_slots) {
			validity[slot / 8] &= uint8_t(~(1u << (slot % 8)));
		}
		dict_schema.format = "i";
		dict_schema.release = ReleaseSchema;
		schema.format = "i";
		schema.name = "item";
		schema.flags = 2; // ARROW_FLAG_NULLABLE
		schema.dictionary = &dict_schema;
		schema.release = ReleaseSchema;
		dict_buffers[0] = nullptr;
		dict_buffers[1] = DICT_VALUES;
		dict_array.length = 3;
		dict_array.n_buffers = 2;
		dict_array.buffers = dict_buffers;
		dict_array.release = ReleaseArray;
		buffers[0] = validity.data();
		buffers[1] = indices.data();
		array.length = int64_t(len);
		array.null_count = int64_t(null_slots.size());
		array.n_buffers = 2;
		array.buffers = buffers;
		array.dictionary = &dict_array;
		array.release = ReleaseArray;
	}
	DictChild(const DictChild &) = delete;

	std::vector<int32_t> indices;
	std::vector<uint8_t> validity;
	const void *dict_buffers[2];
	const void *buffers[2];
	ArrowSchema dict_schema {};
	ArrowSchema schema {};
	ArrowArray dict_array {};
	ArrowArray array {};
};

// LIST column with offsets[0] == gap: row r covers child slots gap + r * list_len onward.
struct ListColumn {
	ListColumn(DictChild &child, idx_t rows, idx_t gap, idx_t list_len = 1, bool wrap_struct = false)
	    : offsets(rows + 1) {
		for (idx_t i = 0; i <= rows; i++) {
			offsets[i] = int32_t(gap + i * list_len);
		}
		if (wrap_struct) {
			struct_schema_children[0] = &child.schema;
			struct_schema.format = "+s";
			struct_schema.name = "s";
			struct_schema.flags = 2;
			struct_schema.n_children = 1;
			struct_schema.children = struct_schema_children;
			struct_schema.release = ReleaseSchema;
			struct_array_children[0] = &child.array;
			struct_array.length = child.array.length;
			struct_array.n_buffers = 1;
			struct_array.buffers = struct_buffers;
			struct_array.n_children = 1;
			struct_array.children = struct_array_children;
			struct_array.release = ReleaseArray;
		}
		schema_children[0] = wrap_struct ? &struct_schema : &child.schema;
		schema.format = "+l";
		schema.name = "a";
		schema.flags = 2;
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = ReleaseSchema;
		buffers[0] = nullptr;
		buffers[1] = offsets.data();
		array_children[0] = wrap_struct ? &struct_array : &child.array;
		array.length = int64_t(rows);
		array.n_buffers = 2;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = ReleaseArray;
	}
	ListColumn(const ListColumn &) = delete;

	std::vector<int32_t> offsets;
	ArrowSchema *struct_schema_children[1];
	ArrowArray *struct_array_children[1];
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	const void *struct_buffers[1] = {nullptr};
	const void *buffers[2];
	ArrowSchema struct_schema {};
	ArrowArray struct_array {};
	ArrowSchema schema {};
	ArrowArray array {};
};

// ARRAY(k) column: row r element e covers child slot (array_offset + r) * k + e.
struct FixedArrayColumn {
	FixedArrayColumn(DictChild &child, idx_t k, idx_t array_offset, idx_t rows) : fmt("+w:" + std::to_string(k)) {
		schema_children[0] = &child.schema;
		schema.format = fmt.c_str();
		schema.name = "a";
		schema.flags = 2;
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = ReleaseSchema;
		buffers[0] = nullptr;
		array_children[0] = &child.array;
		array.length = int64_t(rows);
		array.offset = int64_t(array_offset);
		array.n_buffers = 1;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = ReleaseArray;
	}
	FixedArrayColumn(const FixedArrayColumn &) = delete;

	std::string fmt;
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	const void *buffers[1];
	ArrowSchema schema {};
	ArrowArray array {};
};

// Scans the column through arrow_scan as a one-column batch and compares against the query.
bool ScanMatches(ArrowSchema &col_schema, ArrowArray &col_array, const string &query) {
	ArrowSchema *schema_children[1] = {&col_schema};
	ArrowSchema record_schema {};
	record_schema.format = "+s";
	record_schema.n_children = 1;
	record_schema.children = schema_children;
	record_schema.release = ReleaseSchema;

	ArrowArray *array_children[1] = {&col_array};
	const void *buffers[1] = {nullptr};
	ArrowArray record_array {};
	record_array.length = col_array.length;
	record_array.n_buffers = 1;
	record_array.buffers = buffers;
	record_array.n_children = 1;
	record_array.children = array_children;
	record_array.release = ReleaseArray;

	ArrowArrayStream stream {};
	AdbcError err {};
	if (duckdb_adbc::BatchToArrayStream(&record_array, &record_schema, &stream, &err) != ADBC_STATUS_OK) {
		return false;
	}
	DuckDB db(nullptr);
	Connection con(db);
	return ArrowTestHelper::RunArrowComparison(con, query, stream);
}

} // namespace

TEST_CASE("Arrow scan of LIST(dict int32) with nonzero leading child offset", "[arrow]") {
	// offsets[0] = 5: row r reads child slot 5 + r, slots 0-4 are unused
	DictChild child(13, {0, 6, 10});
	ListColumn col(child, 8, 5);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [CASE WHEN r + 5 IN (6, 10) THEN NULL ELSE (10 * ((r + 5) % 3 + 1))::INT END] "
	                    "FROM range(8) t(r)"));
}

TEST_CASE("Arrow scan of LIST(dict int32) across chunks without leading offset - control", "[arrow]") {
	// later chunks start at child slot == chunk_offset: no divergence, passes even with the bug
	DictChild child(4096, {3000});
	ListColumn col(child, 4096, 0);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [CASE WHEN r = 3000 THEN NULL ELSE (10 * (r % 3 + 1))::INT END] "
	                    "FROM range(4096) t(r)"));
}

TEST_CASE("Arrow scan of LIST(dict int32) across chunks with leading offset", "[arrow]") {
	// the second chunk reads child slots from 2055 while chunk_offset is 2048; slot 2055 is row 2048
	DictChild child(7 + 4096, {2055});
	ListColumn col(child, 4096, 7);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [CASE WHEN r = 2048 THEN NULL ELSE (10 * ((r + 7) % 3 + 1))::INT END] "
	                    "FROM range(4096) t(r)"));
}

TEST_CASE("Arrow scan of LIST(dict int32) with more child slots than rows per chunk", "[arrow]") {
	// 6144 child slots in one chunk; slot 2054 is row 684 element 2, slot 6000 is row 2000 element 0
	DictChild child(6144, {2054, 6000});
	ListColumn col(child, 2048, 0, 3);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT (CASE WHEN r = 684 THEN [10, 20, NULL] WHEN r = 2000 THEN [NULL, 20, 30] "
	                    "ELSE [10, 20, 30] END)::INT[] FROM range(2048) t(r)"));
}

TEST_CASE("Arrow scan of LIST(STRUCT(dict int32)) with nonzero leading child offset", "[arrow]") {
	DictChild child(13, {0, 6, 10});
	ListColumn col(child, 8, 5, 1, /*wrap_struct=*/true);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [{'item': CASE WHEN r + 5 IN (6, 10) THEN NULL "
	                    "ELSE (10 * ((r + 5) % 3 + 1))::INT END}] FROM range(8) t(r)"));
}

TEST_CASE("Arrow scan of fixed-size ARRAY(dict int32) with nonzero array offset", "[arrow]") {
	// array.offset = 2 shifts the child window by 2 * 3 slots; slot 6 is row 0 element 0
	DictChild child(18, {0, 6});
	FixedArrayColumn col(child, 3, 2, 4);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT (CASE WHEN r = 0 THEN [NULL, 20, 30] ELSE [10, 20, 30] END)::INT[3] "
	                    "FROM range(4) t(r)"));
}

TEST_CASE("Arrow scan of LIST(dict int32) with only NULLs and an empty dictionary", "[arrow]") {
	DictChild child(4, {0, 1, 2, 3});
	child.dict_array.length = 0;
	child.dict_buffers[1] = nullptr;
	ListColumn col(child, 4, 0);
	REQUIRE(ScanMatches(col.schema, col.array, "SELECT [NULL::INT] FROM range(4)"));
}

TEST_CASE("Arrow scan of LIST(STRUCT(dict int32)) with NULL structs beyond the vector size", "[arrow]") {
	DictChild child(6144, {});
	ListColumn col(child, 2048, 0, 3, /*wrap_struct=*/true);
	std::vector<uint8_t> validity(6144 / 8, 0xFF);
	validity[6000 / 8] &= uint8_t(~(1u << (6000 % 8)));
	col.struct_buffers[0] = validity.data();
	col.struct_array.null_count = 1;
	REQUIRE(
	    ScanMatches(col.schema, col.array,
	                "SELECT CASE WHEN r = 2000 THEN [NULL, {'item': 20}, {'item': 30}] "
	                "ELSE [{'item': 10}, {'item': 20}, {'item': 30}] END::STRUCT(item INT)[] FROM range(2048) t(r)"));
}

TEST_CASE("Arrow scan of fixed-size ARRAY(STRUCT(dict int32))", "[arrow]") {
	DictChild child(12, {});
	ListColumn col(child, 4, 0, 3, /*wrap_struct=*/true);
	col.schema.format = "+w:3";
	col.array.n_buffers = 1;
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [{'item': 10}, {'item': 20}, {'item': 30}]::STRUCT(item INT)[3] FROM range(4)"));
}

TEST_CASE("Arrow scan of LIST(dict fixed-size binary) with NULLs in the indices and the dictionary", "[arrow]") {
	// entry 1 is NULL, and the bits behind the three entries are set, as in a slice of a longer dictionary
	const uint8_t dict_validity[1] = {0xFD};
	DictChild child(8, {5});
	child.dict_schema.format = "w:4";
	child.dict_array.null_count = 1;
	child.dict_buffers[0] = dict_validity;
	child.dict_buffers[1] = "aaaabbbbcccc";
	ListColumn col(child, 8, 0);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [CASE WHEN r = 5 OR r % 3 = 1 THEN NULL WHEN r % 3 = 0 THEN 'aaaa' ELSE 'cccc' "
	                    "END::BLOB] FROM range(8) t(r)"));
}

TEST_CASE("Arrow scan of LIST(dict string) with only empty lists", "[arrow]") {
	const int32_t offsets[4] = {0, 2, 5, 6};
	const void *strings[3] = {nullptr, offsets, "aabbbc"};
	DictChild child(2, {});
	child.dict_schema.format = "u";
	child.dict_array.n_buffers = 3;
	child.dict_array.buffers = strings;
	ListColumn col(child, 2, 0, /*list_len=*/0);
	REQUIRE(ScanMatches(col.schema, col.array, "SELECT []::VARCHAR[] FROM range(2)"));
}

TEST_CASE("Arrow scan of LIST(dict int32) whose first chunk has no elements", "[arrow]") {
	DictChild child(2048, {});
	ListColumn col(child, 4096, 0);
	for (idx_t i = 0; i <= 4096; i++) {
		col.offsets[i] = i <= 2048 ? 0 : int32_t(i - 2048);
	}
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT CASE WHEN r < 2048 THEN []::INT[] ELSE [(10 * ((r - 2048) % 3 + 1))::INT] END "
	                    "FROM range(4096) t(r)"));
}

TEST_CASE("Arrow scan of LIST(dict int32) with an unknown null count", "[arrow]") {
	DictChild child(8, {2, 5});
	child.array.null_count = -1;
	ListColumn col(child, 8, 0);
	REQUIRE(
	    ScanMatches(col.schema, col.array,
	                "SELECT [CASE WHEN r IN (2, 5) THEN NULL ELSE (10 * (r % 3 + 1))::INT END] FROM range(8) t(r)"));
}

TEST_CASE("Arrow scan of dict STRUCT(int32 and string) with a NULL index", "[arrow]") {
	// the NULL index selects the extra dictionary entry, whose struct children must be NULL as well
	const int32_t offsets[4] = {0, 2, 5, 6};
	const void *string_buffers[3] = {nullptr, offsets, "aabbbc"};
	const void *struct_buffers[1] = {nullptr};
	DictChild ints(3, {});
	DictChild strings(3, {});
	ints.schema.dictionary = nullptr;
	ints.array.dictionary = nullptr;
	strings.schema.dictionary = nullptr;
	strings.array.dictionary = nullptr;
	strings.schema.format = "u";
	strings.schema.name = "s";
	strings.array.n_buffers = 3;
	strings.array.buffers = string_buffers;
	ArrowSchema *schemas[2] = {&ints.schema, &strings.schema};
	ArrowArray *arrays[2] = {&ints.array, &strings.array};

	DictChild col(4, {1});
	col.dict_schema.format = "+s";
	col.dict_schema.n_children = 2;
	col.dict_schema.children = schemas;
	col.dict_array.n_buffers = 1;
	col.dict_array.buffers = struct_buffers;
	col.dict_array.n_children = 2;
	col.dict_array.children = arrays;
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT * FROM (VALUES ({'item': 0::INT, 's': 'aa'}), (NULL), ({'item': 2, 's': 'c'}), "
	                    "({'item': 0, 's': 'aa'})) t(a)"));
}

TEST_CASE("Arrow scan of dict ARRAY(int32) with a NULL index", "[arrow]") {
	const void *array_buffers[1] = {nullptr};
	DictChild ints(6, {});
	ints.schema.dictionary = nullptr;
	ints.array.dictionary = nullptr;
	ArrowSchema *schemas[1] = {&ints.schema};
	ArrowArray *arrays[1] = {&ints.array};

	DictChild col(4, {1});
	col.dict_schema.format = "+w:2";
	col.dict_schema.n_children = 1;
	col.dict_schema.children = schemas;
	col.dict_array.n_buffers = 1;
	col.dict_array.buffers = array_buffers;
	col.dict_array.n_children = 1;
	col.dict_array.children = arrays;
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT * FROM (VALUES ([0, 1]::INT[2]), (NULL), ([1, 2]::INT[2]), ([0, 1]::INT[2])) t(a)"));
}

TEST_CASE("Arrow scan of a large dict STRUCT with a NULL index", "[arrow]") {
	// more dictionary entries than fit in one vector
	const void *struct_buffers[1] = {nullptr};
	DictChild ints(5000, {});
	ints.schema.dictionary = nullptr;
	ints.array.dictionary = nullptr;
	ArrowSchema *schemas[1] = {&ints.schema};
	ArrowArray *arrays[1] = {&ints.array};

	DictChild col(4, {1});
	col.indices[2] = 4999;
	col.dict_schema.format = "+s";
	col.dict_schema.n_children = 1;
	col.dict_schema.children = schemas;
	col.dict_array.length = 5000;
	col.dict_array.n_buffers = 1;
	col.dict_array.buffers = struct_buffers;
	col.dict_array.n_children = 1;
	col.dict_array.children = arrays;
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT * FROM (VALUES ({'item': 0::INT}), (NULL), ({'item': 1}), ({'item': 0})) t(a)"));
}

TEST_CASE("Arrow scan of dict LIST(int32) with a NULL index", "[arrow]") {
	const int32_t offsets[4] = {0, 2, 4, 6};
	const void *list_buffers[2] = {nullptr, offsets};
	DictChild ints(6, {});
	ints.schema.dictionary = nullptr;
	ints.array.dictionary = nullptr;
	ArrowSchema *schemas[1] = {&ints.schema};
	ArrowArray *arrays[1] = {&ints.array};

	DictChild col(4, {1});
	col.dict_schema.format = "+l";
	col.dict_schema.n_children = 1;
	col.dict_schema.children = schemas;
	col.dict_array.n_buffers = 2;
	col.dict_array.buffers = list_buffers;
	col.dict_array.n_children = 1;
	col.dict_array.children = arrays;
	REQUIRE(ScanMatches(col.schema, col.array, "SELECT * FROM (VALUES ([0, 1]), (NULL), ([1, 2]), ([0, 1])) t(a)"));
}

TEST_CASE("Arrow scan of LIST(dict dict int32) with a NULL", "[arrow]") {
	// the dictionary's values are dictionary-encoded themselves
	DictChild values(3, {});
	DictChild child(8, {5});
	child.dict_schema.dictionary = &values.dict_schema;
	child.dict_array.dictionary = &values.dict_array;
	child.dict_buffers[1] = values.indices.data();
	ListColumn col(child, 8, 0);
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT [CASE WHEN r = 5 THEN NULL ELSE (10 * (r % 3 + 1))::INT END] FROM range(8) t(r)"));
}

TEST_CASE("Arrow scan of LIST(ARRAY(dict int32)) whose first chunk has no elements", "[arrow]") {
	DictChild child(6144, {});
	FixedArrayColumn arrays(child, 3, 0, 2048);
	ListColumn col(child, 4096, 0);
	col.schema_children[0] = &arrays.schema;
	col.array_children[0] = &arrays.array;
	for (idx_t i = 0; i <= 4096; i++) {
		col.offsets[i] = i <= 2048 ? 0 : int32_t(i - 2048);
	}
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT CASE WHEN r < 2048 THEN [] ELSE [[10, 20, 30]] END::INT[3][] FROM range(4096) t(r)"));
}

TEST_CASE("Arrow scan of a sliced dict int32 with an unknown null count and no bitmap padding", "[arrow]") {
	// rows 1 to 7 of 8 entries, NULL at entries 2 and 5: the bitmap has exactly one byte
	std::vector<uint8_t> validity {0xDB};
	DictChild col(8, {});
	col.buffers[0] = validity.data();
	col.array.offset = 1;
	col.array.length = 7;
	col.array.null_count = -1;
	REQUIRE(ScanMatches(col.schema, col.array,
	                    "SELECT CASE WHEN r IN (2, 5) THEN NULL ELSE (10 * (r % 3 + 1))::INT END "
	                    "FROM range(1, 8) t(r)"));
}
