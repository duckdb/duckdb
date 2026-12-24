#include "catch.hpp"

#include "arrow/arrow_test_helper.hpp"
#include "duckdb/common/adbc/single_batch_array_stream.hpp"
#include "duckdb/common/limits.hpp"

#include <string>
#include <utility>
#include <vector>

using namespace duckdb;

namespace {

void OffsetBoundsReleaseSchema(ArrowSchema *schema) {
	schema->release = nullptr;
}

void OffsetBoundsReleaseArray(ArrowArray *array) {
	array->release = nullptr;
}

//! A list column whose offsets (and, for list views, sizes) are supplied verbatim
template <class OFFSET_TYPE>
struct OffsetBoundsColumn {
	OffsetBoundsColumn(std::vector<OFFSET_TYPE> offsets_p, std::vector<OFFSET_TYPE> sizes_p,
	                   std::vector<int32_t> values_p)
	    : offsets(std::move(offsets_p)), sizes(std::move(sizes_p)), values(std::move(values_p)) {
		const auto is_view = !sizes.empty();

		child_schema.format = "i";
		child_schema.name = "item";
		child_schema.flags = 2;
		child_schema.release = OffsetBoundsReleaseSchema;
		child_buffers[0] = nullptr;
		child_buffers[1] = values.data();
		child_array.length = int64_t(values.size());
		child_array.n_buffers = 2;
		child_array.buffers = child_buffers;
		child_array.release = OffsetBoundsReleaseArray;

		if (is_view) {
			schema.format = sizeof(OFFSET_TYPE) == sizeof(int32_t) ? "+vl" : "+vL";
		} else {
			schema.format = sizeof(OFFSET_TYPE) == sizeof(int32_t) ? "+l" : "+L";
		}
		schema.name = "a";
		schema.flags = 2;
		schema.n_children = 1;
		schema.children = schema_children;
		schema.release = OffsetBoundsReleaseSchema;
		schema_children[0] = &child_schema;

		buffers[0] = nullptr;
		buffers[1] = offsets.data();
		buffers[2] = sizes.data();
		array.length = int64_t(is_view ? sizes.size() : offsets.size() - 1);
		array.n_buffers = is_view ? 3 : 2;
		array.buffers = buffers;
		array.n_children = 1;
		array.children = array_children;
		array.release = OffsetBoundsReleaseArray;
		array_children[0] = &child_array;
	}
	OffsetBoundsColumn(const OffsetBoundsColumn &) = delete;

	std::vector<OFFSET_TYPE> offsets;
	std::vector<OFFSET_TYPE> sizes;
	std::vector<int32_t> values;
	const void *child_buffers[2];
	const void *buffers[3];
	ArrowSchema *schema_children[1];
	ArrowArray *array_children[1];
	ArrowSchema child_schema {};
	ArrowSchema schema {};
	ArrowArray child_array {};
	ArrowArray array {};
};

struct OffsetBoundsScanResult {
	bool failed = false;
	string error;
	string rows;
};

OffsetBoundsScanResult ScanOffsetBoundsColumn(ArrowSchema &column_schema, ArrowArray &column_array) {
	ArrowSchema *schema_children[1] = {&column_schema};
	ArrowSchema record_schema {};
	record_schema.format = "+s";
	record_schema.n_children = 1;
	record_schema.children = schema_children;
	record_schema.release = OffsetBoundsReleaseSchema;

	ArrowArray *array_children[1] = {&column_array};
	const void *buffers[1] = {nullptr};
	ArrowArray record_array {};
	record_array.length = column_array.length;
	record_array.n_buffers = 1;
	record_array.buffers = buffers;
	record_array.n_children = 1;
	record_array.children = array_children;
	record_array.release = OffsetBoundsReleaseArray;

	OffsetBoundsScanResult result;
	ArrowArrayStream stream {};
	AdbcError error {};
	if (duckdb_adbc::BatchToArrayStream(&record_array, &record_schema, &stream, &error) != ADBC_STATUS_OK) {
		result.failed = true;
		result.error = "could not create the array stream";
		return result;
	}

	DuckDB db(nullptr);
	Connection con(db);
	auto factory = ArrowTestHelper::ConstructArrowScan(stream);
	auto query_result = con.Query(ArrowTestHelper::ArrowScanSelect(factory));
	if (query_result->HasError()) {
		result.failed = true;
		result.error = query_result->GetError();
		return result;
	}
	for (auto &row : query_result->Collection().Rows()) {
		result.rows += row.GetValue(0).ToString() + ";";
	}
	return result;
}

} // namespace

TEST_CASE("Arrow scan of a list with decreasing offsets", "[arrow]") {
	// the second entry would have a length of 2 - 4, which wraps around
	OffsetBoundsColumn<uint32_t> list_column({0, 4, 2}, {}, {0, 1, 2, 3, 4});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list offsets must be non-decreasing"));
}

TEST_CASE("Arrow scan of a large list with decreasing offsets", "[arrow]") {
	OffsetBoundsColumn<uint64_t> list_column({0, 4, 2}, {}, {0, 1, 2, 3, 4});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list offsets must be non-decreasing"));
}

TEST_CASE("Arrow scan of a list whose offsets exceed the child array", "[arrow]") {
	OffsetBoundsColumn<uint32_t> list_column({0, 100}, {}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list offsets must lie within the child array"));
}

TEST_CASE("Arrow scan of a list view whose sizes exceed the child array", "[arrow]") {
	OffsetBoundsColumn<uint32_t> list_column({0, 1}, {100, 1}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a list view whose offset exceeds the child array", "[arrow]") {
	// the size fits the child array, but the offset it starts from is past the end
	OffsetBoundsColumn<uint32_t> list_column({5}, {1}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a large list view whose offset exceeds the child array", "[arrow]") {
	OffsetBoundsColumn<uint64_t> large_list_column({5}, {1}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(large_list_column.schema, large_list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a list view whose offset and size exceed the child array together", "[arrow]") {
	// the offset and the size are each within the child array, but their sum is not
	OffsetBoundsColumn<uint32_t> list_column({1}, {4}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a large list view whose offset and size exceed the child array together", "[arrow]") {
	OffsetBoundsColumn<uint64_t> list_column({1}, {4}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a list view whose offset and size wrap around", "[arrow]") {
	// the offset is within the child array and the size only fits if the sum wraps in the offset type
	OffsetBoundsColumn<uint32_t> list_column({1}, {0xFFFFFFFF}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a large list view whose offset and size wrap around", "[arrow]") {
	OffsetBoundsColumn<uint64_t> list_column({1}, {NumericLimits<uint64_t>::Maximum()}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(result.failed);
	REQUIRE(StringUtil::Contains(result.error, "Arrow list view entries must lie within the child array"));
}

TEST_CASE("Arrow scan of a list with valid offsets", "[arrow]") {
	OffsetBoundsColumn<uint32_t> list_column({0, 2, 5}, {}, {0, 1, 2, 3, 4});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(!result.failed);
	REQUIRE(result.rows == "[0, 1];[2, 3, 4];");
}

TEST_CASE("Arrow scan of a list view that ends with an empty list", "[arrow]") {
	// the last entry starts at the end of the child array, which is valid for a size of 0
	OffsetBoundsColumn<uint32_t> list_column({0, 4}, {4, 0}, {0, 1, 2, 3});
	auto result = ScanOffsetBoundsColumn(list_column.schema, list_column.array);
	REQUIRE(!result.failed);
	REQUIRE(result.rows == "[0, 1, 2, 3];[];");
}
