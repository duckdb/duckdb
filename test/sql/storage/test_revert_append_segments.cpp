#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/standard_column_data.hpp"
#include "duckdb/storage/table/validity_column_data.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

// Appends an empty transient segment that starts after a gap in the row ids, past the end of the column
idx_t AppendSegmentAfterGap(ClientContext &context, ColumnData &column) {
	auto &segment_tree = column.GetSegmentTree();
	auto lock = segment_tree.Lock();
	auto end = segment_tree.GetLastSegment(lock)->GetRowEnd();
	auto &db = DatabaseInstance::GetDatabase(context);
	auto function = DBConfig::GetConfig(db).GetCompressionFunction(CompressionType::COMPRESSION_UNCOMPRESSED,
	                                                               column.type.InternalType());
	auto segment = ColumnSegment::CreateTransientSegment(
	    db, function.get(), column.type, column.GetBlockManager().GetBlockSize(), column.GetBlockManager());
	segment_tree.AppendSegment(lock, shared_ptr<ColumnSegment>(std::move(segment)), end + STANDARD_VECTOR_SIZE);
	return end;
}

} // namespace

TEST_CASE("Test that reverting an append to a row in a gap of the column segment tree reports corruption",
          "[storage]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT range FROM range(100)"));

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"))
	        .Cast<DuckTableEntry>();
	auto &column = table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0);
	auto end = AppendSegmentAfterGap(*con.context, column);
	REQUIRE(end == 100);

	// the row lies in the gap before the appended segment
	REQUIRE_THROWS_WITH(column.RevertAppend(UnsafeNumericCast<row_t>(end)), Catch::Contains("Corrupted segment tree"));
	{
		auto &segment_tree = column.GetSegmentTree();
		auto lock = segment_tree.Lock();
		REQUIRE(segment_tree.GetSegmentCount(lock) == 2);
		idx_t segment_index;
		REQUIRE(!segment_tree.TryGetSegmentIndex(lock, end, segment_index));
		REQUIRE_THROWS_WITH(segment_tree.GetSegmentIndex(lock, end), Catch::Contains("Corrupted segment tree"));
	}
	REQUIRE(column.count == 100);
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
}

namespace {

struct ValidityAppendAllocationFailure : PrivateAllocatorData {
	static ValidityAppendAllocationFailure &Install(DBConfig &config) {
		auto state = make_uniq<ValidityAppendAllocationFailure>();
		auto &result = *state;
		config.options.enable_block_allocator = false;
		config.allocator = make_uniq<Allocator>(
		    [](PrivateAllocatorData *data, idx_t size) -> data_ptr_t {
			    auto &failure = data->Cast<ValidityAppendAllocationFailure>();
			    if (size >= failure.minimum_size.load(std::memory_order_relaxed)) {
				    failure.failed_allocations.fetch_add(1, std::memory_order_relaxed);
				    return nullptr;
			    }
			    return Allocator::DefaultAllocator().AllocateData(size);
		    },
		    [](PrivateAllocatorData *, data_ptr_t ptr, idx_t size) {
			    Allocator::DefaultAllocator().FreeData(ptr, size);
		    },
		    [](PrivateAllocatorData *, data_ptr_t ptr, idx_t old_size, idx_t size) {
			    return Allocator::DefaultAllocator().ReallocateData(ptr, old_size, size);
		    },
		    std::move(state));
		return result;
	}

	void FailAllocationsAtLeast(idx_t size) {
		minimum_size.store(size, std::memory_order_relaxed);
	}

	void Disable() {
		minimum_size.store(NumericLimits<idx_t>::Maximum(), std::memory_order_relaxed);
	}

	atomic<idx_t> minimum_size {NumericLimits<idx_t>::Maximum()};
	atomic<idx_t> failed_allocations {0};
};

} // namespace

TEST_CASE("Test that OOM while opening a new validity segment after a NULL preserves verification", "[storage]") {
	DBConfig config;
	auto &failure = ValidityAppendAllocationFailure::Install(config);
	DuckDB db(nullptr, &config);
	Connection con(db);

	constexpr idx_t INITIAL_SEGMENT_SIZE = 256;
	const idx_t validity_segment_size = MaxValue<idx_t>(INITIAL_SEGMENT_SIZE, ValidityMask::STANDARD_MASK_SIZE);
	const idx_t validity_segment_rows =
	    (validity_segment_size / ValidityMask::STANDARD_MASK_SIZE) * STANDARD_VECTOR_SIZE;
	const idx_t initial_rows = validity_segment_rows - 1;

	REQUIRE_NO_FAIL(con.Query(StringUtil::Format("SET initial_column_segment_size = %llu", INITIAL_SEGMENT_SIZE)));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (v TINYINT)"));
	REQUIRE_NO_FAIL(con.Query(StringUtil::Format("INSERT INTO t SELECT 1::TINYINT FROM range(%llu)", initial_rows)));

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (NULL), (2)"));

	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
	BlockAllocator::Get(*db.instance).FlushAll();
	failure.FailAllocationsAtLeast(buffer_manager.GetTemporaryBlockManager().GetBlockSize());

	auto result = con.Query("COMMIT");
	failure.Disable();

	REQUIRE(failure.failed_allocations.load() > 0);
	REQUIRE(result->HasError());
	REQUIRE(result->GetErrorType() != ExceptionType::INTERNAL);
	REQUIRE(StringUtil::Contains(result->GetError(), "Failed to allocate block"));

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	{
		auto &table =
		    Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"))
		        .Cast<DuckTableEntry>();
		auto &column =
		    table.GetStorage().GetRowGroupCollection()->GetRowGroup(0)->GetRawColumnData(0).Cast<StandardColumnData>();
		auto &validity = column.GetValidityData();
		auto &segment = validity.GetSegmentTree().GetRootSegment()->GetNode();
		REQUIRE(segment.GetStats().CanHaveNull());
	}
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	result = con.Query("SELECT count(*), count(v) FROM t");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(UnsafeNumericCast<int64_t>(initial_rows))}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BIGINT(UnsafeNumericCast<int64_t>(initial_rows))}));
}
