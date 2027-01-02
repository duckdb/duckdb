#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"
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

// Run the append phase of the commit, leaving the new rows uncommitted.
DataTable &StartAppend(Connection &reader, Connection &writer, const string &insert, bool late_reader = false) {
	if (!late_reader) {
		reader.BeginTransaction();
	}
	writer.BeginTransaction();
	auto &context = late_reader ? *writer.context : *reader.context;
	auto &table = Catalog::GetEntry<TableCatalogEntry>(context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"));
	REQUIRE_NO_FAIL(writer.Query(insert));
	LocalStorage::Get(*writer.context, table.catalog).Commit(writer.context->GetContext(), nullptr);
	if (late_reader) {
		reader.BeginTransaction();
	}
	return table.GetStorage();
}

void FailCommit(Connection &writer, bool conflict) {
	if (conflict) {
		// A catalog conflict aborts the commit before the append gets a commit ID.
		Connection other(DatabaseInstance::GetDatabase(*writer.context));
		REQUIRE_NO_FAIL(other.Query("COMMENT ON TABLE t IS 'x'"));
		REQUIRE_THROWS_WITH(writer.Commit(), Catch::Contains("another transaction has"));
	} else {
		REQUIRE_NO_FAIL(writer.Query("SET debug_force_commit_failure = true"));
		REQUIRE_THROWS_WITH(writer.Commit(), Catch::Contains("Forced commit failure"));
		REQUIRE_NO_FAIL(writer.Query("SET debug_force_commit_failure = false"));
	}
}

} // namespace

TEST_CASE("Scans and fetches skip a reverted append", "[storage]") {
	const idx_t offset = GENERATE(1U, STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE + 1);
	const bool conflict = GENERATE(false, true);
	const bool prepare_only = GENERATE(false, true);
	const bool regrow = GENERATE(false, true);
	const bool detached = offset == 1 && !prepare_only;
	const bool late_reader = detached && GENERATE(false, true);
	DuckDB db(nullptr);
	Connection writer(db), reader(db);
	// One BIGINT fills the first segment. Skipping the nested columns also reads their list offsets.
	REQUIRE_NO_FAIL(writer.Query("SET initial_column_segment_size = 8"));
	const string rows = "SELECT i, [i] AS l, map([i], [i]) AS m, {'a': [i]} AS s FROM ";
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS " + rows + "range(" + to_string(offset) + ") r(i)"));
	const idx_t append_count = offset == 1 ? 2 * STANDARD_VECTOR_SIZE : 1;
	const auto insert = "INSERT INTO t " + rows + "range(-" + to_string(append_count) + ", 0) r(i)";
	auto &storage = StartAppend(reader, writer, insert, late_reader);
	auto &tx = DuckTransaction::Get(*reader.context, storage.GetAttached());
	auto group = storage.GetRowGroupCollection()->GetRowGroup(0);
	REQUIRE(group->count == offset + append_count);

	TableScanState scan;
	storage.InitializeScan(*reader.context, tx, scan,
	                       {StorageIndex(0), StorageIndex(1), StorageIndex(2), StorageIndex(3)});
	DataChunk result;
	result.Initialize(Allocator::DefaultAllocator(), storage.GetTypes());
	REQUIRE(group->PrepareScan(TransactionData(tx), scan.table_state));
	if (!prepare_only) {
		storage.Scan(tx, result, scan);
		REQUIRE(result.size() == MinValue<idx_t>(offset, STANDARD_VECTOR_SIZE));
	}
	auto &tree = group->GetRawColumnData(0).GetSegmentTree();
	auto &current = scan.table_state.column_scans[0].current;
	weak_ptr<ColumnSegment> segment = current;
	weak_ptr<ColumnSegment> tail = tree.GetSegment(group->count - 1)->ReferenceNode();
	FailCommit(writer, conflict);
	REQUIRE(group->count == offset);
	REQUIRE_FALSE(segment.expired());
	if (offset == 1) {
		// No scan reached the last segment of this multi-vector append.
		CHECK(tail.expired());
	}

	// A checkpoint can compress insert IDs while the reader still holds the row IDs.
	group->CompressVersionInfo(tx.GetSnapshotView().visibility_bound);
	const idx_t offsets[] = {offset, 0, offset - 1, offset, 0};
	SelectionVector batch(5);
	REQUIRE(group->Fetch(tx, offsets, 5, batch) == 3);
	CHECK(batch.get_index(0) == 1);
	CHECK(batch.get_index(1) == 2);
	CHECK(batch.get_index(2) == 4);

	if (regrow) {
		REQUIRE_NO_FAIL(writer.Query(insert));
		REQUIRE(group->count == offset + append_count);
		if (detached) {
			CHECK_FALSE(scan.table_state.column_scans[0].AdvanceSegment());
		}
		group->CompressVersionInfo(tx.GetSnapshotView().visibility_bound);
		CHECK(group->Fetch(tx, offsets, 1, batch) == 0);
		auto replacement = writer.Query("SELECT min(rowid) FROM t WHERE i < 0");
		REQUIRE(CHECK_COLUMN(replacement, 0, {Value::BIGINT(offset)}));
	}
	scan.ReleasePins();
	CHECK(segment.expired() == detached);
	reader.Commit();
}

TEST_CASE("Registered casts stay above the scan of a struct field", "[storage]") {
	const bool nested = GENERATE(false, true);
	DuckDB db(nullptr);
	Connection con(db);
	const string source = nested ? "[42::SMALLINT]" : "42::SMALLINT";
	const string target = nested ? "VARCHAR[]" : "VARCHAR";
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT {'a': " + source + "} AS s"));
	auto cast = [](Vector &, Vector &result, idx_t count, CastParameters &) {
		result.Reference(Value("custom"), count_t(count));
		return true;
	};
	CastFunctionSet::Get(*con.context)
	    .RegisterCastFunction(LogicalType::SMALLINT, LogicalType::VARCHAR, BoundCastInfo(cast));
	const string sql = "SELECT CAST(s.a AS " + target + ") FROM t";
	auto plan = con.Query("EXPLAIN " + sql);
	REQUIRE_NO_FAIL(*plan);
	CHECK_THAT(plan->ToString(), Catch::Contains("Projections: s.a"));
	CHECK_THAT(plan->ToString(), Catch::Contains("CAST(s AS " + target + ")"));
	auto result = con.Query(sql);
	if (nested) {
		CHECK(CHECK_COLUMN(result, 0, {Value::LIST(LogicalType::VARCHAR, {Value("custom")})}));
	} else {
		CHECK(CHECK_COLUMN(result, 0, {Value("custom")}));
	}
}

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
