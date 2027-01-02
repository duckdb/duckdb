#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"
#include "test_helpers.hpp"

#include <future>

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
	}

	// The old scan must stop at the rollback point even after row ID reuse.
	idx_t scanned = result.size();
	CHECK(scan.table_state.RemainingAssignmentRows() == offset - scanned);
	do {
		result.Reset();
		storage.Scan(tx, result, scan);
		scanned += result.size();
	} while (result.size());
	CHECK(scanned == offset);
	CHECK(scan.RowsScanned() == offset);
	CHECK(scan.table_state.vector_index == (offset + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE);

	if (regrow) {
		auto replacement = writer.Query("SELECT min(rowid) FROM t WHERE i < 0");
		REQUIRE(CHECK_COLUMN(replacement, 0, {Value::BIGINT(offset)}));
	}
	scan.ReleasePins();
	CHECK(segment.expired() == detached);
	reader.Commit();
}

TEST_CASE("A deleted row and a pending insert have different scan bounds", "[storage]") {
	if (STANDARD_VECTOR_SIZE < 2) {
		return;
	}
	DuckDB db(nullptr);
	Connection writer(db), reader(db);
	const idx_t n = STANDARD_VECTOR_SIZE;
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS SELECT i FROM range(" + to_string(2 * n - 1) + ") r(i)"));
	REQUIRE_NO_FAIL(writer.Query("DELETE FROM t WHERE i = " + to_string(n - 1)));
	auto &storage = StartAppend(reader, writer, "INSERT INTO t VALUES (-1)");
	auto &tx = DuckTransaction::Get(*reader.context, storage.GetAttached());
	auto group = storage.GetRowGroupCollection()->GetRowGroup(0);
	TableScanState scan;
	storage.InitializeScan(*reader.context, tx, scan, {StorageIndex(0)});
	DataChunk result;
	result.Initialize(Allocator::DefaultAllocator(), storage.GetTypes());

	// Both vectors hide their last row. Only the second can shrink during the scan.
	auto &prepared = scan.table_state.prepared_vector;
	for (idx_t i = 0; i < 2; i++) {
		REQUIRE(group->PrepareScan(TransactionData(tx), scan.table_state));
		REQUIRE(prepared.max_count == n);
		REQUIRE(prepared.visible_count == n - 1);
		if (i == 1) {
			FailCommit(writer, true);
			CHECK(scan.table_state.RemainingAssignmentRows() == n - 1);
		}
		result.Reset();
		storage.Scan(tx, result, scan);
		REQUIRE(result.size() == n - 1);
		CHECK(result.GetValue(0, 0) == Value::BIGINT(i * n));
		CHECK(result.GetValue(0, n - 2) == Value::BIGINT((i + 1) * n - 2));
	}
	reader.Commit();
}

TEST_CASE("A filtered scan stops at the reverted append when a LIST column grows again", "[storage]") {
	DuckDB db(nullptr);
	Connection writer(db), reader(db);
	REQUIRE_NO_FAIL(writer.Query(
	    "CREATE TABLE t AS SELECT i, i * 10 AS n, []::BIGINT[] AS l, [i, i]::BIGINT[2] AS a FROM range(2) r(i)"));
	auto &storage = StartAppend(reader, writer, "INSERT INTO t VALUES (2, 20, [1, 2], [2, 2])");
	auto &tx = DuckTransaction::Get(*reader.context, storage.GetAttached());

	// Only the pending append has any list elements when the reader initializes its child scan.
	TableScanState scan;
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(1)));
	storage.InitializeScan(
	    *reader.context, tx, scan,
	    {StorageIndex(0), StorageIndex(1), StorageIndex(2), StorageIndex(3), StorageIndex(COLUMN_IDENTIFIER_ROW_ID)},
	    filters);
	FailCommit(writer, true);
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO t VALUES (2, 20, [9], [9, 9])"));

	DataChunk result;
	auto scan_types = storage.GetTypes();
	scan_types.emplace_back(LogicalType::BIGINT);
	result.Initialize(Allocator::DefaultAllocator(), scan_types);
	storage.Scan(tx, result, scan);
	REQUIRE(result.size() == 1);
	CHECK(result.GetValue(0, 0) == Value::BIGINT(1));
	CHECK(result.GetValue(1, 0) == Value::BIGINT(10));
	CHECK(result.GetValue(2, 0) == Value::LIST(LogicalType::BIGINT, {}));
	CHECK(result.GetValue(3, 0) == Value::ARRAY(LogicalType::BIGINT, {Value::BIGINT(1), Value::BIGINT(1)}));
	CHECK(result.GetValue(4, 0) == Value::BIGINT(1));
	// Slicing the result can hide an extra read of the replacement row.
	auto &list_scan = scan.table_state.column_scans[2];
	CHECK(list_scan.offset_in_column == 2);
	CHECK(list_scan.child_states[1].offset_in_column == 0);
	CHECK(scan.table_state.column_scans[1].offset_in_column == 2);
	CHECK(scan.table_state.column_scans[3].child_states[1].offset_in_column == 4);
	CHECK(scan.table_state.column_scans[4].offset_in_column == 2);
	reader.Commit();
}

TEST_CASE("ALTER TABLE keeps the scan lock of shared columns", "[storage]") {
	const string alter = GENERATE("ADD COLUMN k INTEGER", "DROP COLUMN j", "ALTER j TYPE BIGINT");
	DuckDB db(nullptr);
	Connection reader(db), writer(db), current(db);
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS SELECT [42] AS l, 1 AS j"));
	reader.BeginTransaction();
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*reader.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"));
	auto old_group = table.GetStorage().GetRowGroupCollection()->GetRowGroup(0);

	REQUIRE_NO_FAIL(writer.Query("ALTER TABLE t " + alter));
	auto &storage = StartAppend(current, writer, "INSERT INTO t (l) VALUES ([99])");
	auto group = storage.GetRowGroupCollection()->GetRowGroup(0);
	REQUIRE_FALSE(RefersToSameObject(*old_group, *group));
	REQUIRE(RefersToSameObject(old_group->GetRawColumnData(0), group->GetRawColumnData(0)));
	CHECK(RefersToSameObject(old_group->GetScanLock(), group->GetScanLock()));

	FailCommit(writer, false);
	auto result = reader.Query("SELECT l[1] FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	CHECK(result->RowCount() == 1);
}

TEST_CASE("A type change in an altered table skips the reverted append", "[storage]") {
	DuckDB db(nullptr);
	Connection writer(db), other(db);
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS SELECT 'committed' AS s"));
	StartAppend(other, writer, "INSERT INTO t SELECT 'reverted' FROM range(4096)");
	REQUIRE_NO_FAIL(other.Query("ALTER TABLE t ADD COLUMN k INTEGER"));
	REQUIRE_THROWS_WITH(writer.Commit(), Catch::Contains("another transaction has altered"));

	REQUIRE_NO_FAIL(other.Query("ALTER TABLE t ALTER s TYPE VARCHAR USING "
	                            "CASE WHEN s = 'committed' THEN s ELSE error('read a row that is gone') END"));
}

TEST_CASE("A scan of an altered table stops at the reverted append", "[storage]") {
	const string alter = GENERATE("ADD COLUMN k INTEGER", "DROP COLUMN j", "ALTER j TYPE VARCHAR");
	DuckDB db(nullptr);
	Connection writer(db), reader(db);
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS SELECT [i] AS l, i AS j FROM range(1) r(i)"));
	StartAppend(reader, writer, "INSERT INTO t SELECT [i], i FROM range(4096) r(i)");
	REQUIRE_NO_FAIL(reader.Query("ALTER TABLE t " + alter));
	auto &table =
	    Catalog::GetEntry<TableCatalogEntry>(*reader.context, QualifiedName(INVALID_CATALOG, DEFAULT_SCHEMA, "t"));
	auto &storage = table.GetStorage();
	auto &tx = DuckTransaction::Get(*reader.context, storage.GetAttached());
	TableScanState scan;
	storage.InitializeScan(*reader.context, tx, scan, {StorageIndex(0)});
	DataChunk result;
	result.Initialize(Allocator::DefaultAllocator(), {storage.GetTypes()[0]});
	storage.Scan(tx, result, scan);
	REQUIRE(result.size() == 1);

	REQUIRE_THROWS_WITH(writer.Commit(), Catch::Contains("another transaction has altered"));
	result.Reset();
	REQUIRE_NOTHROW(storage.Scan(tx, result, scan));
	CHECK(result.size() == 0);
}

TEST_CASE("A failed insert in an ALTER copy does not shorten later scans", "[storage]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT [0] AS l, 0 AS k"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE t ADD COLUMN j INTEGER"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT [i], i, i FROM range(1, 11) r(i)"));
	REQUIRE_NO_FAIL(con.Query("SET debug_force_commit_failure = true"));
	REQUIRE_THROWS_WITH(con.Commit(), Catch::Contains("Forced commit failure"));
	REQUIRE_NO_FAIL(con.Query("SET debug_force_commit_failure = false"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT [i], i FROM range(1, 11) r(i)"));

	auto result = con.Query("SELECT count(DISTINCT k) FROM t");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {11}));
}

TEST_CASE("Read-ahead and deferred scans stop at a reverted append", "[storage]") {
	auto path = TestCreatePath("reverted_scan_io.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection writer(db), reader(db);
	REQUIRE_NO_FAIL(writer.Query("SET storage_block_prefetch = 'always_prefetch'"));
	REQUIRE_NO_FAIL(writer.Query("SET initial_column_segment_size = 8"));
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS SELECT 0::BIGINT AS i"));
	REQUIRE_NO_FAIL(reader.Query("PRAGMA verify_parallelism"));
	auto &storage =
	    StartAppend(reader, writer, "INSERT INTO t SELECT 1 FROM range(" + to_string(2 * STANDARD_VECTOR_SIZE) + ")");
	auto &tx = DuckTransaction::Get(*reader.context, storage.GetAttached());

	// The first segment rejects i = 1, so read-ahead would look up the next one.
	ParallelTableScanState parallel;
	storage.InitializeParallelScan(*reader.context, parallel, {ColumnIndex(0)});
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(1)));
	TableScanState first, second;
	first.Initialize({StorageIndex(0)}, *reader.context, filters);
	REQUIRE(storage.NextParallelScan(*reader.context, parallel, first).IsValid());
	REQUIRE(first.table_state.GetRowGroup()->GetNode().PrepareScan(TransactionData(tx), first.table_state));

	// With verify_parallelism the second claim starts in the appended rows.
	second.Initialize({StorageIndex(0)}, *reader.context);
	REQUIRE(storage.NextParallelScan(*reader.context, parallel, second, false).IsValid());
	REQUIRE(second.table_state.vector_index == 1);

	FailCommit(writer, false);
	vector<unique_ptr<AsyncTask>> tasks;
	CHECK_NOTHROW(first.table_state.PrepareScanIO(tx, tasks, true));
	REQUIRE_NOTHROW(second.InitializeColumnScans());
	CHECK(second.table_state.RemainingAssignmentRows() == 0);
	CHECK_FALSE(second.table_state.PrepareScanIO(tx, tasks));
	CHECK_FALSE(storage.NextParallelScan(*reader.context, parallel, second, false).IsValid());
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

#ifndef DUCKDB_NO_THREADS
TEST_CASE("A pushed-down filter can wait for a reverted append", "[storage]") {
	DuckDB db(nullptr);
	Connection writer(db), reader(db);

	// Bound the wait so holding a scan lock across the filter fails the test without hanging it.
	std::future<void> commit;
	bool rollback_finished = false;
	auto wait_for_revert = [&](DataChunk &args, ExpressionState &, Vector &result) {
		commit = std::async(std::launch::async, [&] { writer.Commit(); });
		rollback_finished = commit.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
		result.Reference(args.data[0]);
	};
	CreateScalarFunctionInfo info(
	    ScalarFunction("wait_for_revert", {LogicalType::BOOLEAN}, LogicalType::BOOLEAN, wait_for_revert));
	reader.context->RegisterFunction(info);
	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE t AS SELECT true AS b, [42] AS l"));
	auto &storage = StartAppend(reader, writer, "INSERT INTO t VALUES (false, [99])");
	auto group = storage.GetRowGroupCollection()->GetRowGroup(0);
	REQUIRE(group->count == 2);
	REQUIRE_NO_FAIL(writer.Query("SET debug_force_commit_failure = true"));

	const string sql = "SELECT l[1] FROM t WHERE wait_for_revert(b)";
	auto plan = reader.Query("EXPLAIN " + sql);
	REQUIRE_NO_FAIL(*plan);
	REQUIRE_THAT(plan->ToString(), Catch::Contains("Filters: wait_for_revert(b)"));
	REQUIRE_FALSE(commit.valid());
	auto result = reader.Query(sql);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE(result->RowCount() == 1);
	REQUIRE(commit.valid());
	CHECK(rollback_finished);
	REQUIRE_THROWS_WITH(commit.get(), Catch::Contains("Forced commit failure"));
	REQUIRE_NO_FAIL(writer.Query("SET debug_force_commit_failure = false"));
	CHECK(group->count == 1);
	reader.Commit();
}
#endif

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
