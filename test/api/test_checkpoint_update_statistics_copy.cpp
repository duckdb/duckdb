#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

static void RunCase(const string &name, const vector<string> &widen) {
	auto path = TestCreatePath(name);
	DeleteDatabase(path);
	DuckDB db(path);
	Connection setup(db);
	Connection holder(db);
	Connection reader(db);

	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t AS SELECT i, i AS v FROM range(300000) r(i)"));
	REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
	for (auto &query : widen) {
		REQUIRE_NO_FAIL(setup.Query(query));
	}
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE other AS SELECT 1 AS x"));

	// the scan keeps the old row groups, whose column shares the update segment with the rewritten one
	auto scan = OpenStream(holder, "SELECT * FROM t");
	REQUIRE(scan->Fetch());
	REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));

	bool pending_after_clear = false;
	bool pruning_copy_includes_updates = false;
	bool fresh_copy_pending = true;
	int64_t copied_min = 0;
	reader.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<TableCatalogEntry>(*reader.context, QualifiedName::Parse("t"));
		auto &storage = table.Cast<DuckTableEntry>().GetStorage();
		auto partitions = storage.GetPartitionStats(*reader.context);
		REQUIRE(!partitions.empty());
		auto &row_group = *partitions[0].partition_row_group;
		auto stats = row_group.GetColumnStatistics(StorageIndex(1));
		copied_min = NumericStats::Min(*stats).GetValue<int64_t>();
		// the copy that ORDER BY ... LIMIT pruning takes
		storage.GetRowGroupCollection()->GetRowGroup(0)->GetStatistics(StorageIndex(1), pruning_copy_includes_updates);
		// the old row groups go away, and with them the last column that shares the segment
		scan.reset();
		REQUIRE_NO_FAIL(holder.Query("SELECT 42"));
		pending_after_clear = row_group.HasPendingWrites();
		// the segment is cleared, so statistics read now are exact again
		auto fresh = storage.GetPartitionStats(*reader.context);
		REQUIRE(!fresh.empty());
		fresh_copy_pending = fresh[0].partition_row_group->HasPendingWrites();
	});
	// the copies list a value no row holds, so they must not count as exact
	REQUIRE(copied_min == -1);
	REQUIRE(pruning_copy_includes_updates);
	REQUIRE(pending_after_clear);
	REQUIRE(!fresh_copy_pending);
}

TEST_CASE("Statistics copied before an older column clears the update segment", "[storage][checkpoint]") {
	SECTION("rolled back update") {
		RunCase("checkpoint_update_statistics_copy_rollback.db",
		        {"BEGIN", "UPDATE t SET v = -1 WHERE i = 0", "ROLLBACK"});
	}
	SECTION("overwritten update") {
		RunCase("checkpoint_update_statistics_copy_overwrite.db",
		        {"UPDATE t SET v = -1 WHERE i = 0", "UPDATE t SET v = 0 WHERE i = 0"});
	}
}
