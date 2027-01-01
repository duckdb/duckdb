#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

namespace {

struct LoadedRowGroupState {
	idx_t loaded;
	idx_t total;
	bool finished_loading;
};

LoadedRowGroupState GetLoadedRowGroups(Connection &con, const string &table_name) {
	LoadedRowGroupState state {};
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse(table_name));
		auto &storage = table.Cast<DuckTableEntry>().GetStorage();
		auto row_groups = storage.GetRowGroupCollection()->GetRowGroups();
		{
			auto l = row_groups->Lock();
			state.loaded = row_groups->GetLoadedSegmentCount(l);
			state.finished_loading = row_groups->FinishedLoading();
		}
		state.total = storage.GetRowGroupCountWithoutLoading();
	});
	return state;
}

} // namespace

TEST_CASE("Cold LIMIT 1 and PK point lookup keep row groups lazily loaded", "[storage]") {
	if (STANDARD_VECTOR_SIZE < 2048) {
		return;
	}
	auto path = TestCreatePath("lazy_row_group_scan.db");
	DeleteDatabase(path);

	constexpr idx_t EXPECTED_ROW_GROUPS = 64;
	const idx_t row_group_size = STANDARD_VECTOR_SIZE;
	const idx_t row_count = EXPECTED_ROW_GROUPS * row_group_size;
	const int64_t expected_sum = NumericCast<int64_t>((row_count * (row_count - 1) / 2) * 10 + row_count * 7);

	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(
		    con.Query("ATTACH '" + path + "' AS lazy_db (ROW_GROUP_SIZE " + to_string(row_group_size) + ")"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE lazy_db.t (id BIGINT PRIMARY KEY, val BIGINT)"));
		// Use even ids so id = 1 is an in-range missing key that exercises an index scan instead of stats pruning.
		REQUIRE_NO_FAIL(con.Query("INSERT INTO lazy_db.t SELECT range * 2, range * 10 + 7 FROM range(" +
		                          to_string(row_count) + ")"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT lazy_db"));
	}

	// Cold PK point lookups (miss and hit) should not load all row groups.
	{
		DuckDB db(path);
		Connection con(db);

		auto initial = GetLoadedRowGroups(con, "t");
		REQUIRE(initial.total == EXPECTED_ROW_GROUPS);
		// DEBUG builds eagerly load all row groups during RowGroupCollection::Verify() on open.
		const bool lazy_on_open = !initial.finished_loading;
#ifndef DEBUG
		REQUIRE(lazy_on_open);
#endif
		if (lazy_on_open) {
			REQUIRE(initial.loaded == 0);
		}

		auto miss = con.Query("SELECT val FROM t WHERE id = 1");
		REQUIRE_NO_FAIL(*miss);
		REQUIRE(CHECK_COLUMN(miss, 0, {}));
		auto after_miss = GetLoadedRowGroups(con, "t");
		if (lazy_on_open) {
			REQUIRE(after_miss.loaded == 0);
			REQUIRE(!after_miss.finished_loading);
		}

		auto hit = con.Query("SELECT val FROM t WHERE id = 0");
		REQUIRE_NO_FAIL(*hit);
		REQUIRE(CHECK_COLUMN(hit, 0, {Value::BIGINT(7)}));
		auto after_hit = GetLoadedRowGroups(con, "t");
		if (lazy_on_open) {
			REQUIRE(after_hit.loaded == 1);
			REQUIRE(!after_hit.finished_loading);
		}
	}

	// Cold LIMIT 1 should stay lazy; a full scan finishes loading and transitions to ATOMIC claiming.
	{
		DuckDB db(path);
		Connection con(db);
		const bool lazy_on_open = !GetLoadedRowGroups(con, "t").finished_loading;
		REQUIRE_NO_FAIL(con.Query("SET threads = 1"));

		auto limited = con.Query("SELECT val FROM t LIMIT 1");
		REQUIRE_NO_FAIL(*limited);
		REQUIRE(limited->RowCount() == 1);
		auto after_limit = GetLoadedRowGroups(con, "t");
		REQUIRE(after_limit.total == EXPECTED_ROW_GROUPS);
		REQUIRE(after_limit.loaded > 0);
		if (lazy_on_open) {
			REQUIRE(after_limit.loaded < after_limit.total);
			REQUIRE(!after_limit.finished_loading);
		}

		REQUIRE_NO_FAIL(con.Query("RESET threads"));
		auto full = con.Query("SELECT count(*), sum(val)::BIGINT FROM t");
		REQUIRE_NO_FAIL(*full);
		REQUIRE(CHECK_COLUMN(full, 0, {Value::BIGINT(NumericCast<int64_t>(row_count))}));
		REQUIRE(CHECK_COLUMN(full, 1, {Value::BIGINT(expected_sum)}));
		auto after_full = GetLoadedRowGroups(con, "t");
		REQUIRE(after_full.loaded == after_full.total);
		REQUIRE(after_full.finished_loading);

		// Second full scan runs with all segments already loaded (ATOMIC claim mode).
		auto warm = con.Query("SELECT count(*), sum(val)::BIGINT FROM t");
		REQUIRE_NO_FAIL(*warm);
		REQUIRE(CHECK_COLUMN(warm, 0, {Value::BIGINT(NumericCast<int64_t>(row_count))}));
		REQUIRE(CHECK_COLUMN(warm, 1, {Value::BIGINT(expected_sum)}));
	}

	// Transaction-local rows should keep persistent row groups lazy on LIMIT 1 and scan cleanly across LOCKED/ATOMIC.
	{
		constexpr int64_t LOCAL_VAL = 10000000LL;
		const int64_t local_id = NumericCast<int64_t>(row_count * 2) + 1000;

		DuckDB db(path);
		Connection con(db);
		const bool lazy_on_open = !GetLoadedRowGroups(con, "t").finished_loading;
		REQUIRE_NO_FAIL(con.Query("SET threads = 1"));
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (" + to_string(local_id) + ", " + to_string(LOCAL_VAL) + ")"));

		auto limited = con.Query("SELECT val FROM t LIMIT 1");
		REQUIRE_NO_FAIL(*limited);
		REQUIRE(limited->RowCount() == 1);
		auto after_limit = GetLoadedRowGroups(con, "t");
		REQUIRE(after_limit.loaded > 0);
		if (lazy_on_open) {
			REQUIRE(after_limit.loaded < after_limit.total);
			REQUIRE(!after_limit.finished_loading);
		}

		REQUIRE_NO_FAIL(con.Query("RESET threads"));
		auto full = con.Query("SELECT count(*), sum(val)::BIGINT FROM t");
		REQUIRE_NO_FAIL(*full);
		REQUIRE(CHECK_COLUMN(full, 0, {Value::BIGINT(NumericCast<int64_t>(row_count + 1))}));
		REQUIRE(CHECK_COLUMN(full, 1, {Value::BIGINT(expected_sum + LOCAL_VAL)}));
		auto after_full = GetLoadedRowGroups(con, "t");
		REQUIRE(after_full.loaded == after_full.total);
		REQUIRE(after_full.finished_loading);

		REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
	}

	DeleteDatabase(path);
}
