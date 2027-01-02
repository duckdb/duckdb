#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "test_helpers.hpp"

using namespace duckdb; // NOLINT

TEST_CASE("Incremental checkpoint keeps persisted deletes unloaded", "[storage][checkpoint]") {
	auto path = TestCreatePath("checkpoint_lazy_deletes.db");
	DeleteDatabase(path);

	constexpr idx_t ROW_GROUP_SIZE = 6144;
	// Four row groups with deletes that cannot be merged into fewer row groups:
	// RG 0: sparse VALID_VALUES deletes
	// RG 1: dense INVALID_VALUES delete + BITMASK delete
	// RG 2: full-vector CONSTANT_INFO delete
	// RG 3: partial final vector delete
	const vector<idx_t> expected_committed = {6141, 3694, 4096, 5490};
	constexpr idx_t EXPECTED_TOTAL = 6141 + 3694 + 4096 + 5490;

	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db (ROW_GROUP_SIZE " + to_string(ROW_GROUP_SIZE) + ")"));
		REQUIRE_NO_FAIL(con.Query("USE db"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (id BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE other (x INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT range FROM range(23932)"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id IN (5, 100, 2050)"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 6144 AND id < 8094"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 8192 AND id < 8692"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 12288 AND id < 14336"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 22528 AND id < 22538"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	}

	{
		DuckDB db(path);
		Connection con(db);

		// AppendRequiresNewRowGroup must not eagerly load row groups from disk.
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			auto collection = storage.GetRowGroupCollection();
			auto row_groups = collection->GetRowGroups();
			{
				auto l = row_groups->Lock();
				REQUIRE(row_groups->GetLoadedSegmentCount(l) == 0);
				REQUIRE(row_groups->GetRowGroupCountWithoutLoading(l) == 4);
			}
			REQUIRE(storage.GetDataTableInfo()->AppendRequiresNewRowGroup(*collection, optional_idx(999999)));
			{
				auto l = row_groups->Lock();
				REQUIRE(row_groups->GetLoadedSegmentCount(l) == 0);
			}
		});

		// First incremental full checkpoint on an unrelated table must keep t's deletes unloaded.
		REQUIRE_NO_FAIL(con.Query("INSERT INTO other VALUES (1)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));

		auto verify_unloaded = [&]() {
			con.context->RunFunctionInTransaction([&]() {
				auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
				auto &storage = table.Cast<DuckTableEntry>().GetStorage();
				auto collection = storage.GetRowGroupCollection();
				REQUIRE(collection->GetRowGroupCountWithoutLoading() == expected_committed.size());
				for (idx_t i = 0; i < expected_committed.size(); i++) {
					auto rg = collection->GetRowGroup(NumericCast<int64_t>(i));
					REQUIRE(rg);
					REQUIRE(rg->HasUnloadedDeletes());
					REQUIRE(rg->GetVersionInfoIfLoaded() == nullptr);
					REQUIRE(rg->GetCommittedRowCount() == expected_committed[i]);
					REQUIRE(rg->HasUnloadedDeletes());
					REQUIRE(rg->GetVersionInfoIfLoaded() == nullptr);
				}
			});
		};
		verify_unloaded();

		// Second incremental full checkpoint hits the cached unloaded delete counts and keeps deletes unloaded.
		REQUIRE_NO_FAIL(con.Query("INSERT INTO other VALUES (2)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		verify_unloaded();

		// Scanning loads deletes; committed counts must match the unloaded counts.
		auto res = con.Query("SELECT count(*) FROM t");
		REQUIRE(CHECK_COLUMN(res, 0, {Value::BIGINT(EXPECTED_TOTAL)}));

		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			auto collection = storage.GetRowGroupCollection();
			for (idx_t i = 0; i < expected_committed.size(); i++) {
				auto rg = collection->GetRowGroup(NumericCast<int64_t>(i));
				REQUIRE(rg);
				REQUIRE(rg->GetVersionInfoIfLoaded() != nullptr);
				REQUIRE(rg->GetCommittedRowCount() == expected_committed[i]);
				// Repeated call hits the loaded RowVersionManager cache.
				REQUIRE(rg->GetCommittedRowCount() == expected_committed[i]);
			}
		});

		// Rolled-back delete leaves the loaded cache accurate.
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id = 0"));
		REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			auto rg = storage.GetRowGroupCollection()->GetRowGroup(0);
			REQUIRE(rg->GetCommittedRowCount() == expected_committed[0]);
		});

		// Uncommitted delete is not counted; committing it invalidates the cache populated while it was in flight.
		Connection writer(db);
		REQUIRE_NO_FAIL(writer.Query("BEGIN"));
		REQUIRE_NO_FAIL(writer.Query("DELETE FROM t WHERE id = 0"));
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			auto rg = storage.GetRowGroupCollection()->GetRowGroup(0);
			REQUIRE(rg->GetCommittedRowCount() == expected_committed[0]);
		});
		REQUIRE_NO_FAIL(writer.Query("COMMIT"));
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			auto rg = storage.GetRowGroupCollection()->GetRowGroup(0);
			REQUIRE(rg->GetCommittedRowCount() == expected_committed[0] - 1);
		});
	}

	DeleteDatabase(path);
}

TEST_CASE("Cold full checkpoint still vacuums unloaded deleted row groups", "[storage][checkpoint][vacuum]") {
	auto path = TestCreatePath("checkpoint_lazy_deletes_vacuum.db");
	DeleteDatabase(path);

	constexpr idx_t ROW_GROUP_SIZE = 6144;
	{
		DuckDB db(nullptr);
		Connection con(db);
		Connection reader(db);
		REQUIRE_NO_FAIL(con.Query("SET checkpoint_on_shutdown = false"));
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db (ROW_GROUP_SIZE " + to_string(ROW_GROUP_SIZE) + ")"));
		REQUIRE_NO_FAIL(con.Query("USE db"));
		REQUIRE_NO_FAIL(reader.Query("USE db"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (id BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE other (x INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT range FROM range(18432)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));

		// Keep a snapshot open so CHECKPOINT runs as CONCURRENT_CHECKPOINT and persists deletes without vacuuming.
		REQUIRE_NO_FAIL(reader.Query("BEGIN"));
		REQUIRE_NO_FAIL(reader.Query("SELECT count(*) FROM t"));

		// Delete 100% of RG 0 and >50% of RG 1 and RG 2 so a subsequent full checkpoint drops RG 0 and merges RG 1+2.
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id < 6144"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 6144 AND id < 9944"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE id >= 12288 AND id < 15888"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
		REQUIRE_NO_FAIL(reader.Query("ROLLBACK"));
	}

	{
		DuckDB db(path);
		Connection con(db);

		// Before checkpoint: all 3 row groups exist on disk (unvacuumed).
		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			REQUIRE(storage.GetRowGroupCountWithoutLoading() == 3);
		});

		// Full checkpoint must drop the empty RG 0 and merge RG 1 + RG 2 into 1 row group.
		REQUIRE_NO_FAIL(con.Query("INSERT INTO other VALUES (1)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));

		con.context->RunFunctionInTransaction([&]() {
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
			auto &storage = table.Cast<DuckTableEntry>().GetStorage();
			REQUIRE(storage.GetRowGroupCountWithoutLoading() == 1);
		});

		auto res = con.Query("SELECT count(*) FROM t");
		REQUIRE(CHECK_COLUMN(res, 0, {Value::BIGINT(18432 - 6144 - 3800 - 3600)}));
	}

	DeleteDatabase(path);
}
