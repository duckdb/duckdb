#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "test_helpers.hpp"

#include <thread>

using namespace duckdb;

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Releasing the last reference to a block while the database is detached", "[api]") {
	auto path = TestCreatePath("release_during_detach.db");

	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET force_compression='dict_fsst'"));
	for (idx_t round = 0; round < 10; round++) {
		DeleteDatabase(path);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS d"));
		REQUIRE_NO_FAIL(con.Query(
		    "CREATE TABLE d.data AS SELECT 'a long dictionary value ' || (i % 4) AS v FROM range(20480) t(i)"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT d"));

		// keep the first scanned chunk: its dictionary vector pins the block
		DataChunk held;
		held.Initialize(*con.context, {LogicalType::VARCHAR});
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		{
			const QualifiedName name(Identifier("d"), Identifier(DEFAULT_SCHEMA), Identifier("data"));
			auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, name).Cast<DuckTableEntry>();
			auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
			vector<StorageIndex> column_ids;
			column_ids.emplace_back(0);
			TableScanState state;
			table.GetStorage().InitializeScan(*con.context, transaction, state, column_ids);
			table.GetStorage().Scan(transaction, held, state);
		}
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		REQUIRE(held.size() > 0);
		REQUIRE(held.GetValue(0, 0) == Value("a long dictionary value 0"));

		// without the table, the kept chunk is the last owner of the block
		REQUIRE_NO_FAIL(con.Query("DROP TABLE d.data"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT d"));

		// another thread releases the chunk while the database is detached
		std::thread releaser([&] { held.Destroy(); });
		REQUIRE_NO_FAIL(con.Query("DETACH d"));
		releaser.join();
	}
	DeleteDatabase(path);
}
#endif
