#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

using namespace duckdb;

TEST_CASE("A kept dictionary scan result can be released after DETACH", "[storage][compression]") {
	if (STANDARD_VECTOR_SIZE < 1024) {
		return;
	}
	string compression;
	string attach_options;
	SECTION("dictionary") {
		// the plain dictionary codec is only written for storage versions before v1.3.0
		compression = "dictionary";
		attach_options = " (STORAGE_VERSION 'v1.1.0')";
	}
	SECTION("dict_fsst") {
		compression = "dict_fsst";
	}
	auto path = TestCreatePath("release_after_detach_" + compression + ".db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS d" + attach_options));
	REQUIRE_NO_FAIL(con.Query("SET force_compression='" + compression + "'"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE d.data AS SELECT 'a long dictionary value ' || (i % 4) AS v FROM range(20480) t(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT d"));

	// keep the first scanned chunk after its scan state is gone
	DataChunk held;
	held.Initialize(*con.context, {LogicalType::VARCHAR});
	con.BeginTransaction();
	{
		auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName("d", DEFAULT_SCHEMA, "data"))
		                  .Cast<DuckTableEntry>();
		auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
		vector<StorageIndex> column_ids;
		column_ids.emplace_back(0);
		TableScanState state;
		table.GetStorage().InitializeScan(*con.context, transaction, state, column_ids);
		table.GetStorage().Scan(transaction, held, state);
	}
	con.Commit();
	REQUIRE(held.size() > 0);

	// the result pins a block of the detached database, releasing it must not reach the destroyed block manager
	REQUIRE_NO_FAIL(con.Query("DETACH d"));
	for (idx_t row = 0; row < held.size(); row++) {
		REQUIRE(held.GetValue(0, row) == Value("a long dictionary value " + std::to_string(row % 4)));
	}
	held.Destroy();
	REQUIRE_NO_FAIL(con.Query("SELECT 42"));
}
