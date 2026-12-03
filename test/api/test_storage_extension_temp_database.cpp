#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

struct TempStorageExtension : StorageExtension {
	TempStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &, AttachOptions &) -> unique_ptr<Catalog> {
			return make_uniq_base<Catalog, DuckCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

} // namespace

TEST_CASE("Test a storage extension database that replaces the temporary objects", "[api]") {
	DBConfig config;
	auto extension = make_shared_ptr<TempStorageExtension>();
	StorageExtension::Register(config, "temp_storage", extension);
	DuckDB db(nullptr, &config);
	Connection con(db);
	auto &context = *con.context;

	AttachInfo info;
	info.name = TEMP_CATALOG;
	info.path = IN_MEMORY_PATH;
	AttachOptions options(DBConfig::GetConfig(context).options);
	options.access_mode = AccessMode::READ_WRITE;
	auto temp_db = make_shared_ptr<AttachedDatabase>(*db.instance, Catalog::GetSystemCatalog(context), *extension,
	                                                 context, Identifier(TEMP_CATALOG), info, options);
	temp_db->SetTemporaryDatabase();
	temp_db->Initialize(context);
	context.client_data->temporary_objects = std::move(temp_db);

	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS other"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE other.target (i INTEGER)"));

	// writing the temp database first must not make it the one database the transaction writes
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("CREATE TEMPORARY TABLE tmp AS SELECT 42 AS i"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO other.target SELECT i FROM tmp"));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));

	// temporary objects are private to the connection, so a read-only transaction may still write them
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION READ ONLY"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tmp VALUES (43)"));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
}
