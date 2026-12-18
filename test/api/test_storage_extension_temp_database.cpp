#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

//! Name of the database whose next commit fails, empty for none
string fail_next_commit_of;

//! Stands in for an extension database that can fail to commit, e.g. because it lives on a server
class FailingCommitTransactionManager : public DuckTransactionManager {
public:
	explicit FailingCommitTransactionManager(AttachedDatabase &db) : DuckTransactionManager(db), attached(db) {
	}

	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override {
		if (!fail_next_commit_of.empty() && attached.GetName() == Identifier(fail_next_commit_of)) {
			fail_next_commit_of.clear();
			DuckTransactionManager::RollbackTransaction(context, transaction);
			return ErrorData(IOException("emulated commit failure"));
		}
		return DuckTransactionManager::CommitTransaction(context, transaction);
	}

private:
	AttachedDatabase &attached;
};

struct TempStorageExtension : StorageExtension {
	TempStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &, AttachOptions &) -> unique_ptr<Catalog> {
			return make_uniq_base<Catalog, DuckCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<FailingCommitTransactionManager>(db);
		};
	}
};

void RequireColumn(Connection &con, const string &query, const vector<Value> &values) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == values.size());
	REQUIRE(CHECK_COLUMN(*result, 0, values));
}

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

	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS other (TYPE temp_storage)"));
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

	RequireColumn(con, "SELECT i FROM other.target ORDER BY i", {42});
	RequireColumn(con, "SELECT i FROM tmp ORDER BY i", {42, 43});

	// the temp database commits last, so a failing other database rolls it back, whichever was written first
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tmp VALUES (44)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO other.target VALUES (44)"));
	fail_next_commit_of = "other";
	REQUIRE_FAIL(con.Query("COMMIT"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO other.target VALUES (45)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tmp VALUES (45)"));
	fail_next_commit_of = "other";
	REQUIRE_FAIL(con.Query("COMMIT"));
	RequireColumn(con, "SELECT i FROM other.target ORDER BY i", {42});
	RequireColumn(con, "SELECT i FROM tmp ORDER BY i", {42, 43});

	// a failing temp database that only read the other database is a plain failed commit
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tmp SELECT i + 4 FROM other.target"));
	fail_next_commit_of = TEMP_CATALOG;
	auto plain = con.Query("COMMIT");
	REQUIRE(plain->HasError());
	REQUIRE(!StringUtil::Contains(plain->GetError(), "already committed"));
	RequireColumn(con, "SELECT i FROM tmp ORDER BY i", {42, 43});

	// the system catalog commits after the temp database, so a failing temp database also undoes an ATTACH
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tmp VALUES (50)"));
	REQUIRE_NO_FAIL(con.Query("ATTACH ':memory:' AS x"));
	fail_next_commit_of = TEMP_CATALOG;
	REQUIRE_FAIL(con.Query("COMMIT"));
	RequireColumn(con, "SELECT database_name FROM duckdb_databases() WHERE database_name = 'x'", {});
	RequireColumn(con, "SELECT i FROM tmp ORDER BY i", {42, 43});

	// a failing temp database after the other database committed writes says so, and stays usable
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tmp VALUES (46)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO other.target VALUES (46)"));
	fail_next_commit_of = TEMP_CATALOG;
	auto result = con.Query("COMMIT");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "database \"other\" were already committed"));
	RequireColumn(con, "SELECT i FROM other.target ORDER BY i", {42, 46});
	RequireColumn(con, "SELECT i FROM tmp ORDER BY i", {42, 43});
}
