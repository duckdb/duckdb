#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/catalog/entry_scan_filters.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

struct ScanCounters {
	idx_t names_scan_calls = 0;
	idx_t full_scan_calls = 0;
	idx_t get_storage_info_calls = 0;
	idx_t get_info_calls = 0;
	bool ignore_filter = false;

	void ResetCalls() {
		names_scan_calls = 0;
		full_scan_calls = 0;
		get_storage_info_calls = 0;
		get_info_calls = 0;
	}
};

class CountingTableEntry final : public DuckTableEntry {
public:
	CountingTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, BoundCreateTableInfo &info,
	                   ScanCounters &counters_p)
	    : DuckTableEntry(catalog, schema, info), counters(counters_p) {
	}

	unique_ptr<CreateInfo> GetInfo() const override {
		counters.get_info_calls++;
		return DuckTableEntry::GetInfo();
	}

	TableStorageInfo GetStorageInfo(ClientContext &context) override {
		counters.get_storage_info_calls++;
		return DuckTableEntry::GetStorageInfo(context);
	}

private:
	ScanCounters &counters;
};

struct LightweightScanStorageInfo : public StorageExtensionInfo {
	explicit LightweightScanStorageInfo(ScanCounters &counters_p) : counters(counters_p) {
	}

	ScanCounters &counters;
};

class LightweightScanSchemaEntry final : public DuckSchemaEntry {
public:
	LightweightScanSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, ScanCounters &counters_p)
	    : DuckSchemaEntry(catalog, info), counters(counters_p) {
	}

	using DuckSchemaEntry::Scan;

	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override {
		auto &base = info.Base();
		if (StringUtil::StartsWith(base.GetTableName().GetIdentifierName(), "ext_")) {
			auto table = make_uniq<CountingTableEntry>(catalog, *this, info, counters);
			auto ptr = table.get();
			external_names.push_back(table->name.GetIdentifierName());
			external_tables.push_back(std::move(table));
			return ptr;
		}
		return DuckSchemaEntry::CreateTable(transaction, info);
	}

	void Scan(ClientContext &context, SchemaScanInfo &info) override {
		if (info.name_callback && info.type == CatalogType::TABLE_ENTRY) {
			counters.names_scan_calls++;
			DuckSchemaEntry::Scan(GetCatalogTransaction(context), info.type, [&](CatalogEntry &entry) {
				if (counters.ignore_filter || !info.filter || info.filter->Accepts(context, entry)) {
					info.name_callback({entry.name.GetIdentifierName(), entry.type, entry.internal});
				}
			});
			for (const auto &tbl_name : external_names) {
				if (!counters.ignore_filter && info.filter && !info.filter->AcceptsName(context, tbl_name)) {
					continue;
				}
				info.name_callback({tbl_name, CatalogType::TABLE_ENTRY, false});
			}
			return;
		}
		if (info.type == CatalogType::TABLE_ENTRY) {
			counters.full_scan_calls++;
		}
		DuckSchemaEntry::Scan(GetCatalogTransaction(context), info.type, [&](CatalogEntry &entry) {
			if (counters.ignore_filter || !info.filter || info.filter->Accepts(context, entry)) {
				info.callback(entry);
			}
		});
		if (info.type == CatalogType::TABLE_ENTRY) {
			for (auto &table : external_tables) {
				if (counters.ignore_filter || !info.filter || info.filter->Accepts(context, *table)) {
					info.callback(*table);
				}
			}
		}
	}

private:
	ScanCounters &counters;
	vector<string> external_names;
	vector<unique_ptr<DuckTableEntry>> external_tables;
};

class LightweightScanCatalog final : public DuckCatalog {
public:
	LightweightScanCatalog(AttachedDatabase &db, ScanCounters &counters_p) : DuckCatalog(db), counters(counters_p) {
	}

	void Initialize(bool load_builtin) override {
		DuckCatalog::Initialize(load_builtin);
		auto tx = CatalogTransaction::GetSystemTransaction(GetDatabase());
		CreateSchemaInfo info;
		info.SetQualifiedName(QualifiedName({Identifier::DefaultSchema()}, Identifier()));
		info.internal = false;
		info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		auto schema = make_uniq<LightweightScanSchemaEntry>(*this, info, counters);
		auto &schemas = GetSchemaCatalogSet();
		schemas.DropEntry(tx, "main", false, true);
		schemas.CreateEntry(tx, "main", std::move(schema), LogicalDependencyList());
	}

private:
	ScanCounters &counters;
};

struct LightweightScanStorageExtension : public StorageExtension {
	explicit LightweightScanStorageExtension(ScanCounters &counters_p) {
		storage_info = make_shared_ptr<LightweightScanStorageInfo>(counters_p);
		attach = [](optional_ptr<StorageExtensionInfo> info_p, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			auto &ext_info = static_cast<LightweightScanStorageInfo &>(*info_p);
			return make_uniq_base<Catalog, LightweightScanCatalog>(db, ext_info.counters);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

struct CallbackOnlyStorageInfo : public StorageExtensionInfo {
	explicit CallbackOnlyStorageInfo(bool &ignore_filter_p) : ignore_filter(ignore_filter_p) {
	}

	bool &ignore_filter;
};

//! Simulates an existing SchemaCatalogEntry override that only invokes `info.callback(entry)`.
class CallbackOnlySchemaEntry final : public DuckSchemaEntry {
public:
	CallbackOnlySchemaEntry(Catalog &catalog, CreateSchemaInfo &info, bool &ignore_filter_p)
	    : DuckSchemaEntry(catalog, info), ignore_filter(ignore_filter_p) {
	}

	using DuckSchemaEntry::Scan;

	void Scan(ClientContext &context, SchemaScanInfo &info) override {
		DuckSchemaEntry::Scan(GetCatalogTransaction(context), info.type, [&](CatalogEntry &entry) {
			if (ignore_filter || !info.filter || info.filter->Accepts(context, entry)) {
				info.callback(entry);
			}
		});
	}

private:
	bool &ignore_filter;
};

class CallbackOnlyCatalog final : public DuckCatalog {
public:
	CallbackOnlyCatalog(AttachedDatabase &db, bool &ignore_filter_p) : DuckCatalog(db), ignore_filter(ignore_filter_p) {
	}

	void Initialize(bool load_builtin) override {
		DuckCatalog::Initialize(load_builtin);
		auto tx = CatalogTransaction::GetSystemTransaction(GetDatabase());
		CreateSchemaInfo info;
		info.SetQualifiedName(QualifiedName({Identifier::DefaultSchema()}, Identifier()));
		info.internal = false;
		info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		auto schema = make_uniq<CallbackOnlySchemaEntry>(*this, info, ignore_filter);
		auto &schemas = GetSchemaCatalogSet();
		schemas.DropEntry(tx, "main", false, true);
		schemas.CreateEntry(tx, "main", std::move(schema), LogicalDependencyList());
	}

private:
	bool &ignore_filter;
};

struct CallbackOnlyStorageExtension : public StorageExtension {
	explicit CallbackOnlyStorageExtension(bool &ignore_filter_p) {
		storage_info = make_shared_ptr<CallbackOnlyStorageInfo>(ignore_filter_p);
		attach = [](optional_ptr<StorageExtensionInfo> info_p, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			auto &ext_info = static_cast<CallbackOnlyStorageInfo &>(*info_p);
			return make_uniq_base<Catalog, CallbackOnlyCatalog>(db, ext_info.ignore_filter);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

} // namespace

TEST_CASE("duckdb_tables uses names-only scan when only identity and internal columns are projected",
          "[api][schema_scan_names]") {
	// Ensure the 3-argument SchemaScanInfo brace construction with nullptr remains unambiguous.
	SchemaScanInfo three_arg_null {CatalogType::TABLE_ENTRY, [](CatalogEntry &) {}, nullptr};
	REQUIRE(three_arg_null.filter == nullptr);

	ScanCounters counters;
	DBConfig config;
	StorageExtension::Register(config, "light_scan_test", make_shared_ptr<LightweightScanStorageExtension>(counters));
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("ATTACH '' AS light_cat (TYPE light_scan_test)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE light_cat.main.local_tbl (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE light_cat.main.ext_alpha (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE light_cat.main.ext_beta (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW light_cat.main.local_view AS SELECT 1 AS x"));

	counters.ResetCalls();
	auto show_res = con.Query("SHOW TABLES FROM light_cat.main");
	REQUIRE(show_res);
	REQUIRE(!show_res->HasError());
	REQUIRE(CHECK_COLUMN(show_res, 0, {"ext_alpha", "ext_beta", "local_tbl", "local_view"}));
	REQUIRE(counters.names_scan_calls == 1);
	REQUIRE(counters.full_scan_calls == 0);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 0);

	counters.ResetCalls();
	auto names_res = con.Query(
	    "SELECT table_name FROM duckdb_tables() WHERE database_name = 'light_cat' AND schema_name = 'main' ORDER BY 1");
	REQUIRE(names_res);
	REQUIRE(!names_res->HasError());
	REQUIRE(CHECK_COLUMN(names_res, 0, {"ext_alpha", "ext_beta", "local_tbl"}));
	REQUIRE(counters.names_scan_calls == 1);
	REQUIRE(counters.full_scan_calls == 0);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 0);

	counters.ResetCalls();
	auto count_res = con.Query("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'light_cat'");
	REQUIRE(count_res);
	REQUIRE(!count_res->HasError());
	REQUIRE(CHECK_COLUMN(count_res, 0, {3}));
	REQUIRE(counters.names_scan_calls == 1);
	REQUIRE(counters.full_scan_calls == 0);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 0);

	counters.ResetCalls();
	auto filter_res = con.Query(
	    "SELECT table_name FROM duckdb_tables() WHERE database_name = 'light_cat' AND table_name = 'ext_beta'");
	REQUIRE(filter_res);
	REQUIRE(!filter_res->HasError());
	REQUIRE(CHECK_COLUMN(filter_res, 0, {"ext_beta"}));
	REQUIRE(counters.names_scan_calls == 1);
	REQUIRE(counters.full_scan_calls == 0);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 0);

	// Projecting table_oid falls back to full entry scan while still skipping GetStorageInfo and GetInfo.
	counters.ResetCalls();
	auto oid_res = con.Query(
	    "SELECT table_name, table_oid IS NOT NULL FROM duckdb_tables() WHERE database_name = 'light_cat' ORDER BY 1");
	REQUIRE(oid_res);
	REQUIRE(!oid_res->HasError());
	REQUIRE(CHECK_COLUMN(oid_res, 0, {"ext_alpha", "ext_beta", "local_tbl"}));
	REQUIRE(CHECK_COLUMN(oid_res, 1, {true, true, true}));
	REQUIRE(counters.names_scan_calls == 0);
	REQUIRE(counters.full_scan_calls == 1);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 0);

	counters.ResetCalls();
	auto count_oid_res = con.Query("SELECT count(table_oid) FROM duckdb_tables() WHERE database_name = 'light_cat'");
	REQUIRE(count_oid_res);
	REQUIRE(!count_oid_res->HasError());
	REQUIRE(CHECK_COLUMN(count_oid_res, 0, {3}));
	REQUIRE(counters.names_scan_calls == 0);
	REQUIRE(counters.full_scan_calls == 1);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 0);

	// Projecting estimated_size invokes GetStorageInfo only; projecting sql invokes GetInfo only.
	counters.ResetCalls();
	auto est_res = con.Query("SELECT count(estimated_size) FROM duckdb_tables() WHERE database_name = 'light_cat'");
	REQUIRE(est_res);
	REQUIRE(!est_res->HasError());
	REQUIRE(CHECK_COLUMN(est_res, 0, {3}));
	REQUIRE(counters.names_scan_calls == 0);
	REQUIRE(counters.full_scan_calls == 1);
	REQUIRE(counters.get_storage_info_calls == 2);
	REQUIRE(counters.get_info_calls == 0);

	counters.ResetCalls();
	auto sql_res = con.Query("SELECT count(sql) FROM duckdb_tables() WHERE database_name = 'light_cat'");
	REQUIRE(sql_res);
	REQUIRE(!sql_res->HasError());
	REQUIRE(CHECK_COLUMN(sql_res, 0, {3}));
	REQUIRE(counters.names_scan_calls == 0);
	REQUIRE(counters.full_scan_calls == 1);
	REQUIRE(counters.get_storage_info_calls == 0);
	REQUIRE(counters.get_info_calls == 2);
}

TEST_CASE("Callback-only SchemaScanInfo overrides remain compatible with names-only scans",
          "[api][schema_scan_names]") {
	bool ignore_filter = false;
	DBConfig config;
	StorageExtension::Register(config, "callback_only", make_shared_ptr<CallbackOnlyStorageExtension>(ignore_filter));
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("ATTACH '' AS cb_cat (TYPE callback_only)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE cb_cat.main.local_tbl (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE VIEW cb_cat.main.local_view AS SELECT 1 AS x"));

	auto show_res = con.Query("SHOW TABLES FROM cb_cat.main");
	REQUIRE(show_res);
	REQUIRE(!show_res->HasError());
	REQUIRE(CHECK_COLUMN(show_res, 0, {"local_tbl", "local_view"}));

	auto count_all_res = con.Query("SELECT count(*) FROM duckdb_tables()");
	REQUIRE(count_all_res);
	REQUIRE(!count_all_res->HasError());
	REQUIRE(CHECK_COLUMN(count_all_res, 0, {1}));

	auto names_res =
	    con.Query("SELECT table_name FROM duckdb_tables() WHERE database_name = 'cb_cat' ORDER BY table_name");
	REQUIRE(names_res);
	REQUIRE(!names_res->HasError());
	REQUIRE(CHECK_COLUMN(names_res, 0, {"local_tbl"}));
}

TEST_CASE("SystemCatalogScanner::GetSchemaEntryNames filters superset overrides via AcceptsName",
          "[api][schema_scan_names]") {
	ScanCounters counters;
	counters.ignore_filter = true;
	bool cb_ignore_filter = true;
	DBConfig config;
	StorageExtension::Register(config, "light_scan_test", make_shared_ptr<LightweightScanStorageExtension>(counters));
	StorageExtension::Register(config, "callback_only",
	                           make_shared_ptr<CallbackOnlyStorageExtension>(cb_ignore_filter));
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH '' AS light_cat (TYPE light_scan_test)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE light_cat.main.t1 (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE light_cat.main.t2 (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE light_cat.main.t3 (id INTEGER)"));

	REQUIRE_NO_FAIL(con.Query("ATTACH '' AS cb_cat (TYPE callback_only)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE cb_cat.main.t1 (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE cb_cat.main.t2 (id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE cb_cat.main.t3 (id INTEGER)"));

	counters.ResetCalls();
	auto light_res =
	    con.Query("SELECT table_name FROM duckdb_tables() WHERE database_name = 'light_cat' AND table_name = 't2'");
	REQUIRE(light_res);
	REQUIRE(!light_res->HasError());
	REQUIRE(CHECK_COLUMN(light_res, 0, {"t2"}));
	REQUIRE(counters.names_scan_calls == 1);
	REQUIRE(counters.full_scan_calls == 0);

	auto light_explain = con.Query("EXPLAIN ANALYZE SELECT table_name FROM duckdb_tables() WHERE database_name = "
	                               "'light_cat' AND table_name = 't2'");
	REQUIRE(light_explain);
	REQUIRE(!light_explain->HasError());
	REQUIRE(light_explain->Collection().Count() == 1);
	REQUIRE(StringUtil::Contains(light_explain->Collection().GetValue(1, 0).ToString(), "Entries Scanned: 1/3"));

	auto cb_res =
	    con.Query("SELECT table_name FROM duckdb_tables() WHERE database_name = 'cb_cat' AND table_name = 't2'");
	REQUIRE(cb_res);
	REQUIRE(!cb_res->HasError());
	REQUIRE(CHECK_COLUMN(cb_res, 0, {"t2"}));

	auto cb_explain = con.Query(
	    "EXPLAIN ANALYZE SELECT table_name FROM duckdb_tables() WHERE database_name = 'cb_cat' AND table_name = 't2'");
	REQUIRE(cb_explain);
	REQUIRE(!cb_explain->HasError());
	REQUIRE(cb_explain->Collection().Count() == 1);
	REQUIRE(StringUtil::Contains(cb_explain->Collection().GetValue(1, 0).ToString(), "Entries Scanned: 1/3"));
}
