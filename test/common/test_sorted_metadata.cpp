#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/storage/sorted/sort_metadata.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

namespace {

static void InitializeSortedMetadataTest(Connection &con) {
	REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(k INTEGER) SORTED BY(k)"));
}

static TableSortRule ReadSortedMetadataRule(Connection &con) {
	optional<TableSortRule> rule;
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		rule = SortMetadata::GetRule(*con.context, table);
	});
	REQUIRE(rule);
	return *rule;
}

static TableSortRule SetSortedMetadataRule(Connection &con, const vector<string> &keys) {
	TableSortRule rule;
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		rule = SortMetadata::SetRule(*con.context, table, BindSortKeySQL(*con.context, table.GetColumns(), keys));
	});
	return rule;
}

static vector<SortGroupProgress> ReadSortedProgress(Connection &con, const TableSortRule &rule) {
	vector<SortGroupProgress> result;
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		result = SortMetadata::ReadProgress(*con.context, table, rule);
	});
	return result;
}

static bool WriteSortedProgress(Connection &con, const TableSortRule &rule, const vector<SortGroupProgress> &groups) {
	bool result = false;
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		result = SortMetadata::WriteProgress(*con.context, table, rule, groups);
	});
	return result;
}

} // namespace

TEST_CASE("Sorted rule snapshots distinguish nested and quoted names", "[storage][sorted_metadata]") {
	auto path = TestCreatePath("sorted_aux_rule_names.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	InitializeSortedMetadataTest(con);
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA a; CREATE SCHEMA a.b; CREATE SCHEMA \"a.b\"; CREATE SCHEMA \"Mixed\"; "
	                          "CREATE TABLE \"a.b\".events(k INTEGER) SORTED BY(k); "
	                          "CREATE TABLE a.b.events(k INTEGER) SORTED BY(k); "
	                          "CREATE TABLE a.\"b.events\"(k INTEGER) SORTED BY(k); "
	                          "CREATE TABLE \"Mixed\".\"a\"\"b\"(k INTEGER) SORTED BY(k)"));
	con.context->RunFunctionInTransaction([&]() {
		auto &seed = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		auto rules = SortMetadata::ReadRules(*con.context, seed.catalog);
		REQUIRE(rules.size() == 5);
		vector<vector<Identifier>> names {{Identifier("a.b"), Identifier("events")},
		                                  {Identifier("a"), Identifier("b"), Identifier("events")},
		                                  {Identifier("a"), Identifier("b.events")},
		                                  {Identifier("Mixed"), Identifier("a\"b")}};
		for (auto &name : names) {
			name.insert(name.begin(), seed.catalog.GetName());
			auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName::FromPath(std::move(name)));
			auto direct = SortMetadata::GetRule(*con.context, table);
			auto snapshot = SortMetadata::GetRule(rules, table);
			REQUIRE(direct);
			REQUIRE(snapshot);
			REQUIRE(snapshot->id == direct->id);
			REQUIRE(snapshot->version == direct->version);
			REQUIRE(snapshot->keys == direct->keys);
		}
	});
}

TEST_CASE("Sorted auxiliary progress persists and updates through native indexes", "[storage][sorted_metadata]") {
	auto path = TestCreatePath("sorted_aux_progress.db");
	DeleteDatabase(path);
	TableSortRule rule;
	auto run_id = UUIDv4::GenerateRandomUUID();
	{
		DuckDB db(path);
		Connection con(db);
		InitializeSortedMetadataTest(con);
		rule = ReadSortedMetadataRule(con);
		REQUIRE(WriteSortedProgress(con, rule, {{run_id, 0, 32, "layout-a"}, {run_id, 32, 32, "layout-b"}}));
		REQUIRE(ReadSortedProgress(con, rule).size() == 2);
		REQUIRE(WriteSortedProgress(con, rule, {{run_id, 0, 64, "layout-c"}}));
		auto groups = ReadSortedProgress(con, rule);
		REQUIRE(groups.size() == 1);
		REQUIRE(groups[0].row_count == 64);
		REQUIRE(groups[0].fingerprint == "layout-c");
		con.BeginTransaction();
		REQUIRE(WriteSortedProgress(con, rule, {}));
		REQUIRE(ReadSortedProgress(con, rule).empty());
		con.Rollback();
		REQUIRE(ReadSortedProgress(con, rule).size() == 1);
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	}
	{
		DuckDB db(path);
		Connection con(db);
		auto reopened = ReadSortedMetadataRule(con);
		REQUIRE(reopened.id == rule.id);
		REQUIRE(reopened.version == rule.version);
		auto groups = ReadSortedProgress(con, reopened);
		REQUIRE(groups.size() == 1);
		REQUIRE(groups[0].run_id == run_id);
		REQUIRE(groups[0].fingerprint == "layout-c");
		auto updated = SetSortedMetadataRule(con, {"k + 1"});
		REQUIRE(updated.id == rule.id);
		REQUIRE(updated.version == rule.version + 1);
		REQUIRE(ReadSortedProgress(con, rule).empty());
		REQUIRE_FALSE(WriteSortedProgress(con, rule, {{run_id, 0, 64, "stale"}}));
	}
}

TEST_CASE("Sorted progress validates ranges before replacing prior records", "[storage][sorted_metadata]") {
	auto path = TestCreatePath("sorted_aux_ranges.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	InitializeSortedMetadataTest(con);
	auto rule = ReadSortedMetadataRule(con);
	auto run_id = UUIDv4::GenerateRandomUUID();
	REQUIRE(WriteSortedProgress(con, rule, {{run_id, 0, 8, "valid"}}));
	vector<vector<SortGroupProgress>> invalid {{{run_id, -1, 1, "negative"}},
	                                           {{run_id, 0, 0, "empty"}},
	                                           {{run_id, MAX_ROW_ID, 1, "local"}},
	                                           {{run_id, MAX_ROW_ID - 1, 2, "overflow"}},
	                                           {{run_id, 0, 1, ""}},
	                                           {{run_id, 0, 1, "one"}, {run_id, 0, 2, "two"}}};
	for (auto &groups : invalid) {
		REQUIRE_THROWS(WriteSortedProgress(con, rule, groups));
		auto previous = ReadSortedProgress(con, rule);
		REQUIRE(previous.size() == 1);
		REQUIRE(previous[0].fingerprint == "valid");
	}
}

TEST_CASE("Existing sort metadata does not acquire a catalog checkpoint lock", "[storage][sorted_metadata]") {
	auto path = TestCreatePath("sorted_aux_existing_tables.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	SECTION("committed initialization") {
	}
	SECTION("initialization after rollback") {
		con.BeginTransaction();
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE rolled_back(k INTEGER) SORTED BY(k)"));
		con.Rollback();
	}
	InitializeSortedMetadataTest(con);
	auto rule = ReadSortedMetadataRule(con);
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<DuckTableEntry>(*con.context, QualifiedName(Identifier("t")));
		REQUIRE(SortMetadata::WriteProgress(*con.context, table, rule,
		                                    {{UUIDv4::GenerateRandomUUID(), 0, 32, "existing"}}));
		auto lock = DuckTransactionManager::Get(table.catalog.GetAttached()).TryGetCheckpointLock();
		REQUIRE(lock);
	});
	REQUIRE(ReadSortedProgress(con, rule).size() == 1);
}

TEST_CASE("Sorted progress reads fetch multiple batches with index history or scan fallback",
          "[storage][sorted_metadata]") {
	auto path = TestCreatePath("sorted_aux_progress_batches.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection writer(db), reader(db);
	InitializeSortedMetadataTest(writer);
	SECTION("primary index") {
	}
	SECTION("missing primary index") {
		REQUIRE_NO_FAIL(writer.Query("ALTER TABLE __duckdb_sort.groups RENAME TO saved_groups"));
		writer.context->RunFunctionInTransaction([&]() {
			auto &saved = Catalog::GetEntry<DuckTableEntry>(
			    *writer.context, QualifiedName::FromPath({Identifier("__duckdb_sort"), Identifier("saved_groups")}));
			auto info = unique_ptr_cast<CreateInfo, CreateTableInfo>(saved.GetInfo());
			info->SetQualifiedName(saved.schema.GetQualifiedName(Identifier("groups")));
			info->constraints.erase(std::remove_if(info->constraints.begin(), info->constraints.end(),
			                                       [](const unique_ptr<Constraint> &constraint) {
				                                       return constraint->type == ConstraintType::UNIQUE;
			                                       }),
			                        info->constraints.end());
			MetaTransaction::Get(*writer.context)
			    .ModifyDatabase(*writer.context, saved.catalog.GetAttached(),
			                    DatabaseModificationType::CREATE_CATALOG_ENTRY);
			saved.catalog.CreateTable(*writer.context, std::move(info));
		});
	}
	auto rule = ReadSortedMetadataRule(writer);
	auto run = UUIDv4::GenerateRandomUUID();
	vector<SortGroupProgress> groups;
	for (idx_t i = 0; i < STANDARD_VECTOR_SIZE * 2 + 13; i++) {
		groups.push_back({run, row_t(i * 32), 32, "group-" + to_string(i)});
	}
	REQUIRE(WriteSortedProgress(writer, rule, groups));
	// The unique key excludes versions; all these distinct keys must still fail the residual filters.
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO __duckdb_sort.groups SELECT rule_id,rule_version+(i%2),uuid(),(" +
	                             to_string(groups.size()) +
	                             "+i)*32,32,'stale',1+((i%2)=0)::INTEGER FROM __duckdb_sort.rules,range(" +
	                             to_string(STANDARD_VECTOR_SIZE * 2) + ") r(i) WHERE table_name='t'"));
	reader.BeginTransaction();
	auto original = ReadSortedProgress(reader, rule);
	std::sort(original.begin(), original.end(),
	          [](const SortGroupProgress &a, const SortGroupProgress &b) { return a.row_start < b.row_start; });
	REQUIRE(original.size() == groups.size());
	for (idx_t i = 0; i < groups.size(); i++) {
		REQUIRE(original[i].run_id == run);
		REQUIRE(original[i].row_start == groups[i].row_start);
		REQUIRE(original[i].row_count == 32);
		REQUIRE(original[i].fingerprint == groups[i].fingerprint);
	}
	writer.BeginTransaction();
	REQUIRE(WriteSortedProgress(writer, rule, {{run, 0, 64, "replacement"}}));
	REQUIRE(ReadSortedProgress(writer, rule).size() == 1);
	REQUIRE(ReadSortedProgress(reader, rule).size() == groups.size());
	writer.Rollback();
	REQUIRE(ReadSortedProgress(writer, rule).size() == groups.size());
	REQUIRE(WriteSortedProgress(writer, rule, {{run, 0, 64, "replacement"}}));
	REQUIRE(ReadSortedProgress(reader, rule).size() == groups.size());
	reader.Rollback();
	REQUIRE_NO_FAIL(writer.Query("CHECKPOINT"));
	auto current = ReadSortedProgress(reader, rule);
	REQUIRE(current.size() == 1);
	REQUIRE(current[0].fingerprint == "replacement");
}

TEST_CASE("Sorted rule changes retain native table DDL conflict checks", "[storage][sorted_metadata]") {
	auto path = TestCreatePath("sorted_aux_ddl_conflicts.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection first(db);
	Connection second(db);
	InitializeSortedMetadataTest(first);
	REQUIRE_NO_FAIL(second.Query("SET threads=2; SET checkpoint_threshold='1TB'"));
	first.BeginTransaction();
	auto original = ReadSortedMetadataRule(first);
	auto changed = SetSortedMetadataRule(second, {"k + 1"});
	REQUIRE(changed.id == original.id);
	REQUIRE_FAIL(first.Query("DROP TABLE t"));
	first.Rollback();
	REQUIRE(ReadSortedMetadataRule(second).version == changed.version);

	first.BeginTransaction();
	SetSortedMetadataRule(first, {"k + 2"});
	SetSortedMetadataRule(first, {"k + 3"});
	REQUIRE(ReadSortedMetadataRule(first).version == changed.version + 2);
	REQUIRE_FAIL(second.Query("ALTER TABLE t RENAME TO other"));
	first.Rollback();
	auto restored = ReadSortedMetadataRule(second);
	REQUIRE(restored.id == changed.id);
	REQUIRE(restored.version == changed.version);
	REQUIRE(restored.keys == changed.keys);
	REQUIRE_NO_FAIL(second.Query("DROP TABLE t"));
	auto result = second.Query("SELECT count(*) FROM __duckdb_sort.rules");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

TEST_CASE("Sorted DDL validates execution-time settings and macro shadowing", "[storage][sorted_metadata]") {
	vector<string> statements {"CREATE TABLE t(k VARCHAR) SORTED BY(lower(k))",
	                           "CREATE TABLE t SORTED BY(lower(k)) AS SELECT k FROM input",
	                           "ALTER TABLE t SET SORTED BY(lower(k))"};
	for (auto &statement : statements) {
		DYNAMIC_SECTION(statement) {
			auto path = TestCreatePath("sorted_metadata_execution_binding.db");
			DeleteDatabase(path);
			DuckDB db(path);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("SET threads=2; SET checkpoint_threshold='1TB'; "
			                          "CREATE TABLE input(k VARCHAR); INSERT INTO input VALUES('B'),('a'),(NULL)"));
			auto existing = statement.find("ALTER") == 0;
			if (existing) {
				REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT * FROM input"));
			}
			auto prepared = con.Prepare(statement);
			REQUIRE_FALSE(prepared->HasError());
			bool replaced_function = false;
			SECTION("changed collation") {
				REQUIRE_NO_FAIL(con.Query("SET default_collation='nocase'"));
			}
			SECTION("replaced function") {
				REQUIRE_NO_FAIL(con.Query("CREATE MACRO lower(x) AS x"));
				replaced_function = true;
			}
			auto failed = prepared->Execute();
			REQUIRE(failed->HasError());
			REQUIRE(failed->GetError().find(replaced_function ? "scalar functions from the system catalog"
			                                                  : "binary default_collation") != string::npos);
			auto tables = con.Query("SELECT count(*) FROM duckdb_tables() WHERE table_name='t'");
			REQUIRE(CHECK_COLUMN(tables, 0, {existing ? 1 : 0}));
			REQUIRE_NO_FAIL(con.Query(replaced_function ? "DROP MACRO lower" : "SET default_collation='binary'"));
			REQUIRE_NO_FAIL(prepared->Execute());
			if (statement == statements[0]) {
				REQUIRE_NO_FAIL(con.Query("INSERT INTO t SELECT * FROM input"));
			}
			auto rule = ReadSortedMetadataRule(con);
			REQUIRE(rule.version == 1);
			REQUIRE(rule.keys.size() == 1);
			auto result = con.Query("SELECT lower(k) FROM t ORDER BY 1 NULLS LAST");
			REQUIRE(CHECK_COLUMN(result, 0, {"a", "b", Value()}));
		}
	}
}

} // namespace duckdb
