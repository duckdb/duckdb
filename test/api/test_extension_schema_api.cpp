#include "catch.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/linked_extension_registry.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_trigger_info.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/function/function_list.hpp"

#include <atomic>
#include <mutex>
#include <thread>

using namespace duckdb;

static void ReturnCustomSchema(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(Value("custom_schema"), count_t(args.size()));
}

namespace {

static optional_ptr<LogicalGet> FindQualifiedTableFunction(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		return op.Cast<LogicalGet>();
	}
	for (auto &child : op.children) {
		auto get = FindQualifiedTableFunction(*child);
		if (get) {
			return get;
		}
	}
	return nullptr;
}

static void CheckTableFunctionQualification(Connection &connection, const string &sql, const QualifiedName &name,
                                            int64_t first_value) {
	Parser parser(*connection.context);
	parser.ParseQuery(sql);
	Planner planner(*connection.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	planner.plan->ResolveOperatorTypes();
	Optimizer optimizer(*planner.binder, *connection.context);
	planner.plan = optimizer.Optimize(std::move(planner.plan));
	planner.plan->ResolveOperatorTypes();
	auto get = FindQualifiedTableFunction(*planner.plan);
	REQUIRE(get);
	REQUIRE(get->function.GetQualifiedName() == name);
	REQUIRE(get->function.GetCatalogName() == name.Catalog());
	REQUIRE(get->function.GetSchemaName() == name.Schema());
	auto definition = get->function;
	REQUIRE(definition.GetQualifiedName() == name);
	definition.SetName(Identifier("renamed_function"));
	REQUIRE(definition.GetQualifiedName() == name.WithName("renamed_function"));
	auto copy = planner.plan->Copy(*connection.context);
	copy->ResolveOperatorTypes();
	auto copied_get = FindQualifiedTableFunction(*copy);
	REQUIRE(copied_get);
	REQUIRE(copied_get->function.GetQualifiedName() == name);
	auto direct = connection.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	auto copied = connection.Query(make_uniq<LogicalPlanStatement>(std::move(copy)));
	for (auto &result_ref : vector<reference<QueryResult>> {*direct, *copied}) {
		auto &result = result_ref.get();
		REQUIRE_NO_FAIL(result);
		REQUIRE(result.GetTypes() == vector<LogicalType> {LogicalType::BIGINT});
		REQUIRE(result.RowCount() == 2);
		REQUIRE(result.Collection().GetValue(0, 0) == Value::BIGINT(first_value));
		REQUIRE(result.Collection().GetValue(0, 1) == Value::BIGINT(first_value + 1));
	}
}

} // namespace

TEST_CASE("Table function registration retains canonical qualification", "[api][table_function_qualification]") {
	bool incremental = true;
	SECTION("Incremental overload registration") {
	}
	SECTION("Catalog overload merge") {
		incremental = false;
	}
	DuckDB db(nullptr);
	Connection connection(db);
	ExtensionLoader loader(*db.instance, "function_qualification");
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE SCHEMA shadow; CREATE MACRO shadow.qualified_range(x) AS TABLE SELECT 99"));
	REQUIRE_NO_FAIL(connection.Query("SET search_path='shadow,main'"));
	auto shadow = connection.Query("SELECT * FROM qualified_range(2)");
	REQUIRE_NO_FAIL(*shadow);
	REQUIRE(shadow->Collection().GetValue(0, 0) == Value::INTEGER(99));
	connection.BeginTransaction();
	auto &range =
	    Catalog::GetEntry<TableFunctionCatalogEntry>(*connection.context, QualifiedName("system", "main", "range"));
	auto one = *range.functions.GetFunctionByArguments(*connection.context, {LogicalType::BIGINT});
	auto two = *range.functions.GetFunctionByArguments(*connection.context, {LogicalType::BIGINT, LogicalType::BIGINT});
	for (auto &function : vector<reference<TableFunction>> {one, two}) {
		function.get().SetQualifiedName(QualifiedName("qualified_range"));
	}
	loader.RegisterFunction(one);
	if (incremental) {
		loader.AddFunctionOverload(TableFunctionSet(two));
	} else {
		loader.RegisterFunction(two);
	}
	const QualifiedName name("system", "main", "qualified_range");
	REQUIRE(Catalog::GetEntry<TableFunctionCatalogEntry>(*connection.context, name).internal);
	CheckTableFunctionQualification(connection, "SELECT * FROM system.main.qualified_range(2)", name, 0);
	CheckTableFunctionQualification(connection, "SELECT * FROM system.main.qualified_range(2,4)", name, 2);
	connection.Rollback();
}

TEST_CASE("Aliased table function overloads retain catalog identity", "[api][table_function_qualification]") {
	bool nested = true;
	SECTION("Nested schema") {
	}
	SECTION("Flat schema") {
		nested = false;
	}
	DuckDB db(nullptr);
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("ATTACH ':memory:' AS attached"));
	for (const auto &catalog_name : {"memory", "attached"}) {
		CAPTURE(catalog_name);
		REQUIRE_NO_FAIL(connection.Query("CREATE SCHEMA " + string(catalog_name) + ".outer_schema"));
		REQUIRE_NO_FAIL(connection.Query("CREATE SCHEMA " + string(catalog_name) + ".outer_schema.inner_schema"));
		connection.BeginTransaction();
		auto &range =
		    Catalog::GetEntry<TableFunctionCatalogEntry>(*connection.context, QualifiedName("system", "main", "range"));
		auto one = *range.functions.GetFunctionByArguments(*connection.context, {LogicalType::BIGINT});
		auto two =
		    *range.functions.GetFunctionByArguments(*connection.context, {LogicalType::BIGINT, LogicalType::BIGINT});
		vector<Identifier> path {catalog_name, "outer_schema"};
		if (nested) {
			path.emplace_back("inner_schema");
		}
		QualifiedName name(std::move(path), "qualified_range");
		auto &catalog = Catalog::GetCatalog(*connection.context, Identifier(catalog_name));
		MetaTransaction::Get(*connection.context)
		    .ModifyDatabase(*connection.context, catalog.GetAttached(), DatabaseModificationType::CREATE_CATALOG_ENTRY);
		for (auto &function : vector<reference<TableFunction>> {one, two}) {
			CreateTableFunctionInfo info(function.get());
			info.internal = false;
			info.SetQualifiedName(name);
			info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
			catalog.CreateFunction(*connection.context, info);
			auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(*connection.context, name);
			REQUIRE_FALSE(entry.internal);
			REQUIRE(entry.name == name.Name());
			REQUIRE(entry.functions.name == name.Name());
			CheckTableFunctionQualification(connection, "SELECT * FROM " + name.ToString() + "(2)", name, 0);
		}
		CheckTableFunctionQualification(connection, "SELECT * FROM " + name.ToString() + "(2,4)", name, 2);
		connection.Rollback();
	}
}

TEST_CASE("Function qualification setters retain existing component semantics", "[api][table_function_qualification]") {
	for (bool schema_first : {false, true}) {
		TableFunction function;
		function.name = Identifier("function_name");
		if (schema_first) {
			function.SetSchemaName("schema_name");
			function.SetCatalogName("catalog_name");
		} else {
			function.SetCatalogName("catalog_name");
			function.SetSchemaName("schema_name");
		}
		REQUIRE(function.GetQualifiedName() == QualifiedName("catalog_name", "schema_name", "function_name"));
		function.SetQualifiedName(
		    QualifiedName(vector<Identifier> {"catalog_name", "outer_schema", "inner_schema"}, "function_name"));
		function.SetCatalogName(Identifier());
		REQUIRE(function.GetCatalogName().empty());
		REQUIRE(function.GetSchemaName() == Identifier("inner_schema"));
		function.SetCatalogName("other_catalog");
		REQUIRE(function.GetQualifiedName() ==
		        QualifiedName(vector<Identifier> {"other_catalog", "outer_schema", "inner_schema"}, "function_name"));
		function.SetSchemaName("other_schema");
		REQUIRE(function.GetQualifiedName() == QualifiedName("other_catalog", "other_schema", "function_name"));
		function.SetName("other_name");
		REQUIRE(function.GetQualifiedName() == QualifiedName("other_catalog", "other_schema", "other_name"));
	}
}

static void ReturnMainSchema(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(Value("main_schema"), count_t(args.size()));
}

static ExtensionLoader CreateExtensionLoader(DuckDB &db, const string &name) {
	ExtensionInfo extension_info {};
	ExtensionActiveLoad load_info {*db.instance, extension_info, duckdb::Identifier(name), duckdb::Identifier()};
	return ExtensionLoader {load_info};
}

TEST_CASE("Core function registration materializes functions on demand", "[api]") {
	DBConfig config;
	config.options.load_extensions = false;
	DuckDB db(nullptr, &config);
	Connection conn(db);
	auto &catalog = Catalog::GetSystemCatalog(*db.instance);
	auto transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
	auto &schema = catalog.GetSchema(transaction, Identifier::DefaultSchema()).Cast<DuckSchemaEntry>();
	auto &functions = schema.GetCatalogSet(CatalogType::SCALAR_FUNCTION_ENTRY);
	auto loader = CreateExtensionLoader(db, "test_ext");
	loader.RegisterFunction(ScalarFunction("reverse", {}, LogicalType::VARCHAR, ReturnMainSchema));
	if (ExtensionHelper::LoadExtension(db, "core_functions") != ExtensionLoadResult::LOADED_EXTENSION) {
		return;
	}

	CHECK(db.ExtensionIsLoaded("core_functions"));
	CHECK_FALSE(functions.GetHeadEntry("list_sort"));
	auto result = conn.Query("SELECT reverse(), reverse('abc'), system.main.LIST_SORT([2, 1]) = [1, 2]");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {"main_schema"}));
	CHECK(CHECK_COLUMN(result, 1, {"cba"}));
	CHECK(CHECK_COLUMN(result, 2, {true}));
	CHECK(functions.GetHeadEntry("list_sort"));

	CHECK_FALSE(functions.GetHeadEntry("list_grade_up"));
	loader.RegisterFunction(ScalarFunction("list_grade_up", {}, LogicalType::VARCHAR, ReturnMainSchema));
	result = conn.Query("SELECT list_grade_up(), list_grade_up([5, 1, 3]) = [2, 3, 1]");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {"main_schema"}));
	CHECK(CHECK_COLUMN(result, 1, {true}));

	CHECK_FALSE(functions.GetHeadEntry("array_sort"));
	result = conn.Query(
	    "SELECT count(DISTINCT function_name) FROM duckdb_functions() WHERE extension_name = 'core_functions' "
	    "AND function_name IN ('array_sort', 'list_sort') AND len(examples) > 0");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {2}));
	CHECK(functions.GetHeadEntry("array_sort"));
}

TEST_CASE("Core functions remain visible to context-free catalog scans", "[api]") {
	DuckDB db(nullptr);
	auto &catalog = Catalog::GetSystemCatalog(*db.instance);
	auto transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
	auto &schema = catalog.GetSchema(transaction, Identifier::DefaultSchema()).Cast<DuckSchemaEntry>();
	auto &functions = schema.GetCatalogSet(CatalogType::SCALAR_FUNCTION_ENTRY);
	if (!db.ExtensionIsLoaded("core_functions")) {
		return;
	}
	CHECK_FALSE(functions.GetHeadEntry("list_sort"));
	bool found = false;
	schema.Scan(CatalogType::SCALAR_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
		if (entry.name == Identifier("list_sort")) {
			found = true;
		}
	});
	CHECK(found);
	CHECK(functions.GetHeadEntry("list_sort"));
}

TEST_CASE("Core functions load after a full catalog scan", "[api]") {
	DBConfig config;
	config.options.load_extensions = false;
	DuckDB db(nullptr, &config);
	Connection conn(db);
	REQUIRE_NO_FAIL(conn.Query("SELECT count(*) FROM duckdb_functions()"));
	if (ExtensionHelper::LoadExtension(db, "core_functions") != ExtensionLoadResult::LOADED_EXTENSION) {
		return;
	}
	auto result = conn.Query("SELECT list_sort([2,1]) = [1,2]");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {true}));
	result = conn.Query("SELECT count(*) > 0 FROM duckdb_functions() WHERE function_name = 'list_sort'");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {true}));
}

// These tests deliberately trigger InternalException, which aborts in crash-on-assert builds.
#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Failed core function registration removes its lazy function list", "[api]") {
	DBConfig config;
	config.options.load_extensions = false;
	DuckDB db(nullptr, &config);
	Connection conn(db);
	auto loader = CreateExtensionLoader(db, "test_ext");
	DefaultMacro macro {"main", "list_sort", "() AS 42"};
	auto info = DefaultFunctionGenerator::CreateInternalMacroInfo(macro);
	loader.RegisterFunction(*info);
	REQUIRE_THROWS(ExtensionHelper::LoadExtension(db, "core_functions"));
	CHECK_FALSE(db.ExtensionIsLoaded("core_functions"));
	REQUIRE_FAIL(conn.Query("SELECT acos(0.5)"));
	auto result = conn.Query("SELECT list_sort()");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {42}));
}

TEST_CASE("Static function lists reject duplicate names and preserve the installed list", "[api]") {
	StaticFunctionDefinition definitions[3] {};
	for (idx_t i = 0; i < 2; i++) {
		definitions[i].name = "duplicate";
		definitions[i].alias_of = "";
	}
	CHECK_THROWS_WITH(StaticExtensionFunctionList(definitions), Catch::Contains("is listed twice"));
	definitions[1].name = nullptr;
	StaticExtensionFunctionList functions(definitions);
	DuckDB db(nullptr);
	if (!db.ExtensionIsLoaded("core_functions")) {
		return;
	}
	auto loader = CreateExtensionLoader(db, "test_ext");
	CHECK_THROWS_WITH(functions.Register(loader), Catch::Contains("already hold the function list"));
	Connection conn(db);
	auto result = conn.Query("SELECT list_sort([2,1]) = [1,2]");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {true}));
}

static ScalarFunction RetryMetadataFunction() {
	return ScalarFunction("retry_metadata", {LogicalType::INTEGER}, LogicalType::INTEGER, ScalarFunction::NopFunction);
}

TEST_CASE("Static function metadata can retry after parsing throws", "[api][core_functions]") {
	StaticFunctionDefinition definitions[] = {
	    {"retry_metadata", "", "x::INTEGER::INTEGER", "", "", "", RetryMetadataFunction}, {}};
	StaticExtensionFunctionList functions(definitions);
	DBConfig config;
	config.options.load_extensions = false;
	DuckDB db(nullptr, &config);
	auto loader = CreateExtensionLoader(db, "test_ext");
	functions.Register(loader);
	auto &catalog = Catalog::GetSystemCatalog(*db.instance);
	auto transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
	auto &schema = catalog.GetSchema(transaction, Identifier::DefaultSchema()).Cast<DuckSchemaEntry>();
	auto &entries = schema.GetCatalogSet(CatalogType::SCALAR_FUNCTION_ENTRY);
	REQUIRE_THROWS_WITH(entries.GetEntry(transaction, "retry_metadata"),
	                    Catch::Contains("Ill formed function variant"));
	CHECK_FALSE(entries.GetHeadEntry("retry_metadata"));
	definitions[0].parameters = "x::INTEGER";
	REQUIRE(entries.GetEntry(transaction, "retry_metadata"));
	Connection conn(db);
	auto result = conn.Query("SELECT retry_metadata(42)");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {42}));
}

#endif

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Core function metadata supports concurrent first use", "[api][core_functions]") {
	DuckDB shared_db(nullptr);
	bool separate_databases = false;
	SECTION("Connections to one database") {
	}
	SECTION("Separate databases") {
		separate_databases = true;
	}
	atomic<idx_t> ready {0};
	atomic<bool> start {false};
	atomic<idx_t> failures {0};
	vector<std::thread> workers;
	for (idx_t i = 0; i < 8; i++) {
		workers.emplace_back([&] {
			ready++;
			while (!start) {
				std::this_thread::yield();
			}
			try {
				unique_ptr<DuckDB> local_db;
				if (separate_databases) {
					local_db = make_uniq<DuckDB>(nullptr);
				}
				Connection conn(local_db ? *local_db : shared_db);
				auto result = conn.Query("SELECT list_sort([2,1]) = [1,2], acos(1) = 0, sum(i) FROM range(3) t(i)");
				if (result->HasError()) {
					failures++;
					return;
				}
				auto &rows = result->Collection();
				if (rows.GetValue(0, 0) != Value(true) || rows.GetValue(1, 0) != Value(true) ||
				    rows.GetValue(2, 0) != Value::HUGEINT(3)) {
					failures++;
				}
			} catch (const std::exception &) {
				failures++;
			}
		});
	}
	while (ready != workers.size()) {
		std::this_thread::yield();
	}
	start = true;
	for (auto &worker : workers) {
		worker.join();
	}
	CHECK(failures == 0);
}
#endif

TEST_CASE("Test ExtensionLoader schema API", "[api]") {
	DuckDB db(nullptr);
	Connection conn(db);

	SECTION("CreateExtensionSchema creates a schema visible in the catalog") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		loader.CreateSchema("test_schema");

		auto result =
		    conn.Query("SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'test_schema'");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->RowCount() == 1);
	}

	SECTION("UseDefaultSchema routes RegisterFunction into the custom schema") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		loader.CreateSchema("custom_schema");
		loader.UseDefaultSchema("custom_schema");
		loader.RegisterFunction(ScalarFunction("fn_in_custom", {}, LogicalType::VARCHAR, ReturnCustomSchema));

		// Both qualified and unqualified call fail because schema is not on the search path yet
		REQUIRE_FAIL(conn.Query("SELECT custom_schema.fn_in_custom()"));
		REQUIRE_FAIL(conn.Query("SELECT fn_in_custom()"));
	}

	SECTION("Test AddSchemaToSearchPath") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		loader.CreateSchema("search_schema");
		loader.UseDefaultSchema("search_schema");
		loader.AddSchemaToSearchPath("search_schema");
		loader.RegisterFunction(ScalarFunction("fn_in_search", {}, LogicalType::VARCHAR, ReturnCustomSchema));

		// we need to manually call this to refresh the catalog search path for this connection
		// normally this is done in physical_load.cpp, after the extension is successfully loaded
		loader.RefreshSearchPath(*conn.context);

		REQUIRE_NO_FAIL(conn.Query("SELECT search_schema.fn_in_search()"));
		REQUIRE_NO_FAIL(conn.Query("SELECT fn_in_search()"));
	}

	SECTION("UseDefaultSchema() registers subsequent functions in the DEFAULT_SCHEMA") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		loader.CreateSchema("reset_schema");

		loader.UseDefaultSchema("reset_schema");
		loader.RegisterFunction(ScalarFunction("fn_before_reset", {}, LogicalType::VARCHAR, ReturnCustomSchema));

		// reset_schema has not been added to the search path yet
		REQUIRE_FAIL(conn.Query("SELECT reset_schema.fn_before_reset()"));
		loader.AddSchemaToSearchPath("reset_schema");
		loader.RefreshSearchPath(*conn.context);

		loader.UseDefaultSchema();
		// register another function in the main schema
		loader.RegisterFunction(ScalarFunction("fn_after_reset", {}, LogicalType::VARCHAR, ReturnMainSchema));

		// function registered in reset_schema
		REQUIRE_NO_FAIL(conn.Query("SELECT reset_schema.fn_before_reset()"));
		// check a function that is registered in the main schema
		REQUIRE_NO_FAIL(conn.Query("SELECT main.fn_after_reset()"));
		// fn_before_reset is not in the default schema
		REQUIRE_FAIL(conn.Query("SELECT main.fn_before_reset()"));
		// fn_after_reset is not in reset_schema
		REQUIRE_FAIL(conn.Query("SELECT reset_schema.fn_after_reset()"));
	}

	SECTION("UseDefaultSchema rejects invalid schema names") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		REQUIRE_THROWS(loader.UseDefaultSchema("pg_catalog"));
	}

	SECTION("AddSchemaToSearchPath requires UseDefaultSchema and CreateExtensionSchema first") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		// schema does not exist
		REQUIRE_THROWS(loader.AddSchemaToSearchPath("orphan_schema"));
		// create schema
		loader.CreateSchema("orphan_schema");
		// still throws because schema is not set
		REQUIRE_THROWS(loader.AddSchemaToSearchPath("orphan_schema"));
	}

	SECTION("UseDedicatedSchemaForExtension combines create, set, and add-to-path") {
		auto loader = CreateExtensionLoader(db, "test_ext");
		loader.UseDedicatedSchemaForExtension("combined_schema");
		loader.RegisterFunction(ScalarFunction("fn_combined", {}, LogicalType::VARCHAR, ReturnCustomSchema));
		loader.RefreshSearchPath(*conn.context);

		REQUIRE_NO_FAIL(conn.Query("SELECT combined_schema.fn_combined()"));
		REQUIRE_NO_FAIL(conn.Query("SELECT fn_combined()"));
	}
}

TEST_CASE("Test that Catalog::CreateSchema rejects unsupported options", "[api]") {
	DuckDB db(nullptr);
	Connection conn(db);
	conn.BeginTransaction();

	auto &catalog = Catalog::GetCatalog(*conn.context, "memory");
	MetaTransaction::Get(*conn.context)
	    .ModifyDatabase(*conn.context, catalog.GetAttached(), DatabaseModificationType::CREATE_CATALOG_ENTRY);

	CreateSchemaInfo info;
	info.SetQualifiedName(QualifiedName(vector<Identifier> {"memory", "s1"}, Identifier()));
	info.options.emplace("location", ConstantExpression::String("s3://bucket/folder"));

	// the options are not supported by the DuckDB catalog - they must be rejected instead of discarded
	REQUIRE_THROWS(catalog.CreateSchema(*conn.context, info));

	info.options.clear();
	REQUIRE_NOTHROW(catalog.CreateSchema(*conn.context, info));
	conn.Commit();

	auto result = conn.Query("SELECT schema_name FROM information_schema.schemata WHERE schema_name = 's1'");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
}

TEST_CASE("Stored CASE views use the destination format at creation and after reopening", "[api][view]") {
	for (string version : {"v2.0.0", "v2.1.0"}) {
		auto path = TestCreatePath("case_views_" + version + ".db");
		DeleteDatabase(path);
		for (bool reopen : {false, true}) {
			DuckDB db;
			Connection con(db);
			auto attach = "ATTACH '" + path + "' AS probe";
			REQUIRE_NO_FAIL(con.Query(reopen ? attach : attach + " (STORAGE_VERSION '" + version + "')"));
			for (string route : {"sql_view", "factory_view", "raw_view"}) {
				CAPTURE(version, reopen, route);
				auto seq = "probe." + route + "_seq";
				if (!reopen) {
					REQUIRE_NO_FAIL(con.Query("CREATE SEQUENCE " + seq));
					auto sql = "CREATE VIEW probe.main." + route + " AS SELECT CASE nextval('" + seq +
					           "') WHEN 0, 2 THEN 'hit' ELSE 'miss' END AS x";
					if (route == "sql_view") {
						REQUIRE_NO_FAIL(con.Query(sql));
					} else {
						con.context->RunFunctionInTransaction([&] {
							auto &catalog = Catalog::GetCatalog(*con.context, "probe");
							auto &schema = catalog.GetSchema(*con.context, "main");
							unique_ptr<CreateViewInfo> info;
							if (route == "factory_view") {
								info = CreateViewInfo::FromCreateView(*con.context, schema, sql);
								// Check the factory's preparation independently of the catalog installation below.
								auto &select = info->query->node->Cast<SelectNode>();
								REQUIRE(bool(select.select_list[0]->Cast<CaseExpression>().CaseOperand()) ==
								        (version == "v2.1.0"));
							} else {
								Parser parser(*con.context);
								parser.ParseQuery(sql);
								info = unique_ptr_cast<CreateInfo, CreateViewInfo>(
								    std::move(parser.statements[0]->Cast<CreateStatement>().info));
							}
							MetaTransaction::Get(*con.context)
							    .ModifyDatabase(*con.context, catalog.GetAttached(),
							                    DatabaseModificationType::CREATE_CATALOG_ENTRY);
							catalog.CreateView(*con.context, *info);
						});
					}
				}
				auto value = con.Query("SELECT x FROM probe." + route);
				bool legacy = version == "v2.0.0";
				REQUIRE(CHECK_COLUMN(value, 0, {Value(legacy != reopen ? "hit" : "miss")}));
				auto count = con.Query("SELECT currval('" + seq + "')");
				REQUIRE(CHECK_COLUMN(count, 0, {Value::BIGINT((legacy ? 2 : 1) * (reopen ? 2 : 1))}));
			}
			REQUIRE_NO_FAIL(con.Query("CHECKPOINT probe"));
		}
		DeleteDatabase(path);
	}
}

TEST_CASE("The catalog API checks the storage version of a stored LIMIT BY", "[api][view]") {
	const string limit_by = "SELECT i FROM probe.main.tbl ORDER BY i LIMIT 1 BY i % 2";
	const vector<string> definitions {
	    "CREATE VIEW probe.main.limit_by_view AS " + limit_by,
	    "CREATE MACRO probe.main.limit_by_macro() AS (" + limit_by + " LIMIT 1)",
	    "CREATE MACRO probe.main.limit_by_table_macro() AS TABLE " + limit_by,
	    "CREATE TRIGGER limit_by_trigger AFTER INSERT ON probe.main.tbl FOR EACH STATEMENT INSERT INTO "
	    "probe.main.log " +
	        limit_by,
	};
	for (string version : {"v2.0.0", "v2.1.0"}) {
		auto path = TestCreatePath("limit_by_catalog_api_" + version + ".db");
		DeleteDatabase(path);
		{
			DuckDB db;
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS probe (STORAGE_VERSION '" + version + "')"));
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE probe.main.tbl AS SELECT range AS i FROM range(4)"));
			REQUIRE_NO_FAIL(con.Query("CREATE TABLE probe.main.log (i BIGINT)"));
			for (auto &sql : definitions) {
				CAPTURE(version, sql);
				// install the parsed definition without the CREATE binder
				string error;
				try {
					con.context->RunFunctionInTransaction([&] {
						Parser parser(*con.context);
						parser.ParseQuery(sql);
						auto &info = *parser.statements[0]->Cast<CreateStatement>().info;
						auto &catalog = Catalog::GetCatalog(*con.context, "probe");
						MetaTransaction::Get(*con.context)
						    .ModifyDatabase(*con.context, catalog.GetAttached(),
						                    DatabaseModificationType::CREATE_CATALOG_ENTRY);
						switch (info.type) {
						case CatalogType::VIEW_ENTRY:
							catalog.CreateView(*con.context, info.Cast<CreateViewInfo>());
							break;
						case CatalogType::TRIGGER_ENTRY: {
							auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context,
							                                                   QualifiedName("probe", "main", "tbl"));
							info.SetQualifiedName(table.schema.GetQualifiedName(info.GetQualifiedName().Name()));
							table.CreateTrigger(catalog.GetCatalogTransaction(*con.context),
							                    info.Cast<CreateTriggerInfo>());
							break;
						}
						default:
							catalog.CreateFunction(*con.context, info.Cast<CreateMacroInfo>());
							break;
						}
					});
				} catch (std::exception &ex) {
					error = ErrorData(ex).Message();
				}
				if (version == "v2.0.0") {
					REQUIRE(StringUtil::Contains(error, "LIMIT BY clauses in stored queries are not supported in "
					                                    "storage versions prior to v2.1.0"));
				} else {
					REQUIRE(error.empty());
				}
			}
			// a temporary view is not stored
			REQUIRE_NO_FAIL(con.Query("CREATE TEMP VIEW limit_by_temp_view AS " + limit_by));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO probe.main.tbl VALUES (-1)"));
			REQUIRE_NO_FAIL(con.Query("CHECKPOINT probe"));
		}
		// what was installed is read back, what was rejected is not there
		DuckDB db;
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS probe"));
		auto rows = con.Query("SELECT count(*) FROM probe.main.tbl");
		REQUIRE(CHECK_COLUMN(rows, 0, {5}));
		bool stored = version == "v2.1.0";
		auto view = con.Query("FROM probe.main.limit_by_view");
		auto macro = con.Query("SELECT probe.main.limit_by_macro()");
		auto table_macro = con.Query("FROM probe.main.limit_by_table_macro()");
		auto log = con.Query("SELECT count(*) FROM probe.main.log");
		REQUIRE(view->HasError() != stored);
		REQUIRE(macro->HasError() != stored);
		REQUIRE(table_macro->HasError() != stored);
		if (stored) {
			REQUIRE(CHECK_COLUMN(view, 0, {-1, 0, 1}));
			REQUIRE(CHECK_COLUMN(macro, 0, {-1}));
			REQUIRE(CHECK_COLUMN(table_macro, 0, {-1, 0, 1}));
		}
		// the trigger ran for the insert
		REQUIRE(CHECK_COLUMN(log, 0, {stored ? 3 : 0}));
		REQUIRE_NO_FAIL(con.Query("DETACH probe"));
		DeleteDatabase(path);
	}
}

static unique_ptr<CreateMacroInfo> UntypedScalarMacro(const string &name, const duckdb::vector<string> &parameters,
                                                      const string &body) {
	auto parser = Parser::GetBuiltinParser();
	auto expressions = parser.ParseExpressionList(body);
	auto macro = make_uniq<ScalarMacroFunction>(std::move(expressions[0]));
	for (auto &parameter : parameters) {
		macro->parameters.push_back(make_uniq<ColumnRefExpression>(duckdb::Identifier(parameter)));
		macro->types.push_back(LogicalType::UNKNOWN);
	}
	auto info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	info->macros.push_back(std::move(macro));
	info->SetQualifiedName(
	    QualifiedName(Identifier::InvalidCatalog(), Identifier::DefaultSchema(), duckdb::Identifier(name)));
	info->internal = true;
	return info;
}

TEST_CASE("Test concurrent extension loads adding overloads to one macro", "[api]") {
	for (idx_t iteration = 0; iteration < 30; iteration++) {
		DuckDB db(nullptr);
		Connection con(db);
		// every other database creates the built-in list_append before the loads
		const bool used_before = iteration % 2 == 1;
		if (used_before) {
			REQUIRE_NO_FAIL(con.Query("SELECT list_append([1], 2)"));
		}
		std::mutex error_lock;
		duckdb::vector<string> errors;
		auto record_error = [&](const string &error) {
			std::lock_guard<std::mutex> guard(error_lock);
			errors.push_back(error);
		};
		// each load adds an overload to the built-in list_append and to a macro no other load created yet
		auto load = [&](const string &extension, duckdb::vector<string> parameters) {
			try {
				ExtensionLoader loader(*db.instance, extension);
				auto list_parameters = parameters;
				list_parameters.insert(list_parameters.begin(), "l");
				auto list_info = UntypedScalarMacro("list_append", list_parameters,
				                                    "list_concat(l, [" + StringUtil::Join(parameters, ", ") + "])");
				loader.RegisterFunction(*list_info);
				auto probe_info = UntypedScalarMacro("concurrent_probe", parameters, std::to_string(parameters.size()));
				loader.RegisterFunction(*probe_info);
			} catch (std::exception &ex) {
				record_error(extension + ": " + ErrorData(ex).Message());
			}
		};
		// a query that uses the built-in overload while the loads run never misses the macro
		std::atomic<bool> loading {true};
		std::thread reader([&]() {
			Connection reader_con(db);
			do {
				auto result = reader_con.Query("SELECT list_append([1], 2)");
				if (result->HasError()) {
					record_error("reader: " + result->GetError());
				}
			} while (loading);
		});
		std::thread a(load, "ext_a", duckdb::vector<string> {"e1", "e2"});
		std::thread b(load, "ext_b", duckdb::vector<string> {"e1", "e2", "e3"});
		a.join();
		b.join();
		loading = false;
		reader.join();
		INFO("iteration " << iteration << (used_before ? ", built-in used before" : ""));
		INFO("errors: " << StringUtil::Join(errors, "; "));
		REQUIRE(errors.empty());

		auto result = con.Query("SELECT list_append([1], 2), list_append([1], 2, 3), list_append([1], 2, 3, 4), "
		                        "concurrent_probe(1, 1), concurrent_probe(1, 1, 1)");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {Value::LIST({Value::INTEGER(1), Value::INTEGER(2)})}));
		REQUIRE(CHECK_COLUMN(result, 1, {Value::LIST({Value::INTEGER(1), Value::INTEGER(2), Value::INTEGER(3)})}));
		REQUIRE(CHECK_COLUMN(
		    result, 2, {Value::LIST({Value::INTEGER(1), Value::INTEGER(2), Value::INTEGER(3), Value::INTEGER(4)})}));
		REQUIRE(CHECK_COLUMN(result, 3, {2}));
		REQUIRE(CHECK_COLUMN(result, 4, {3}));
	}
}

static void ReturnArgumentCount(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(Value::INTEGER(NumericCast<int32_t>(args.ColumnCount())), count_t(args.size()));
}

static ScalarFunction ArgumentCountFunction(idx_t arguments) {
	return ScalarFunction("uaf_probe", duckdb::vector<LogicalType>(arguments, LogicalType::INTEGER),
	                      LogicalType::INTEGER, ReturnArgumentCount);
}

TEST_CASE("Test concurrent extension loads adding overloads to a scalar function set", "[api]") {
	for (idx_t iteration = 0; iteration < 30; iteration++) {
		DuckDB db(nullptr);
		Connection con(db);
		// registered after startup, so every load below replaces an entry a query may still be binding
		ExtensionLoader(*db.instance, "ext_base").RegisterFunction(ArgumentCountFunction(3));
		std::mutex error_lock;
		duckdb::vector<string> errors;
		auto record_error = [&](const string &error) {
			std::lock_guard<std::mutex> guard(error_lock);
			errors.push_back(error);
		};
		std::atomic<bool> loading {true};
		std::atomic<idx_t> queries {0};
		std::thread reader([&]() {
			Connection reader_con(db);
			do {
				auto result = reader_con.Query("SELECT uaf_probe(1, 2, 3)");
				if (result->HasError()) {
					record_error("reader: " + result->GetError());
				} else if (result->Collection().GetValue(0, 0) != Value::INTEGER(3)) {
					record_error("reader: " + result->Collection().GetValue(0, 0).ToString());
				}
				queries++;
			} while (loading);
		});
		// each load adds overloads one by one, so the set is replaced many times while the reader runs
		std::thread loads([&]() {
			idx_t arguments = 4;
			for (auto &extension : {"ext_a", "ext_b", "ext_c"}) {
				try {
					ExtensionLoader loader(*db.instance, extension);
					for (idx_t i = 0; i < 4; i++) {
						loader.RegisterFunction(ArgumentCountFunction(arguments++));
					}
				} catch (std::exception &ex) {
					record_error(string(extension) + ": " + ErrorData(ex).Message());
				}
			}
		});
		loads.join();
		loading = false;
		reader.join();
		INFO("iteration " << iteration);
		INFO("errors: " << StringUtil::Join(errors, "; "));
		REQUIRE(errors.empty());
		REQUIRE(queries > 0);

		auto result = con.Query("SELECT uaf_probe(1, 2, 3), uaf_probe(1, 2, 3, 4), "
		                        "uaf_probe(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)");
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {3}));
		REQUIRE(CHECK_COLUMN(result, 1, {4}));
		REQUIRE(CHECK_COLUMN(result, 2, {15}));
	}
}

TEST_CASE("Test an extension load refuses a macro overload with existing parameter types", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	ExtensionLoader loader(*db.instance, "ext_dup");
	auto first = UntypedScalarMacro("dup_probe", {"x"}, "x + 1");
	loader.RegisterFunction(*first);
	auto second = UntypedScalarMacro("dup_probe", {"y"}, "y + 2");
	string error;
	try {
		loader.RegisterFunction(*second);
	} catch (std::exception &ex) {
		error = ErrorData(ex).Message();
	}
	REQUIRE(StringUtil::Contains(error, "already has an overload with the same parameter types"));
	// the refused overload leaves the macro as it was
	auto result = con.Query("SELECT dup_probe(1)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
}

TEST_CASE("Test a query during opening binds a function that an autoload replaces", "[api]") {
	DBConfig config;
	// the autoload then loads the copy of core_functions linked into the build
	config.SetOptionByName("autoinstall_known_extensions", Value::BOOLEAN(false));
	Value year;
	string error;
	LinkedExtension ext;
	ext.name = "startup_query_probe";
	ext.load = [&](DuckDB &db) {
		Connection con(db);
		// binding date_trunc autoloads core_functions, which replaces the date_part entry being bound
		auto result = con.Query("SELECT date_part('year', date_trunc('day', TIMESTAMP '2024-05-06 07:08:09'))");
		if (result->HasError()) {
			error = result->GetError();
		} else {
			year = result->Collection().GetValue(0, 0);
		}
	};
	config.linked_extensions.push_back(ext);
	DuckDB db(nullptr, &config);
	INFO(error);
	REQUIRE(error.empty());
	REQUIRE(year == Value::BIGINT(2024));
}
