#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/system_schema_entry.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <thread>

using namespace duckdb;

static void ReturnFortyTwo(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(Value::INTEGER(42), count_t(args.size()));
}

static void RegisterFortyTwo(Connection &con, const char *name) {
	ScalarFunction function(name, vector<LogicalType> {}, LogicalType::INTEGER, ReturnFortyTwo);
	CreateScalarFunctionInfo info(function);
	con.context->RegisterFunction(info);
}

TEST_CASE("Test that the system catalog is not transactional", "[catalog]") {
	DuckDB db(nullptr);
	Connection con1(db);
	Connection con2(db);

	// con1 starts a transaction and reads the system catalog
	REQUIRE_NO_FAIL(con1.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con1.Query("SELECT abs(-1)"));

	// a function registered after con1 started is visible to it right away
	RegisterFortyTwo(con2, "system_catalog_forty_two");
	auto result = con1.Query("SELECT system_catalog_forty_two()");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));

	// a function registered in a transaction that is rolled back remains registered
	REQUIRE_NO_FAIL(con2.Query("BEGIN TRANSACTION"));
	RegisterFortyTwo(con2, "system_catalog_rolled_back");
	REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));
	result = con2.Query("SELECT system_catalog_rolled_back()");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	result = con1.Query("SELECT system_catalog_rolled_back()");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	REQUIRE_NO_FAIL(con1.Query("COMMIT"));

	// entries of the system catalog cannot be dropped with SQL
	REQUIRE_FAIL(con1.Query("DROP FUNCTION system.main.system_catalog_forty_two"));
	result = con1.Query("SELECT system_catalog_forty_two()");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
}

namespace {

void ReturnDefaultString(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(Value("default"), count_t(args.size()));
}

void ReturnRegisteredString(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(Value("registered"), count_t(args.size()));
}

CreateScalarFunctionInfo RaceFunctionInfo(duckdb::vector<LogicalType> arguments, scalar_function_t function) {
	CreateScalarFunctionInfo info(ScalarFunction("race_f", std::move(arguments), LogicalType::VARCHAR, function));
	info.SetSchema(Identifier("probe"));
	info.internal = true;
	return info;
}

//! Like the built-in generators, it creates its entry only with a client context. Asked without one, it first runs a
//! query that creates the entry, as another connection could do at that moment.
class ConcurrentLookupGenerator : public DefaultGenerator {
public:
	ConcurrentLookupGenerator(Catalog &catalog, SchemaCatalogEntry &schema, Connection &con)
	    : DefaultGenerator(catalog), schema(schema), con(con) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction transaction, const Identifier &entry_name) override {
		if (entry_name.GetIdentifierName() != "race_f") {
			return nullptr;
		}
		if (!transaction.context) {
			if (!looked_up) {
				looked_up = true;
				auto result = con.Query("SELECT system.probe.race_f()");
				lookup_result = result->HasError() ? result->GetError() : result->FetchRaw()->GetValue(0, 0).ToString();
			}
			return nullptr;
		}
		auto info = RaceFunctionInfo({}, ReturnDefaultString);
		return make_uniq<ScalarFunctionCatalogEntry>(catalog, schema, info);
	}

	duckdb::vector<Identifier> GetDefaultEntries() override {
		return {Identifier("race_f")};
	}

	SchemaCatalogEntry &schema;
	Connection &con;
	bool looked_up = false;
	string lookup_result;
};

void ReturnFirstArgument(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(args.data[0]);
}

//! Drops a function the way clients such as the Python package unregister their functions
void DropSystemFunction(Connection &con, const string &name, bool allow_drop_internal,
                        CatalogType type = CatalogType::SCALAR_FUNCTION_ENTRY,
                        OnEntryNotFound if_not_found = OnEntryNotFound::THROW_EXCEPTION) {
	con.context->RunFunctionInTransaction([&]() {
		DropInfo info;
		info.type = type;
		info.SetName(Identifier(name));
		info.allow_drop_internal = allow_drop_internal;
		info.cascade = false;
		info.if_not_found = if_not_found;
		Catalog::GetSystemCatalog(*con.context).DropEntry(*con.context, info);
	});
}

} // namespace

TEST_CASE("A registration resolves its conflict with a default entry that a lookup creates meanwhile", "[catalog]") {
	for (auto on_conflict : {OnCreateConflict::ERROR_ON_CONFLICT, OnCreateConflict::REPLACE_ON_CONFLICT,
	                         OnCreateConflict::IGNORE_ON_CONFLICT, OnCreateConflict::ALTER_ON_CONFLICT}) {
		DuckDB db(nullptr);
		Connection con(db);
		auto &catalog = Catalog::GetSystemCatalog(*db.instance);
		auto system_transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
		CreateSchemaInfo schema_info;
		schema_info.SetQualifiedName(QualifiedName({Identifier("probe")}, Identifier()));
		schema_info.internal = true;
		catalog.CreateSchema(system_transaction, schema_info);
		auto &schema = catalog.GetSchema(system_transaction, Identifier("probe"));
		auto generator = make_uniq<ConcurrentLookupGenerator>(catalog, schema, con);
		auto &generator_ref = *generator;
		schema.Cast<SystemSchemaEntry>().SetDefaultGenerator(CatalogType::SCALAR_FUNCTION_ENTRY, std::move(generator));

		// a registration without a client context, as ExtensionLoader makes them
		duckdb::vector<LogicalType> arguments;
		if (on_conflict == OnCreateConflict::ALTER_ON_CONFLICT) {
			arguments.push_back(LogicalType::VARCHAR);
		}
		auto info = RaceFunctionInfo(arguments, ReturnRegisteredString);
		info.on_conflict = on_conflict;
		optional_ptr<CatalogEntry> entry;
		string error;
		try {
			entry = catalog.CreateFunction(system_transaction, info);
		} catch (std::exception &ex) {
			error = ErrorData(ex).Message();
		}
		REQUIRE(generator_ref.looked_up);
		REQUIRE(generator_ref.lookup_result == "default");

		auto result = con.Query("SELECT system.probe.race_f()");
		switch (on_conflict) {
		case OnCreateConflict::ERROR_ON_CONFLICT:
			REQUIRE(StringUtil::Contains(error, "already exists"));
			REQUIRE(CHECK_COLUMN(result, 0, {"default"}));
			break;
		case OnCreateConflict::REPLACE_ON_CONFLICT:
			REQUIRE(error.empty());
			REQUIRE(entry);
			REQUIRE(CHECK_COLUMN(result, 0, {"registered"}));
			break;
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			REQUIRE(error.empty());
			REQUIRE(!entry);
			REQUIRE(CHECK_COLUMN(result, 0, {"default"}));
			break;
		default:
			// the new overload is added to the default entry
			REQUIRE(error.empty());
			REQUIRE(CHECK_COLUMN(result, 0, {"default"}));
			result = con.Query("SELECT system.probe.race_f('x')");
			REQUIRE(CHECK_COLUMN(result, 0, {"registered"}));
			break;
		}
	}
}

TEST_CASE("Registered functions can be dropped with allow_drop_internal", "[catalog]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection con2(db);
	CreateScalarFunctionInfo info(ScalarFunction("udf_to_drop", duckdb::vector<LogicalType> {LogicalType::VARCHAR},
	                                             LogicalType::VARCHAR, ReturnFirstArgument));
	con.context->RegisterFunction(info);
	auto result = con.Query("SELECT udf_to_drop('test')");
	REQUIRE(CHECK_COLUMN(result, 0, {"test"}));

	// without allow_drop_internal the drop is refused
	REQUIRE_THROWS(DropSystemFunction(con, "udf_to_drop", false));
	result = con.Query("SELECT udf_to_drop('test')");
	REQUIRE(CHECK_COLUMN(result, 0, {"test"}));

	// the drop is immediate, visible to other connections and not undone by a rollback
	REQUIRE_NO_FAIL(con2.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con2.Query("SELECT udf_to_drop('test')"));
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	DropSystemFunction(con, "udf_to_drop", true);
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
	REQUIRE_FAIL(con.Query("SELECT udf_to_drop('test')"));
	REQUIRE_FAIL(con2.Query("SELECT udf_to_drop('test')"));
	REQUIRE_NO_FAIL(con2.Query("ROLLBACK"));
	REQUIRE_THROWS(DropSystemFunction(con, "udf_to_drop", true));

	// the name can be registered again
	CreateScalarFunctionInfo new_info(ScalarFunction("udf_to_drop", duckdb::vector<LogicalType> {LogicalType::VARCHAR},
	                                                 LogicalType::VARCHAR, ReturnFirstArgument));
	con.context->RegisterFunction(new_info);
	result = con.Query("SELECT udf_to_drop('again')");
	REQUIRE(CHECK_COLUMN(result, 0, {"again"}));
}

TEST_CASE("Concurrent drops of a registered function do not remove a replacement macro", "[catalog]") {
	static constexpr idx_t DROP_THREADS = 4;
	static constexpr idx_t ROUNDS = 50;
	DuckDB db(nullptr);
	Connection con(db);
	duckdb::vector<unique_ptr<Connection>> connections;
	for (idx_t i = 0; i < DROP_THREADS + 1; i++) {
		connections.push_back(make_uniq<Connection>(db));
	}
	std::atomic<idx_t> unexpected_errors {0};
	idx_t macros_removed = 0;
	for (idx_t round = 0; round < ROUNDS; round++) {
		RegisterFortyTwo(con, "concurrent_drop");
		std::atomic<bool> go {false};
		std::atomic<idx_t> ready {0};
		duckdb::vector<std::thread> threads;
		// several connections drop the scalar function, half of them with RETURN_NULL
		for (idx_t t = 0; t < DROP_THREADS; t++) {
			threads.emplace_back([&, t]() {
				auto if_not_found = t % 2 == 0 ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
				ready++;
				while (!go) {
				}
				try {
					DropSystemFunction(*connections[t], "concurrent_drop", true, CatalogType::SCALAR_FUNCTION_ENTRY,
					                   if_not_found);
				} catch (std::exception &ex) {
					if (ErrorData(ex).Type() != ExceptionType::CATALOG) {
						unexpected_errors++;
					}
				}
			});
		}
		// one connection registers a macro by the same name as soon as the name is free
		threads.emplace_back([&]() {
			auto &context = *connections[DROP_THREADS]->context;
			ready++;
			while (!go) {
			}
			for (bool created = false; !created;) {
				auto macro =
				    DefaultFunctionGenerator::CreateInternalMacroInfo({DEFAULT_SCHEMA, "concurrent_drop", "() AS 7"});
				try {
					context.RunFunctionInTransaction(
					    [&]() { Catalog::GetSystemCatalog(context).CreateFunction(context, *macro); });
					created = true;
				} catch (std::exception &) {
				}
			}
		});
		while (ready < DROP_THREADS + 1) {
		}
		go = true;
		for (auto &thread : threads) {
			thread.join();
		}
		// no drop of the scalar function may remove the macro
		auto result = con.Query("SELECT concurrent_drop()");
		if (result->HasError() || result->Collection().GetValue(0, 0) != Value::INTEGER(7)) {
			macros_removed++;
		}
		DropSystemFunction(con, "concurrent_drop", true, CatalogType::MACRO_ENTRY, OnEntryNotFound::RETURN_NULL);
	}
	REQUIRE(unexpected_errors == 0);
	REQUIRE(macros_removed == 0);

	// a drop of an entry that is gone honors if_not_found
	DropSystemFunction(con, "concurrent_drop", true, CatalogType::SCALAR_FUNCTION_ENTRY, OnEntryNotFound::RETURN_NULL);
	REQUIRE_THROWS_WITH(DropSystemFunction(con, "concurrent_drop", true), Catch::Contains("does not exist"));
}
