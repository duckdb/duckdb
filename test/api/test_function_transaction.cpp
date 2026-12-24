#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/function/pragma_function.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/function/window_function.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_data/create_window_function_info.hpp"

#include <functional>
#include <set>

using namespace duckdb;

namespace {

void NoopScalar(DataChunk &, ExpressionState &, Vector &) {
}

string NoopPragma(ClientContext &, const FunctionParameters &) {
	return string();
}

struct FunctionKind {
	CatalogType type;
	std::function<void(Connection &, const string &)> create;
	bool persisted;
};

void InSystemCatalog(Connection &con, const std::function<void(Catalog &, ClientContext &)> &create) {
	auto &context = *con.context;
	context.RunFunctionInTransaction([&]() { create(Catalog::GetSystemCatalog(context), context); });
}

vector<FunctionKind> AllFunctionKinds() {
	vector<FunctionKind> kinds;
	kinds.push_back({CatalogType::SCALAR_FUNCTION_ENTRY,
	                 [](Connection &con, const string &name) {
		                 ScalarFunction function(Identifier(name), {}, LogicalType::BIGINT, NoopScalar);
		                 CreateScalarFunctionInfo info(function);
		                 InSystemCatalog(con, [&](Catalog &catalog, ClientContext &context) {
			                 catalog.CreateFunction(context, info);
		                 });
	                 },
	                 false});
	kinds.push_back({CatalogType::AGGREGATE_FUNCTION_ENTRY,
	                 [](Connection &con, const string &name) {
		                 AggregateFunction function(Identifier(name), {}, LogicalType::BIGINT, nullptr, nullptr,
		                                            nullptr, nullptr, nullptr,
		                                            FunctionNullHandling::DEFAULT_NULL_HANDLING);
		                 CreateAggregateFunctionInfo info(function);
		                 InSystemCatalog(con, [&](Catalog &catalog, ClientContext &context) {
			                 catalog.CreateFunction(context, info);
		                 });
	                 },
	                 false});
	kinds.push_back(
	    {CatalogType::WINDOW_FUNCTION_ENTRY,
	     [](Connection &con, const string &name) {
		     WindowFunction function(Identifier(name), {}, LogicalType::BIGINT, ExpressionType::WINDOW_FUNCTION);
		     CreateWindowFunctionInfo info(function);
		     InSystemCatalog(con,
		                     [&](Catalog &catalog, ClientContext &context) { catalog.CreateFunction(context, info); });
	     },
	     false});
	kinds.push_back({CatalogType::TABLE_FUNCTION_ENTRY,
	                 [](Connection &con, const string &name) {
		                 TableFunction function(Identifier(name), vector<LogicalType>(), nullptr);
		                 CreateTableFunctionInfo info(function);
		                 InSystemCatalog(con, [&](Catalog &catalog, ClientContext &context) {
			                 catalog.CreateTableFunction(context, info);
		                 });
	                 },
	                 false});
	kinds.push_back({CatalogType::PRAGMA_FUNCTION_ENTRY,
	                 [](Connection &con, const string &name) {
		                 CreatePragmaFunctionInfo info(PragmaFunction::PragmaStatement(Identifier(name), NoopPragma));
		                 InSystemCatalog(con, [&](Catalog &catalog, ClientContext &context) {
			                 catalog.CreatePragmaFunction(context, info);
		                 });
	                 },
	                 false});
	kinds.push_back({CatalogType::COPY_FUNCTION_ENTRY,
	                 [](Connection &con, const string &name) {
		                 CreateCopyFunctionInfo info {CopyFunction(Identifier(name))};
		                 InSystemCatalog(con, [&](Catalog &catalog, ClientContext &context) {
			                 catalog.CreateCopyFunction(context, info);
		                 });
	                 },
	                 false});
	kinds.push_back(
	    {CatalogType::MACRO_ENTRY,
	     [](Connection &con, const string &name) { REQUIRE_NO_FAIL(con.Query("CREATE MACRO " + name + "() AS 42")); },
	     true});
	kinds.push_back({CatalogType::TABLE_MACRO_ENTRY,
	                 [](Connection &con, const string &name) {
		                 REQUIRE_NO_FAIL(con.Query("CREATE MACRO " + name + "() AS TABLE SELECT 42"));
	                 },
	                 true});
	return kinds;
}

bool FunctionExists(Connection &con, const FunctionKind &kind, const string &name) {
	if (kind.type == CatalogType::MACRO_ENTRY || kind.type == CatalogType::TABLE_MACRO_ENTRY) {
		auto result = con.Query("SELECT count(*) FROM duckdb_functions() WHERE function_name = '" + name + "'");
		REQUIRE_NO_FAIL(*result);
		return result->Collection().GetValue(0, 0).GetValue<int64_t>() > 0;
	}
	bool exists = false;
	auto &context = *con.context;
	context.RunFunctionInTransaction([&]() {
		auto &catalog = Catalog::GetSystemCatalog(context);
		exists = catalog.GetEntry(context, kind.type, Identifier::DefaultSchema(), Identifier(name),
		                          OnEntryNotFound::RETURN_NULL) != nullptr;
	});
	return exists;
}

string FunctionName(const FunctionKind &kind, const string &suffix) {
	return StringUtil::Lower(EnumUtil::ToString(kind.type)) + "_" + suffix;
}

void TestFunctionTransactions(DuckDB &db) {
	Connection con(db);
	Connection other(db);
	for (auto &kind : AllFunctionKinds()) {
		INFO(EnumUtil::ToString(kind.type));

		auto auto_name = FunctionName(kind, "auto");
		kind.create(con, auto_name);
		REQUIRE(FunctionExists(con, kind, auto_name));

		auto commit_name = FunctionName(kind, "commit");
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		kind.create(con, commit_name);
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
		REQUIRE(FunctionExists(con, kind, commit_name));

		auto rollback_name = FunctionName(kind, "rollback");
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		kind.create(con, rollback_name);
		REQUIRE(FunctionExists(con, kind, rollback_name));
		REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
		// macros live in the (transactional) main catalog, other functions in the non-transactional system catalog
		REQUIRE(FunctionExists(con, kind, rollback_name) == !kind.persisted);

		REQUIRE(FunctionExists(other, kind, auto_name));
		REQUIRE(FunctionExists(other, kind, commit_name));
	}
}

} // namespace

TEST_CASE("Every function catalog type is covered by the function transaction tests", "[api][function]") {
	// a new function type must be added here and to the commit and WAL switches
	std::set<string> tested;
	for (auto &kind : AllFunctionKinds()) {
		tested.insert(EnumUtil::ToString(kind.type));
	}
	// secret functions are managed by the secret manager
	std::set<string> excluded {"SECRET_FUNCTION_ENTRY"};

	std::set<string> function_types;
	for (idx_t value = 0; value <= NumericLimits<uint8_t>::Maximum(); value++) {
		string type_name;
		try {
			type_name = EnumUtil::ToString(static_cast<CatalogType>(value));
		} catch (std::exception &) {
			continue;
		}
		if (StringUtil::EndsWith(type_name, "FUNCTION_ENTRY") || StringUtil::EndsWith(type_name, "MACRO_ENTRY")) {
			function_types.insert(type_name);
		}
	}
	for (auto &type_name : function_types) {
		INFO(type_name);
		REQUIRE((tested.count(type_name) + excluded.count(type_name)) == 1);
	}
}

TEST_CASE("Functions of every type can be created in a transaction of an in-memory database", "[api][function]") {
	DuckDB db(nullptr);
	TestFunctionTransactions(db);
}

TEST_CASE("Functions of every type can be created in a transaction of a persistent database", "[api][function]") {
	auto path = TestCreatePath("function_transaction.db");
	DeleteDatabase(path);
	{
		DuckDB db(path);
		TestFunctionTransactions(db);
	}
	{
		DuckDB db(path);
		Connection con(db);
		for (auto &kind : AllFunctionKinds()) {
			INFO(EnumUtil::ToString(kind.type));
			REQUIRE(FunctionExists(con, kind, FunctionName(kind, "auto")) == kind.persisted);
			REQUIRE(FunctionExists(con, kind, FunctionName(kind, "commit")) == kind.persisted);
			REQUIRE(!FunctionExists(con, kind, FunctionName(kind, "rollback")));
		}
	}
	DeleteDatabase(path);
}
