#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <functional>
#include <mutex>
#include <thread>

using namespace duckdb;

// ClientContext::RegisterFunction is a C++ registration API, and SQL cannot create schemas in the system catalog

static void ReturnInteger(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(Value::INTEGER(1), count_t(args.size()));
}

static idx_t OverloadCount(Connection &con, const QualifiedName &name) {
	con.BeginTransaction();
	auto &entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(*con.context, name);
	auto count = entry.functions.Size();
	con.Rollback();
	return count;
}

TEST_CASE("ClientContext::RegisterFunction merges with the function under the whole schema path", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	CreateSchemaInfo outer_schema;
	outer_schema.SetQualifiedName(QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier()}));
	outer_schema.internal = true;
	system_catalog.CreateSchema(data, outer_schema);
	CreateSchemaInfo nested_schema;
	nested_schema.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier::DefaultSchema(), Identifier()}));
	nested_schema.internal = true;
	system_catalog.CreateSchema(data, nested_schema);

	CreateScalarFunctionInfo main_info(
	    ScalarFunction("ctx_fun", vector<LogicalType> {LogicalType::INTEGER}, LogicalType::INTEGER, ReturnInteger));
	con.context->RegisterFunction(main_info);

	// a set registered in system.s.main is merged with the function there, not with system.main's function of that
	// name, whose schema is also called main
	CreateScalarFunctionInfo nested_info(
	    ScalarFunction("ctx_fun", vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::INTEGER, ReturnInteger));
	nested_info.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier("main"), Identifier("ctx_fun")}));
	con.context->RegisterFunction(nested_info);
	const auto nested_name =
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier("main"), Identifier("ctx_fun")});
	const auto main_name = QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("ctx_fun"));
	REQUIRE(OverloadCount(con, nested_name) == 1);
	REQUIRE(OverloadCount(con, main_name) == 1);

	// a second overload for system.main merges with the existing one there
	CreateScalarFunctionInfo main_overload(
	    ScalarFunction("ctx_fun", vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::INTEGER,
	                   ReturnInteger));
	con.context->RegisterFunction(main_overload);
	REQUIRE(OverloadCount(con, main_name) == 2);
	REQUIRE(OverloadCount(con, nested_name) == 1);
	auto result = con.Query("SELECT ctx_fun(1), ctx_fun(1::BIGINT, 2::BIGINT)");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));
}

using RegisterCallback = std::function<void(Connection &, CreateScalarFunctionInfo &)>;

//! Registers the function from several threads at once, where thread t's overload takes t + 1 INTEGERs, or one
//! INTEGER for every thread if same_overload is set. Returns the number of registrations that succeeded.
static idx_t RegisterConcurrently(DuckDB &db, const string &name, idx_t thread_count, bool same_overload,
                                  const RegisterCallback &register_function, vector<string> &errors) {
	std::atomic<idx_t> ready {0};
	std::atomic<idx_t> succeeded {0};
	std::mutex error_lock;
	vector<std::thread> threads;
	for (idx_t t = 0; t < thread_count; t++) {
		threads.emplace_back([&, t]() {
			Connection con(db);
			vector<LogicalType> arguments(same_overload ? 1 : t + 1, LogicalType::INTEGER);
			CreateScalarFunctionInfo info(
			    ScalarFunction(Identifier(name), arguments, LogicalType(LogicalType::INTEGER), ReturnInteger));
			ready++;
			while (ready < thread_count) {
				std::this_thread::yield();
			}
			try {
				register_function(con, info);
				succeeded++;
			} catch (std::exception &ex) {
				std::lock_guard<std::mutex> guard(error_lock);
				errors.push_back(ErrorData(ex).Message());
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	return succeeded;
}

TEST_CASE("Concurrent function registrations keep every overload", "[api][catalog]") {
	DuckDB db(nullptr);
	Connection con(db);
	const idx_t thread_count = 4;
	RegisterCallback register_context = [](Connection &connection, CreateScalarFunctionInfo &info) {
		connection.context->RegisterFunction(info);
	};
	RegisterCallback register_alter = [](Connection &connection, CreateScalarFunctionInfo &info) {
		connection.context->RunFunctionInTransaction([&]() {
			info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
			Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context, info);
		});
	};
	auto system_name = [](const string &name) {
		return QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier(name));
	};
	for (idx_t round = 0; round < 20; round++) {
		// new overloads of a new function, as added by the C API and extensions or by RegisterFunction
		for (auto use_alter : {false, true}) {
			auto name = string(use_alter ? "race_alter_" : "race_context_") + to_string(round);
			vector<string> errors;
			auto succeeded = RegisterConcurrently(db, name, thread_count, false,
			                                      use_alter ? register_alter : register_context, errors);
			REQUIRE(errors.empty());
			REQUIRE(succeeded == thread_count);
			REQUIRE(OverloadCount(con, system_name(name)) == thread_count);
		}

		// The same overload through RegisterFunction. One registration succeeds and the others conflict.
		auto name = "race_duplicate_" + to_string(round);
		vector<string> errors;
		auto succeeded = RegisterConcurrently(db, name, thread_count, true, register_context, errors);
		REQUIRE(succeeded == 1);
		REQUIRE(errors.size() == thread_count - 1);
		for (auto &error : errors) {
			REQUIRE(StringUtil::Contains(error, "already exists"));
		}
		REQUIRE(OverloadCount(con, system_name(name)) == 1);
	}
}
