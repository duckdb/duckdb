#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "test_helpers.hpp"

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

	// entries of the system catalog cannot be dropped
	REQUIRE_FAIL(con1.Query("DROP FUNCTION system.main.system_catalog_forty_two"));
	result = con1.Query("SELECT system_catalog_forty_two()");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
}
