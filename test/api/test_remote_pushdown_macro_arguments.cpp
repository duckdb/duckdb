#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

//! A local catalog that reports itself as remote, so that attaching it enables the RemoteBindAnalyzer
class TestRemoteCatalog : public DuckCatalog {
public:
	explicit TestRemoteCatalog(AttachedDatabase &db) : DuckCatalog(db) {
	}

public:
	bool Supports(RemoteCapability capability) const override {
		return capability == RemoteCapability::IS_REMOTE;
	}
};

struct TestRemoteStorageExtension : StorageExtension {
	TestRemoteStorageExtension() {
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
			info.path = IN_MEMORY_PATH;
			return make_uniq_base<Catalog, TestRemoteCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			return make_uniq<DuckTransactionManager>(db);
		};
	}
};

// Registers a named type the way an extension does: binding its name yields the type with its alias.
static void RegisterNamedType(Connection &con, const LogicalType &type) {
	con.BeginTransaction();
	CreateTypeInfo info(type.GetAlias(), type);
	info.temporary = true;
	info.internal = true;
	Catalog::GetSystemCatalog(*con.context).CreateType(*con.context, info);
	con.Commit();
}

static LogicalType BoxType() {
	return LogicalType::STRUCT({{"min_x", LogicalType::DOUBLE},
	                            {"min_y", LogicalType::DOUBLE},
	                            {"max_x", LogicalType::DOUBLE},
	                            {"max_y", LogicalType::DOUBLE}})
	    .WithAlias("box");
}

// A cast registered for a named type that rejects every value, like the cast of an extension can.
static bool RejectingCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	throw InvalidInputException("this type cannot be built from its physical type");
}

// A cast registered for a named type that succeeds but produces a different value.
static bool ChangingCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	result.Reference(Value::INTEGER(0).WithType(result.GetType()), count_t(count));
	return true;
}

} // namespace

TEST_CASE("Constant-folded macro arguments stay positional with a remote catalog attached", "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_remote_test", make_shared_ptr<TestRemoteStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_remote_test)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.macro_args_tbl AS SELECT [1, 2, 3] AS arr"));

	// built-in macro with a foldable positional argument followed by another positional argument
	auto result = con.Query("SELECT generate_subscripts([1, 2], 1)");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	result = con.Query("SELECT generate_subscripts([1, 2])");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	result = con.Query("SELECT generate_subscripts(arr := [1, 2], dim := 1)");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2}));
	result = con.Query("SELECT generate_subscripts(NULL, 1)");
	REQUIRE(CHECK_COLUMN(result, 0, {}));

	// folded argument that is itself a nested expression
	result = con.Query("SELECT generate_subscripts(list_value(1 + 1, 2 * 3, 4), 1)");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 2, 3}));

	// user-defined macros
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO add_default(a, b := 5) AS a + b"));
	result = con.Query("SELECT add_default(1 + 1)");
	REQUIRE(CHECK_COLUMN(result, 0, {7}));
	result = con.Query("SELECT add_default(1 + 1, 2 * 3)");
	REQUIRE(CHECK_COLUMN(result, 0, {8}));
	result = con.Query("SELECT add_default(1 + 1, b := 2 * 3)");
	REQUIRE(CHECK_COLUMN(result, 0, {8}));

	REQUIRE_NO_FAIL(con.Query("CREATE MACRO list_first_plus(l, x) AS l[1] + x"));
	result = con.Query("SELECT list_first_plus([10, 20], 1)");
	REQUIRE(CHECK_COLUMN(result, 0, {11}));

	// folded arguments mixed with a column from a table in the remote catalog
	result = con.Query("SELECT list_first_plus([10, 20], arr[2]) FROM s.macro_args_tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {12}));
	result = con.Query("SELECT add_default(arr[1], 2 * 3) FROM s.macro_args_tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {7}));

	// the folded root expression keeps the name DuckDB would generate
	result = con.Query("SELECT column_name FROM (DESCRIBE SELECT [1, 2])");
	REQUIRE(CHECK_COLUMN(result, 0, {"list_value(1, 2)"}));

	REQUIRE_NO_FAIL(con.Query("DROP TABLE s.macro_args_tbl"));
}

TEST_CASE("WITH clause macros are not constant-folded away with a remote catalog attached", "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_remote_test", make_shared_ptr<TestRemoteStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_remote_test)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s.scoped_macro_tbl AS SELECT -1 AS i"));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO catalog_wrapper(x) AS abs(x)"));

	// a scoped macro shadows the built-in in a direct call
	auto result = con.Query("WITH MACRO abs(x) AS 42 SELECT abs(-1)");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	// and in the body of a catalog macro
	result = con.Query("WITH MACRO abs(x) AS 42 SELECT catalog_wrapper(-1)");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	// and in a subquery below the WITH clause
	result = con.Query("WITH MACRO abs(x) AS 42 SELECT (SELECT abs(-1))");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	// and over a table in the remote catalog
	result = con.Query("WITH MACRO abs(x) AS 42 SELECT abs(i) FROM s.scoped_macro_tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	// a macro that is not a catalog function
	result = con.Query("WITH MACRO plus_one(x) AS x + 1 SELECT plus_one(1)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));

	// without the WITH clause the built-in is used
	result = con.Query("SELECT abs(-1), catalog_wrapper(-1)");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));

	REQUIRE_NO_FAIL(con.Query("DROP TABLE s.scoped_macro_tbl"));
}

TEST_CASE("Constant-folded values keep their named type with a remote catalog attached", "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_remote_test", make_shared_ptr<TestRemoteStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_remote_test)"));
	RegisterNamedType(con, BoxType());

	// the expression depends on a column, so only its constant children are folded
	auto result = con.Query("SELECT typeof(CASE WHEN x > 0 THEN {'min_x': -180.0, 'min_y': -90.0, 'max_x': 180.0, "
	                        "'max_y': 90.0}::box END) FROM (SELECT 1 AS x)");
	REQUIRE(CHECK_COLUMN(result, 0, {"box"}));
}

TEST_CASE("A value is not constant-folded when its named type cannot be rebuilt with a remote catalog attached",
          "[api]") {
	DBConfig config;
	StorageExtension::Register(config, "test_remote_test", make_shared_ptr<TestRemoteStorageExtension>());
	DuckDB db(nullptr, &config);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("ATTACH 'test' AS s (TYPE test_remote_test)"));

	// casting a list to a named list type with the same element type does not keep the name
	RegisterNamedType(con, LogicalType::LIST(LogicalType::INTEGER).WithAlias("int_list"));
	auto result = con.Query("SELECT typeof(CASE WHEN x > 0 THEN ['1', '2']::int_list END) FROM (SELECT 1 AS x)");
	REQUIRE(CHECK_COLUMN(result, 0, {"int_list"}));

	// keeping the expression preserves the column name DuckDB generates without a remote catalog
	result = con.Query("SELECT \"CAST(list_value('1', '2') AS int_list)\" FROM (SELECT ['1', '2']::int_list)");
	REQUIRE_NO_FAIL(*result);

	// the cast registered from the physical type to the named type fails
	auto flag_type = LogicalType(LogicalType::BOOLEAN).WithAlias("flag");
	RegisterNamedType(con, flag_type);
	DBConfig::GetConfig(*con.context)
	    .GetCastFunctions()
	    .RegisterCastFunction(LogicalType::BOOLEAN, flag_type, BoundCastInfo(RejectingCast));
	result = con.Query("SELECT typeof(v), v::VARCHAR FROM (SELECT CASE WHEN x > 0 THEN 'true'::flag END AS v FROM "
	                   "(SELECT 1 AS x))");
	REQUIRE(CHECK_COLUMN(result, 0, {"flag"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"true"}));

	// the cast registered from the physical type to the named type changes the value
	auto changed_type = LogicalType(LogicalType::INTEGER).WithAlias("changed_int");
	RegisterNamedType(con, changed_type);
	DBConfig::GetConfig(*con.context)
	    .GetCastFunctions()
	    .RegisterCastFunction(LogicalType::INTEGER, changed_type, BoundCastInfo(ChangingCast));
	result = con.Query("SELECT v::VARCHAR FROM (SELECT '42'::changed_int AS v)");
	REQUIRE(CHECK_COLUMN(result, 0, {"42"}));

	// the name now leads to a type of the user, and the cast to it does not bind
	RegisterNamedType(con, LogicalType::STRUCT({{"x", LogicalType::INTEGER}}).WithAlias("coord"));
	REQUIRE_NO_FAIL(con.Query("CREATE TYPE coord AS STRUCT(unrelated INTEGER)"));
	result = con.Query("SELECT typeof(v) FROM (SELECT {'x': 1}::\"system\".main.coord AS v)");
	REQUIRE(CHECK_COLUMN(result, 0, {"coord"}));
}
