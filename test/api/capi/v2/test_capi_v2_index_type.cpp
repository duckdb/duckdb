#include "test_capi_v2.hpp"

#include <cstring>

// ---------------------------------------------------------------------------
// V2 index type tests: register an index type under a name and find it in
// duckdb_index_types(). An index type has no behaviour yet, so creating an
// index with it fails.
// ---------------------------------------------------------------------------

namespace test_capi_v2 {

namespace {

// Create an index type with the given name.
duckdb_v2_index_type_handle MakeIndexType(duckdb_v2_factory_handle factory, const char *name) {
	duckdb_v2_index_type_handle type = nullptr;
	REQUIRE(duckdb_v2_index_type_create(factory, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_name(type, name, strlen(name), nullptr) == DUCKDB_V2_ERROR_NONE);
	return type;
}

// The number of rows a query returns.
idx_t IndexTypeRowCount(duckdb_v2_connection_handle conn, std::string_view sql) {
	duckdb_v2_result_handle result = nullptr;
	REQUIRE(Query(conn, sql, &result) == DUCKDB_V2_ERROR_NONE);
	auto count = DrainRowCount(result);
	duckdb_v2_result_destroy(&result);
	return count;
}

// The text of an error info, which is destroyed.
std::string ConsumeIndexTypeError(duckdb_v2_error_info_handle &err) {
	REQUIRE(err != nullptr);
	const char *msg = nullptr;
	idx_t msg_length = 0;
	duckdb_v2_error_info_get_text(err, &msg, &msg_length);
	auto text = std::string(msg, msg_length);
	duckdb_v2_error_info_destroy(&err);
	return text;
}

} // namespace

TEST_CASE("V2 index type: register on instance and list it", "[capi_v2][index_type]") {
	EnvFixture fx;
	const char *listed = "SELECT 1 FROM duckdb_index_types() "
	                     "WHERE name = 'my_index' AND NOT internal AND extension_name IS NULL";
	REQUIRE(IndexTypeRowCount(fx.conn, listed) == 0);

	auto type = MakeIndexType(fx.factory, "my_index");
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_destroy(&type) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == nullptr);

	// The registered index type outlives its handle, next to the one DuckDB provides.
	REQUIRE(IndexTypeRowCount(fx.conn, listed) == 1);
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_index_types()") == 2);

	// It is known to every connection of the instance.
	duckdb_v2_connection_handle other_conn = nullptr;
	REQUIRE(duckdb_v2_connection_create(fx.instance, &other_conn, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(IndexTypeRowCount(other_conn, listed) == 1);
	duckdb_v2_connection_destroy(&other_conn);
}

TEST_CASE("V2 index type: registration is not transactional", "[capi_v2][index_type]") {
	EnvFixture fx;
	ExecSQL(fx.conn, "BEGIN TRANSACTION");
	auto type = MakeIndexType(fx.factory, "kept_index");
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);
	ExecSQL(fx.conn, "ROLLBACK");
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_index_types() WHERE name = 'kept_index'") == 1);
}

TEST_CASE("V2 index type: the last name set is the one registered", "[capi_v2][index_type]") {
	EnvFixture fx;
	auto type = MakeIndexType(fx.factory, "first_name");
	const char *name = "second_name";
	REQUIRE(duckdb_v2_index_type_set_name(type, name, strlen(name), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);

	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_index_types() WHERE name = 'first_name'") == 0);
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_index_types() WHERE name = 'second_name'") == 1);
}

TEST_CASE("V2 index type: registration refusals", "[capi_v2][index_type]") {
	EnvFixture fx;

	// No name.
	{
		duckdb_v2_index_type_handle type = nullptr;
		REQUIRE(duckdb_v2_index_type_create(fx.factory, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_index_type_destroy(&type);
	}

	// An empty name.
	{
		auto type = MakeIndexType(fx.factory, "");
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ConsumeIndexTypeError(err).find("cannot be empty") != std::string::npos);
		duckdb_v2_index_type_destroy(&type);
	}

	// The name of the index type DuckDB provides, in any case.
	for (auto name : {"ART", "art"}) {
		auto type = MakeIndexType(fx.factory, name);
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_DATABASE_CATALOG);
		REQUIRE(ConsumeIndexTypeError(err).find("already exists") != std::string::npos);
		duckdb_v2_index_type_destroy(&type);
	}

	// A name registered before, also through the same handle.
	{
		auto type = MakeIndexType(fx.factory, "taken_index");
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_DATABASE_CATALOG);
		duckdb_v2_index_type_destroy(&type);

		auto again = MakeIndexType(fx.factory, "TAKEN_INDEX");
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, again, nullptr) ==
		        DUCKDB_V2_ERROR_DATABASE_CATALOG);
		duckdb_v2_index_type_destroy(&again);
	}

	// Nothing but the one successful registration is listed next to ART.
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_index_types()") == 2);
}

TEST_CASE("V2 index type: registers only on its factory's instance", "[capi_v2][index_type]") {
	EnvFixture fx;
	duckdb_v2_instance_handle other = nullptr;
	REQUIRE(OpenInstance(fx.env, std::string_view(), &other, nullptr) == DUCKDB_V2_ERROR_NONE);

	auto type = MakeIndexType(fx.factory, "foreign_index");
	duckdb_v2_error_info_handle err = nullptr;
	REQUIRE(duckdb_v2_instance_register_index_type(other, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ConsumeIndexTypeError(err).find("different database") != std::string::npos);

	// The same object still registers on its own instance.
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);
	duckdb_v2_instance_destroy(&other);
}

TEST_CASE("V2 index type: CREATE INDEX with it fails", "[capi_v2][index_type]") {
	EnvFixture fx;
	auto type = MakeIndexType(fx.factory, "inert_index");
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);

	ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO tbl VALUES (1), (2), (3)");

	const char *create_index = "CREATE INDEX inert_idx ON tbl USING inert_index (i)";
	REQUIRE(RunSql(fx.conn, create_index) == DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED);
	// An empty table makes no difference.
	ExecSQL(fx.conn, "CREATE TABLE empty_tbl (i INTEGER)");
	REQUIRE(RunSql(fx.conn, "CREATE INDEX inert_empty_idx ON empty_tbl USING inert_index (i)") ==
	        DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED);

	// No index was created, and the table and the connection are still usable.
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_indexes()") == 0);
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT i FROM tbl") == 3);
	ExecSQL(fx.conn, "CREATE INDEX art_idx ON tbl USING ART (i)");
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_indexes()") == 1);
	// An unknown index type keeps its own error.
	REQUIRE(RunSql(fx.conn, "CREATE INDEX unknown_idx ON tbl USING no_such_index (i)") == DUCKDB_V2_ERROR_QUERY_BINDER);
}

TEST_CASE("V2 index type: null arguments and destroy null-safety", "[capi_v2][index_type]") {
	EnvFixture fx;

	duckdb_v2_index_type_handle type = nullptr;
	REQUIRE(duckdb_v2_index_type_create(nullptr, &type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(type == nullptr);
	REQUIRE(duckdb_v2_index_type_create(fx.factory, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);

	REQUIRE(duckdb_v2_index_type_create(fx.factory, &type, nullptr) == DUCKDB_V2_ERROR_NONE);
	// A null pointer with a non-zero length is rejected; with length 0 it is the empty name.
	REQUIRE(duckdb_v2_index_type_set_name(type, nullptr, 4, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_type_set_name(type, nullptr, 0, nullptr) == DUCKDB_V2_ERROR_NONE);
	const char *name = "x";
	REQUIRE(duckdb_v2_index_type_set_name(nullptr, name, strlen(name), nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_instance_register_index_type(nullptr, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_extension_register_index_type(nullptr, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_type_destroy(&type) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(type == nullptr);

	// Destroy is null-safe on both the pointer and the handle behind it.
	REQUIRE(duckdb_v2_index_type_destroy(&type) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_destroy(nullptr) == DUCKDB_V2_ERROR_NONE);
}

} // namespace test_capi_v2
