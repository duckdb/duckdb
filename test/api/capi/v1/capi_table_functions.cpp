#include "capi_tester.hpp"

#include "duckdb/common/numeric_utils.hpp"

using namespace duckdb;

struct my_bind_data_struct {
	int64_t size;
};

void my_bind(duckdb_bind_info info) {
	REQUIRE(duckdb_bind_get_parameter_count(info) == 1);

	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_bind_add_result_column(info, "forty_two", type);
	duckdb_destroy_logical_type(&type);

	auto my_bind_data = (my_bind_data_struct *)malloc(sizeof(my_bind_data_struct));
	auto param = duckdb_bind_get_parameter(info, 0);
	my_bind_data->size = duckdb_get_int64(param);
	duckdb_destroy_value(&param);

	duckdb_bind_set_bind_data(info, my_bind_data, free);
}

struct my_init_data_struct {
	int64_t pos;
};

void my_init(duckdb_init_info info) {
	REQUIRE(duckdb_init_get_bind_data(info) != nullptr);
	REQUIRE(duckdb_init_get_bind_data(nullptr) == nullptr);

	auto my_init_data = (my_init_data_struct *)malloc(sizeof(my_init_data_struct));
	my_init_data->pos = 0;
	duckdb_init_set_init_data(info, my_init_data, free);
}

void my_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto bind_data = (my_bind_data_struct *)duckdb_function_get_bind_data(info);
	auto init_data = (my_init_data_struct *)duckdb_function_get_init_data(info);
	auto ptr = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 0));
	idx_t i;
	for (i = 0; i < STANDARD_VECTOR_SIZE; i++) {
		if (init_data->pos >= bind_data->size) {
			break;
		}
		ptr[i] = init_data->pos % 2 == 0 ? 42 : 84;
		init_data->pos++;
	}
	duckdb_data_chunk_set_size(output, i);
}

static void capi_register_table_function(duckdb_connection connection, const char *name,
                                         duckdb_table_function_bind_t bind, duckdb_table_function_init_t init,
                                         duckdb_table_function_t f, duckdb_state expected_state = DuckDBSuccess) {
	duckdb_state status;
	// create a table function
	auto function = duckdb_create_table_function();
	duckdb_table_function_set_name(nullptr, name);
	duckdb_table_function_set_name(function, nullptr);
	duckdb_table_function_set_name(function, name);
	duckdb_table_function_set_name(function, name);

	// add a string parameter
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_table_function_add_parameter(function, type);
	duckdb_destroy_logical_type(&type);

	// add a named parameter
	duckdb_logical_type itype = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_table_function_add_named_parameter(function, "my_parameter", itype);
	duckdb_destroy_logical_type(&itype);

	// set up the function pointers
	duckdb_table_function_set_bind(function, bind);
	duckdb_table_function_set_init(function, init);
	duckdb_table_function_set_function(function, f);

	// register and cleanup
	status = duckdb_register_table_function(connection, function);
	duckdb_destroy_table_function(&function);
	duckdb_destroy_table_function(&function);
	duckdb_destroy_table_function(nullptr);
	REQUIRE(status == expected_state);
}

TEST_CASE("Test Table Functions C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));
	capi_register_table_function(tester.connection, "my_function", my_bind, my_init, my_function);

	// registering again does not cause error, because we overload
	capi_register_table_function(tester.connection, "my_function", my_bind, my_init, my_function);

	// now call it
	result = tester.Query("SELECT * FROM my_function(1)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 42);

	result = tester.Query("SELECT * FROM my_function(1, my_parameter=3)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 42);

	result = tester.Query("SELECT * FROM my_function(1, my_parameter=\"val\")");
	REQUIRE(result->HasError());
	result = tester.Query("SELECT * FROM my_function(1, nota_parameter=\"val\")");
	REQUIRE(result->HasError());

	result = tester.Query("SELECT * FROM my_function(3)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 42);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 84);
	REQUIRE(result->Fetch<int64_t>(0, 2) == 42);

	result = tester.Query("SELECT forty_two, COUNT(*) FROM my_function(10000) GROUP BY 1 ORDER BY 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 42);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 84);
	REQUIRE(result->Fetch<int64_t>(1, 0) == 5000);
	REQUIRE(result->Fetch<int64_t>(1, 1) == 5000);
}

void my_error_bind(duckdb_bind_info info) {
	duckdb_bind_set_error(nullptr, nullptr);
	duckdb_bind_set_error(info, "My error message");
}

void my_error_init(duckdb_init_info info) {
	duckdb_init_set_error(nullptr, nullptr);
	duckdb_init_set_error(info, "My error message");
}

void my_error_function(duckdb_function_info info, duckdb_data_chunk output) {
	duckdb_function_set_error(nullptr, nullptr);
	duckdb_function_set_error(info, "My error message");
}

TEST_CASE("Test Table Function errors in C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));
	capi_register_table_function(tester.connection, "my_error_bind", my_error_bind, my_init, my_function);
	capi_register_table_function(tester.connection, "my_error_init", my_bind, my_error_init, my_function);
	capi_register_table_function(tester.connection, "my_error_function", my_bind, my_init, my_error_function);

	result = tester.Query("SELECT * FROM my_error_bind(1)");
	REQUIRE(result->HasError());
	result = tester.Query("SELECT * FROM my_error_init(1)");
	REQUIRE(result->HasError());
	result = tester.Query("SELECT * FROM my_error_function(1)");
	REQUIRE(result->HasError());
}

TEST_CASE("Test Table Function register errors in C API", "[capi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));

	capi_register_table_function(tester.connection, "x", my_error_bind, my_init, my_function, DuckDBSuccess);
	// Try to register it again with the same name, is ok (because of overloading)
	capi_register_table_function(tester.connection, "x", my_error_bind, my_init, my_function, DuckDBSuccess);
}

struct my_named_bind_data_struct {
	int64_t size;
	int64_t multiplier;
};

void my_named_bind(duckdb_bind_info info) {
	REQUIRE(duckdb_bind_get_parameter_count(info) == 1);

	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_bind_add_result_column(info, "forty_two", type);
	duckdb_destroy_logical_type(&type);

	auto my_bind_data = (my_named_bind_data_struct *)malloc(sizeof(my_named_bind_data_struct));

	auto param = duckdb_bind_get_parameter(info, 0);
	my_bind_data->size = duckdb_get_int64(param);
	duckdb_destroy_value(&param);

	auto nparam = duckdb_bind_get_named_parameter(info, "my_parameter");
	if (nparam) {
		my_bind_data->multiplier = duckdb_is_null_value(nparam) ? 0 : duckdb_get_int64(nparam);
	} else {
		my_bind_data->multiplier = 1;
	}
	duckdb_destroy_value(&nparam);

	duckdb_bind_set_bind_data(info, my_bind_data, free);
}

void my_named_init(duckdb_init_info info) {
	REQUIRE(duckdb_init_get_bind_data(info) != nullptr);
	REQUIRE(duckdb_init_get_bind_data(nullptr) == nullptr);

	auto my_init_data = (my_init_data_struct *)malloc(sizeof(my_init_data_struct));
	my_init_data->pos = 0;
	duckdb_init_set_init_data(info, my_init_data, free);
}

void my_named_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto bind_data = (my_named_bind_data_struct *)duckdb_function_get_bind_data(info);
	auto init_data = (my_init_data_struct *)duckdb_function_get_init_data(info);
	auto ptr = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 0));
	idx_t i;
	for (i = 0; i < STANDARD_VECTOR_SIZE; i++) {
		if (init_data->pos >= bind_data->size) {
			break;
		}
		ptr[i] = init_data->pos % 2 == 0 ? (42 * bind_data->multiplier) : (84 * bind_data->multiplier);
		init_data->pos++;
	}
	duckdb_data_chunk_set_size(output, i);
}

TEST_CASE("Test Table Function named parameters in C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));
	capi_register_table_function(tester.connection, "my_multiplier_function", my_named_bind, my_named_init,
	                             my_named_function);

	result = tester.Query("SELECT * FROM my_multiplier_function(3)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 42);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 84);
	REQUIRE(result->Fetch<int64_t>(0, 2) == 42);

	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter=2)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 84);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 168);

	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter=3)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 126);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 252);

	// a NULL option is passed to the bind as a value - only an option that is left out reads as absent
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter := NULL)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 0);

	// an option is cast to the type it was declared with
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter := 3::TINYINT)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 126);
	// a string casts the way a string literal does
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter := '3')");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 126);
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter := 'three')");
	REQUIRE(result->HasError());
	REQUIRE(duckdb::StringUtil::Contains(result->ErrorMessage(),
	                                     "Could not cast value 'three' to named parameter \"my_parameter\""));
	// the cast is an explicit one, so values no implicit cast reaches are cast as well
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter := '3' || '')");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 126);
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_parameter := 3.2::DOUBLE)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 126);

	// the parameter added by duckdb_table_function_add_parameter is positional-only, so the synthetic name it is
	// given cannot be used by a caller, while the one added by name still can
	result = tester.Query("SELECT * FROM my_multiplier_function(col0 := 2)");
	REQUIRE(result->HasError());
	result = tester.Query("SELECT * FROM my_multiplier_function(2, col0 := 2)");
	REQUIRE(result->HasError());
	REQUIRE(duckdb::StringUtil::Contains(result->ErrorMessage(), "Invalid named parameter \"col0\""));
	result = tester.Query("SELECT * FROM my_multiplier_function(2, col0 := 2, my_parameter := 3)");
	REQUIRE(result->HasError());
	REQUIRE(duckdb::StringUtil::Contains(result->ErrorMessage(), "Invalid named parameter \"col0\""));
	// nor is the synthetic name shown: the signature prints the parameter as its type
	result = tester.Query("SELECT * FROM my_multiplier_function()");
	REQUIRE(result->HasError());
	REQUIRE(duckdb::StringUtil::Contains(result->ErrorMessage(), "my_multiplier_function(BIGINT, "));
	REQUIRE(duckdb::StringUtil::Contains(result->ErrorMessage(), "Required parameter at position 1 is missing"));
	REQUIRE(!duckdb::StringUtil::Contains(result->ErrorMessage(), "col0"));
	// an option that resembles the name is suggested
	result = tester.Query("SELECT * FROM my_multiplier_function(2, my_paramter := 3)");
	REQUIRE(result->HasError());
	REQUIRE(duckdb::StringUtil::Contains(result->ErrorMessage(), "Did you mean: \"my_parameter\""));
}

struct my_bind_connection_id_data {
	idx_t connection_id;
	idx_t rows_requested;
};

void my_bind_connection_id(duckdb_bind_info info) {
	REQUIRE(duckdb_bind_get_parameter_count(info) == 1);

	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_bind_add_result_column(info, "connection_id", type);
	duckdb_destroy_logical_type(&type);

	type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_bind_add_result_column(info, "forty_two", type);
	duckdb_destroy_logical_type(&type);

	auto bind_data = (my_bind_connection_id_data *)malloc(sizeof(my_bind_connection_id_data));
	auto param = duckdb_bind_get_parameter(info, 0);
	auto rows_requested = duckdb_get_int64(param);
	duckdb_destroy_value(&param);

	duckdb_client_context context;
	duckdb_table_function_get_client_context(info, &context);
	auto connection_id = duckdb_client_context_get_connection_id(context);
	duckdb_destroy_client_context(&context);

	bind_data->rows_requested = rows_requested;
	bind_data->connection_id = connection_id;
	duckdb_bind_set_bind_data(info, bind_data, free);
}

void my_init_connection_id(duckdb_init_info info) {
	REQUIRE(duckdb_init_get_bind_data(info) != nullptr);
	REQUIRE(duckdb_init_get_bind_data(nullptr) == nullptr);

	auto init_data = (my_init_data_struct *)malloc(sizeof(my_init_data_struct));
	init_data->pos = 0;
	duckdb_init_set_init_data(info, init_data, free);
}

void my_function_connection_id(duckdb_function_info info, duckdb_data_chunk output) {
	auto bind_data = (my_bind_connection_id_data *)duckdb_function_get_bind_data(info);
	auto init_data = (my_init_data_struct *)duckdb_function_get_init_data(info);
	auto ptr = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 0));
	auto ptr2 = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 1));
	idx_t i;
	for (i = 0; i < STANDARD_VECTOR_SIZE; i++) {
		if (NumericCast<idx_t>(init_data->pos) >= bind_data->rows_requested) {
			break;
		}
		ptr[i] = bind_data->connection_id;
		ptr2[i] = 42;
		init_data->pos++;
	}
	duckdb_data_chunk_set_size(output, i);
}

TEST_CASE("Table function client context return") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));
	capi_register_table_function(tester.connection, "my_connection_id_function", my_bind_connection_id,
	                             my_init_connection_id, my_function_connection_id);

	duckdb_client_context context;
	duckdb_connection_get_client_context(tester.connection, &context);
	auto first_conn_id = duckdb_client_context_get_connection_id(context);
	duckdb_destroy_client_context(&context);

	result = tester.Query("SELECT * FROM my_connection_id_function(3)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == NumericCast<int64_t>(first_conn_id));
	REQUIRE(result->Fetch<int64_t>(0, 1) == NumericCast<int64_t>(first_conn_id));
	REQUIRE(result->Fetch<int64_t>(0, 2) == NumericCast<int64_t>(first_conn_id));
	REQUIRE(result->Fetch<int64_t>(1, 0) == 42);
	REQUIRE(result->Fetch<int64_t>(1, 1) == 42);
	REQUIRE(result->Fetch<int64_t>(1, 2) == 42);
}

namespace {

string GetExplainPlan(CAPITester &tester, const string &query) {
	auto res = tester.Query("EXPLAIN (FORMAT json) " + query);
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() >= 1);
	return res->Fetch<string>(1, 0);
}

struct StatsTestInitData {
	bool emitted = false;
};

void stats_test_init(duckdb_init_info info) {
	auto *init_data = new StatsTestInitData();
	duckdb_init_set_init_data(info, init_data, [](void *ptr) { delete static_cast<StatsTestInitData *>(ptr); });
}

void stats_nulls_bind(duckdb_bind_info info) {
	auto int_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	duckdb_bind_add_result_column(info, "non_null_col", int_type);
	duckdb_bind_add_result_column(info, "all_null_col", int_type);
	duckdb_destroy_logical_type(&int_type);

	duckdb_bind_set_column_stats_nulls(info, 0, false, true);
	duckdb_bind_set_column_stats_nulls(info, 1, true, false);
	duckdb_bind_set_cardinality(info, 2, true);
}

void stats_nulls_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto *init_data = static_cast<StatsTestInitData *>(duckdb_function_get_init_data(info));
	if (init_data->emitted) {
		duckdb_data_chunk_set_size(output, 0);
		return;
	}
	init_data->emitted = true;

	auto v0 = duckdb_data_chunk_get_vector(output, 0);
	auto *d0 = static_cast<int32_t *>(duckdb_vector_get_data(v0));
	d0[0] = 10;
	d0[1] = 20;

	auto v1 = duckdb_data_chunk_get_vector(output, 1);
	duckdb_vector_ensure_validity_writable(v1);
	auto *val1 = duckdb_vector_get_validity(v1);
	duckdb_validity_set_row_invalid(val1, 0);
	duckdb_validity_set_row_invalid(val1, 1);

	duckdb_data_chunk_set_size(output, 2);
}

void stats_numeric_bind(duckdb_bind_info info) {
	auto i32_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	auto i64_type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	auto date_type = duckdb_create_logical_type(DUCKDB_TYPE_DATE);
	auto dbl_type = duckdb_create_logical_type(DUCKDB_TYPE_DOUBLE);
	auto nan_dbl_type = duckdb_create_logical_type(DUCKDB_TYPE_DOUBLE);

	duckdb_bind_add_result_column(info, "i32", i32_type);
	duckdb_bind_add_result_column(info, "i64", i64_type);
	duckdb_bind_add_result_column(info, "d", date_type);
	duckdb_bind_add_result_column(info, "dbl", dbl_type);
	duckdb_bind_add_result_column(info, "nan_dbl", nan_dbl_type);

	duckdb_destroy_logical_type(&i32_type);
	duckdb_destroy_logical_type(&i64_type);
	duckdb_destroy_logical_type(&date_type);
	duckdb_destroy_logical_type(&dbl_type);
	duckdb_destroy_logical_type(&nan_dbl_type);

	// col 0 (INTEGER): test type coercion from INT64 values [10, 50]
	auto min_i64 = duckdb_create_int64(10);
	auto max_i64 = duckdb_create_int64(50);
	duckdb_bind_set_column_stats_min_max(info, 0, min_i64, max_i64);
	duckdb_bind_set_column_stats_nulls(info, 0, false, true);

	// col 1 (BIGINT): exact type [10, 50]
	duckdb_bind_set_column_stats_min_max(info, 1, min_i64, max_i64);
	duckdb_destroy_value(&min_i64);
	duckdb_destroy_value(&max_i64);

	// col 2 (DATE): [2024-01-01, 2024-12-31] (days since epoch: 19723..20088)
	duckdb_date min_date {19723};
	duckdb_date max_date {20088};
	auto min_date_val = duckdb_create_date(min_date);
	auto max_date_val = duckdb_create_date(max_date);
	duckdb_bind_set_column_stats_min_max(info, 2, min_date_val, max_date_val);
	duckdb_destroy_value(&min_date_val);
	duckdb_destroy_value(&max_date_val);

	// col 3 (DOUBLE): [10.0, 50.0]
	auto min_dbl = duckdb_create_double(10.0);
	auto max_dbl = duckdb_create_double(50.0);
	duckdb_bind_set_column_stats_min_max(info, 3, min_dbl, max_dbl);
	duckdb_destroy_value(&min_dbl);
	duckdb_destroy_value(&max_dbl);

	// col 4 (DOUBLE): NaN bounds must be ignored cleanly
	auto nan_val = duckdb_create_double(std::numeric_limits<double>::quiet_NaN());
	duckdb_bind_set_column_stats_min_max(info, 4, nan_val, nan_val);
	duckdb_destroy_value(&nan_val);

	duckdb_bind_set_cardinality(info, 1, true);
}

void stats_numeric_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto *init_data = static_cast<StatsTestInitData *>(duckdb_function_get_init_data(info));
	if (init_data->emitted) {
		duckdb_data_chunk_set_size(output, 0);
		return;
	}
	init_data->emitted = true;

	static_cast<int32_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 0)))[0] = 25;
	static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 1)))[0] = 25;
	static_cast<int32_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 2)))[0] = 19889; // 2024-06-15
	static_cast<double *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 3)))[0] = 25.5;
	static_cast<double *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 4)))[0] = 999.0;

	duckdb_data_chunk_set_size(output, 1);
}

void stats_string_bind(duckdb_bind_info info) {
	auto str_type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_bind_add_result_column(info, "s", str_type);
	duckdb_bind_add_result_column(info, "long_s", str_type);
	duckdb_destroy_logical_type(&str_type);

	auto min_s = duckdb_create_varchar("bbb");
	auto max_s = duckdb_create_varchar("ddd");
	duckdb_bind_set_column_stats_min_max(info, 0, min_s, max_s);
	duckdb_destroy_value(&min_s);
	duckdb_destroy_value(&max_s);

	// Non-inlined (>12 byte) string bounds exercise StringStats heap storage and ToUnique() copy
	auto min_long = duckdb_create_varchar("bbbbbbbbbbbbbbbb");
	auto max_long = duckdb_create_varchar("dddddddddddddddd");
	duckdb_bind_set_column_stats_min_max(info, 1, min_long, max_long);
	duckdb_destroy_value(&min_long);
	duckdb_destroy_value(&max_long);

	duckdb_bind_set_cardinality(info, 1, true);
}

void stats_string_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto *init_data = static_cast<StatsTestInitData *>(duckdb_function_get_init_data(info));
	if (init_data->emitted) {
		duckdb_data_chunk_set_size(output, 0);
		return;
	}
	init_data->emitted = true;

	duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 0), 0, "ccc");
	duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 1), 0, "cccccccccccccccc");
	duckdb_data_chunk_set_size(output, 1);
}

void stats_join_bind(duckdb_bind_info info) {
	auto i64_type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_bind_add_result_column(info, "k", i64_type);
	duckdb_bind_add_result_column(info, "payload", i64_type);
	duckdb_destroy_logical_type(&i64_type);

	auto card_param = duckdb_bind_get_parameter(info, 0);
	auto ndv_param = duckdb_bind_get_parameter(info, 1);
	auto cardinality = static_cast<idx_t>(duckdb_get_int64(card_param));
	auto ndv = static_cast<idx_t>(duckdb_get_int64(ndv_param));
	duckdb_destroy_value(&card_param);
	duckdb_destroy_value(&ndv_param);

	duckdb_bind_set_cardinality(info, cardinality, true);
	duckdb_bind_set_column_stats_distinct_count(info, 0, ndv);
	duckdb_bind_set_column_stats_nulls(info, 0, false, true);
}

void stats_join_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto *init_data = static_cast<StatsTestInitData *>(duckdb_function_get_init_data(info));
	if (init_data->emitted) {
		duckdb_data_chunk_set_size(output, 0);
		return;
	}
	init_data->emitted = true;

	static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 0)))[0] = 1;
	static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 1)))[0] = 100;
	duckdb_data_chunk_set_size(output, 1);
}

void stats_edge_cases_bind(duckdb_bind_info info) {
	auto i32_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	auto str_type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_bind_add_result_column(info, "min_only", i32_type);
	duckdb_bind_add_result_column(info, "max_only", i32_type);
	duckdb_bind_add_result_column(info, "overwritten", i32_type);
	duckdb_bind_add_result_column(info, "str_col", str_type);
	duckdb_destroy_logical_type(&i32_type);
	duckdb_destroy_logical_type(&str_type);

	// NULL info safety
	auto v10 = duckdb_create_int32(10);
	auto v50 = duckdb_create_int32(50);
	auto v20 = duckdb_create_int32(20);
	auto v30 = duckdb_create_int32(30);
	auto null_val = duckdb_create_null_value();
	auto bad_str = duckdb_create_varchar("not_a_number");

	duckdb_bind_set_column_stats_nulls(nullptr, 0, false, true);
	duckdb_bind_set_column_stats_min_max(nullptr, 0, v10, v50);
	duckdb_bind_set_column_stats_distinct_count(nullptr, 0, 5);

	// Out-of-bounds col_idx safety
	duckdb_bind_set_column_stats_nulls(info, 999, false, true);
	duckdb_bind_set_column_stats_min_max(info, 999, v10, v50);
	duckdb_bind_set_column_stats_distinct_count(info, 999, 5);

	// Both NULL pointers and SQL NULL values
	duckdb_bind_set_column_stats_min_max(info, 0, nullptr, nullptr);
	duckdb_bind_set_column_stats_min_max(info, 0, null_val, null_val);

	// Partial bounds: min-only on col 0 (min=10, max=NULL), max-only on col 1 (min=SQL NULL, max=50)
	duckdb_bind_set_column_stats_min_max(info, 0, v10, nullptr);
	duckdb_bind_set_column_stats_min_max(info, 1, null_val, v50);

	// Mismatched types ignored cleanly without throwing
	duckdb_bind_set_column_stats_min_max(info, 0, bad_str, bad_str);
	duckdb_bind_set_column_stats_min_max(info, 3, v10, v50);

	// Multiple calls to the same column: set [10, 50], then overwrite min and max via separate partial calls to [20,
	// 30]
	duckdb_bind_set_column_stats_min_max(info, 2, v10, v50);
	duckdb_bind_set_column_stats_min_max(info, 2, v20, nullptr);
	duckdb_bind_set_column_stats_min_max(info, 2, null_val, v30);
	duckdb_bind_set_column_stats_nulls(info, 2, true, true);
	duckdb_bind_set_column_stats_nulls(info, 2, false, true);
	duckdb_bind_set_column_stats_distinct_count(info, 2, 100);
	duckdb_bind_set_column_stats_distinct_count(info, 2, 5);

	duckdb_destroy_value(&v10);
	duckdb_destroy_value(&v50);
	duckdb_destroy_value(&v20);
	duckdb_destroy_value(&v30);
	duckdb_destroy_value(&null_val);
	duckdb_destroy_value(&bad_str);

	duckdb_bind_set_cardinality(info, 1, true);
}

void stats_edge_cases_function(duckdb_function_info info, duckdb_data_chunk output) {
	auto *init_data = static_cast<StatsTestInitData *>(duckdb_function_get_init_data(info));
	if (init_data->emitted) {
		duckdb_data_chunk_set_size(output, 0);
		return;
	}
	init_data->emitted = true;

	static_cast<int32_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 0)))[0] = 25;
	static_cast<int32_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 1)))[0] = 25;
	static_cast<int32_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 2)))[0] = 25;
	duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 3), 0, "hello");
	duckdb_data_chunk_set_size(output, 1);
}

void RegisterNoArgTableFunction(duckdb_connection conn, const char *name, duckdb_table_function_bind_t bind,
                                duckdb_table_function_init_t init, duckdb_table_function_t fn) {
	auto tf = duckdb_create_table_function();
	duckdb_table_function_set_name(tf, name);
	duckdb_table_function_set_bind(tf, bind);
	duckdb_table_function_set_init(tf, init);
	duckdb_table_function_set_function(tf, fn);
	REQUIRE(duckdb_register_table_function(conn, tf) == DuckDBSuccess);
	duckdb_destroy_table_function(&tf);
}

} // namespace

TEST_CASE("Test Table Function column statistics nullability folding in C API", "[capi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	RegisterNoArgTableFunction(tester.connection, "stats_nulls_tf", stats_nulls_bind, stats_test_init,
	                           stats_nulls_function);

	// has_null=false, has_no_null=true folds IS NULL to EMPTY_RESULT
	auto plan_is_null = GetExplainPlan(tester, "SELECT * FROM stats_nulls_tf() WHERE non_null_col IS NULL");
	REQUIRE(StringUtil::Contains(plan_is_null, "EMPTY_RESULT"));

	auto res = tester.Query("SELECT * FROM stats_nulls_tf() WHERE non_null_col IS NULL");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 0);

	// IS NOT NULL keeps rows
	auto plan_is_not_null = GetExplainPlan(tester, "SELECT * FROM stats_nulls_tf() WHERE non_null_col IS NOT NULL");
	REQUIRE(!StringUtil::Contains(plan_is_not_null, "EMPTY_RESULT"));

	res = tester.Query("SELECT non_null_col FROM stats_nulls_tf() WHERE non_null_col IS NOT NULL ORDER BY 1");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 2);
	REQUIRE(res->Fetch<int32_t>(0, 0) == 10);
	REQUIRE(res->Fetch<int32_t>(0, 1) == 20);

	// has_null=true, has_no_null=false folds IS NOT NULL to EMPTY_RESULT
	auto plan_all_null = GetExplainPlan(tester, "SELECT * FROM stats_nulls_tf() WHERE all_null_col IS NOT NULL");
	REQUIRE(StringUtil::Contains(plan_all_null, "EMPTY_RESULT"));
}

TEST_CASE("Test Table Function column statistics numeric min/max pruning in C API", "[capi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	RegisterNoArgTableFunction(tester.connection, "stats_numeric_tf", stats_numeric_bind, stats_test_init,
	                           stats_numeric_function);

	// INTEGER (coerced from INT64 [10, 50])
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE i32 > 100"),
	                             "EMPTY_RESULT"));
	REQUIRE(
	    StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE i32 < 5"), "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE i32 = 25"),
	                              "EMPTY_RESULT"));

	auto res = tester.Query("SELECT i32 FROM stats_numeric_tf() WHERE i32 = 25");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 1);
	REQUIRE(res->Fetch<int32_t>(0, 0) == 25);

	// BIGINT [10, 50]
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE i64 > 100"),
	                             "EMPTY_RESULT"));
	REQUIRE(
	    StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE i64 < 5"), "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE i64 = 25"),
	                              "EMPTY_RESULT"));

	// DATE [2024-01-01, 2024-12-31]
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE d > DATE '2025-01-01'"),
	                             "EMPTY_RESULT"));
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE d < DATE '2023-01-01'"),
	                             "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(
	    GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE d = DATE '2024-06-15'"), "EMPTY_RESULT"));

	res = tester.Query("SELECT i32 FROM stats_numeric_tf() WHERE d = DATE '2024-06-15'");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 1);

	// DOUBLE [10.0, 50.0]
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE dbl > 100.0"),
	                             "EMPTY_RESULT"));
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE dbl < 5.0"),
	                             "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE dbl = 25.5"),
	                              "EMPTY_RESULT"));

	// NaN min/max ignored cleanly (no false pruning)
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_numeric_tf() WHERE nan_dbl = 999.0"),
	                              "EMPTY_RESULT"));
	res = tester.Query("SELECT nan_dbl FROM stats_numeric_tf() WHERE nan_dbl = 999.0");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 1);
	REQUIRE(res->Fetch<double>(0, 0) == 999.0);
}

TEST_CASE("Test Table Function column statistics string min/max pruning in C API", "[capi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	RegisterNoArgTableFunction(tester.connection, "stats_string_tf", stats_string_bind, stats_test_init,
	                           stats_string_function);

	// Inlined VARCHAR ['bbb', 'ddd']
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_string_tf() WHERE s > 'zzz'"),
	                             "EMPTY_RESULT"));
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_string_tf() WHERE s < 'aaa'"),
	                             "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_string_tf() WHERE s = 'ccc'"),
	                              "EMPTY_RESULT"));

	auto res = tester.Query("SELECT s FROM stats_string_tf() WHERE s = 'ccc'");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 1);
	REQUIRE(res->Fetch<string>(0, 0) == "ccc");

	// Non-inlined VARCHAR ['bbbbbbbbbbbbbbbb', 'dddddddddddddddd']
	REQUIRE(StringUtil::Contains(
	    GetExplainPlan(tester, "SELECT * FROM stats_string_tf() WHERE long_s > 'zzzzzzzzzzzzzzzz'"), "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(
	    GetExplainPlan(tester, "SELECT * FROM stats_string_tf() WHERE long_s = 'cccccccccccccccc'"), "EMPTY_RESULT"));

	res = tester.Query("SELECT long_s FROM stats_string_tf() WHERE long_s = 'cccccccccccccccc'");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 1);
	REQUIRE(res->Fetch<string>(0, 0) == "cccccccccccccccc");
}

TEST_CASE("Test Table Function column statistics distinct count optimizer impact in C API", "[capi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));

	auto tf = duckdb_create_table_function();
	duckdb_table_function_set_name(tf, "stats_join_tf");
	auto i64_type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	duckdb_table_function_add_parameter(tf, i64_type);
	duckdb_table_function_add_parameter(tf, i64_type);
	duckdb_destroy_logical_type(&i64_type);
	duckdb_table_function_set_bind(tf, stats_join_bind);
	duckdb_table_function_set_init(tf, stats_test_init);
	duckdb_table_function_set_function(tf, stats_join_function);
	REQUIRE(duckdb_register_table_function(tester.connection, tf) == DuckDBSuccess);
	duckdb_destroy_table_function(&tf);

	// Create a fact table with 10,000 rows and 100 distinct keys
	REQUIRE_NO_FAIL(
	    tester.Query("CREATE TABLE fact AS SELECT (i % 100)::BIGINT AS k, i::BIGINT AS v FROM range(10000) t(i)"));

	// With identical scan cardinalities (100000) on stats_join_tf, changing distinct_count on join key `k`
	// from 10 to 100000 changes the optimizer's estimated join cardinality (|fact| * |tf| / max(ndv_fact, ndv_tf)).
	auto plan_low_ndv = GetExplainPlan(tester, "SELECT * FROM fact JOIN stats_join_tf(100000, 10) t ON fact.k = t.k");
	auto plan_high_ndv =
	    GetExplainPlan(tester, "SELECT * FROM fact JOIN stats_join_tf(100000, 100000) t ON fact.k = t.k");
	REQUIRE(plan_low_ndv != plan_high_ndv);

	// Also verify query execution succeeds and returns matching rows
	auto res = tester.Query("SELECT count(*) FROM fact JOIN stats_join_tf(100000, 100000) t ON fact.k = t.k");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->Fetch<int64_t>(0, 0) == 100);
}

TEST_CASE("Test Table Function column statistics edge cases in C API", "[capi]") {
	CAPITester tester;
	REQUIRE(tester.OpenDatabase(nullptr));
	RegisterNoArgTableFunction(tester.connection, "stats_edge_tf", stats_edge_cases_bind, stats_test_init,
	                           stats_edge_cases_function);

	// SELECT count(*) exercises COLUMN_IDENTIFIER_ROW_ID in CTableFunctionStatistics
	auto res = tester.Query("SELECT count(*) FROM stats_edge_tf()");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->Fetch<int64_t>(0, 0) == 1);

	// Partial bounds: min-only on col 0 (min=10) and max-only on col 1 (max=50) are stored safely;
	// NumericStats::HasMinMax requires both min and max, so queries remain unpruned and return rows.
	res = tester.Query(
	    "SELECT stats(min_only)::VARCHAR, stats(max_only)::VARCHAR, stats(overwritten)::VARCHAR FROM stats_edge_tf() "
	    "LIMIT 1");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(!StringUtil::Contains(res->Fetch<string>(0, 0), "'min':"));
	REQUIRE(!StringUtil::Contains(res->Fetch<string>(1, 0), "'max':"));
	REQUIRE(StringUtil::Contains(res->Fetch<string>(2, 0), "'min': 20"));
	REQUIRE(StringUtil::Contains(res->Fetch<string>(2, 0), "'max': 30"));
	REQUIRE(StringUtil::Contains(res->Fetch<string>(2, 0), "'has_null': false"));
	REQUIRE(StringUtil::Contains(res->Fetch<string>(2, 0), "'has_no_null': true"));
	REQUIRE(StringUtil::Contains(res->Fetch<string>(2, 0), "'approx_unique': 5"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_edge_tf() WHERE min_only < 5"),
	                              "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_edge_tf() WHERE max_only > 100"),
	                              "EMPTY_RESULT"));

	// Overwritten bounds [20, 30] via separate min-only + max-only calls and has_null=false on col 2
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_edge_tf() WHERE overwritten > 40"),
	                             "EMPTY_RESULT"));
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_edge_tf() WHERE overwritten < 15"),
	                             "EMPTY_RESULT"));
	REQUIRE(StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_edge_tf() WHERE overwritten IS NULL"),
	                             "EMPTY_RESULT"));
	REQUIRE(!StringUtil::Contains(GetExplainPlan(tester, "SELECT * FROM stats_edge_tf() WHERE overwritten = 25"),
	                              "EMPTY_RESULT"));

	// Mismatched type stats on str_col were ignored cleanly
	res = tester.Query("SELECT str_col FROM stats_edge_tf() WHERE str_col = 'hello'");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->row_count() == 1);
	REQUIRE(res->Fetch<string>(0, 0) == "hello");
}
