#include "capi_tester.hpp"
#include <cstdio>

using namespace duckdb;

static void CAPIRegisterCustomType(duckdb_connection connection, const char *name, duckdb_type duckdb_type,
                                   duckdb_state expected_outcome) {
	duckdb_state status;

	auto base_type = duckdb_create_logical_type(duckdb_type);
	duckdb_logical_type_set_alias(base_type, name);

	status = duckdb_register_logical_type(connection, base_type, nullptr);
	REQUIRE(status == expected_outcome);

	duckdb_destroy_logical_type(&base_type);
	duckdb_destroy_logical_type(&base_type);
	duckdb_destroy_logical_type(nullptr);
}

static void Vec3DAddFunction(duckdb_function_info info, duckdb_data_chunk input, duckdb_vector output) {
	const auto count = duckdb_data_chunk_get_size(input);
	const auto left_vector = duckdb_data_chunk_get_vector(input, 0);
	const auto right_vector = duckdb_data_chunk_get_vector(input, 1);
	const auto left_data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(left_vector)));
	const auto right_data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(right_vector)));
	const auto result_data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(output)));

	for (idx_t i = 0; i < count; i++) {
		for (idx_t j = 0; j < 3; j++) {
			const auto idx = i * 3 + j;
			result_data[idx] = left_data[idx] + right_data[idx];
		}
	}
}

static bool Vec3DToVarcharCastFunction(duckdb_function_info info, idx_t count, duckdb_vector input,
                                       duckdb_vector output) {
	const auto input_data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(input)));

	for (idx_t i = 0; i < count; i++) {
		const auto x = input_data[i * 3];
		const auto y = input_data[i * 3 + 1];
		const auto z = input_data[i * 3 + 2];
		const auto res = StringUtil::Format("<%f, %f, %f>", x, y, z);
		duckdb_vector_assign_string_element_len(output, i, res.c_str(), res.size());
	}
	return true;
}

static bool TryParseVec3D(char *str, idx_t len, float &x, float &y, float &z) {
	char *end = str + len;
	while (str < end && *str != '<') {
		str++;
	}
	str++;
	if (str >= end) {
		return false;
	}
	x = std::strtof(str, &str);
	if (str >= end || *str != ',') {
		return false;
	}
	str++;
	y = std::strtof(str, &str);
	if (str >= end || *str != ',') {
		return false;
	}
	str++;
	z = std::strtof(str, &str);
	if (str >= end || *str != '>') {
		return false;
	}
	str++;
	return str == end;
}

static bool Vec3DFromVarcharCastFunction(duckdb_function_info info, idx_t count, duckdb_vector input,
                                         duckdb_vector output) {
	const auto cast_mode = duckdb_cast_function_get_cast_mode(info);

	// For testing purposes, check that we got the custom data
	auto custom_data = reinterpret_cast<string *>(duckdb_cast_function_get_extra_info(info));
	REQUIRE(*custom_data == "foobar");

	const auto input_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(input));
	const auto output_data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(output)));

	bool success = true;
	for (idx_t i = 0; i < count; i++) {
		auto x = 0.0f, y = 0.0f, z = 0.0f;
		auto str = input_data[i];
		auto str_len = duckdb_string_t_length(str);
		char *str_ptr = duckdb_string_is_inlined(str) ? str.value.inlined.inlined : str.value.pointer.ptr;

		// yes, sscanf is not safe, but this is just a test
		if (TryParseVec3D(str_ptr, str_len, x, y, z)) {
			// Success
			output_data[i * 3] = x;
			output_data[i * 3 + 1] = y;
			output_data[i * 3 + 2] = z;
		} else {
			// Error
			duckdb_cast_function_set_row_error(info, "Failed to parse VEC3D", i, output);
			if (cast_mode == DUCKDB_CAST_TRY) {
				// Try cast, continue with the next row
				success = false;
			} else {
				// Strict cast, short-circuit and return false
				return false;
			}
		}
	}

	return success;
}

TEST_CASE("Test Custom Type Registration", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));

	// try to register a custom type with an invalid base type
	CAPIRegisterCustomType(tester.connection, "NUMBER", DUCKDB_TYPE_INVALID, DuckDBError);
	// try to register a custom type with a valid base type
	CAPIRegisterCustomType(tester.connection, "NUMBER", DUCKDB_TYPE_INTEGER, DuckDBSuccess);
	// try to register it again - this should be an error
	CAPIRegisterCustomType(tester.connection, "NUMBER", DUCKDB_TYPE_INTEGER, DuckDBError);

	// check that it is in the catalog
	result = tester.Query("SELECT type_name FROM duckdb_types WHERE type_name = 'NUMBER'");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);
	REQUIRE(result->Fetch<string>(0, 0) == "NUMBER");
}

TEST_CASE("Test Custom Type Function", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));

	// Register a custom type (VEC3D) that is between 0 and 1
	auto element_type = duckdb_create_logical_type(DUCKDB_TYPE_FLOAT);
	auto vector_type = duckdb_create_array_type(element_type, 3);
	duckdb_logical_type_set_alias(vector_type, "VEC3D");

	REQUIRE(duckdb_register_logical_type(tester.connection, vector_type, nullptr) == DuckDBSuccess);

	// Register a scalar function that adds two vectors
	auto function = duckdb_create_scalar_function();
	duckdb_scalar_function_set_name(function, "vec3d_add");
	duckdb_scalar_function_set_return_type(function, vector_type);
	duckdb_scalar_function_add_parameter(function, vector_type);
	duckdb_scalar_function_add_parameter(function, vector_type);
	duckdb_scalar_function_set_function(function, Vec3DAddFunction);

	REQUIRE(duckdb_register_scalar_function(tester.connection, function) == DuckDBSuccess);

	// Also add a cast function to convert VEC3D to VARCHAR
	auto varchar_type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);

	auto to_varchar_cast_function = duckdb_create_cast_function();
	duckdb_cast_function_set_implicit_cast_cost(to_varchar_cast_function, 0);
	duckdb_cast_function_set_source_type(to_varchar_cast_function, vector_type);
	duckdb_cast_function_set_target_type(to_varchar_cast_function, varchar_type);
	duckdb_cast_function_set_function(to_varchar_cast_function, Vec3DToVarcharCastFunction);

	REQUIRE(duckdb_register_cast_function(tester.connection, to_varchar_cast_function) == DuckDBSuccess);

	auto from_varchar_cast_function = duckdb_create_cast_function();
	duckdb_cast_function_set_implicit_cast_cost(from_varchar_cast_function, 0);
	duckdb_cast_function_set_source_type(from_varchar_cast_function, varchar_type);
	duckdb_cast_function_set_target_type(from_varchar_cast_function, vector_type);
	duckdb_cast_function_set_function(from_varchar_cast_function, Vec3DFromVarcharCastFunction);

	auto cast_custom_data = new string("foobar");
	auto cast_custom_data_delete = [](void *data) {
		delete reinterpret_cast<string *>(data);
	};
	duckdb_cast_function_set_extra_info(from_varchar_cast_function, cast_custom_data, cast_custom_data_delete);

	REQUIRE(duckdb_register_cast_function(tester.connection, from_varchar_cast_function) == DuckDBSuccess);

	// Cleanup the custom type and functions
	duckdb_destroy_scalar_function(&function);
	duckdb_destroy_cast_function(&to_varchar_cast_function);
	duckdb_destroy_cast_function(&from_varchar_cast_function);
	duckdb_destroy_logical_type(&varchar_type);
	duckdb_destroy_logical_type(&element_type);
	duckdb_destroy_logical_type(&vector_type);

	// Ensure that we can free the casts multiple times without issue
	duckdb_destroy_cast_function(&from_varchar_cast_function);
	duckdb_destroy_cast_function(nullptr);

	// Create a table with the custom type
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE vec3d_table (a VEC3D)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO vec3d_table VALUES ([1.0, 2.0, 3.0]::FLOAT[3])"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO vec3d_table VALUES ([4.0, 5.0, 6.0]::FLOAT[3])"));

	// Query the table
	result = tester.Query("SELECT vec3d_add(a, a) FROM vec3d_table");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 2);

	// Check that the result is correct
	auto chunk = result->FetchChunk(0);
	auto data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(chunk->GetVector(0))));
	REQUIRE(data[0] == 2.0f);
	REQUIRE(data[1] == 4.0f);
	REQUIRE(data[2] == 6.0f);
	REQUIRE(data[3] == 8.0f);
	REQUIRE(data[4] == 10.0f);
	REQUIRE(data[5] == 12.0f);

	// But we cant execute the function with a non-VEC3D type
	result = tester.Query("SELECT vec3d_add([0,0,0]::FLOAT[3], [1,1,1]::FLOAT[3])");
	REQUIRE_FAIL(result);
	REQUIRE(result->ErrorType() == DUCKDB_ERROR_BINDER);

	// But we can cast the base type to the custom type
	result = tester.Query("SELECT vec3d_add(CAST([0,0,0] AS VEC3D), CAST([1,1,1] AS VEC3D))");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);

	// Speaking of casts, let's test the VEC3D to VARCHAR cast
	result = tester.Query("SELECT CAST(a AS VARCHAR) FROM vec3d_table");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 2);
	// Check that the result is correct
	REQUIRE(result->Fetch<string>(0, 0) == "<1.000000, 2.000000, 3.000000>");
	REQUIRE(result->Fetch<string>(0, 1) == "<4.000000, 5.000000, 6.000000>");

	// Now cast from varchar to VEC3D
	result = tester.Query("SELECT CAST('<1.0, 3.0, 4.0>' AS VEC3D)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);

	// Check that the result is correct
	chunk = result->FetchChunk(0);
	data = static_cast<float *>(duckdb_vector_get_data(duckdb_array_vector_get_child(chunk->GetVector(0))));
	REQUIRE(data[0] == 1.0f);
	REQUIRE(data[1] == 3.0f);
	REQUIRE(data[2] == 4.0f);

	// Try a faulty cast
	result = tester.Query("SELECT CAST('<1.0, 3.0, abc' AS VEC3D)");
	REQUIRE_FAIL(result);
	REQUIRE(result->ErrorType() == DUCKDB_ERROR_CONVERSION);
	REQUIRE_THAT(result->ErrorMessage(), Catch::Matchers::StartsWith("Conversion Error: Failed to parse VEC3D"));

	// Try a faulty cast with TRY_CAST
	result = tester.Query("SELECT TRY_CAST('<1.0, 3.0, abc' AS FLOAT[3]) IS NULL");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);
	REQUIRE(result->Fetch<bool>(0, 0) == true);
}

static bool TimestampToDatePlusOneDay(duckdb_function_info info, idx_t count, duckdb_vector input,
                                      duckdb_vector output) {
	auto input_data = static_cast<duckdb_timestamp *>(duckdb_vector_get_data(input));
	auto output_data = static_cast<duckdb_date *>(duckdb_vector_get_data(output));
	const int64_t micros_per_day = 86400000000LL;
	for (idx_t i = 0; i < count; i++) {
		auto micros = input_data[i].micros;
		auto days = micros / micros_per_day - (micros % micros_per_day < 0 ? 1 : 0);
		output_data[i].days = static_cast<int32_t>(days + 1);
	}
	return true;
}

static bool CastRowToX99(duckdb_function_info info, idx_t count, duckdb_vector input, duckdb_vector output) {
	auto output_data = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0)));
	for (idx_t i = 0; i < count; i++) {
		output_data[i] = 99;
	}
	return true;
}

static bool CastStructAToB(duckdb_function_info info, idx_t count, duckdb_vector input, duckdb_vector output) {
	auto output_data = static_cast<int32_t *>(duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0)));
	for (idx_t i = 0; i < count; i++) {
		output_data[i] = 99;
	}
	return true;
}

static bool CastIntTo99(duckdb_function_info info, idx_t count, duckdb_vector input, duckdb_vector output) {
	auto output_data = static_cast<int64_t *>(duckdb_vector_get_data(output));
	for (idx_t i = 0; i < count; i++) {
		output_data[i] = 99;
	}
	return true;
}

static bool CastToNull(duckdb_function_info info, idx_t count, duckdb_vector input, duckdb_vector output) {
	duckdb_vector_ensure_validity_writable(output);
	auto validity = duckdb_vector_get_validity(output);
	for (idx_t i = 0; i < count; i++) {
		duckdb_validity_set_row_invalid(validity, i);
	}
	return true;
}

static void RegisterCast(duckdb_connection connection, duckdb_logical_type source, duckdb_logical_type target,
                         duckdb_cast_function_t function) {
	auto cast = duckdb_create_cast_function();
	duckdb_cast_function_set_source_type(cast, source);
	duckdb_cast_function_set_target_type(cast, target);
	duckdb_cast_function_set_function(cast, function);
	REQUIRE(duckdb_register_cast_function(connection, cast) == DuckDBSuccess);
	duckdb_destroy_cast_function(&cast);
}

TEST_CASE("Test optimizer rewrites with registered casts", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;
	REQUIRE(tester.OpenDatabase(nullptr));

	// date_trunc simplification builds TIMESTAMP -> DATE casts that only invert date_trunc as built-in casts
	auto timestamp_type = duckdb_create_logical_type(DUCKDB_TYPE_TIMESTAMP);
	auto date_type = duckdb_create_logical_type(DUCKDB_TYPE_DATE);
	RegisterCast(tester.connection, timestamp_type, date_type, TimestampToDatePlusOneDay);
	duckdb_destroy_logical_type(&timestamp_type);
	duckdb_destroy_logical_type(&date_type);

	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE days(day_value DATE)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO days VALUES (DATE '2024-01-01'), (DATE '2024-01-02')"));
	result = tester.Query(
	    "SELECT day_value::VARCHAR FROM days WHERE date_trunc('day', day_value) = TIMESTAMP '2024-01-01 00:00:00'");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);
	REQUIRE(result->Fetch<string>(0, 0) == "2024-01-01");

	// the enum comparison rewrite replaces a comparison of VARCHAR casts with an enum -> enum cast
	const char *left_values[] = {"a", "b"};
	const char *right_values[] = {"b", "a", "c"};
	auto left_enum = duckdb_create_enum_type(left_values, 2);
	auto right_enum = duckdb_create_enum_type(right_values, 3);
	duckdb_logical_type_set_alias(left_enum, "left_enum");
	duckdb_logical_type_set_alias(right_enum, "right_enum");
	REQUIRE(duckdb_register_logical_type(tester.connection, left_enum, nullptr) == DuckDBSuccess);
	REQUIRE(duckdb_register_logical_type(tester.connection, right_enum, nullptr) == DuckDBSuccess);
	RegisterCast(tester.connection, left_enum, right_enum, CastToNull);
	duckdb_destroy_logical_type(&left_enum);
	duckdb_destroy_logical_type(&right_enum);

	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE enums(l left_enum, r right_enum)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO enums VALUES ('a', 'a'), ('b', 'b'), ('a', 'c')"));
	result = tester.Query("SELECT count(*) FROM enums WHERE l::VARCHAR = r::VARCHAR");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 2);

	// row comparison unpacking drops the cast above row(...), so a registered row cast keeps the comparison whole
	result = tester.Query("SELECT row(1::INTEGER)");
	REQUIRE_NO_FAIL(*result);
	auto row_type = duckdb_column_logical_type(&result->InternalResult(), 0);
	auto bigint_type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	const char *member_names[] = {"x"};
	auto struct_type = duckdb_create_struct_type(&bigint_type, member_names, 1);
	RegisterCast(tester.connection, row_type, struct_type, CastRowToX99);
	duckdb_destroy_logical_type(&row_type);
	duckdb_destroy_logical_type(&bigint_type);
	duckdb_destroy_logical_type(&struct_type);

	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE row_casts AS SELECT 1::INTEGER AS i"));
	result = tester.Query("SELECT (row(i)::STRUCT(x BIGINT))::VARCHAR FROM row_casts");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<string>(0, 0) == "{'x': 99}");
	result = tester.Query("SELECT row(i)::STRUCT(x BIGINT) = {'x': 99::BIGINT} FROM row_casts");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<bool>(0, 0) == true);

	// a registered cast on the row fields keeps the row cast built-in, so the comparison stays whole
	auto integer_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	const char *a_name[] = {"a"};
	const char *b_name[] = {"b"};
	auto struct_a_type = duckdb_create_struct_type(&integer_type, a_name, 1);
	auto struct_b_type = duckdb_create_struct_type(&integer_type, b_name, 1);
	RegisterCast(tester.connection, struct_a_type, struct_b_type, CastStructAToB);
	duckdb_destroy_logical_type(&struct_a_type);
	duckdb_destroy_logical_type(&struct_b_type);

	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE struct_casts AS SELECT row({'a': 1}) AS r, row({'b': 99}) AS u, "
	                             "{'a': 1} AS s, {'b': 99} AS v"));
	result = tester.Query("SELECT CAST(r AS TUPLE(STRUCT(b INTEGER))) = u FROM struct_casts");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<bool>(0, 0) == true);
	result = tester.Query("SELECT CAST([s] AS STRUCT(b INTEGER)[]) = [v] FROM struct_casts");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<bool>(0, 0) == true);

	// an unpacked row comparison casts each field through the same cast set, so a registered field cast still applies
	auto field_bigint_type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	RegisterCast(tester.connection, integer_type, field_bigint_type, CastIntTo99);
	duckdb_destroy_logical_type(&field_bigint_type);
	duckdb_destroy_logical_type(&integer_type);

	REQUIRE_NO_FAIL(
	    tester.Query("CREATE TABLE field_casts AS SELECT 1::INTEGER AS s, 99::BIGINT AS v, 5::INTEGER AS k"));
	result = tester.Query("SELECT row(s, k)::TUPLE(BIGINT, INTEGER) = row(v, 5) FROM field_casts");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<bool>(0, 0) == true);
	result = tester.Query("EXPLAIN SELECT row(s, k)::TUPLE(BIGINT, INTEGER) = row(v, 5) FROM field_casts");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<string>(1, 0).find("(k = 5) AND (CAST(s AS BIGINT) = v)") != string::npos);
}

// Converts INTEGER to BIGINT and refuses negative values with an error for the row
static bool IntegerToBigintRefuseNegative(duckdb_function_info info, idx_t count, duckdb_vector input,
                                          duckdb_vector output) {
	const auto cast_mode = duckdb_cast_function_get_cast_mode(info);
	auto input_data = static_cast<int32_t *>(duckdb_vector_get_data(input));
	auto output_data = static_cast<int64_t *>(duckdb_vector_get_data(output));
	bool success = true;
	for (idx_t i = 0; i < count; i++) {
		if (input_data[i] >= 0) {
			output_data[i] = input_data[i];
			continue;
		}
		duckdb_cast_function_set_row_error(info, "the registered cast refuses a negative value", i, output);
		if (cast_mode != DUCKDB_CAST_TRY) {
			return false;
		}
		success = false;
	}
	return success;
}

// Converts INTEGER to VARCHAR and refuses negative values with an error for the whole chunk
static bool IntegerToVarcharRefuseNegative(duckdb_function_info info, idx_t count, duckdb_vector input,
                                           duckdb_vector output) {
	auto input_data = static_cast<int32_t *>(duckdb_vector_get_data(input));
	for (idx_t i = 0; i < count; i++) {
		if (input_data[i] < 0) {
			duckdb_cast_function_set_error(info, "the registered cast refuses a negative value");
			return false;
		}
		const auto text = std::to_string(input_data[i]);
		duckdb_vector_assign_string_element_len(output, i, text.c_str(), text.size());
	}
	return true;
}

static void RequireRefusedConversion(duckdb::unique_ptr<CAPIResult> result) {
	REQUIRE_FAIL(result);
	REQUIRE(result->ErrorType() == DUCKDB_ERROR_CONVERSION);
	REQUIRE_THAT(result->ErrorMessage(),
	             Catch::Matchers::StartsWith("Conversion Error: the registered cast refuses a negative value"));
}

TEST_CASE("Test the error of a registered cast between plain types", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;
	REQUIRE(tester.OpenDatabase(nullptr));

	// the built-in casts between these types cannot fail, the registered ones can
	auto integer_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	auto bigint_type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	auto varchar_type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	auto to_bigint = duckdb_create_cast_function();
	duckdb_cast_function_set_implicit_cast_cost(to_bigint, 1);
	duckdb_cast_function_set_source_type(to_bigint, integer_type);
	duckdb_cast_function_set_target_type(to_bigint, bigint_type);
	duckdb_cast_function_set_function(to_bigint, IntegerToBigintRefuseNegative);
	REQUIRE(duckdb_register_cast_function(tester.connection, to_bigint) == DuckDBSuccess);
	duckdb_destroy_cast_function(&to_bigint);
	RegisterCast(tester.connection, integer_type, varchar_type, IntegerToVarcharRefuseNegative);
	duckdb_destroy_logical_type(&integer_type);
	duckdb_destroy_logical_type(&bigint_type);
	duckdb_destroy_logical_type(&varchar_type);

	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE input(value INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO input VALUES (1), (-2), (3)"));
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE target(value BIGINT)"));

	RequireRefusedConversion(tester.Query("SELECT CAST(value AS BIGINT) FROM input"));
	RequireRefusedConversion(tester.Query("SELECT CAST(value AS VARCHAR) FROM input"));
	// as the cast of the elements of a list, and as the implicit cast of an insert and of a function argument
	RequireRefusedConversion(tester.Query("SELECT CAST([value] AS BIGINT[]) FROM input"));
	RequireRefusedConversion(tester.Query("INSERT INTO target SELECT value FROM input"));
	RequireRefusedConversion(tester.Query("SELECT make_timestamp(value) FROM input"));

	// the database stays usable, and the values that the casts accept are converted
	result =
	    tester.Query("SELECT CAST(value AS BIGINT), CAST(value AS VARCHAR) FROM input WHERE value > 0 ORDER BY value");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 2);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 1);
	REQUIRE(result->Fetch<int64_t>(0, 1) == 3);
	REQUIRE(result->Fetch<string>(1, 0) == "1");
	REQUIRE(result->Fetch<string>(1, 1) == "3");
	result = tester.Query("SELECT count(*) FROM target");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 0);

	// TRY_CAST gives NULL for the value that the cast refuses
	result = tester.Query("SELECT TRY_CAST(value AS BIGINT) FROM input ORDER BY rowid");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 3);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 1);
	REQUIRE(result->IsNull(0, 1));
	REQUIRE(result->Fetch<int64_t>(0, 2) == 3);

	// TRY gives NULL for the refused value too, and has_error marks its row
	result = tester.Query("SELECT TRY(CAST(value AS BIGINT)), TRY(CAST(value AS VARCHAR)) FROM input ORDER BY rowid");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 3);
	REQUIRE(result->Fetch<int64_t>(0, 0) == 1);
	REQUIRE(result->Fetch<string>(1, 0) == "1");
	REQUIRE(result->IsNull(0, 1));
	REQUIRE(result->IsNull(1, 1));
	REQUIRE(result->Fetch<int64_t>(0, 2) == 3);
	REQUIRE(result->Fetch<string>(1, 2) == "3");
	result = tester.Query(
	    "SELECT has_error(CAST(value AS BIGINT)), has_error(CAST(value AS VARCHAR)) FROM input ORDER BY rowid");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 3);
	REQUIRE(!result->Fetch<bool>(0, 0));
	REQUIRE(!result->Fetch<bool>(1, 0));
	REQUIRE(result->Fetch<bool>(0, 1));
	REQUIRE(result->Fetch<bool>(1, 1));
	REQUIRE(!result->Fetch<bool>(0, 2));
	REQUIRE(!result->Fetch<bool>(1, 2));

	// the casts can throw, so a filter with one of them stays above the join that removes the refused value
	REQUIRE_NO_FAIL(tester.Query("CREATE TABLE keep(value INTEGER)"));
	REQUIRE_NO_FAIL(tester.Query("INSERT INTO keep VALUES (3)"));
	result = tester.Query("SELECT * FROM (SELECT a.value FROM input a JOIN keep b ON a.value = b.value) t "
	                      "WHERE CAST(value AS VARCHAR) LIKE '%3%'");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 1);
	REQUIRE(result->Fetch<int32_t>(0, 0) == 3);
}
