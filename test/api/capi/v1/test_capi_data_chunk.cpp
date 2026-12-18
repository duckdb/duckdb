#include "duckdb/common/vector/list_vector.hpp"
#include "capi_tester.hpp"

using namespace duckdb;

TEST_CASE("Test table_info incorrect 'is_valid' value for 'dflt_value' column", "[capi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_result result;

	REQUIRE(duckdb_open(NULL, &db) != DuckDBError);
	REQUIRE(duckdb_connect(db, &con) != DuckDBError);
	//! Create a table with 40 columns
	REQUIRE(duckdb_query(con,
	                     "CREATE TABLE foo (c00 varchar, c01 varchar, c02 varchar, c03 varchar, c04 varchar, c05 "
	                     "varchar, c06 varchar, c07 varchar, c08 varchar, c09 varchar, c10 varchar, c11 varchar, c12 "
	                     "varchar, c13 varchar, c14 varchar, c15 varchar, c16 varchar, c17 varchar, c18 varchar, c19 "
	                     "varchar, c20 varchar, c21 varchar, c22 varchar, c23 varchar, c24 varchar, c25 varchar, c26 "
	                     "varchar, c27 varchar, c28 varchar, c29 varchar, c30 varchar, c31 varchar, c32 varchar, c33 "
	                     "varchar, c34 varchar, c35 varchar, c36 varchar, c37 varchar, c38 varchar, c39 varchar);",
	                     NULL) != DuckDBError);
	//! Get table info for the created table
	REQUIRE(duckdb_query(con, "PRAGMA table_info(foo);", &result) != DuckDBError);

	//! Columns ({cid, name, type, notnull, dflt_value, pk}}
	idx_t col_count = duckdb_column_count(&result);
	REQUIRE(col_count == 6);
	idx_t chunk_count = duckdb_result_chunk_count(result);

	// Loop over the produced chunks
	for (idx_t chunk_idx = 0; chunk_idx < chunk_count; chunk_idx++) {
		duckdb_data_chunk chunk = duckdb_result_get_chunk(result, chunk_idx);
		idx_t row_count = duckdb_data_chunk_get_size(chunk);

		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			for (idx_t col_idx = 0; col_idx < col_count; col_idx++) {
				//! Get the column
				duckdb_vector vector = duckdb_data_chunk_get_vector(chunk, col_idx);
				uint64_t *validity = duckdb_vector_get_validity(vector);
				bool is_valid = duckdb_validity_row_is_valid(validity, row_idx);

				if (col_idx == 4) {
					//'dflt_value' column
					REQUIRE(is_valid == false);
				}
			}
		}
		duckdb_destroy_data_chunk(&chunk);
	}

	duckdb_destroy_result(&result);
	duckdb_disconnect(&con);
	duckdb_close(&db);
}

TEST_CASE("Test Logical Types C API", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
	REQUIRE(type);
	REQUIRE(duckdb_get_type_id(type) == DUCKDB_TYPE_BIGINT);
	duckdb_destroy_logical_type(&type);
	duckdb_destroy_logical_type(&type);

	// list type
	duckdb_logical_type elem_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	duckdb_logical_type list_type = duckdb_create_list_type(elem_type);
	REQUIRE(duckdb_get_type_id(list_type) == DUCKDB_TYPE_LIST);
	duckdb_logical_type elem_type_dup = duckdb_list_type_child_type(list_type);
	REQUIRE(elem_type_dup != elem_type);
	REQUIRE(duckdb_get_type_id(elem_type_dup) == duckdb_get_type_id(elem_type));
	duckdb_destroy_logical_type(&elem_type);
	duckdb_destroy_logical_type(&list_type);
	duckdb_destroy_logical_type(&elem_type_dup);

	// map type
	duckdb_logical_type key_type = duckdb_create_logical_type(DUCKDB_TYPE_SMALLINT);
	duckdb_logical_type value_type = duckdb_create_logical_type(DUCKDB_TYPE_DOUBLE);
	duckdb_logical_type map_type = duckdb_create_map_type(key_type, value_type);
	REQUIRE(duckdb_get_type_id(map_type) == DUCKDB_TYPE_MAP);
	duckdb_logical_type key_type_dup = duckdb_map_type_key_type(map_type);
	duckdb_logical_type value_type_dup = duckdb_map_type_value_type(map_type);
	REQUIRE(key_type_dup != key_type);
	REQUIRE(value_type_dup != value_type);
	REQUIRE(duckdb_get_type_id(key_type_dup) == duckdb_get_type_id(key_type));
	REQUIRE(duckdb_get_type_id(value_type_dup) == duckdb_get_type_id(value_type));
	duckdb_destroy_logical_type(&key_type);
	duckdb_destroy_logical_type(&value_type);
	duckdb_destroy_logical_type(&map_type);
	duckdb_destroy_logical_type(&key_type_dup);
	duckdb_destroy_logical_type(&value_type_dup);

	duckdb_destroy_logical_type(nullptr);
}

TEST_CASE("Test DataChunk C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;
	duckdb_state status;

	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE(duckdb_vector_size() == STANDARD_VECTOR_SIZE);

	// create column types
	const idx_t COLUMN_COUNT = 3;
	duckdb_type duckdbTypes[COLUMN_COUNT];
	duckdbTypes[0] = DUCKDB_TYPE_BIGINT;
	duckdbTypes[1] = DUCKDB_TYPE_SMALLINT;
	duckdbTypes[2] = DUCKDB_TYPE_BLOB;

	duckdb_logical_type types[COLUMN_COUNT];
	for (idx_t i = 0; i < COLUMN_COUNT; i++) {
		types[i] = duckdb_create_logical_type(duckdbTypes[i]);
	}

	// create data chunk
	auto data_chunk = duckdb_create_data_chunk(types, COLUMN_COUNT);
	REQUIRE(data_chunk);
	REQUIRE(duckdb_data_chunk_get_column_count(data_chunk) == COLUMN_COUNT);

	// test duckdb_vector_get_column_type
	for (idx_t i = 0; i < COLUMN_COUNT; i++) {
		auto vector = duckdb_data_chunk_get_vector(data_chunk, i);
		auto type = duckdb_vector_get_column_type(vector);
		REQUIRE(duckdb_get_type_id(type) == duckdbTypes[i]);
		duckdb_destroy_logical_type(&type);
	}

	REQUIRE(duckdb_data_chunk_get_vector(data_chunk, 999) == nullptr);
	REQUIRE(duckdb_data_chunk_get_vector(nullptr, 0) == nullptr);
	REQUIRE(duckdb_vector_get_column_type(nullptr) == nullptr);
	REQUIRE(duckdb_data_chunk_get_size(data_chunk) == 0);
	REQUIRE(duckdb_data_chunk_get_size(nullptr) == 0);

	// create table
	tester.Query("CREATE TABLE test(i BIGINT, j SMALLINT, k BLOB)");

	// use the appender to insert values using the data chunk API
	duckdb_appender appender;
	status = duckdb_appender_create(tester.connection, nullptr, "test", &appender);
	REQUIRE(status == DuckDBSuccess);

	// get the column types from the appender
	REQUIRE(duckdb_appender_column_count(appender) == COLUMN_COUNT);

	// test duckdb_appender_column_type
	for (idx_t i = 0; i < COLUMN_COUNT; i++) {
		auto type = duckdb_appender_column_type(appender, i);
		REQUIRE(duckdb_get_type_id(type) == duckdbTypes[i]);
		duckdb_destroy_logical_type(&type);
	}

	// append BIGINT
	auto bigint_vector = duckdb_data_chunk_get_vector(data_chunk, 0);
	auto int64_ptr = (int64_t *)duckdb_vector_get_data(bigint_vector);
	*int64_ptr = 42;

	// append SMALLINT
	auto smallint_vector = duckdb_data_chunk_get_vector(data_chunk, 1);
	auto int16_ptr = (int16_t *)duckdb_vector_get_data(smallint_vector);
	*int16_ptr = 84;

	// append BLOB
	string s = "this is my blob";
	auto blob_vector = duckdb_data_chunk_get_vector(data_chunk, 2);
	duckdb_vector_assign_string_element_len(blob_vector, 0, s.c_str(), s.length());

	REQUIRE(duckdb_vector_get_data(nullptr) == nullptr);

	duckdb_data_chunk_set_size(data_chunk, 1);
	REQUIRE(duckdb_data_chunk_get_size(data_chunk) == 1);

	REQUIRE(duckdb_append_data_chunk(appender, data_chunk) == DuckDBSuccess);
	REQUIRE(duckdb_append_data_chunk(appender, nullptr) == DuckDBError);
	REQUIRE(duckdb_append_data_chunk(nullptr, data_chunk) == DuckDBError);

	// append nulls
	duckdb_data_chunk_reset(data_chunk);
	REQUIRE(duckdb_data_chunk_get_size(data_chunk) == 0);

	for (idx_t i = 0; i < COLUMN_COUNT; i++) {
		auto vector = duckdb_data_chunk_get_vector(data_chunk, i);
		duckdb_vector_ensure_validity_writable(vector);
		auto validity = duckdb_vector_get_validity(vector);

		REQUIRE(duckdb_validity_row_is_valid(validity, 0));
		duckdb_validity_set_row_validity(validity, 0, false);
		REQUIRE(!duckdb_validity_row_is_valid(validity, 0));
	}

	duckdb_data_chunk_set_size(data_chunk, 1);
	REQUIRE(duckdb_data_chunk_get_size(data_chunk) == 1);
	REQUIRE(duckdb_append_data_chunk(appender, data_chunk) == DuckDBSuccess);
	REQUIRE(duckdb_vector_get_validity(nullptr) == nullptr);

	duckdb_appender_destroy(&appender);

	result = tester.Query("SELECT * FROM test");
	REQUIRE_NO_FAIL(*result);

	REQUIRE(result->Fetch<int64_t>(0, 0) == 42);
	REQUIRE(result->Fetch<int16_t>(1, 0) == 84);
	REQUIRE(result->Fetch<string>(2, 0) == "this is my blob");

	REQUIRE(result->IsNull(0, 1));
	REQUIRE(result->IsNull(1, 1));
	REQUIRE(result->IsNull(2, 1));

	duckdb_data_chunk_reset(data_chunk);
	duckdb_data_chunk_reset(nullptr);
	REQUIRE(duckdb_data_chunk_get_size(data_chunk) == 0);

	duckdb_destroy_data_chunk(&data_chunk);
	duckdb_destroy_data_chunk(&data_chunk);
	duckdb_destroy_data_chunk(nullptr);

	for (idx_t i = 0; i < COLUMN_COUNT; i++) {
		duckdb_destroy_logical_type(&types[i]);
	}
}

TEST_CASE("Test DataChunk varchar result fetch in C API", "[capi]") {
	if (duckdb_vector_size() < 64) {
		return;
	}

	duckdb_database database;
	duckdb_connection connection;
	duckdb_state state;

	state = duckdb_open(nullptr, &database);
	REQUIRE(state == DuckDBSuccess);
	state = duckdb_connect(database, &connection);
	REQUIRE(state == DuckDBSuccess);

	constexpr const char *VARCHAR_TEST_QUERY = "select case when i != 0 and i % 42 = 0 then NULL else repeat(chr((65 + "
	                                           "(i % 26))::INTEGER), (4 + (i % 12))) end from range(5000) tbl(i);";

	// fetch a small result set
	duckdb_result result;
	state = duckdb_query(connection, VARCHAR_TEST_QUERY, &result);
	REQUIRE(state == DuckDBSuccess);

	REQUIRE(duckdb_column_count(&result) == 1);
	REQUIRE(duckdb_row_count(&result) == 5000);
	REQUIRE(duckdb_result_error(&result) == nullptr);

	idx_t expected_chunk_count = (5000 / STANDARD_VECTOR_SIZE) + (5000 % STANDARD_VECTOR_SIZE != 0);

	REQUIRE(duckdb_result_chunk_count(result) == expected_chunk_count);

	auto chunk = duckdb_result_get_chunk(result, 0);

	REQUIRE(duckdb_data_chunk_get_column_count(chunk) == 1);
	REQUIRE(STANDARD_VECTOR_SIZE < 5000);
	REQUIRE(duckdb_data_chunk_get_size(chunk) == STANDARD_VECTOR_SIZE);
	duckdb_destroy_data_chunk(&chunk);

	idx_t tuple_index = 0;
	auto chunk_amount = duckdb_result_chunk_count(result);
	for (idx_t chunk_index = 0; chunk_index < chunk_amount; chunk_index++) {
		chunk = duckdb_result_get_chunk(result, chunk_index);
		// Our result only has one column
		auto vector = duckdb_data_chunk_get_vector(chunk, 0);
		auto validity = duckdb_vector_get_validity(vector);
		auto string_data = (duckdb_string_t *)duckdb_vector_get_data(vector);

		auto tuples_in_chunk = duckdb_data_chunk_get_size(chunk);
		for (idx_t i = 0; i < tuples_in_chunk; i++, tuple_index++) {
			if (!duckdb_validity_row_is_valid(validity, i)) {
				// This entry is NULL
				REQUIRE((tuple_index != 0 && tuple_index % 42 == 0));
				continue;
			}
			idx_t expected_length = (tuple_index % 12) + 4;
			char expected_character = (tuple_index % 26) + 'A';

			// TODO: how does the c-api handle non-flat vectors?
			auto tuple = string_data[i];
			auto length = tuple.value.inlined.length;
			REQUIRE(length == expected_length);
			if (duckdb_string_is_inlined(tuple)) {
				// The data is small enough to fit in the string_t, it does not have a separate allocation
				for (idx_t string_index = 0; string_index < length; string_index++) {
					REQUIRE(tuple.value.inlined.inlined[string_index] == expected_character);
				}
			} else {
				for (idx_t string_index = 0; string_index < length; string_index++) {
					REQUIRE(tuple.value.pointer.ptr[string_index] == expected_character);
				}
			}
		}
		duckdb_destroy_data_chunk(&chunk);
	}
	duckdb_destroy_result(&result);
	duckdb_disconnect(&connection);
	duckdb_close(&database);
}

TEST_CASE("Test DataChunk result fetch in C API", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	if (duckdb_vector_size() < 64) {
		return;
	}

	REQUIRE(tester.OpenDatabase(nullptr));

	// fetch a small result set
	result = tester.Query("SELECT CASE WHEN i=1 THEN NULL ELSE i::INTEGER END i FROM range(3) tbl(i)");
	REQUIRE(NO_FAIL(*result));
	REQUIRE(result->ColumnCount() == 1);
	REQUIRE(result->row_count() == 3);
	REQUIRE(result->ErrorMessage() == nullptr);

	// fetch the first chunk
	REQUIRE(result->ChunkCount() == 1);
	auto chunk = result->FetchChunk(0);
	REQUIRE(chunk);

	REQUIRE(chunk->ColumnCount() == 1);
	REQUIRE(chunk->size() == 3);

	auto data = (int32_t *)chunk->GetData(0);
	auto validity = chunk->GetValidity(0);
	REQUIRE(data[0] == 0);
	REQUIRE(data[2] == 2);
	REQUIRE(duckdb_validity_row_is_valid(validity, 0));
	REQUIRE(!duckdb_validity_row_is_valid(validity, 1));
	REQUIRE(duckdb_validity_row_is_valid(validity, 2));

	// after fetching a chunk, we cannot use the old API anymore
	REQUIRE(result->ColumnData<int32_t>(0) == nullptr);
	REQUIRE(result->Fetch<int32_t>(0, 1) == 0);

	// result set is exhausted!
	chunk = result->FetchChunk(1);
	REQUIRE(!chunk);
}

TEST_CASE("Test duckdb_result_return_type", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));

	result = tester.Query("CREATE TABLE t (id INT)");
	REQUIRE(duckdb_result_return_type(result->InternalResult()) == DUCKDB_RESULT_TYPE_NOTHING);

	result = tester.Query("INSERT INTO t VALUES (42)");
	REQUIRE(duckdb_result_return_type(result->InternalResult()) == DUCKDB_RESULT_TYPE_CHANGED_ROWS);

	result = tester.Query("FROM t");
	REQUIRE(duckdb_result_return_type(result->InternalResult()) == DUCKDB_RESULT_TYPE_QUERY_RESULT);
}

TEST_CASE("Test DataChunk populate ListVector in C API", "[capi]") {
	if (duckdb_vector_size() < 3) {
		return;
	}
	REQUIRE(duckdb_list_vector_reserve(nullptr, 100) == duckdb_state::DuckDBError);
	REQUIRE(duckdb_list_vector_set_size(nullptr, 200) == duckdb_state::DuckDBError);

	auto elem_type = duckdb_create_logical_type(duckdb_type::DUCKDB_TYPE_INTEGER);
	auto list_type = duckdb_create_list_type(elem_type);
	duckdb_logical_type schema[] = {list_type};
	auto chunk = duckdb_create_data_chunk(schema, 1);
	auto list_vector = duckdb_data_chunk_get_vector(chunk, 0);
	duckdb_data_chunk_set_size(chunk, 3);

	REQUIRE(duckdb_list_vector_reserve(list_vector, 123) == duckdb_state::DuckDBSuccess);
	REQUIRE(duckdb_list_vector_get_size(list_vector) == 0);
	auto child = duckdb_list_vector_get_child(list_vector);
	for (int i = 0; i < 123; i++) {
		((int *)duckdb_vector_get_data(child))[i] = i;
	}
	REQUIRE(duckdb_list_vector_set_size(list_vector, 123) == duckdb_state::DuckDBSuccess);
	REQUIRE(duckdb_list_vector_get_size(list_vector) == 123);

	auto entries = (duckdb_list_entry *)duckdb_vector_get_data(list_vector);
	entries[0].offset = 0;
	entries[0].length = 20;
	entries[1].offset = 20;
	entries[1].length = 80;
	entries[2].offset = 100;
	entries[2].length = 23;

	auto child_data = (int *)duckdb_vector_get_data(child);
	int count = 0;
	for (idx_t i = 0; i < duckdb_data_chunk_get_size(chunk); i++) {
		for (idx_t j = 0; j < entries[i].length; j++) {
			REQUIRE(child_data[entries[i].offset + j] == count);
			count++;
		}
	}
	auto &vector = (Vector &)(*list_vector);
	for (int i = 0; i < 123; i++) {
		REQUIRE(ListVector::GetChild(vector).GetValue(i) == i);
	}

	duckdb_destroy_data_chunk(&chunk);
	duckdb_destroy_logical_type(&list_type);
	duckdb_destroy_logical_type(&elem_type);
}

TEST_CASE("Test DataChunk populate ArrayVector in C API", "[capi]") {
	auto elem_type = duckdb_create_logical_type(duckdb_type::DUCKDB_TYPE_INTEGER);
	auto array_type = duckdb_create_array_type(elem_type, 3);
	duckdb_logical_type schema[] = {array_type};
	auto chunk = duckdb_create_data_chunk(schema, 1);
	duckdb_data_chunk_set_size(chunk, 2);
	auto array_vector = duckdb_data_chunk_get_vector(chunk, 0);

	auto child = duckdb_array_vector_get_child(array_vector);
	for (int i = 0; i < 6; i++) {
		((int *)duckdb_vector_get_data(child))[i] = i;
	}

	auto &vec = (Vector &)(*array_vector);
	for (int i = 0; i < 2; i++) {
		auto child_vals = ArrayValue::GetChildren(vec.GetValue(i));
		for (int j = 0; j < 3; j++) {
			REQUIRE(child_vals[j].GetValue<int>() == i * 3 + j);
		}
	}

	duckdb_destroy_data_chunk(&chunk);
	duckdb_destroy_logical_type(&array_type);
	duckdb_destroy_logical_type(&elem_type);
}

TEST_CASE("Test PK violation in the C API appender", "[capi]") {
	CAPITester tester;
	duckdb::unique_ptr<CAPIResult> result;

	REQUIRE(tester.OpenDatabase(nullptr));
	REQUIRE(duckdb_vector_size() == STANDARD_VECTOR_SIZE);

	// Create column types.
	const idx_t COLUMN_COUNT = 1;
	duckdb_logical_type types[COLUMN_COUNT];
	types[0] = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);

	// Create data chunk.
	auto data_chunk = duckdb_create_data_chunk(types, COLUMN_COUNT);
	auto bigint_vector = duckdb_data_chunk_get_vector(data_chunk, 0);
	auto int64_ptr = reinterpret_cast<int64_t *>(duckdb_vector_get_data(bigint_vector));
	int64_ptr[0] = 42;
	int64_ptr[1] = 42;
	duckdb_data_chunk_set_size(data_chunk, 2);

	// Use the appender to append the data chunk.
	tester.Query("CREATE TABLE test(i BIGINT PRIMARY KEY)");
	duckdb_appender appender;
	REQUIRE(duckdb_appender_create(tester.connection, nullptr, "test", &appender) == DuckDBSuccess);

	// We only flush when destroying the appender. Thus, we expect this to succeed, as we only
	// detect constraint violations when flushing the results.
	REQUIRE(duckdb_append_data_chunk(appender, data_chunk) == DuckDBSuccess);

	// duckdb_appender_close attempts to flush the data and fails.
	auto state = duckdb_appender_close(appender);
	REQUIRE(state == DuckDBError);
	auto error = duckdb_appender_error(appender);
	REQUIRE(duckdb::StringUtil::Contains(error, "PRIMARY KEY or UNIQUE constraint violation"));

	// Destroy the appender despite the error to avoid leaks.
	state = duckdb_appender_destroy(&appender);
	REQUIRE(state == DuckDBError);

	// Clean-up.
	duckdb_destroy_data_chunk(&data_chunk);
	for (idx_t i = 0; i < COLUMN_COUNT; i++) {
		duckdb_destroy_logical_type(&types[i]);
	}

	// Ensure that no rows were appended.
	result = tester.Query("SELECT * FROM test;");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 0);

	// Try again by appending rows and flushing.
	REQUIRE(duckdb_appender_create(tester.connection, nullptr, "test", &appender) == DuckDBSuccess);
	REQUIRE(duckdb_appender_begin_row(appender) == DuckDBSuccess);
	REQUIRE(duckdb_append_int64(appender, 42) == DuckDBSuccess);
	REQUIRE(duckdb_appender_end_row(appender) == DuckDBSuccess);
	REQUIRE(duckdb_appender_begin_row(appender) == DuckDBSuccess);
	REQUIRE(duckdb_append_int64(appender, 42) == DuckDBSuccess);
	REQUIRE(duckdb_appender_end_row(appender) == DuckDBSuccess);

	state = duckdb_appender_flush(appender);
	REQUIRE(state == DuckDBError);
	error = duckdb_appender_error(appender);
	REQUIRE(duckdb::StringUtil::Contains(error, "PRIMARY KEY or UNIQUE constraint violation"));
	REQUIRE(duckdb_appender_destroy(&appender) == DuckDBError);

	// Ensure that only the last row was appended.
	result = tester.Query("SELECT * FROM test;");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->row_count() == 0);
}

TEST_CASE("Test DataChunk write BLOB", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BLOB);
	REQUIRE(type);
	REQUIRE(duckdb_get_type_id(type) == DUCKDB_TYPE_BLOB);
	duckdb_logical_type types[] = {type};
	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_data_chunk_set_size(chunk, 1);
	duckdb_vector vector = duckdb_data_chunk_get_vector(chunk, 0);
	auto column_type = duckdb_vector_get_column_type(vector);
	REQUIRE(duckdb_get_type_id(column_type) == DUCKDB_TYPE_BLOB);
	duckdb_destroy_logical_type(&column_type);
	uint8_t bytes[] = {0x80, 0x00, 0x01, 0x2a};
	duckdb_vector_assign_string_element_len(vector, 0, (const char *)bytes, 4);
	auto string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	auto string_value = duckdb_string_t_data(string_data);
	REQUIRE(duckdb_string_t_length(*string_data) == 4);
	REQUIRE(string_value[0] == (char)0x80);
	REQUIRE(string_value[1] == (char)0x00);
	REQUIRE(string_value[2] == (char)0x01);
	REQUIRE(string_value[3] == (char)0x2a);
	duckdb_destroy_data_chunk(&chunk);
	duckdb_destroy_logical_type(&type);
}

TEST_CASE("Test DataChunk write BIGNUM", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIGNUM);
	REQUIRE(type);
	REQUIRE(duckdb_get_type_id(type) == DUCKDB_TYPE_BIGNUM);
	duckdb_logical_type types[] = {type};
	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_data_chunk_set_size(chunk, 1);
	duckdb_vector vector = duckdb_data_chunk_get_vector(chunk, 0);
	auto column_type = duckdb_vector_get_column_type(vector);
	REQUIRE(duckdb_get_type_id(column_type) == DUCKDB_TYPE_BIGNUM);
	duckdb_destroy_logical_type(&column_type);
	uint8_t bytes[] = {0x80, 0x00, 0x01, 0x2a}; // BIGNUM 42
	duckdb_vector_assign_string_element_len(vector, 0, (const char *)bytes, 4);
	auto string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	auto string_value = duckdb_string_t_data(string_data);
	REQUIRE(duckdb_string_t_length(*string_data) == 4);
	REQUIRE(string_value[0] == (char)0x80);
	REQUIRE(string_value[1] == (char)0x00);
	REQUIRE(string_value[2] == (char)0x01);
	REQUIRE(string_value[3] == (char)0x2a);
	duckdb_destroy_data_chunk(&chunk);
	duckdb_destroy_logical_type(&type);
}

TEST_CASE("Test duckdb_valid_utf8_check", "[capi]") {
	// Valid ASCII.
	string valid_utf8 = "hello";
	REQUIRE(duckdb_valid_utf8_check(valid_utf8.c_str(), valid_utf8.length()) == nullptr);

	// Valid multibyte.
	string valid_utf8_multibyte = "é";
	REQUIRE(duckdb_valid_utf8_check(valid_utf8_multibyte.c_str(), valid_utf8_multibyte.length()) == nullptr);

	// Empty string is valid.
	REQUIRE(duckdb_valid_utf8_check("", 0) == nullptr);

	// String with embedded null bytes is valid UTF-8.
	string with_nulls("a\0b\0c", 5);
	REQUIRE(duckdb_valid_utf8_check(with_nulls.c_str(), with_nulls.length()) == nullptr);

	// Valid 3-byte UTF-8 (e.g., Euro sign U+20AC: 0xE2 0x82 0xAC).
	string euro = "\xe2\x82\xac";
	REQUIRE(duckdb_valid_utf8_check(euro.c_str(), euro.length()) == nullptr);

	// Valid 4-byte UTF-8 (e.g., U+1F600: 0xF0 0x9F 0x98 0x80).
	string emoji = "\xf0\x9f\x98\x80";
	REQUIRE(duckdb_valid_utf8_check(emoji.c_str(), emoji.length()) == nullptr);

	// Valid duck emoji.
	string duck = "🦆";
	REQUIRE(duckdb_valid_utf8_check(duck.c_str(), duck.length()) == nullptr);

	// Valid ducks with embedded null bytes.
	string ducks_with_nulls("🦆\0🦆", 9);
	REQUIRE(duckdb_valid_utf8_check(ducks_with_nulls.c_str(), ducks_with_nulls.length()) == nullptr);

	// Create invalid UTF-8 by removing the first byte of a multi-byte character.
	idx_t len = strlen(valid_utf8_multibyte.c_str());
	auto invalid_utf8 = static_cast<char *>(malloc(len));
	memcpy(invalid_utf8, valid_utf8_multibyte.c_str() + 1, len);

	// Invalid UTF-8 returns error data.
	auto error = duckdb_valid_utf8_check(invalid_utf8, len - 1);
	REQUIRE(error != nullptr);
	REQUIRE(duckdb_error_data_error_type(error) == DUCKDB_ERROR_INVALID_INPUT);
	REQUIRE(duckdb::StringUtil::Contains(duckdb_error_data_message(error), "invalid Unicode"));
	duckdb_destroy_error_data(&error);
	free(invalid_utf8);

	// Valid 2-byte sequence (0xC3 0xA9 = 'é'), then lone continuation byte (missing lead byte).
	char valid_2byte[] = {(char)0xC3, (char)0xA9};
	REQUIRE(duckdb_valid_utf8_check(valid_2byte, 2) == nullptr);
	char lone_continuation[] = {(char)0xA9};
	error = duckdb_valid_utf8_check(lone_continuation, 1);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);

	// Valid 2-byte sequence (0xC3 0xA9 = 'é'), then truncated (0xC3 without continuation).
	REQUIRE(duckdb_valid_utf8_check(valid_2byte, 2) == nullptr);
	error = duckdb_valid_utf8_check(valid_2byte, 1);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);

	// Valid 3-byte sequence (0xE2 0x82 0xAC = '€'), then truncated (missing final byte).
	char valid_3byte[] = {(char)0xE2, (char)0x82, (char)0xAC};
	REQUIRE(duckdb_valid_utf8_check(valid_3byte, 3) == nullptr);
	error = duckdb_valid_utf8_check(valid_3byte, 2);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);

	// Valid encoding of '/' is 0x2F (single byte), overlong encoding (0xC0 0xAF) is invalid.
	char valid_slash[] = {(char)0x2F};
	REQUIRE(duckdb_valid_utf8_check(valid_slash, 1) == nullptr);
	char overlong_slash[] = {(char)0xC0, (char)0xAF};
	error = duckdb_valid_utf8_check(overlong_slash, 2);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);
}

TEST_CASE("Test writing invalid UTF-8 to VARCHAR vector in data chunk", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_logical_type types[] = {type};

	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_destroy_logical_type(&type);
	duckdb_data_chunk_set_size(chunk, 1);
	auto vector = duckdb_data_chunk_get_vector(chunk, 0);

	string valid_utf8 = "é";
	// Create invalid UTF-8 by stripping the lead byte of 'é' (0xC3 0xA9), leaving a lone continuation byte.
	idx_t len = strlen(valid_utf8.c_str());
	auto invalid_utf8 = static_cast<char *>(malloc(len));
	memcpy(invalid_utf8, valid_utf8.c_str() + 1, len);

	// Confirm the input is actually invalid UTF-8.
	auto error = duckdb_valid_utf8_check(invalid_utf8, len - 1);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);

	// Write a valid string to initialize the data.
	duckdb_vector_assign_string_element(vector, 0, valid_utf8.c_str());

	// Write an invalid string via _len - should assign NULL.
	duckdb_vector_assign_string_element_len(vector, 0, invalid_utf8, len - 1);

	// The row should now be NULL.
	auto validity = duckdb_vector_get_validity(vector);
	REQUIRE(!duckdb_validity_row_is_valid(validity, 0));

	// Reset validity to valid, then try invalid via non-len version.
	duckdb_validity_set_row_valid(validity, 0);

	// Write an invalid null-terminated string via non-len version - should also assign NULL.
	invalid_utf8[len - 1] = '\0';
	duckdb_vector_assign_string_element(vector, 0, invalid_utf8);
	free(invalid_utf8);

	// The row should be NULL.
	validity = duckdb_vector_get_validity(vector);
	REQUIRE(!duckdb_validity_row_is_valid(validity, 0));

	duckdb_destroy_data_chunk(&chunk);
}

TEST_CASE("Test invalid UTF-8 on uninitialized VARCHAR vector assigns NULL", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_logical_type types[] = {type};

	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_destroy_logical_type(&type);
	duckdb_data_chunk_set_size(chunk, 1);
	auto vector = duckdb_data_chunk_get_vector(chunk, 0);

	// Do not write any valid data first — the vector data at index 0 is uninitialized.

	// Invalid UTF-8: lone continuation byte.
	char invalid_bytes[] = {(char)0xA9};

	// Confirm the input is actually invalid UTF-8.
	auto error = duckdb_valid_utf8_check(invalid_bytes, 1);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);

	// Write invalid UTF-8 via _len on uninitialized row — should assign NULL.
	duckdb_vector_assign_string_element_len(vector, 0, invalid_bytes, 1);

	auto validity = duckdb_vector_get_validity(vector);
	REQUIRE(!duckdb_validity_row_is_valid(validity, 0));

	// Same test via non-len version with a null-terminated invalid string.
	// Reset validity to valid first.
	duckdb_validity_set_row_valid(validity, 0);
	REQUIRE(duckdb_validity_row_is_valid(validity, 0));

	char invalid_null_terminated[] = {(char)0xA9, '\0'};
	duckdb_vector_assign_string_element(vector, 0, invalid_null_terminated);

	validity = duckdb_vector_get_validity(vector);
	REQUIRE(!duckdb_validity_row_is_valid(validity, 0));

	duckdb_destroy_data_chunk(&chunk);
}

TEST_CASE("Test writing embedded nulls to VARCHAR vector", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_logical_type types[] = {type};

	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_destroy_logical_type(&type);
	duckdb_data_chunk_set_size(chunk, 1);
	auto vector = duckdb_data_chunk_get_vector(chunk, 0);

	// String with embedded nulls is valid UTF-8 and should be accepted.
	string with_nulls("hello\0world", 11);
	duckdb_vector_assign_string_element_len(vector, 0, with_nulls.c_str(), with_nulls.length());

	auto string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 11);

	duckdb_destroy_data_chunk(&chunk);
}

TEST_CASE("Test writing BIT storage to a BIT vector", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_BIT);
	duckdb_logical_type types[] = {type};

	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_destroy_logical_type(&type);
	duckdb_data_chunk_set_size(chunk, 5);
	auto vector = duckdb_data_chunk_get_vector(chunk, 0);

	// a padding-header byte below 8 followed by at least one data byte, with the padding bits set
	const char valid[] = {0x03, '\xF5'};
	duckdb_vector_assign_string_element_len(vector, 0, valid, 2);
	auto string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 2);

	// a header without the data byte it describes is not addressable BIT storage
	const char header_only[] = {0x00};
	duckdb_vector_assign_string_element_len(vector, 1, header_only, 1);
	// neither is a value whose padding bits are clear
	const char padding_bits_clear[] = {0x03, 0x15};
	duckdb_vector_assign_string_element_len(vector, 2, padding_bits_clear, 2);

	// the null-terminated writer checks the same storage, after its own UTF-8 check
	const char valid_utf8[] = "\x01\xC2\x80";
	duckdb_vector_assign_string_element(vector, 3, valid_utf8);
	REQUIRE(duckdb_string_t_length(string_data[3]) == 3);
	const char clear_padding_bits[] = "\x03\x15";
	duckdb_vector_assign_string_element(vector, 4, clear_padding_bits);

	auto validity = duckdb_vector_get_validity(vector);
	REQUIRE(duckdb_validity_row_is_valid(validity, 0));
	REQUIRE(!duckdb_validity_row_is_valid(validity, 1));
	REQUIRE(!duckdb_validity_row_is_valid(validity, 2));
	REQUIRE(duckdb_validity_row_is_valid(validity, 3));
	REQUIRE(!duckdb_validity_row_is_valid(validity, 4));

	duckdb_destroy_data_chunk(&chunk);
}

TEST_CASE("Test vector assign null truncation vs length version", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_logical_type types[] = {type};

	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_destroy_logical_type(&type);
	duckdb_data_chunk_set_size(chunk, 1);
	auto vector = duckdb_data_chunk_get_vector(chunk, 0);

	// duckdb_vector_assign_string_element uses strlen, truncates at first null byte.
	duckdb_vector_assign_string_element(vector, 0, "hello\0world");
	auto string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 5);

	// duckdb_vector_assign_string_element_len preserves the full content including embedded nulls.
	string full("hello\0world", 11);
	duckdb_vector_assign_string_element_len(vector, 0, full.c_str(), full.length());
	string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 11);

	// Leading null byte — non-len version sees empty string.
	duckdb_vector_assign_string_element(vector, 0, "\0trailing");
	string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 0);

	// Same bytes via _len version preserves all 9 bytes.
	string leading_null("\0trailing", 9);
	duckdb_vector_assign_string_element_len(vector, 0, leading_null.c_str(), leading_null.length());
	string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 9);

	duckdb_destroy_data_chunk(&chunk);
}

TEST_CASE("Test BLOB vector bypasses UTF-8 validation", "[capi]") {
	char invalid_bytes[] = {(char)0x80, (char)0xC0, (char)0xFF};

	// First, show that the same bytes are rejected on a VARCHAR vector.
	duckdb_logical_type varchar_type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_logical_type varchar_types[] = {varchar_type};

	auto varchar_chunk = duckdb_create_data_chunk(varchar_types, 1);
	duckdb_destroy_logical_type(&varchar_type);
	duckdb_data_chunk_set_size(varchar_chunk, 1);
	auto varchar_vector = duckdb_data_chunk_get_vector(varchar_chunk, 0);

	// Confirm the bytes are actually invalid UTF-8.
	auto error = duckdb_valid_utf8_check(invalid_bytes, 3);
	REQUIRE(error != nullptr);
	duckdb_destroy_error_data(&error);

	// Write a valid string first to initialize.
	duckdb_vector_assign_string_element(varchar_vector, 0, "valid");

	// Attempt to write invalid bytes - should assign NULL.
	duckdb_vector_assign_string_element_len(varchar_vector, 0, invalid_bytes, 3);

	// The row should now be NULL.
	auto varchar_validity = duckdb_vector_get_validity(varchar_vector);
	REQUIRE(!duckdb_validity_row_is_valid(varchar_validity, 0));

	duckdb_destroy_data_chunk(&varchar_chunk);

	// Now show that the same bytes are accepted on a BLOB vector.
	duckdb_logical_type blob_type = duckdb_create_logical_type(DUCKDB_TYPE_BLOB);
	duckdb_logical_type blob_types[] = {blob_type};

	auto blob_chunk = duckdb_create_data_chunk(blob_types, 1);
	duckdb_destroy_logical_type(&blob_type);
	duckdb_data_chunk_set_size(blob_chunk, 1);
	auto blob_vector = duckdb_data_chunk_get_vector(blob_chunk, 0);

	duckdb_vector_assign_string_element_len(blob_vector, 0, invalid_bytes, 3);

	auto blob_string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(blob_vector));
	REQUIRE(duckdb_string_t_length(blob_string_data[0]) == 3);

	// Verify content matches.
	auto data_ptr = duckdb_string_t_data(&blob_string_data[0]);
	REQUIRE(memcmp(data_ptr, invalid_bytes, 3) == 0);

	duckdb_destroy_data_chunk(&blob_chunk);
}

TEST_CASE("Test unsafe string assignment to VARCHAR vector", "[capi]") {
	duckdb_logical_type type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
	duckdb_logical_type types[] = {type};

	auto chunk = duckdb_create_data_chunk(types, 1);
	duckdb_destroy_logical_type(&type);
	duckdb_data_chunk_set_size(chunk, 1);
	auto vector = duckdb_data_chunk_get_vector(chunk, 0);

	// Test unsafe assignment with valid ASCII.
	string valid_utf8 = "hello world";
	duckdb_unsafe_vector_assign_string_element_len(vector, 0, valid_utf8.c_str(), valid_utf8.length());
	auto string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == valid_utf8.length());

	// Verify content.
	auto data_ptr = duckdb_string_t_data(&string_data[0]);
	REQUIRE(memcmp(data_ptr, valid_utf8.c_str(), valid_utf8.length()) == 0);

	// Test unsafe assignment with valid multibyte UTF-8.
	string multibyte = "héllo wörld";
	duckdb_unsafe_vector_assign_string_element_len(vector, 0, multibyte.c_str(), multibyte.length());
	string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == multibyte.length());

	// Test unsafe assignment with embedded null bytes.
	string with_nulls("hello\0world", 11);
	duckdb_unsafe_vector_assign_string_element_len(vector, 0, with_nulls.c_str(), with_nulls.length());
	string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 11);

	// Test unsafe assignment with empty string.
	duckdb_unsafe_vector_assign_string_element_len(vector, 0, "", 0);
	string_data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
	REQUIRE(duckdb_string_t_length(string_data[0]) == 0);

	duckdb_destroy_data_chunk(&chunk);
}

TEST_CASE("Test appending to a nested list vector", "[capi]") {
	duckdb_database db;
	duckdb_connection con;
	duckdb_open(nullptr, &db);
	duckdb_connect(db, &con);
	duckdb_query(con, "CREATE TABLE test (col INTEGER[][])", nullptr);

	// Schema: INTEGER[][]
	auto int_type = duckdb_create_logical_type(DUCKDB_TYPE_INTEGER);
	auto inner_list = duckdb_create_list_type(int_type);
	auto outer_list = duckdb_create_list_type(inner_list);

	duckdb_logical_type schema[] = {outer_list};
	auto chunk = duckdb_create_data_chunk(schema, 1);

	// Get the full vector chain up front, before any reserve calls.
	auto outer_vec = duckdb_data_chunk_get_vector(chunk, 0);
	auto inner_vec = duckdb_list_vector_get_child(outer_vec);
	auto data_vec = duckdb_list_vector_get_child(inner_vec);

	// 1 row containing 2100 inner lists, each with 1 element.
	// The 2100 inner lists exceed STANDARD_VECTOR_SIZE (2048),
	// so the outer reserve triggers child->Resize() on inner_vec.
	const int NUM_INNER_LISTS = 2100;

	duckdb_list_vector_reserve(outer_vec, NUM_INNER_LISTS);
	duckdb_list_vector_reserve(inner_vec, NUM_INNER_LISTS);

	// Write one integer per inner list through the pre-cached data_vec.
	auto data_ptr = (int32_t *)duckdb_vector_get_data(data_vec);
	for (int i = 0; i < NUM_INNER_LISTS; i++) {
		data_ptr[i] = i;
	}
	duckdb_list_vector_set_size(inner_vec, NUM_INNER_LISTS);

	// Each inner list: single element
	auto inner_entries = (duckdb_list_entry *)duckdb_vector_get_data(inner_vec);
	for (int i = 0; i < NUM_INNER_LISTS; i++) {
		inner_entries[i] = {(uint64_t)i, 1};
	}
	duckdb_list_vector_set_size(outer_vec, NUM_INNER_LISTS);

	// 1 outer row containing all 2100 inner lists
	auto outer_entries = (duckdb_list_entry *)duckdb_vector_get_data(outer_vec);
	outer_entries[0] = {0, NUM_INNER_LISTS};

	duckdb_data_chunk_set_size(chunk, 1);

	// Append and read back
	duckdb_appender appender;
	duckdb_appender_create(con, nullptr, "test", &appender);
	duckdb_append_data_chunk(appender, chunk);
	duckdb_appender_close(appender);
	duckdb_appender_destroy(&appender);

	// Verify: col[1][1] should be 0, col[2100][1] should be 2099
	duckdb_result result;
	duckdb_query(con, "SELECT col[1][1], col[2100][1] FROM test", &result);

	int64_t first = duckdb_value_int64(&result, 0, 0);
	int64_t last = duckdb_value_int64(&result, 1, 0);
	REQUIRE(first == 0);
	REQUIRE(last == 2099);

	bool ok = (first == 0 && last == 2099);
	REQUIRE(ok);

	duckdb_destroy_result(&result);
	duckdb_destroy_data_chunk(&chunk);
	duckdb_destroy_logical_type(&int_type);
	duckdb_destroy_logical_type(&inner_list);
	duckdb_destroy_logical_type(&outer_list);
	duckdb_disconnect(&con);
	duckdb_close(&db);
}
