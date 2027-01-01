#include "test_capi_v2.hpp"

#include <fstream>
#include <string>

// ---------------------------------------------------------------------------
// V2 multi-file function tests: wrap a single-file table function in a
// multi-file function and call it through SQL.
//
// Callbacks avoid Catch assertions: on failure they populate the error slot,
// which surfaces as a query error. Observations are latched into statics.
// ---------------------------------------------------------------------------

namespace test_capi_v2 {

namespace {

// ---------------------------------------------------------------------------
// mf_rows_file(file, *, rows := 2): `rows` rows, each holding the value of `rows`. Queries must project `v`.
// ---------------------------------------------------------------------------

struct MultiFileRowsProbe {
	idx_t named_fixed = 0;
	bool rows_found = false;
	int64_t rows = -1;
	idx_t expected_count = 0;
	std::string expected_name;
	DUCKDB_V2_LOGICAL_TYPE_ID expected_type = DUCKDB_V2_LOGICAL_TYPE_ID_INVALID;
	bool expected_out_of_bounds_fails = false;
};
MultiFileRowsProbe multi_file_rows_probe;

struct MultiFileRowsBind {
	int64_t rows = 0;
};
struct MultiFileRowsGlobal {
	int64_t position = 0;
};

void DeleteMultiFileRowsBind(void *ptr) {
	delete static_cast<MultiFileRowsBind *>(ptr);
}
void DeleteMultiFileRowsGlobal(void *ptr) {
	delete static_cast<MultiFileRowsGlobal *>(ptr);
}

void MultiFileRowsBindCb(duckdb_v2_function_bind_info_handle info, duckdb_v2_table_function_bind_info_handle result,
                         duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	multi_file_rows_probe = MultiFileRowsProbe {};
	std::string_view rows_ident = "rows";
	idx_t rows_index = 0;
	if (duckdb_v2_function_bind_get_arg_count(info, nullptr, nullptr, &multi_file_rows_probe.named_fixed, nullptr,
	                                          err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_function_bind_get_arg_index(info, rows_ident.data(), rows_ident.size(), &rows_index,
	                                          &multi_file_rows_probe.rows_found, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	if (duckdb_v2_table_function_bind_get_expected_column_count(result, &multi_file_rows_probe.expected_count, err) !=
	    DUCKDB_V2_ERROR_NONE) {
		return;
	}
	if (multi_file_rows_probe.expected_count > 0) {
		const char *expected_name = nullptr;
		idx_t expected_name_length = 0;
		duckdb_v2_logical_type_handle expected_type = nullptr;
		if (duckdb_v2_table_function_bind_get_expected_column_name(result, 0, &expected_name, &expected_name_length,
		                                                           err) != DUCKDB_V2_ERROR_NONE ||
		    duckdb_v2_table_function_bind_get_expected_column_type(result, 0, &expected_type, err) !=
		        DUCKDB_V2_ERROR_NONE) {
			return;
		}
		multi_file_rows_probe.expected_name = std::string(expected_name, expected_name_length);
		auto type_rc = duckdb_v2_logical_type_get_id(expected_type, &multi_file_rows_probe.expected_type, err);
		duckdb_v2_logical_type_destroy(&expected_type);
		if (type_rc != DUCKDB_V2_ERROR_NONE) {
			return;
		}
		duckdb_v2_logical_type_handle none = nullptr;
		multi_file_rows_probe.expected_out_of_bounds_fails =
		    duckdb_v2_table_function_bind_get_expected_column_type(result, multi_file_rows_probe.expected_count, &none,
		                                                           nullptr) != DUCKDB_V2_ERROR_NONE;
	}
	int64_t rows = 0;
	if (multi_file_rows_probe.rows_found) {
		duckdb_v2_value_handle value = nullptr;
		if (duckdb_v2_function_bind_get_arg_value(info, rows_index, &value, err) != DUCKDB_V2_ERROR_NONE) {
			return;
		}
		auto rc = duckdb_v2_value_get_bigint(value, &rows, err);
		duckdb_v2_value_destroy(&value);
		if (rc != DUCKDB_V2_ERROR_NONE) {
			return;
		}
		multi_file_rows_probe.rows = rows;
	}

	duckdb_v2_factory_handle factory = nullptr;
	duckdb_v2_context_get_factory(context, &factory, nullptr);
	duckdb_v2_logical_type_handle bigint = nullptr;
	if (duckdb_v2_factory_create_type_from_id(factory, DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT, nullptr, nullptr, nullptr, 0,
	                                          &bigint, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	std::string_view column = "v";
	auto rc = duckdb_v2_table_function_bind_add_result_column(result, column.data(), column.size(), bigint, err);
	duckdb_v2_logical_type_destroy(&bigint);
	if (rc != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	duckdb_v2_opaque bind_data = {new MultiFileRowsBind {rows}, DeleteMultiFileRowsBind, nullptr};
	duckdb_v2_function_bind_set_bind_data(info, &bind_data, err);
}

void MultiFileRowsInitGlobalCb(duckdb_v2_data_source_init_global_info_handle info, duckdb_v2_context_handle,
                               duckdb_v2_error_info_handle *err) {
	duckdb_v2_opaque state = {new MultiFileRowsGlobal {0}, DeleteMultiFileRowsGlobal, nullptr};
	duckdb_v2_data_source_init_global_set_global_state(info, &state, err);
}

void MultiFileRowsExecCb(duckdb_v2_data_source_exec_info_handle info, duckdb_v2_context_handle,
                         duckdb_v2_error_info_handle *err) {
	void *bind_ptr = nullptr;
	void *global_ptr = nullptr;
	duckdb_v2_data_chunk_handle chunk = nullptr;
	if (duckdb_v2_data_source_exec_get_bind_data(info, &bind_ptr, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_data_source_exec_get_global_state(info, &global_ptr, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_data_source_exec_get_output_chunk(info, &chunk, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto &bind = *static_cast<MultiFileRowsBind *>(bind_ptr);
	auto &global = *static_cast<MultiFileRowsGlobal *>(global_ptr);
	duckdb_v2_vector_handle vec = nullptr;
	void *raw = nullptr;
	idx_t capacity = 0;
	if (duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_vector_get_data_mutable(vec, &raw, err) != DUCKDB_V2_ERROR_NONE ||
	    duckdb_v2_data_chunk_get_capacity(chunk, &capacity, err) != DUCKDB_V2_ERROR_NONE) {
		return;
	}
	auto produced = bind.rows - global.position;
	if (produced < 0) {
		produced = 0;
	}
	if (produced > static_cast<int64_t>(capacity)) {
		produced = static_cast<int64_t>(capacity);
	}
	auto *out = static_cast<int64_t *>(raw);
	for (int64_t i = 0; i < produced; i++) {
		out[i] = bind.rows;
	}
	global.position += produced;
	duckdb_v2_vector_set_size(vec, static_cast<idx_t>(produced), err);
}

// Run a query producing a single BIGINT cell.
int64_t MultiFileQueryI64(duckdb_v2_connection_handle conn, const std::string &sql) {
	duckdb_v2_result_handle result = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = Query(conn, sql, &result, &err);
	std::string message;
	if (err) {
		const char *text = nullptr;
		idx_t text_length = 0;
		duckdb_v2_error_info_get_text(err, &text, &text_length);
		message = std::string(text, text_length);
		duckdb_v2_error_info_destroy(&err);
	}
	INFO(sql << ": " << message);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	auto chunk = StepChunk(result);
	REQUIRE(chunk != nullptr);
	duckdb_v2_vector_handle vec = nullptr;
	duckdb_v2_data_chunk_get_vector(chunk, 0, &vec, nullptr);
	duckdb_v2_vector_view view {};
	duckdb_v2_vector_get_view(vec, &view, nullptr);
	auto out = static_cast<const int64_t *>(view.data)[SelAt(view.sel, 0)];
	duckdb_v2_data_chunk_destroy(&chunk);
	duckdb_v2_result_destroy(&result);
	return out;
}

// Register mf_rows_file under `name`, its named-only parameter called `param_name`.
void RegisterRowsFile(EnvFixture &fx, std::string_view name, std::string_view param_name) {
	auto any = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_ANY);
	auto bigint = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT);
	auto two = MakeInt64Value(fx.factory, 2);

	duckdb_v2_table_function_handle single = nullptr;
	REQUIRE(TestCreateTable(fx.factory, &single, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_table_function_set_name(single, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_table_function_get_signature(single, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view file_ident = "file";
	REQUIRE(duckdb_v2_function_signature_add_parameter(sig, file_ident.data(), file_ident.size(), any, nullptr,
	                                                   DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
	                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_function_signature_add_parameter(sig, param_name.data(), param_name.size(), bigint, two,
	                                                   DUCKDB_V2_FUNCTION_PARAMETER_KIND_NAMED_ONLY,
	                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_table_function_set_bind_callback(single, MultiFileRowsBindCb, nullptr) == DUCKDB_V2_ERROR_NONE);
	// A multi-file scan asks for virtual columns, which require projection pushdown.
	REQUIRE(duckdb_v2_table_function_set_projection_pushdown(single, true, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_data_source_set_init_global_callback(TestSourceOf(single), MultiFileRowsInitGlobalCb, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_data_source_set_exec_callback(TestSourceOf(single), MultiFileRowsExecCb, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(TestRegisterTable(fx.conn, single, nullptr) == DUCKDB_V2_ERROR_NONE);
	TestDestroyTable(&single);
	duckdb_v2_value_destroy(&two);
	duckdb_v2_logical_type_destroy(&bigint);
	duckdb_v2_logical_type_destroy(&any);
}

// Register a multi-file function `name` wrapping `single_name`; `message` receives the error text on failure.
DUCKDB_V2_ERROR RegisterMultiFile(EnvFixture &fx, std::string_view name, std::string_view single_name,
                                  std::string &message) {
	duckdb_v2_multi_file_function_handle multi = nullptr;
	REQUIRE(duckdb_v2_multi_file_function_create(fx.factory, &multi, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_multi_file_function_set_name(multi, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_multi_file_function_set_single_file_function(multi, single_name.data(), single_name.size(),
	                                                               nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = duckdb_v2_connection_register_multi_file_function(fx.conn, multi, &err);
	duckdb_v2_multi_file_function_destroy(&multi);
	message.clear();
	if (rc != DUCKDB_V2_ERROR_NONE && err) {
		const char *text = nullptr;
		idx_t text_length = 0;
		duckdb_v2_error_info_get_text(err, &text, &text_length);
		message = std::string(text, text_length);
		duckdb_v2_error_info_destroy(&err);
	}
	return rc;
}

} // namespace

// ===========================================================================
// The named-only parameters of the wrapped function are named parameters of the multi-file function.
// ===========================================================================

TEST_CASE("V2 multi-file function: named-only parameters reach the wrapped function",
          "[capi_v2][multi_file_function]") {
	EnvFixture fx;
	RegisterRowsFile(fx, "mf_rows_file", "rows");
	std::string message;
	auto rc = RegisterMultiFile(fx, "read_mf_rows", "mf_rows_file", message);
	INFO(message);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);

	auto path = duckdb::TestCreatePath("v2_multi_file_rows.txt");
	{
		std::ofstream file(path);
		file << "contents\n";
	}
	const std::string call = "read_mf_rows('" + path + "'";

	// Passed by name, the value reaches the bind of the wrapped function.
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM " + call + ", rows := 3)") == 9);
	REQUIRE(multi_file_rows_probe.named_fixed == 1);
	REQUIRE(multi_file_rows_probe.rows_found);
	REQUIRE(multi_file_rows_probe.rows == 3);
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM " + call + ", rows => 5)") == 25);
	REQUIRE(multi_file_rows_probe.rows == 5);
	// A call that is not a COPY FROM expects no columns.
	REQUIRE(multi_file_rows_probe.expected_count == 0);

	// Omitted, the parameter carries its default.
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM " + call + ")") == 4);
	REQUIRE(multi_file_rows_probe.named_fixed == 1);
	REQUIRE(multi_file_rows_probe.rows_found);
	REQUIRE(multi_file_rows_probe.rows == 2);

	// The named parameter keeps its type, and unknown names are still rejected.
	duckdb_v2_result_handle result = nullptr;
	REQUIRE(Query(fx.conn, "SELECT * FROM " + call + ", rows := 'many')", &result) != DUCKDB_V2_ERROR_NONE);
	duckdb_v2_result_destroy(&result);
	REQUIRE(Query(fx.conn, "SELECT * FROM " + call + ", no_such_option := 1)", &result) != DUCKDB_V2_ERROR_NONE);
	duckdb_v2_result_destroy(&result);
}

// ===========================================================================
// A named-only parameter cannot share its name with an option of the multi-file reader, which would take its value.
// ===========================================================================

TEST_CASE("V2 multi-file function: named-only parameters clashing with multi-file options are rejected",
          "[capi_v2][multi_file_function]") {
	EnvFixture fx;
	std::string message;
	// Names match case-insensitively, like the names of named parameters.
	RegisterRowsFile(fx, "mf_filename_file", "FileName");
	REQUIRE(RegisterMultiFile(fx, "read_mf_filename", "mf_filename_file", message) != DUCKDB_V2_ERROR_NONE);
	INFO(message);
	REQUIRE(message.find("Table function \"mf_filename_file\" cannot be wrapped in multi-file function "
	                     "\"read_mf_filename\": its named-only parameter \"FileName\" clashes with the multi-file "
	                     "option of that name") != std::string::npos);

	RegisterRowsFile(fx, "mf_union_file", "union_by_name");
	REQUIRE(RegisterMultiFile(fx, "read_mf_union", "mf_union_file", message) != DUCKDB_V2_ERROR_NONE);
	INFO(message);
	REQUIRE(message.find("multi-file function \"read_mf_union\": its named-only parameter \"union_by_name\"") !=
	        std::string::npos);

	// Options the multi-file reader parses without declaring them clash as well, aliases included.
	RegisterRowsFile(fx, "mf_sample_file", "maximum_sample_files");
	REQUIRE(RegisterMultiFile(fx, "read_mf_sample", "mf_sample_file", message) != DUCKDB_V2_ERROR_NONE);
	INFO(message);
	REQUIRE(message.find("multi-file function \"read_mf_sample\": its named-only parameter \"maximum_sample_files\"") !=
	        std::string::npos);

	RegisterRowsFile(fx, "mf_hive_type_file", "hive_type");
	REQUIRE(RegisterMultiFile(fx, "read_mf_hive_type", "mf_hive_type_file", message) != DUCKDB_V2_ERROR_NONE);
	INFO(message);
	REQUIRE(message.find("multi-file function \"read_mf_hive_type\": its named-only parameter \"hive_type\"") !=
	        std::string::npos);

	// A name that is not a multi-file option still registers, and reaches the bind.
	RegisterRowsFile(fx, "mf_count_file", "rows");
	auto rc = RegisterMultiFile(fx, "read_mf_count", "mf_count_file", message);
	INFO(message);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	auto path = duckdb::TestCreatePath("v2_multi_file_clash.txt");
	{
		std::ofstream file(path);
		file << "contents\n";
	}
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM read_mf_count('" + path + "', rows := 3)") == 9);
	REQUIRE(multi_file_rows_probe.rows == 3);
}

// ===========================================================================
// A copy function reads COPY FROM through a table function, which has to produce the columns of the target table.
// ===========================================================================

TEST_CASE("V2 multi-file function: COPY FROM through a multi-file function", "[capi_v2][multi_file_function]") {
	EnvFixture fx;
	RegisterRowsFile(fx, "mf_copy_file", "rows");
	std::string message;
	auto rc = RegisterMultiFile(fx, "read_mf_copy", "mf_copy_file", message);
	INFO(message);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);

	auto make_copy = [&](std::string_view name, std::string_view reader) {
		duckdb_v2_copy_function_handle function = nullptr;
		REQUIRE(TestCreateCopy(fx.factory, &function, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_copy_function_set_name(function, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_copy_from_set_table_function(function, reader.data(), reader.size(), nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		auto rc = TestRegisterCopy(fx.conn, function, nullptr);
		TestDestroyCopy(&function);
		return rc;
	};
	REQUIRE(make_copy("mf_copy", "read_mf_copy") == DUCKDB_V2_ERROR_NONE);

	auto path = duckdb::TestCreatePath("v2_multi_file_copy.txt");
	{
		std::ofstream file(path);
		file << "contents\n";
	}
	ExecSQL(fx.conn, "CREATE TABLE target(v BIGINT)");
	// The statement's options are the named parameters of the multi-file function.
	ExecSQL(fx.conn, "COPY target FROM '" + path + "' (FORMAT mf_copy, rows 3)");
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM target") == 9);
	ExecSQL(fx.conn, "COPY target FROM '" + path + "' (FORMAT mf_copy)");
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM target") == 13);
	// A multi-file function binds the function it wraps with the columns of the table as well.
	REQUIRE(multi_file_rows_probe.expected_count == 1);
	REQUIRE(multi_file_rows_probe.expected_name == "v");

	// A plain table function reads as well: it is called with the path, and has to produce the columns of the table.
	REQUIRE(make_copy("mf_copy_plain", "mf_copy_file") == DUCKDB_V2_ERROR_NONE);
	ExecSQL(fx.conn, "CREATE TABLE plain_target(v BIGINT)");
	ExecSQL(fx.conn, "COPY plain_target FROM '" + path + "' (FORMAT mf_copy_plain, rows 4)");
	REQUIRE(MultiFileQueryI64(fx.conn, "SELECT sum(v)::BIGINT FROM plain_target") == 16);
	// The bind sees the columns of the table as the ones it is expected to produce.
	REQUIRE(multi_file_rows_probe.expected_count == 1);
	REQUIRE(multi_file_rows_probe.expected_name == "v");
	REQUIRE(multi_file_rows_probe.expected_type == DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT);
	REQUIRE(multi_file_rows_probe.expected_out_of_bounds_fails);
	REQUIRE(RunSql(fx.conn, "COPY plain_target FROM '" + path + "' (FORMAT mf_copy_plain, no_such_option 1)") ==
	        DUCKDB_V2_ERROR_QUERY_BINDER);
	// The columns it produces have to be those of the table.
	ExecSQL(fx.conn, "CREATE TABLE text_target(v VARCHAR)");
	REQUIRE(RunSql(fx.conn, "COPY text_target FROM '" + path + "' (FORMAT mf_copy_plain)") ==
	        DUCKDB_V2_ERROR_QUERY_BINDER);

	// A table function that does not exist is refused at registration.
	REQUIRE(make_copy("mf_copy_missing", "no_such_reader") != DUCKDB_V2_ERROR_NONE);
}

// ===========================================================================
// Registration refuses a single-file function it cannot wrap, and a combine schema callback it cannot invoke.
// ===========================================================================

namespace {

void UnusedCombineCb(duckdb_v2_multi_file_function_combine_schema_info_handle, duckdb_v2_context_handle,
                     duckdb_v2_error_info_handle *) {
}

// Registers a multi-file function configured by `configure`; `message` receives the error text on failure.
template <class F>
DUCKDB_V2_ERROR RegisterConfiguredMultiFile(EnvFixture &fx, std::string_view name, F &&configure,
                                            std::string &message) {
	duckdb_v2_multi_file_function_handle multi = nullptr;
	REQUIRE(duckdb_v2_multi_file_function_create(fx.factory, &multi, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_multi_file_function_set_name(multi, name.data(), name.size(), nullptr) == DUCKDB_V2_ERROR_NONE);
	configure(multi);
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = duckdb_v2_connection_register_multi_file_function(fx.conn, multi, &err);
	duckdb_v2_multi_file_function_destroy(&multi);
	message.clear();
	if (rc != DUCKDB_V2_ERROR_NONE && err) {
		const char *text = nullptr;
		idx_t text_length = 0;
		duckdb_v2_error_info_get_text(err, &text, &text_length);
		message = std::string(text, text_length);
		duckdb_v2_error_info_destroy(&err);
	}
	return rc;
}

} // namespace

TEST_CASE("V2 multi-file function: unsupported single-file functions and callbacks are refused",
          "[capi_v2][multi_file_function]") {
	EnvFixture fx;
	std::string message;

	// A handed-over function whose only parameter is an INTEGER is reported by its name.
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	duckdb_v2_table_function_handle single = nullptr;
	REQUIRE(TestCreateTable(fx.factory, &single, nullptr) == DUCKDB_V2_ERROR_NONE);
	std::string_view single_name = "mf_int_single";
	REQUIRE(duckdb_v2_table_function_set_name(single, single_name.data(), single_name.size(), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	duckdb_v2_function_signature_handle sig = nullptr;
	REQUIRE(duckdb_v2_table_function_get_signature(single, &sig, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_function_signature_add_parameter(sig, "n", 1, integer, nullptr,
	                                                   DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD,
	                                                   nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_table_function_set_bind_callback(single, MultiFileRowsBindCb, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_data_source_set_init_global_callback(TestSourceOf(single), MultiFileRowsInitGlobalCb, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_data_source_set_exec_callback(TestSourceOf(single), MultiFileRowsExecCb, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	TestAttachSource(single);
	auto rc = RegisterConfiguredMultiFile(
	    fx, "read_mf_int",
	    [&](duckdb_v2_multi_file_function_handle multi) {
		    REQUIRE(duckdb_v2_multi_file_function_set_single_file_table_function(multi, single, nullptr) ==
		            DUCKDB_V2_ERROR_NONE);
	    },
	    message);
	INFO(message);
	REQUIRE(rc != DUCKDB_V2_ERROR_NONE);
	REQUIRE(message.find("Table function \"mf_int_single\" cannot read single files") != std::string::npos);
	TestDestroyTable(&single);
	duckdb_v2_logical_type_destroy(&integer);

	// A combine schema callback needs a single-file function created with the C API.
	rc = RegisterConfiguredMultiFile(
	    fx, "read_mf_csv",
	    [&](duckdb_v2_multi_file_function_handle multi) {
		    std::string_view csv = "read_single_csv_file";
		    REQUIRE(duckdb_v2_multi_file_function_set_single_file_function(multi, csv.data(), csv.size(), nullptr) ==
		            DUCKDB_V2_ERROR_NONE);
		    REQUIRE(duckdb_v2_multi_file_function_set_combine_schema_callback(multi, UnusedCombineCb, nullptr) ==
		            DUCKDB_V2_ERROR_NONE);
	    },
	    message);
	INFO(message);
	REQUIRE(rc != DUCKDB_V2_ERROR_NONE);
	REQUIRE(message.find("The combine schema callback of multi-file function \"read_mf_csv\" requires") !=
	        std::string::npos);
	// Without the callback, the same function registers.
	rc = RegisterConfiguredMultiFile(
	    fx, "read_mf_csv",
	    [&](duckdb_v2_multi_file_function_handle multi) {
		    std::string_view csv = "read_single_csv_file";
		    REQUIRE(duckdb_v2_multi_file_function_set_single_file_function(multi, csv.data(), csv.size(), nullptr) ==
		            DUCKDB_V2_ERROR_NONE);
	    },
	    message);
	INFO(message);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
}

} // namespace test_capi_v2
