#include "test_capi_v2.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <thread>

// ---------------------------------------------------------------------------
// V2 index type tests: register an index type under a name and find it in
// duckdb_index_types(). Without callbacks an index type has no behaviour, so
// creating an index with it fails.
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

// ---------------------------------------------------------------------------
// An index type with callbacks: a test index records the rows it is given.
// ---------------------------------------------------------------------------

namespace {

using IndexRow = std::pair<int32_t, int64_t>;

// What the callbacks of the recording index type saw. It is the user data of the index type.
struct IndexRecord {
	idx_t creates = 0;
	idx_t destroys = 0;
	idx_t clears = 0;
	idx_t size_calls = 0;
	idx_t user_data_destroys = 0;
	std::vector<IndexRow> appended;
	std::vector<IndexRow> deleted;
	std::string index_name;
	std::vector<std::string> key_types;
	std::vector<std::string> options;
	DUCKDB_V2_ERROR set_state_in_append = DUCKDB_V2_ERROR_NONE;
	bool fail_create = false;
	bool fail_create_after_state = false;
	bool create_without_state = false;
	idx_t destroys_without_state = 0;
	bool fail_clear = false;
	bool fail_append = false;
	bool fail_delete = false;
};

// The state of one index of the recording index type.
struct IndexRecordState {
	IndexRecord *record;
	idx_t row_count = 0;
};

IndexRecord &RecordOf(duckdb_v2_index_info_handle info) {
	void *data = nullptr;
	duckdb_v2_index_info_get_user_data(info, &data, nullptr);
	return *static_cast<IndexRecord *>(data);
}

IndexRecordState *RecordStateOf(duckdb_v2_index_info_handle info) {
	void *state = nullptr;
	duckdb_v2_index_info_get_state(info, &state, nullptr);
	return static_cast<IndexRecordState *>(state);
}

void FailIndexCallback(duckdb_v2_error_info_handle *err, const char *text) {
	duckdb_v2_error_info_set_code(*err, DUCKDB_V2_ERROR_INPUT_INVALID);
	duckdb_v2_error_info_set_text(*err, text, strlen(text));
}

void DestroyIndexRecord(void *data) {
	static_cast<IndexRecord *>(data)->user_data_destroys++;
}

//! Renders text without Catch assertions, which must stay off the threads that run callbacks.
template <class FUN>
std::string RenderInCallback(FUN call) {
	idx_t length = 0;
	if (call(nullptr, 0, &length) != DUCKDB_V2_ERROR_NONE) {
		return std::string();
	}
	std::vector<char> buffer(length + 1);
	if (call(buffer.data(), buffer.size(), &length) != DUCKDB_V2_ERROR_NONE) {
		return std::string();
	}
	return std::string(buffer.data(), length);
}

void RecordCreate(duckdb_v2_index_info_handle info, duckdb_v2_error_info_handle *err) {
	auto &record = RecordOf(info);
	if (record.fail_create) {
		FailIndexCallback(err, "the index refuses to be created");
		return;
	}
	record.creates++;

	const char *name = nullptr;
	idx_t name_length = 0;
	duckdb_v2_index_info_get_index_name(info, &name, &name_length, nullptr);
	record.index_name = std::string(name, name_length);

	idx_t key_count = 0;
	duckdb_v2_index_info_get_key_count(info, &key_count, nullptr);
	record.key_types.clear();
	for (idx_t i = 0; i < key_count; i++) {
		duckdb_v2_logical_type_handle type = nullptr;
		duckdb_v2_index_info_get_key_type(info, i, &type, nullptr);
		record.key_types.push_back(RenderInCallback([&](char *buffer, idx_t capacity, idx_t *length) {
			return duckdb_v2_logical_type_to_text(type, buffer, capacity, length, nullptr);
		}));
		duckdb_v2_logical_type_destroy(&type);
	}

	idx_t option_count = 0;
	duckdb_v2_index_info_get_option_count(info, &option_count, nullptr);
	record.options.clear();
	for (idx_t i = 0; i < option_count; i++) {
		duckdb_v2_index_info_get_option_name(info, i, &name, &name_length, nullptr);
		duckdb_v2_value_handle value = nullptr;
		duckdb_v2_index_info_get_option_value(info, i, &value, nullptr);
		auto text = RenderInCallback([&](char *buffer, idx_t capacity, idx_t *length) {
			return duckdb_v2_value_to_string(value, buffer, capacity, length, nullptr);
		});
		record.options.push_back(std::string(name, name_length) + "=" + text);
		duckdb_v2_value_destroy(&value);
	}

	if (record.create_without_state) {
		return;
	}
	auto state = new IndexRecordState();
	state->record = &record;
	duckdb_v2_index_info_set_state(info, state, nullptr);
	if (record.fail_create_after_state) {
		FailIndexCallback(err, "the index gives up after setting its state");
	}
}

void RecordDestroy(duckdb_v2_index_info_handle info) {
	auto &record = RecordOf(info);
	record.destroys++;
	auto state = RecordStateOf(info);
	if (!state) {
		record.destroys_without_state++;
	}
	delete state;
}

// Reads the rows of an INTEGER key and their row ids.
std::vector<IndexRow> ReadIndexRows(duckdb_v2_data_chunk_handle keys, duckdb_v2_vector_handle row_ids) {
	idx_t count = 0;
	duckdb_v2_data_chunk_get_size(keys, &count, nullptr);
	duckdb_v2_vector_handle key = nullptr;
	duckdb_v2_data_chunk_get_vector(keys, 0, &key, nullptr);
	duckdb_v2_vector_view key_view {};
	duckdb_v2_vector_get_view(key, &key_view, nullptr);
	duckdb_v2_vector_view row_id_view {};
	duckdb_v2_vector_get_view(row_ids, &row_id_view, nullptr);

	std::vector<IndexRow> rows;
	for (idx_t i = 0; i < count; i++) {
		rows.emplace_back(static_cast<const int32_t *>(key_view.data)[SelAt(key_view.sel, i)],
		                  static_cast<const int64_t *>(row_id_view.data)[SelAt(row_id_view.sel, i)]);
	}
	return rows;
}

void RecordAppend(duckdb_v2_index_info_handle info, duckdb_v2_data_chunk_handle keys, duckdb_v2_vector_handle row_ids,
                  duckdb_v2_error_info_handle *err) {
	auto state = RecordStateOf(info);
	auto &record = *state->record;
	record.set_state_in_append = duckdb_v2_index_info_set_state(info, state, nullptr);
	if (record.fail_append) {
		FailIndexCallback(err, "the index refuses the rows");
		return;
	}
	for (auto &row : ReadIndexRows(keys, row_ids)) {
		record.appended.push_back(row);
		state->row_count++;
	}
}

void RecordDelete(duckdb_v2_index_info_handle info, duckdb_v2_data_chunk_handle keys, duckdb_v2_vector_handle row_ids,
                  duckdb_v2_error_info_handle *err) {
	auto state = RecordStateOf(info);
	auto &record = *state->record;
	if (record.fail_delete) {
		FailIndexCallback(err, "the index keeps the rows");
		return;
	}
	for (auto &row : ReadIndexRows(keys, row_ids)) {
		record.deleted.push_back(row);
		state->row_count--;
	}
}

void RecordClear(duckdb_v2_index_info_handle info, duckdb_v2_error_info_handle *err) {
	auto &record = RecordOf(info);
	record.clears++;
	auto state = RecordStateOf(info);
	if (state) {
		state->row_count = 0;
	}
	if (record.fail_clear) {
		FailIndexCallback(err, "the index cannot be cleared");
	}
}

void RecordSize(duckdb_v2_index_info_handle info, idx_t *size, duckdb_v2_error_info_handle *) {
	RecordOf(info).size_calls++;
	auto state = RecordStateOf(info);
	*size = state ? state->row_count * sizeof(IndexRow) : 0;
}

// Registers the recording index type under `name`, with `record` as its user data.
void RegisterRecordingIndexType(EnvFixture &fx, const char *name, IndexRecord &record) {
	auto type = MakeIndexType(fx.factory, name);
	duckdb_v2_opaque user_data {&record, DestroyIndexRecord, nullptr};
	REQUIRE(duckdb_v2_index_type_set_user_data(type, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_create_callback(type, RecordCreate, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_destroy_callback(type, RecordDestroy, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_append_callback(type, RecordAppend, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_delete_callback(type, RecordDelete, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_clear_callback(type, RecordClear, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_size_callback(type, RecordSize, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);
}

// Runs a statement to completion, returning the code it failed with and the text of its error.
DUCKDB_V2_ERROR RunIndexSql(duckdb_v2_connection_handle conn, std::string_view sql, std::string &error_text) {
	duckdb_v2_result_handle result = nullptr;
	duckdb_v2_error_info_handle err = nullptr;
	auto rc = Query(conn, sql, &result, &err);
	auto status = DUCKDB_V2_RESULT_STEP_STATUS_WAITING;
	while (rc == DUCKDB_V2_ERROR_NONE) {
		duckdb_v2_data_chunk_handle chunk = nullptr;
		rc = duckdb_v2_result_step(result, &chunk, &status, &err);
		if (chunk) {
			duckdb_v2_data_chunk_destroy(&chunk);
		}
		if (rc != DUCKDB_V2_ERROR_NONE || status == DUCKDB_V2_RESULT_STEP_STATUS_FINISHED ||
		    status == DUCKDB_V2_RESULT_STEP_STATUS_CANCELLED) {
			break;
		}
		if (status == DUCKDB_V2_RESULT_STEP_STATUS_WAITING) {
			rc = duckdb_v2_result_wait(result, &err);
		}
	}
	duckdb_v2_result_destroy(&result);
	error_text = rc == DUCKDB_V2_ERROR_NONE ? std::string() : ConsumeIndexTypeError(err);
	return rc;
}

std::vector<IndexRow> Sorted(std::vector<IndexRow> rows) {
	std::sort(rows.begin(), rows.end());
	return rows;
}

} // namespace

TEST_CASE("V2 index type: callbacks follow the rows of the table", "[capi_v2][index_type]") {
	IndexRecord record;
	{
		EnvFixture fx;
		RegisterRecordingIndexType(fx, "recording", record);

		ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER, v VARCHAR)");
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (1, 'a'), (2, 'b'), (NULL, 'c'), (3, 'd')");
		ExecSQL(fx.conn, "CREATE INDEX rec_idx ON tbl USING recording (i) WITH (width = 4, label = 'x')");

		// The create callback saw the statement.
		REQUIRE(record.creates == 1);
		REQUIRE(record.index_name == "rec_idx");
		REQUIRE(record.key_types == std::vector<std::string> {"INTEGER"});
		REQUIRE(record.options == std::vector<std::string> {"label=x", "width=4"});
		// The rows the table held were appended, the NULL key left out.
		REQUIRE(Sorted(record.appended) == std::vector<IndexRow> {{1, 0}, {2, 1}, {3, 3}});
		REQUIRE(record.size_calls > 0);
		// The state is set by the create callback only.
		REQUIRE(record.set_state_in_append == DUCKDB_V2_ERROR_INPUT_INVALID);

		// Rows committed afterwards are appended too.
		record.appended.clear();
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (10, 'e'), (NULL, 'f'), (11, 'g')");
		REQUIRE(Sorted(record.appended) == std::vector<IndexRow> {{10, 4}, {11, 6}});

		// A delete passes the keys and row ids the rows were appended with.
		ExecSQL(fx.conn, "DELETE FROM tbl WHERE i IN (2, 10)");
		REQUIRE(Sorted(record.deleted) == std::vector<IndexRow> {{2, 1}, {10, 4}});

		// A key expression is evaluated by DuckDB.
		record.appended.clear();
		ExecSQL(fx.conn, "CREATE INDEX rec_expr_idx ON tbl USING recording ((i * 2))");
		REQUIRE(Sorted(record.appended) == std::vector<IndexRow> {{2, 0}, {6, 3}, {22, 6}});

		// A checkpoint of an in-memory database leaves the index alone.
		ExecSQL(fx.conn, "CHECKPOINT");
		REQUIRE(IndexTypeRowCount(fx.conn, "SELECT i FROM tbl") == 5);
	}
	REQUIRE(record.creates == 2);
	REQUIRE(record.destroys == 2);
}

TEST_CASE("V2 index type: state and user data are released", "[capi_v2][index_type]") {
	IndexRecord record;
	{
		EnvFixture fx;
		RegisterRecordingIndexType(fx, "recording", record);
		// The registered index type still holds the user data of the destroyed handle.
		REQUIRE(record.user_data_destroys == 0);

		ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER)");
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (1), (2)");
		ExecSQL(fx.conn, "CREATE INDEX dropped_idx ON tbl USING recording (i)");
		ExecSQL(fx.conn, "CREATE INDEX kept_idx ON tbl USING recording (i)");
		REQUIRE(record.creates == 2);
		REQUIRE(record.destroys == 0);

		ExecSQL(fx.conn, "DROP INDEX dropped_idx");
		REQUIRE(record.clears == 1);
		REQUIRE(record.destroys == 1);

		// The dropped index no longer follows the table.
		record.appended.clear();
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (3)");
		REQUIRE(record.appended == std::vector<IndexRow> {{3, 2}});
	}
	// Closing the database destroys the remaining index, and then the index type.
	REQUIRE(record.destroys == 2);
	REQUIRE(record.user_data_destroys == 1);
}

TEST_CASE("V2 index type: user data of an unregistered index type is released", "[capi_v2][index_type]") {
	IndexRecord record;
	EnvFixture fx;
	auto type = MakeIndexType(fx.factory, "never_registered");
	duckdb_v2_opaque user_data {&record, DestroyIndexRecord, nullptr};
	REQUIRE(duckdb_v2_index_type_set_user_data(type, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);
	REQUIRE(record.user_data_destroys == 1);
}

TEST_CASE("V2 index type: user data of an index type without callbacks lives as long as the instance",
          "[capi_v2][index_type]") {
	IndexRecord record;
	{
		EnvFixture fx;
		auto type = MakeIndexType(fx.factory, "no_callbacks");
		duckdb_v2_opaque user_data {&record, DestroyIndexRecord, nullptr};
		REQUIRE(duckdb_v2_index_type_set_user_data(type, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_index_type_destroy(&type);
		// The registered index type still holds the user data of the destroyed handle.
		REQUIRE(record.user_data_destroys == 0);
	}
	REQUIRE(record.user_data_destroys == 1);
}

TEST_CASE("V2 index type: callback errors fail the statement", "[capi_v2][index_type]") {
	IndexRecord record;
	{
		EnvFixture fx;
		RegisterRecordingIndexType(fx, "recording", record);
		ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER)");
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (1), (2)");
		const char *create_index = "CREATE INDEX rec_idx ON tbl USING recording (i)";

		// The create callback.
		record.fail_create = true;
		std::string error_text;
		REQUIRE(RunIndexSql(fx.conn, create_index, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(error_text.find("the index refuses to be created") != std::string::npos);
		REQUIRE(record.creates == 0);
		record.fail_create = false;

		// The append callback, while the index is created: the index is destroyed again.
		record.fail_append = true;
		REQUIRE(RunSql(fx.conn, create_index) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(record.creates == 1);
		REQUIRE(record.destroys == 1);
		REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_indexes()") == 0);
		record.fail_append = false;

		// The append callback, on an insert: the rows are not added to the table.
		REQUIRE(RunSql(fx.conn, create_index) == DUCKDB_V2_ERROR_NONE);
		record.fail_append = true;
		// The rows reach the index when the insert commits, so the failure is one of the commit.
		REQUIRE(RunIndexSql(fx.conn, "INSERT INTO tbl VALUES (3)", error_text) == DUCKDB_V2_ERROR_DATABASE_TRANSACTION);
		REQUIRE(error_text.find("the index refuses the rows") != std::string::npos);
		REQUIRE(IndexTypeRowCount(fx.conn, "SELECT i FROM tbl") == 2);
		record.fail_append = false;

		// The index and the table still work.
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (4)");
		REQUIRE(IndexTypeRowCount(fx.conn, "SELECT i FROM tbl") == 3);

		// The delete callback: the removal happens when the delete commits and cannot be undone, so it is fatal.
		record.fail_delete = true;
		REQUIRE(RunIndexSql(fx.conn, "DELETE FROM tbl WHERE i = 1", error_text) == DUCKDB_V2_ERROR_RUNTIME_FATAL);
		REQUIRE(error_text.find("the index keeps the rows") != std::string::npos);
	}
	REQUIRE(record.destroys == record.creates);
}

TEST_CASE("V2 index type: a state that was set is destroyed once", "[capi_v2][index_type]") {
	IndexRecord record;
	{
		EnvFixture fx;
		RegisterRecordingIndexType(fx, "recording", record);
		ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER)");
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (1), (2)");
		const char *create_index = "CREATE INDEX rec_idx ON tbl USING recording (i)";

		// The create callback fails before setting a state: there is nothing to destroy.
		record.fail_create = true;
		REQUIRE(RunSql(fx.conn, create_index) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(record.destroys == 0);
		record.fail_create = false;

		// The create callback fails after setting its state: the state is destroyed.
		record.fail_create_after_state = true;
		std::string error_text;
		REQUIRE(RunIndexSql(fx.conn, create_index, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(error_text.find("the index gives up after setting its state") != std::string::npos);
		REQUIRE(record.creates == 1);
		REQUIRE(record.destroys == 1);
		REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_indexes()") == 0);
		record.fail_create_after_state = false;

		// A later step of CREATE INDEX fails: the state is destroyed too.
		record.fail_append = true;
		REQUIRE(RunSql(fx.conn, create_index) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(record.creates == 2);
		REQUIRE(record.destroys == 2);
		record.fail_append = false;

		// An index that is created and dropped.
		ExecSQL(fx.conn, create_index);
		ExecSQL(fx.conn, "DROP INDEX rec_idx");
		REQUIRE(record.creates == 3);
		REQUIRE(record.destroys == 3);
		REQUIRE(record.destroys_without_state == 0);

		// An index whose create callback set no state is destroyed too, with a null state.
		record.create_without_state = true;
		ExecSQL(fx.conn, "CREATE TABLE empty_tbl (i INTEGER)");
		ExecSQL(fx.conn, "CREATE INDEX stateless_idx ON empty_tbl USING recording (i)");
		REQUIRE(record.creates == 4);
		REQUIRE(record.destroys == 3);
		ExecSQL(fx.conn, "DROP INDEX stateless_idx");
		REQUIRE(record.destroys == 4);
		REQUIRE(record.destroys_without_state == 1);
	}
	REQUIRE(record.destroys == 4);
}

TEST_CASE("V2 index type: an error of the clear callback is ignored", "[capi_v2][index_type]") {
	IndexRecord record;
	{
		EnvFixture fx;
		RegisterRecordingIndexType(fx, "recording", record);
		record.fail_clear = true;
		ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER)");
		ExecSQL(fx.conn, "CREATE INDEX dropped_idx ON tbl USING recording (i)");
		ExecSQL(fx.conn, "CREATE INDEX kept_idx ON tbl USING recording (i)");

		// The drop succeeds, and the state is destroyed all the same.
		ExecSQL(fx.conn, "DROP INDEX dropped_idx");
		REQUIRE(record.clears == 1);
		REQUIRE(record.destroys == 1);
		REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_indexes()") == 1);
		ExecSQL(fx.conn, "INSERT INTO tbl VALUES (1)");
	}
	// So does closing the database.
	REQUIRE(record.clears == 2);
	REQUIRE(record.destroys == 2);
	REQUIRE(record.user_data_destroys == 1);
}

TEST_CASE("V2 index type: what an index type with callbacks refuses", "[capi_v2][index_type]") {
	IndexRecord record;
	EnvFixture fx;

	// A create callback needs the callbacks that maintain the index.
	{
		auto type = MakeIndexType(fx.factory, "create_only");
		REQUIRE(duckdb_v2_index_type_set_create_callback(type, RecordCreate, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_index_type_destroy(&type);
	}
	// And they need a create callback.
	{
		auto type = MakeIndexType(fx.factory, "append_only");
		REQUIRE(duckdb_v2_index_type_set_append_callback(type, RecordAppend, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_index_type_destroy(&type);
	}
	REQUIRE(duckdb_v2_index_type_set_user_data(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_type_set_create_callback(nullptr, RecordCreate, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_info_get_state(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);

	RegisterRecordingIndexType(fx, "recording", record);
	ExecSQL(fx.conn, "CREATE TABLE tbl (i INTEGER)");

	// A constraint.
	REQUIRE(RunSql(fx.conn, "CREATE UNIQUE INDEX unique_idx ON tbl USING recording (i)") ==
	        DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED);

	// A table of a database that is stored in a file.
	auto path = duckdb::TestCreatePath("v2_index_type_stored.db");
	ExecSQL(fx.conn, "ATTACH '" + path + "' AS stored");
	ExecSQL(fx.conn, "CREATE TABLE stored.tbl (i INTEGER)");
	std::string error_text;
	const char *create_stored = "CREATE INDEX stored_idx ON stored.tbl USING recording (i)";
	REQUIRE(RunIndexSql(fx.conn, create_stored, error_text) == DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED);
	REQUIRE(error_text.find("cannot be stored yet") != std::string::npos);
	ExecSQL(fx.conn, "DETACH stored");
	REQUIRE(record.creates == 0);

	// A temporary table is not stored.
	ExecSQL(fx.conn, "CREATE TEMPORARY TABLE temp_tbl (i INTEGER)");
	ExecSQL(fx.conn, "CREATE INDEX temp_idx ON temp_tbl USING recording (i)");
	REQUIRE(record.creates == 1);
}

// ---------------------------------------------------------------------------
// An index type with scan callbacks: a lookup index answers "key = constant".
// ---------------------------------------------------------------------------

namespace {

// How the tests steer the lookup index type, and what its callbacks saw. It is the user data of the index type.
// The strategy ids of the lookup index type.
constexpr idx_t LOOKUP_EQUAL = 7;
constexpr idx_t LOOKUP_EQUAL_FLIPPED = 8;
constexpr idx_t LOOKUP_IN = 9;
constexpr idx_t LOOKUP_BETWEEN = 10;
// Declared, but a scan with nothing else is declined.
constexpr idx_t LOOKUP_GREATER = 11;
constexpr idx_t LOOKUP_GREATER_EQUAL = 12;
constexpr idx_t LOOKUP_LESS_EQUAL = 13;
constexpr idx_t LOOKUP_LESS = 14;
// Declared for __between, which never arrives.
constexpr idx_t LOOKUP_NEVER = 15;
// The key is the argument plus ten.
constexpr idx_t LOOKUP_SHIFTED = 16;
// Declared, but the index has no lookup for them and declines.
constexpr idx_t LOOKUP_FLAG = 17;
constexpr idx_t LOOKUP_UNARY = 18;
constexpr idx_t LOOKUP_ANY = 19;

struct LookupIndex;

struct LookupRecord {
	// Scan every row whose key is in the same ten as a key looked up.
	bool superset = false;
	// Set `row_limit` as the row limit of every scan.
	bool set_row_limit = false;
	idx_t row_limit = 0;
	// Decline a scan that would produce more rows than `row_limit`.
	bool estimate = false;
	bool fail_init = false;
	bool fail_scan = false;
	// Leave the scan without a scan state.
	bool skip_scan_state = false;
	// Set the scan state twice.
	bool replace_scan_state = false;
	// Decline every scan, after setting its scan state.
	bool decline = false;
	// Report more row ids than the vector has room for.
	bool overreport = false;
	idx_t scans_without_state = 0;
	idx_t declines = 0;
	idx_t scan_states = 0;
	idx_t scan_destroys = 0;
	idx_t scanned_rows = 0;
	// The scan callbacks that ran with a scan state.
	idx_t scan_calls = 0;
	// What the last scan init callback found: the number of scan keys, and the last scan key.
	idx_t key_count = 0;
	idx_t strategy_id = 0;
	idx_t key_index = 1;
	idx_t argument_count = 0;
	bool key_optional = true;
	std::vector<int32_t> lookup_keys;
	// The strategy ids of all scan keys the last scan init callback found.
	std::vector<idx_t> strategy_ids;
	idx_t table_rows = 0;
	bool saw_context = false;
	DUCKDB_V2_ERROR key_out_of_bounds = DUCKDB_V2_ERROR_NONE;
	DUCKDB_V2_ERROR argument_out_of_bounds = DUCKDB_V2_ERROR_NONE;
	// Make the next append wait until it is released.
	std::atomic<bool> hold_append {false};
	std::atomic<bool> append_waiting {false};
	std::atomic<bool> release_append {false};
	std::atomic<bool> fail_append {false};
	// The index the last create callback created.
	std::atomic<LookupIndex *> last_index {nullptr};
};

// The state of one lookup index: its rows.
struct LookupIndex {
	std::vector<IndexRow> rows;
};

// Waits until the flag is set, for at most 20 seconds.
bool WaitForFlag(const std::atomic<bool> &flag) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
	while (!flag) {
		if (std::chrono::steady_clock::now() > deadline) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

// What a scan looks up: keys, or a range of them.
struct LookupCursor {
	LookupRecord *record;
	idx_t offset = 0;
	std::vector<int32_t> keys;
	bool has_range = false;
	int32_t lower = 0;
	int32_t upper = 0;

	bool Matches(int32_t key) const {
		if (has_range) {
			return key >= lower && key <= upper;
		}
		for (auto lookup_key : keys) {
			if (record->superset ? key / 10 == lookup_key / 10 : key == lookup_key) {
				return true;
			}
		}
		return false;
	}
};

LookupRecord &LookupRecordOf(duckdb_v2_index_info_handle info) {
	void *data = nullptr;
	duckdb_v2_index_info_get_user_data(info, &data, nullptr);
	return *static_cast<LookupRecord *>(data);
}

LookupIndex &LookupIndexOf(duckdb_v2_index_info_handle info) {
	void *state = nullptr;
	duckdb_v2_index_info_get_state(info, &state, nullptr);
	return *static_cast<LookupIndex *>(state);
}

void LookupCreate(duckdb_v2_index_info_handle info, duckdb_v2_error_info_handle *) {
	auto index = new LookupIndex();
	duckdb_v2_index_info_set_state(info, index, nullptr);
	LookupRecordOf(info).last_index = index;
}

void LookupDestroy(duckdb_v2_index_info_handle info) {
	delete &LookupIndexOf(info);
}

void LookupAppend(duckdb_v2_index_info_handle info, duckdb_v2_data_chunk_handle keys, duckdb_v2_vector_handle row_ids,
                  duckdb_v2_error_info_handle *err) {
	auto &record = LookupRecordOf(info);
	if (record.fail_append) {
		FailIndexCallback(err, "the index refuses the rows");
		return;
	}
	if (record.hold_append.exchange(false)) {
		record.append_waiting = true;
		WaitForFlag(record.release_append);
	}
	auto &rows = LookupIndexOf(info).rows;
	for (auto &row : ReadIndexRows(keys, row_ids)) {
		rows.push_back(row);
	}
}

void LookupDelete(duckdb_v2_index_info_handle info, duckdb_v2_data_chunk_handle keys, duckdb_v2_vector_handle row_ids,
                  duckdb_v2_error_info_handle *) {
	auto &rows = LookupIndexOf(info).rows;
	for (auto &row : ReadIndexRows(keys, row_ids)) {
		rows.erase(std::remove(rows.begin(), rows.end(), row), rows.end());
	}
}

void LookupClear(duckdb_v2_index_info_handle info, duckdb_v2_error_info_handle *) {
	LookupIndexOf(info).rows.clear();
}

// Reads the INTEGER argument of a scan key.
bool ReadKeyArgument(duckdb_v2_index_scan_keys_handle keys, idx_t index, idx_t argument_index, int32_t &result) {
	duckdb_v2_value_handle value = nullptr;
	if (duckdb_v2_index_scan_keys_get_argument(keys, index, argument_index, &value, nullptr) != DUCKDB_V2_ERROR_NONE) {
		return false;
	}
	auto rc = GetTypedValue(value, &result);
	duckdb_v2_value_destroy(&value);
	return rc == DUCKDB_V2_ERROR_NONE;
}

// Reads the INTEGER elements of the LIST argument of a scan key.
std::vector<int32_t> ReadKeyList(duckdb_v2_index_scan_keys_handle keys, idx_t index) {
	std::vector<int32_t> result;
	duckdb_v2_value_handle list = nullptr;
	duckdb_v2_index_scan_keys_get_argument(keys, index, 0, &list, nullptr);
	idx_t child_count = 0;
	duckdb_v2_value_get_child_count(list, &child_count, nullptr);
	for (idx_t i = 0; i < child_count; i++) {
		duckdb_v2_value_handle child = nullptr;
		duckdb_v2_value_get_child(list, i, &child, nullptr);
		int32_t element = 0;
		if (GetTypedValue(child, &element) == DUCKDB_V2_ERROR_NONE) {
			result.push_back(element);
		}
		duckdb_v2_value_destroy(&child);
	}
	duckdb_v2_value_destroy(&list);
	return result;
}

// Works out what to look up from the scan keys. Returns false if the index has no use for them.
bool ReadLookup(duckdb_v2_index_scan_keys_handle keys, LookupCursor &cursor) {
	idx_t key_count = 0;
	duckdb_v2_index_scan_keys_get_count(keys, &key_count, nullptr);
	for (idx_t i = 0; i < key_count; i++) {
		idx_t strategy_id = 0;
		duckdb_v2_index_scan_keys_get_strategy(keys, i, &strategy_id, nullptr);
		if (strategy_id == LOOKUP_EQUAL || strategy_id == LOOKUP_EQUAL_FLIPPED) {
			int32_t key = 0;
			if (ReadKeyArgument(keys, i, 0, key)) {
				cursor.keys.push_back(key);
				return true;
			}
		}
		if (strategy_id == LOOKUP_SHIFTED) {
			int32_t key = 0;
			if (ReadKeyArgument(keys, i, 0, key)) {
				cursor.keys.push_back(key + 10);
				return true;
			}
		}
		if (strategy_id == LOOKUP_IN) {
			cursor.keys = ReadKeyList(keys, i);
			return true;
		}
		if (strategy_id == LOOKUP_BETWEEN) {
			cursor.has_range = ReadKeyArgument(keys, i, 0, cursor.lower) && ReadKeyArgument(keys, i, 1, cursor.upper);
			return cursor.has_range;
		}
	}
	return false;
}

void DestroyLookupCursor(void *data) {
	auto cursor = static_cast<LookupCursor *>(data);
	cursor->record->scan_destroys++;
	delete cursor;
}

// Whether the scan would produce more rows than the row limit.
bool ExceedsRowLimit(duckdb_v2_index_info_handle info, const LookupCursor &cursor, idx_t row_limit) {
	idx_t estimated_rows = 0;
	for (auto &row : LookupIndexOf(info).rows) {
		estimated_rows += cursor.Matches(row.first) ? 1 : 0;
	}
	return estimated_rows > row_limit;
}

void LookupScanInit(duckdb_v2_index_info_handle info, duckdb_v2_index_scan_init_info_handle init,
                    duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	auto &record = LookupRecordOf(info);
	record.saw_context = context != nullptr;
	duckdb_v2_index_scan_init_info_get_table_row_count(init, &record.table_rows, nullptr);
	if (record.set_row_limit) {
		duckdb_v2_index_scan_init_info_set_row_limit(init, record.row_limit, nullptr);
	}
	duckdb_v2_index_scan_keys_handle keys = nullptr;
	duckdb_v2_index_scan_init_info_get_scan_keys(init, &keys, nullptr);
	duckdb_v2_index_scan_keys_get_count(keys, &record.key_count, nullptr);
	const auto last_key = record.key_count - 1;
	duckdb_v2_index_scan_keys_get_strategy(keys, last_key, &record.strategy_id, nullptr);
	duckdb_v2_index_scan_keys_get_key_index(keys, last_key, &record.key_index, nullptr);
	duckdb_v2_index_scan_keys_is_optional(keys, last_key, &record.key_optional, nullptr);
	duckdb_v2_index_scan_keys_get_argument_count(keys, last_key, &record.argument_count, nullptr);
	idx_t strategy_id = 0;
	record.key_out_of_bounds = duckdb_v2_index_scan_keys_get_strategy(keys, record.key_count, &strategy_id, nullptr);
	duckdb_v2_value_handle value = nullptr;
	record.argument_out_of_bounds =
	    duckdb_v2_index_scan_keys_get_argument(keys, last_key, record.argument_count, &value, nullptr);

	record.strategy_ids.clear();
	for (idx_t i = 0; i < record.key_count; i++) {
		duckdb_v2_index_scan_keys_get_strategy(keys, i, &strategy_id, nullptr);
		record.strategy_ids.push_back(strategy_id);
	}

	auto cursor = new LookupCursor {&record};
	const bool usable = ReadLookup(keys, *cursor);
	record.lookup_keys = cursor->keys;
	if (record.skip_scan_state) {
		delete cursor;
		return;
	}
	duckdb_v2_opaque scan_state {cursor, DestroyLookupCursor, nullptr};
	duckdb_v2_index_scan_init_info_set_scan_state(init, &scan_state, nullptr);
	record.scan_states++;
	if (record.replace_scan_state) {
		duckdb_v2_opaque replacement {new LookupCursor(*cursor), DestroyLookupCursor, nullptr};
		duckdb_v2_index_scan_init_info_set_scan_state(init, &replacement, nullptr);
		record.scan_states++;
	}
	if (record.decline || !usable || (record.estimate && ExceedsRowLimit(info, *cursor, record.row_limit))) {
		duckdb_v2_index_scan_init_info_decline(init, nullptr);
		record.declines++;
	}
	if (record.fail_init) {
		FailIndexCallback(err, "the index cannot start a scan");
	}
}

void LookupScan(duckdb_v2_index_info_handle info, duckdb_v2_index_scan_info_handle scan, duckdb_v2_context_handle,
                duckdb_v2_error_info_handle *err) {
	auto &record = LookupRecordOf(info);
	void *scan_state = nullptr;
	duckdb_v2_index_scan_info_get_scan_state(scan, &scan_state, nullptr);
	if (!scan_state) {
		// Without a scan state the scan reports nothing, which ends it.
		record.scans_without_state++;
		return;
	}
	auto &cursor = *static_cast<LookupCursor *>(scan_state);
	record.scan_calls++;
	if (record.fail_scan) {
		FailIndexCallback(err, "the index cannot scan");
		return;
	}
	auto &rows = LookupIndexOf(info).rows;
	duckdb_v2_vector_handle row_ids = nullptr;
	duckdb_v2_index_scan_info_get_row_ids(scan, &row_ids, nullptr);
	idx_t capacity = 0;
	duckdb_v2_index_scan_info_get_capacity(scan, &capacity, nullptr);
	void *data = nullptr;
	duckdb_v2_vector_get_data_mutable(row_ids, &data, nullptr);
	auto row_id_data = static_cast<int64_t *>(data);
	idx_t written = 0;
	while (cursor.offset < rows.size() && written < capacity) {
		auto &row = rows[cursor.offset++];
		if (cursor.Matches(row.first)) {
			row_id_data[written++] = row.second;
		}
	}
	record.scanned_rows += written;
	duckdb_v2_index_scan_info_set_count(scan, record.overreport ? capacity + 1 : written, nullptr);
}

// lookup_between(input INTEGER, lower INTEGER, upper INTEGER) -> BOOLEAN, for rows without NULL.
void LookupBetweenExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                       duckdb_v2_error_info_handle *) {
	duckdb_v2_vector_view views[3] {};
	for (idx_t i = 0; i < 3; i++) {
		duckdb_v2_vector_handle argument = nullptr;
		duckdb_v2_scalar_function_exec_get_arg(info, i, &argument, nullptr);
		duckdb_v2_vector_get_view(argument, &views[i], nullptr);
	}
	idx_t count = 0;
	duckdb_v2_scalar_function_exec_get_row_count(info, &count, nullptr);
	duckdb_v2_vector_handle result = nullptr;
	duckdb_v2_scalar_function_exec_get_result(info, &result, nullptr);
	void *data = nullptr;
	duckdb_v2_vector_get_data_mutable(result, &data, nullptr);
	auto result_data = static_cast<bool *>(data);
	for (idx_t row = 0; row < count; row++) {
		int32_t values[3];
		for (idx_t i = 0; i < 3; i++) {
			values[i] = static_cast<const int32_t *>(views[i].data)[SelAt(views[i].sel, row)];
		}
		result_data[row] = values[0] >= values[1] && values[0] <= values[2];
	}
}

// Registers a scalar function that returns BOOLEAN, in a schema of the system catalog if one is given.
void RegisterPredicate(duckdb_v2_connection_handle conn, const char *schema, const char *name,
                       const std::vector<DUCKDB_V2_LOGICAL_TYPE_ID> &parameter_types,
                       duckdb_v2_scalar_function_exec_callback_fn exec) {
	auto boolean = MakeType(FactoryOf(conn), DUCKDB_V2_LOGICAL_TYPE_ID_BOOLEAN);
	duckdb_v2_scalar_function_handle function = nullptr;
	REQUIRE(duckdb_v2_scalar_function_create(FactoryOf(conn), &function, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_name(function, name, strlen(name), nullptr) == DUCKDB_V2_ERROR_NONE);
	if (schema) {
		REQUIRE(duckdb_v2_scalar_function_set_schema(function, schema, strlen(schema), nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
	}
	duckdb_v2_function_signature_handle signature = nullptr;
	REQUIRE(duckdb_v2_scalar_function_get_signature(function, &signature, nullptr) == DUCKDB_V2_ERROR_NONE);
	const char *parameter_names[] = {"first", "second", "third"};
	REQUIRE(parameter_types.size() <= 3);
	for (idx_t i = 0; i < parameter_types.size(); i++) {
		auto parameter_name = parameter_names[i];
		auto parameter_type = MakeType(FactoryOf(conn), parameter_types[i]);
		REQUIRE(duckdb_v2_function_signature_add_parameter(
		            signature, parameter_name, strlen(parameter_name), parameter_type, nullptr,
		            DUCKDB_V2_FUNCTION_PARAMETER_KIND_STANDARD, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_logical_type_destroy(&parameter_type);
	}
	REQUIRE(duckdb_v2_function_signature_set_return_type(signature, boolean, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_scalar_function_set_exec_callback(function, exec, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_connection_register_scalar_function(conn, function, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_scalar_function_destroy(&function);
	duckdb_v2_logical_type_destroy(&boolean);
}

void RegisterLookupBetween(duckdb_v2_connection_handle conn) {
	const auto integer = DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER;
	RegisterPredicate(conn, nullptr, "lookup_between", {integer, integer, integer}, LookupBetweenExec);
}

// Evaluates a predicate over two arguments. The result is NULL if one of them is.
template <class SECOND, class PREDICATE>
void ExecBinaryPredicate(duckdb_v2_scalar_function_exec_info_handle info, PREDICATE predicate) {
	duckdb_v2_vector_view views[2] {};
	for (idx_t i = 0; i < 2; i++) {
		duckdb_v2_vector_handle argument = nullptr;
		duckdb_v2_scalar_function_exec_get_arg(info, i, &argument, nullptr);
		duckdb_v2_vector_get_view(argument, &views[i], nullptr);
	}
	idx_t count = 0;
	duckdb_v2_scalar_function_exec_get_row_count(info, &count, nullptr);
	duckdb_v2_vector_handle result = nullptr;
	duckdb_v2_scalar_function_exec_get_result(info, &result, nullptr);
	void *data = nullptr;
	duckdb_v2_vector_get_data_mutable(result, &data, nullptr);
	auto result_data = static_cast<bool *>(data);
	uint64_t *validity = nullptr;
	duckdb_v2_vector_flat_get_validity_mutable(result, &validity, nullptr);
	for (idx_t row = 0; row < count; row++) {
		const auto first_index = SelAt(views[0].sel, row);
		const auto second_index = SelAt(views[1].sel, row);
		if (!RowValid(views[0], first_index) || !RowValid(views[1], second_index)) {
			validity[row / 64] &= ~(uint64_t(1) << (row % 64));
			continue;
		}
		auto first = static_cast<const int32_t *>(views[0].data)[first_index];
		auto second = static_cast<const SECOND *>(views[1].data)[second_index];
		result_data[row] = predicate(first, second);
	}
}

// first = second
void ProbeEqualExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                    duckdb_v2_error_info_handle *) {
	ExecBinaryPredicate<int32_t>(info, [](int32_t first, int32_t second) { return first == second; });
}

// first = second + 10
void ProbeShiftedExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                      duckdb_v2_error_info_handle *) {
	ExecBinaryPredicate<int32_t>(info, [](int32_t first, int32_t second) { return first == second + 10; });
}

void ProbeTrueExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                   duckdb_v2_error_info_handle *) {
	ExecBinaryPredicate<int32_t>(info, [](int32_t, int32_t) { return true; });
}

// The BOOLEAN second argument
void ProbeFlagExec(duckdb_v2_scalar_function_exec_info_handle info, duckdb_v2_context_handle,
                   duckdb_v2_error_info_handle *) {
	ExecBinaryPredicate<bool>(info, [](int32_t, bool flag) { return flag; });
}

// Registers probe_eq(a, b) as a = b in the default schema, and as a = b + 10 in pg_catalog.
void RegisterProbeEqual(duckdb_v2_connection_handle conn) {
	const auto integer = DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER;
	const char *name = "probe_eq";
	RegisterPredicate(conn, nullptr, name, {integer, integer}, ProbeEqualExec);
	RegisterPredicate(conn, "pg_catalog", name, {integer, integer}, ProbeShiftedExec);
}

// Registers the overloads probe(INTEGER, INTEGER), which is a = b, and probe(INTEGER, BOOLEAN), which is b.
void RegisterProbeOverloads(duckdb_v2_connection_handle conn) {
	const char *name = "probe";
	RegisterPredicate(conn, nullptr, name, {DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER},
	                  ProbeEqualExec);
	RegisterPredicate(conn, nullptr, name, {DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER, DUCKDB_V2_LOGICAL_TYPE_ID_BOOLEAN},
	                  ProbeFlagExec);
}

// Adds a filter strategy with a function name, leaving the rest as it is.
duckdb_v2_index_strategy_handle AddNamedStrategy(duckdb_v2_index_type_handle type, idx_t strategy_id,
                                                 const char *function_name) {
	duckdb_v2_index_strategy_handle strategy = nullptr;
	REQUIRE(duckdb_v2_index_type_add_strategy(type, DUCKDB_V2_INDEX_STRATEGY_KIND_FILTER, strategy_id, &strategy,
	                                          nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(strategy != nullptr);
	REQUIRE(duckdb_v2_index_strategy_set_function_name(strategy, function_name, strlen(function_name), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	return strategy;
}

duckdb_v2_index_strategy_handle AddFilterStrategy(duckdb_v2_index_type_handle type, idx_t strategy_id,
                                                  const char *function_name, idx_t key_argument) {
	auto strategy = AddNamedStrategy(type, strategy_id, function_name);
	REQUIRE(duckdb_v2_index_strategy_set_key_argument(strategy, key_argument, nullptr) == DUCKDB_V2_ERROR_NONE);
	return strategy;
}

// Adds the type of the next argument to the strategy; INVALID stands for a null type.
void AddArgumentType(duckdb_v2_factory_handle factory, duckdb_v2_index_strategy_handle strategy,
                     DUCKDB_V2_LOGICAL_TYPE_ID id) {
	if (id == DUCKDB_V2_LOGICAL_TYPE_ID_INVALID) {
		REQUIRE(duckdb_v2_index_strategy_add_argument_type(strategy, nullptr, nullptr) == DUCKDB_V2_ERROR_NONE);
		return;
	}
	auto type = MakeType(factory, id);
	REQUIRE(duckdb_v2_index_strategy_add_argument_type(strategy, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_logical_type_destroy(&type);
}

// An index type that maintains a lookup index, without scan callbacks yet.
duckdb_v2_index_type_handle MakeLookupIndexType(EnvFixture &fx, const char *name, LookupRecord &record) {
	auto type = MakeIndexType(fx.factory, name);
	duckdb_v2_opaque user_data {&record, nullptr, nullptr};
	REQUIRE(duckdb_v2_index_type_set_user_data(type, &user_data, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_create_callback(type, LookupCreate, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_destroy_callback(type, LookupDestroy, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_append_callback(type, LookupAppend, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_delete_callback(type, LookupDelete, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_clear_callback(type, LookupClear, nullptr) == DUCKDB_V2_ERROR_NONE);
	return type;
}

// An index type that maintains a lookup index and scans it, without strategies yet.
duckdb_v2_index_type_handle MakeScanIndexType(EnvFixture &fx, const char *name, LookupRecord &record) {
	auto type = MakeLookupIndexType(fx, name, record);
	REQUIRE(duckdb_v2_index_type_set_scan_init_callback(type, LookupScanInit, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_scan_callback(type, LookupScan, nullptr) == DUCKDB_V2_ERROR_NONE);
	return type;
}

// Creates a table with the keys 0 to 99, a NULL key, and an index of the index type on `k`.
void CreateIndexedTable(EnvFixture &fx, const std::string &table, const std::string &index_type) {
	ExecSQL(fx.conn, "CREATE TABLE " + table + " (k INTEGER, v INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO " + table + " SELECT i, i * 2 FROM range(100) t(i)");
	ExecSQL(fx.conn, "INSERT INTO " + table + " VALUES (NULL, -1)");
	ExecSQL(fx.conn, "CREATE INDEX " + table + "_idx ON " + table + " USING " + index_type + " (k)");
}

// Registers the lookup index type and creates a table `tbl` with a lookup index on `k`, and its copy `plain` without.
void CreateLookupTables(EnvFixture &fx, LookupRecord &record) {
	auto type = MakeScanIndexType(fx, "lookup", record);
	const char *equal = "=";
	AddFilterStrategy(type, LOOKUP_EQUAL, equal, 0);
	AddFilterStrategy(type, LOOKUP_EQUAL_FLIPPED, equal, 1);
	AddFilterStrategy(type, LOOKUP_IN, "list_contains", 1);
	AddFilterStrategy(type, LOOKUP_BETWEEN, "lookup_between", 0);
	AddFilterStrategy(type, LOOKUP_GREATER, ">", 0);
	AddFilterStrategy(type, LOOKUP_GREATER_EQUAL, ">=", 0);
	AddFilterStrategy(type, LOOKUP_LESS_EQUAL, "<=", 0);
	AddFilterStrategy(type, LOOKUP_LESS, "<", 0);
	AddFilterStrategy(type, LOOKUP_NEVER, "__between", 0);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);

	ExecSQL(fx.conn, "CREATE TABLE tbl (k INTEGER, v INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO tbl SELECT i, i * 2 FROM range(100) t(i)");
	ExecSQL(fx.conn, "INSERT INTO tbl VALUES (NULL, -1)");
	ExecSQL(fx.conn, "CREATE TABLE plain AS SELECT * FROM tbl");
	ExecSQL(fx.conn, "CREATE INDEX lookup_idx ON tbl USING lookup (k)");
}

// A CREATE INDEX on another connection, whose first append waits for Finish().
struct HeldIndexBuild {
	HeldIndexBuild(EnvFixture &fx, LookupRecord &record_p, const char *sql) : record(record_p) {
		REQUIRE(duckdb_v2_connection_create(fx.instance, &conn, nullptr) == DUCKDB_V2_ERROR_NONE);
		record.append_waiting = false;
		record.release_append = false;
		record.hold_append = true;
		thread = std::thread([this, sql]() { result = RunSql(conn, sql); });
		reached_append = WaitForFlag(record.append_waiting);
	}
	~HeldIndexBuild() {
		Finish();
		duckdb_v2_connection_destroy(&conn);
	}

	// Lets the build run to its end, returning the code it failed with.
	DUCKDB_V2_ERROR Finish() {
		record.release_append = true;
		if (thread.joinable()) {
			thread.join();
		}
		return result;
	}

	LookupRecord &record;
	duckdb_v2_connection_handle conn = nullptr;
	std::thread thread;
	std::atomic<DUCKDB_V2_ERROR> result {DUCKDB_V2_ERROR_NONE};
	bool reached_append = false;
};

// The sorted keys a lookup index holds.
std::vector<int32_t> LookupIndexKeys(const LookupIndex &index) {
	std::vector<int32_t> keys;
	for (auto &row : index.rows) {
		keys.push_back(row.first);
	}
	std::sort(keys.begin(), keys.end());
	return keys;
}

// The sorted values of `v` in the rows of a table that pass a filter.
std::vector<int32_t> LookupValues(duckdb_v2_connection_handle conn, const char *table, const std::string &filter) {
	duckdb_v2_result_handle result = nullptr;
	REQUIRE(Query(conn, "SELECT v FROM " + std::string(table) + " WHERE " + filter, &result) == DUCKDB_V2_ERROR_NONE);
	std::vector<int32_t> values;
	while (auto chunk = StepChunk(result)) {
		idx_t count = 0;
		duckdb_v2_data_chunk_get_size(chunk, &count, nullptr);
		duckdb_v2_vector_handle vector = nullptr;
		duckdb_v2_data_chunk_get_vector(chunk, 0, &vector, nullptr);
		duckdb_v2_vector_view view {};
		duckdb_v2_vector_get_view(vector, &view, nullptr);
		for (idx_t i = 0; i < count; i++) {
			values.push_back(static_cast<const int32_t *>(view.data)[SelAt(view.sel, i)]);
		}
		duckdb_v2_data_chunk_destroy(&chunk);
	}
	duckdb_v2_result_destroy(&result);
	std::sort(values.begin(), values.end());
	return values;
}

} // namespace

TEST_CASE("V2 index type: a scan answers an equality on its key", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	const char *filter = "k = 42";

	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {84});
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == LookupValues(fx.conn, "plain", filter));

	// The index got the filter as a scan key of its strategy, and its scan produced the one row.
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.scanned_rows == 2);
	REQUIRE(record.key_count == 1);
	REQUIRE(record.strategy_id == LOOKUP_EQUAL);
	REQUIRE(record.key_index == 0);
	REQUIRE(record.argument_count == 1);
	REQUIRE_FALSE(record.key_optional);
	REQUIRE(record.lookup_keys == std::vector<int32_t> {42});
	REQUIRE(record.table_rows == 101);
	REQUIRE(record.saw_context);
	REQUIRE(record.key_out_of_bounds == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(record.argument_out_of_bounds == DUCKDB_V2_ERROR_INPUT_INVALID);
	// The state of a scan is destroyed when it ends.
	REQUIRE(record.scan_destroys == 2);

	// The index follows the table.
	ExecSQL(fx.conn, "INSERT INTO tbl VALUES (42, 1)");
	ExecSQL(fx.conn, "DELETE FROM tbl WHERE v = 84");
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {1});
	REQUIRE(record.scan_states == 3);
}

TEST_CASE("V2 index type: the rows of a superset scan are checked again", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	record.superset = true;
	const char *filter = "k = 42";

	REQUIRE(LookupValues(fx.conn, "tbl", filter) == LookupValues(fx.conn, "plain", filter));
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.scanned_rows == 10);

	// So are the filters that are not scan keys.
	const char *other_filter = "k = 42 AND v = 0";
	REQUIRE(LookupValues(fx.conn, "tbl", other_filter).empty());
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.key_count == 1);
}

TEST_CASE("V2 index type: scan keys follow the filter strategies", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);

	// An IN list is the list argument of list_contains, with the key at position 1.
	const char *in_filter = "k IN (42, NULL, 7)";
	REQUIRE(LookupValues(fx.conn, "tbl", in_filter) == std::vector<int32_t> {14, 84});
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.strategy_id == LOOKUP_IN);
	REQUIRE(record.key_index == 0);
	REQUIRE(record.argument_count == 1);
	std::sort(record.lookup_keys.begin(), record.lookup_keys.end());
	REQUIRE(record.lookup_keys == std::vector<int32_t> {7, 42});
	REQUIRE(record.scanned_rows == 2);

	// A function of three arguments leaves two.
	ExecSQL(fx.conn, "CREATE TABLE multi_tbl (k INTEGER, v INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO multi_tbl SELECT i, i * 2 FROM range(100) t(i)");
	ExecSQL(fx.conn, "CREATE INDEX multi_idx ON multi_tbl USING lookup (k)");
	RegisterLookupBetween(fx.conn);
	const char *multi_filter = "lookup_between(k, 40, 42)";
	REQUIRE(LookupValues(fx.conn, "multi_tbl", multi_filter) == std::vector<int32_t> {80, 82, 84});
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.strategy_id == LOOKUP_BETWEEN);
	REQUIRE(record.argument_count == 2);
	REQUIRE(record.scanned_rows == 5);

	// A BETWEEN is its two comparisons, never __between. The index has no use for them and declines.
	ExecSQL(fx.conn, "CREATE TABLE expr_tbl (k INTEGER, v INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO expr_tbl SELECT i, i * 2 FROM range(100) t(i)");
	ExecSQL(fx.conn, "CREATE INDEX expr_idx ON expr_tbl USING lookup ((abs(k)))");
	const char *inclusive_filter = "abs(k) BETWEEN 40 AND 42";
	REQUIRE(LookupValues(fx.conn, "expr_tbl", inclusive_filter) == std::vector<int32_t> {80, 82, 84});
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_GREATER_EQUAL, LOOKUP_LESS_EQUAL});
	REQUIRE(record.argument_count == 1);
	const char *exclusive_filter = "abs(k) > 40 AND abs(k) < 42";
	REQUIRE(LookupValues(fx.conn, "expr_tbl", exclusive_filter) == std::vector<int32_t> {82});
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_GREATER, LOOKUP_LESS});
	REQUIRE(record.declines == 2);

	// A filter without a strategy is not a scan key, and without scan keys the index is not asked.
	const char *other_filter = "k != 3";
	REQUIRE(LookupValues(fx.conn, "tbl", other_filter) == LookupValues(fx.conn, "plain", other_filter));
	REQUIRE(record.scan_states == 4);
	REQUIRE(record.declines == 2);
}

TEST_CASE("V2 index type: a scan init callback declines", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);

	// Scan keys it has a strategy for, but no use.
	const char *range_filter = "k > 97";
	REQUIRE(LookupValues(fx.conn, "tbl", range_filter) == LookupValues(fx.conn, "plain", range_filter));
	REQUIRE(record.strategy_id == LOOKUP_GREATER);
	REQUIRE(record.declines == 1);
	REQUIRE(record.scanned_rows == 0);
	// The scan state it set before declining is destroyed.
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.scan_destroys == 1);

	// By choice.
	record.decline = true;
	const char *filter = "k = 42";
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == LookupValues(fx.conn, "plain", filter));
	REQUIRE(record.declines == 2);
	REQUIRE(record.scanned_rows == 0);
	REQUIRE(record.scan_destroys == 2);
}

TEST_CASE("V2 index type: scan callback errors fail the query", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	const char *query = "SELECT v FROM tbl WHERE k = 42";
	std::string error_text;

	// The init callback, after it set its scan state.
	record.fail_init = true;
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(error_text.find("the index cannot start a scan") != std::string::npos);
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.scan_destroys == 1);
	record.fail_init = false;

	// The scan callback.
	record.fail_scan = true;
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(error_text.find("the index cannot scan") != std::string::npos);
	REQUIRE(record.scan_destroys == 2);
	record.fail_scan = false;

	// The index still answers.
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(record.scan_states == 3);
	REQUIRE(record.scan_destroys == 3);
}

TEST_CASE("V2 index type: planning starts no index scan", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	// The planner weighs the branches of the UNION ALL against one aggregate without asking the index for a scan.
	record.fail_init = true;
	std::string error_text;
	auto rc = RunIndexSql(fx.conn,
	                      "EXPLAIN SELECT 'a' AS n, count(v) AS c FROM tbl WHERE k = 1 UNION ALL "
	                      "SELECT 'b', count(v) FROM tbl WHERE k = 2",
	                      error_text);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	REQUIRE(record.scan_states == 0);
}

TEST_CASE("V2 index type: a UNION ALL starts no scan of an index its scans do not use", "[capi_v2][index_type]") {
	LookupRecord shared_record;
	LookupRecord key_record;
	EnvFixture fx;
	auto register_type = [&](const char *name, LookupRecord &record) {
		auto type = MakeScanIndexType(fx, name, record);
		AddFilterStrategy(type, LOOKUP_EQUAL, "=", 0);
		AddFilterStrategy(type, LOOKUP_EQUAL_FLIPPED, "=", 1);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_index_type_destroy(&type);
	};
	register_type("lookup_shared", shared_record);
	register_type("lookup_key", key_record);
	ExecSQL(fx.conn, "CREATE TABLE t2 AS SELECT (i % 50)::INTEGER AS k, (i % 2)::INTEGER AS s, i::INTEGER AS v "
	                 "FROM range(4000) t(i)");
	// The table scan probes t2_s first and uses it, so it never starts a scan of t2_k.
	ExecSQL(fx.conn, "CREATE INDEX t2_s ON t2 USING lookup_shared (s)");
	ExecSQL(fx.conn, "CREATE INDEX t2_k ON t2 USING lookup_key (k)");
	// The branches scan t2 in parallel and every scan init writes to shared_record, so run them on one thread.
	ExecSQL(fx.conn, "SET threads=1");
	key_record.fail_init = true;
	std::string error_text;
	auto rc = RunIndexSql(fx.conn,
	                      "SELECT 'a' AS n, count(v) AS c FROM t2 WHERE s = 0 AND k = 2 UNION ALL "
	                      "SELECT 'b', count(v) FROM t2 WHERE s = 0 AND k = 4 UNION ALL "
	                      "SELECT 'c', count(v) FROM t2 WHERE s = 0 AND k = 6",
	                      error_text);
	REQUIRE(rc == DUCKDB_V2_ERROR_NONE);
	REQUIRE(key_record.scan_states == 0);
}

TEST_CASE("V2 index type: a scan above the row limit it sets is abandoned", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	// The limits of ART are not those of the scan.
	ExecSQL(fx.conn, "SET index_scan_percentage = 0");
	ExecSQL(fx.conn, "SET index_scan_max_count = 5");
	// The scan produces the ten rows around the key, at most one vector of row ids per callback.
	record.superset = true;
	const char *filter = "k = 42";
	const idx_t data_calls = (10 + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;

	// Without a limit the scan runs to its end: a last scan callback reports 0 row ids.
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {84});
	REQUIRE(record.scanned_rows == 10);
	const idx_t full_scan_calls = data_calls + 1;
	REQUIRE(record.scan_calls == full_scan_calls);
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.scan_destroys == 1);

	// Above its limit the scan is abandoned and its state destroyed; the table scan still answers.
	record.set_row_limit = true;
	record.row_limit = 9;
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {84});
	REQUIRE(record.scanned_rows == 20);
	// It stops at the callback that takes the rows past the limit.
	REQUIRE(record.scan_calls == full_scan_calls + data_calls);
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.scan_destroys == 2);

	// At the limit it is not.
	record.row_limit = 10;
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {84});
	REQUIRE(record.scanned_rows == 30);
	REQUIRE(record.scan_calls == 2 * full_scan_calls + data_calls);
	REQUIRE(record.scan_destroys == 3);

	// An index that expects more rows than its limit declines, and no scan callback runs.
	record.row_limit = 9;
	record.estimate = true;
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == LookupValues(fx.conn, "plain", filter));
	REQUIRE(record.table_rows == 101);
	REQUIRE(record.declines == 1);
	REQUIRE(record.scan_calls == 2 * full_scan_calls + data_calls);
	REQUIRE(record.scan_destroys == 4);

	// Within the limit it scans.
	record.superset = false;
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {84});
	REQUIRE(record.declines == 1);
	REQUIRE(record.scanned_rows == 31);
}

TEST_CASE("V2 index type: the scan state and the count of a scan", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	const char *filter = "k = 42";

	// A scan state that is replaced is destroyed, and so is the one that replaced it.
	record.replace_scan_state = true;
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.scan_destroys == 2);
	record.replace_scan_state = false;

	// A count above the capacity fails the query.
	record.overreport = true;
	std::string error_text;
	const char *query = "SELECT v FROM tbl WHERE k = 42";
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(error_text.find("more than") != std::string::npos);
	REQUIRE(record.scan_states == 3);
	REQUIRE(record.scan_destroys == 3);
	record.overreport = false;

	// Without a scan state the scan is not declined: the scan callback finds null, and without a count the scan ends.
	record.skip_scan_state = true;
	REQUIRE(LookupValues(fx.conn, "tbl", filter).empty());
	REQUIRE(record.scans_without_state == 1);
	REQUIRE(record.declines == 0);
	REQUIRE(record.scan_states == 3);
}

TEST_CASE("V2 index type: scan callbacks and filter strategies come together", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	const char *refusal = "both or not at all";
	const char *requirement = "require the scan init and scan callbacks";
	const char *function_name = "=";

	// Only one of the scan callbacks.
	{
		auto type = MakeLookupIndexType(fx, "init_only", record);
		REQUIRE(duckdb_v2_index_type_set_scan_init_callback(type, LookupScanInit, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ConsumeIndexTypeError(err).find(refusal) != std::string::npos);

		// Both register.
		REQUIRE(duckdb_v2_index_type_set_scan_callback(type, LookupScan, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_index_type_destroy(&type);
	}
	// A filter strategy without them.
	{
		auto type = MakeLookupIndexType(fx, "strategy_only", record);
		AddFilterStrategy(type, LOOKUP_EQUAL, function_name, 0);
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ConsumeIndexTypeError(err).find(requirement) != std::string::npos);
		duckdb_v2_index_type_destroy(&type);
	}
	// Both scan callbacks, without a create callback.
	{
		auto type = MakeIndexType(fx.factory, "scan_only");
		REQUIRE(duckdb_v2_index_type_set_scan_init_callback(type, LookupScanInit, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_index_type_set_scan_callback(type, LookupScan, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_index_type_destroy(&type);
	}
	// A function is declared once per key position and argument types, under any spelling of its name.
	{
		auto type = MakeScanIndexType(fx, "declared_twice", record);
		const char *lower_name = "list_contains";
		const char *upper_name = "LIST_CONTAINS";
		AddFilterStrategy(type, LOOKUP_IN, lower_name, 1);
		AddFilterStrategy(type, LOOKUP_IN, lower_name, 0);
		auto typed = AddFilterStrategy(type, LOOKUP_IN, lower_name, 1);
		AddArgumentType(fx.factory, typed, DUCKDB_V2_LOGICAL_TYPE_ID_INVALID);
		AddArgumentType(fx.factory, typed, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
		auto repeated = AddFilterStrategy(type, LOOKUP_EQUAL, upper_name, 1);
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ConsumeIndexTypeError(err).find("already has a filter strategy") != std::string::npos);

		// The function of the same name in another schema is another function.
		const char *schema = "pg_catalog";
		REQUIRE(duckdb_v2_index_strategy_set_function_schema(repeated, schema, strlen(schema), nullptr) ==
		        DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_index_type_destroy(&type);
	}
	REQUIRE(duckdb_v2_index_scan_keys_get_count(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_init_info_get_table_row_count(nullptr, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_init_info_decline(nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_init_info_set_row_limit(nullptr, 0, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_info_set_count(nullptr, 0, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
}

TEST_CASE("V2 index type: a function with the name of a comparison is not the comparison", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	ExecSQL(fx.conn, "CREATE TABLE art_tbl (k INTEGER, v INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO art_tbl VALUES (1, 1), (42, 42)");
	ExecSQL(fx.conn, "CREATE INDEX art_idx ON art_tbl (k)");
	const char *call = "\"=\"(k, 42)";
	const char *comparison = "k = 42";

	// A call of the comparison DuckDB provides is that comparison, for the lookup index and for the ART.
	REQUIRE(LookupValues(fx.conn, "tbl", call) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.strategy_id == LOOKUP_EQUAL);
	REQUIRE(LookupValues(fx.conn, "art_tbl", call) == std::vector<int32_t> {42});

	// An overload of `=` that is true for every row is not: no index answers it as an equality.
	const auto integer = DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER;
	RegisterPredicate(fx.conn, nullptr, "=", {integer, integer}, ProbeTrueExec);
	REQUIRE(LookupValues(fx.conn, "art_tbl", call) == std::vector<int32_t> {1, 42});
	REQUIRE(LookupValues(fx.conn, "tbl", call).size() == 100);
	REQUIRE(LookupValues(fx.conn, "tbl", call) == LookupValues(fx.conn, "plain", call));
	REQUIRE(record.scan_states == 1);

	// The operator is still the comparison.
	REQUIRE(LookupValues(fx.conn, "art_tbl", comparison) == std::vector<int32_t> {42});
	REQUIRE(LookupValues(fx.conn, "tbl", comparison) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 2);
}

TEST_CASE("V2 index type: a strategy matches the function of its schema only", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	RegisterProbeEqual(fx.conn);
	const char *function_name = "probe_eq";
	const char *main_filter = "probe_eq(k, 42)";
	const char *qualified_filter = "main.probe_eq(k, 42)";
	const char *other_filter = "pg_catalog.probe_eq(k, 32)";
	ExecSQL(fx.conn, "CREATE TABLE plain AS SELECT i::INTEGER AS k, (i * 2)::INTEGER AS v FROM range(100) t(i)");

	// Without a schema, the strategy is for the function in the default schema. The key argument defaults to 0.
	auto main_type = MakeScanIndexType(fx, "main_probe", record);
	AddNamedStrategy(main_type, LOOKUP_EQUAL, function_name);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, main_type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&main_type);
	CreateIndexedTable(fx, "main_tbl", "main_probe");

	REQUIRE(LookupValues(fx.conn, "main_tbl", main_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.strategy_id == LOOKUP_EQUAL);
	REQUIRE(record.key_index == 0);
	REQUIRE(record.lookup_keys == std::vector<int32_t> {42});
	REQUIRE(LookupValues(fx.conn, "main_tbl", qualified_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 2);
	// The function of the same name in another schema is not scanned for as an equality.
	REQUIRE(LookupValues(fx.conn, "main_tbl", other_filter) == std::vector<int32_t> {84});
	REQUIRE(LookupValues(fx.conn, "main_tbl", other_filter) == LookupValues(fx.conn, "plain", other_filter));
	REQUIRE(record.scan_states == 2);

	// With a schema, in any case, the strategy is for the function in that schema.
	auto other_type = MakeScanIndexType(fx, "other_probe", record);
	auto strategy = AddNamedStrategy(other_type, LOOKUP_SHIFTED, function_name);
	const char *schema = "PG_CATALOG";
	REQUIRE(duckdb_v2_index_strategy_set_function_schema(strategy, schema, strlen(schema), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, other_type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&other_type);
	CreateIndexedTable(fx, "other_tbl", "other_probe");

	REQUIRE(LookupValues(fx.conn, "other_tbl", other_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 3);
	REQUIRE(record.strategy_id == LOOKUP_SHIFTED);
	REQUIRE(record.lookup_keys == std::vector<int32_t> {42});
	REQUIRE(LookupValues(fx.conn, "other_tbl", main_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 3);
}

TEST_CASE("V2 index type: a strategy with argument types matches the calls with those types", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	RegisterProbeOverloads(fx.conn);
	const char *function_name = "probe";
	const char *integer_filter = "probe(k, 42)";
	const char *flag_filter = "probe(k, true)";
	const auto integer = DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER;
	const auto boolean = DUCKDB_V2_LOGICAL_TYPE_ID_BOOLEAN;
	const auto any_type = DUCKDB_V2_LOGICAL_TYPE_ID_INVALID;

	// One strategy per overload. A filter becomes a scan key of the first strategy it matches.
	auto typed = MakeScanIndexType(fx, "typed_probe", record);
	// The number of argument types is the number of arguments of the call.
	AddArgumentType(fx.factory, AddNamedStrategy(typed, LOOKUP_UNARY, function_name), integer);
	auto ternary = AddNamedStrategy(typed, LOOKUP_UNARY, function_name);
	for (idx_t i = 0; i < 3; i++) {
		AddArgumentType(fx.factory, ternary, integer);
	}
	auto equal = AddNamedStrategy(typed, LOOKUP_EQUAL, function_name);
	AddArgumentType(fx.factory, equal, integer);
	AddArgumentType(fx.factory, equal, integer);
	// A null type is an argument of any type, also for the key.
	auto flag = AddNamedStrategy(typed, LOOKUP_FLAG, function_name);
	AddArgumentType(fx.factory, flag, any_type);
	AddArgumentType(fx.factory, flag, boolean);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, typed, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&typed);
	CreateIndexedTable(fx, "typed_tbl", "typed_probe");

	REQUIRE(LookupValues(fx.conn, "typed_tbl", integer_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_EQUAL});
	REQUIRE(record.declines == 0);
	REQUIRE(LookupValues(fx.conn, "typed_tbl", flag_filter).size() == 100);
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_FLAG});
	REQUIRE(record.declines == 1);

	// A strategy for one overload leaves the other one alone.
	auto single = MakeScanIndexType(fx, "single_probe", record);
	auto only_flag = AddNamedStrategy(single, LOOKUP_FLAG, function_name);
	AddArgumentType(fx.factory, only_flag, integer);
	AddArgumentType(fx.factory, only_flag, boolean);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, single, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&single);
	CreateIndexedTable(fx, "single_tbl", "single_probe");

	REQUIRE(LookupValues(fx.conn, "single_tbl", integer_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 2);
	REQUIRE(LookupValues(fx.conn, "single_tbl", flag_filter).size() == 100);
	REQUIRE(record.scan_states == 3);
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_FLAG});

	// Without argument types the strategy matches every overload.
	auto untyped = MakeScanIndexType(fx, "untyped_probe", record);
	AddNamedStrategy(untyped, LOOKUP_ANY, function_name);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, untyped, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&untyped);
	CreateIndexedTable(fx, "untyped_tbl", "untyped_probe");

	REQUIRE(LookupValues(fx.conn, "untyped_tbl", integer_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 4);
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_ANY});
	REQUIRE(LookupValues(fx.conn, "untyped_tbl", flag_filter).size() == 100);
	REQUIRE(record.scan_states == 5);
	REQUIRE(record.strategy_ids == std::vector<idx_t> {LOOKUP_ANY});
}

TEST_CASE("V2 index type: what a strategy refuses", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	const char *function_name = "probe_eq";
	const char *schema = "main";
	auto integer = MakeType(fx.factory, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
	const auto filter_kind = DUCKDB_V2_INDEX_STRATEGY_KIND_FILTER;

	auto type = MakeScanIndexType(fx, "refused", record);
	duckdb_v2_index_strategy_handle strategy = nullptr;
	REQUIRE(duckdb_v2_index_type_add_strategy(nullptr, filter_kind, LOOKUP_EQUAL, &strategy, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_type_add_strategy(type, filter_kind, LOOKUP_EQUAL, nullptr, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	// A kind that does not exist adds nothing, and clears the handle.
	duckdb_v2_error_info_handle err = nullptr;
	strategy = reinterpret_cast<duckdb_v2_index_strategy_handle>(&record);
	REQUIRE(duckdb_v2_index_type_add_strategy(type, static_cast<DUCKDB_V2_INDEX_STRATEGY_KIND>(1), LOOKUP_EQUAL,
	                                          &strategy, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(strategy == nullptr);
	REQUIRE(ConsumeIndexTypeError(err).find("strategy kind") != std::string::npos);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);

	type = MakeScanIndexType(fx, "unnamed", record);
	REQUIRE(duckdb_v2_index_type_add_strategy(type, filter_kind, LOOKUP_EQUAL, &strategy, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(strategy != nullptr);

	// Null handles, and names that are null or empty.
	REQUIRE(duckdb_v2_index_strategy_set_function_name(nullptr, function_name, strlen(function_name), nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_strategy_set_function_name(strategy, nullptr, 4, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_strategy_set_function_name(strategy, nullptr, 0, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ConsumeIndexTypeError(err).find("cannot be empty") != std::string::npos);
	REQUIRE(duckdb_v2_index_strategy_set_function_schema(nullptr, schema, strlen(schema), nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_strategy_set_function_schema(strategy, nullptr, 4, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_strategy_set_function_schema(strategy, schema, 0, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ConsumeIndexTypeError(err).find("cannot be empty") != std::string::npos);
	REQUIRE(duckdb_v2_index_strategy_set_key_argument(nullptr, 0, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_strategy_add_argument_type(nullptr, integer, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);

	// A strategy without a function name fails the registration.
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ConsumeIndexTypeError(err).find("function name must be set") != std::string::npos);
	REQUIRE(duckdb_v2_index_strategy_set_function_name(strategy, function_name, strlen(function_name), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);

	// The key is one of the arguments the strategy has types for.
	REQUIRE(duckdb_v2_index_strategy_add_argument_type(strategy, integer, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_strategy_set_key_argument(strategy, 1, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(ConsumeIndexTypeError(err).find("argument types") != std::string::npos);
	REQUIRE(duckdb_v2_index_strategy_add_argument_type(strategy, nullptr, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);

	duckdb_v2_index_type_destroy(&type);
	duckdb_v2_logical_type_destroy(&integer);
	// Only the two successful registrations are listed next to ART.
	REQUIRE(IndexTypeRowCount(fx.conn, "SELECT 1 FROM duckdb_index_types()") == 3);
}

TEST_CASE("V2 index type: a strategy handle outlives further strategies and the registration",
          "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	RegisterProbeEqual(fx.conn);
	RegisterProbeOverloads(fx.conn);
	const char *probe_eq_filter = "probe_eq(k, 42)";
	const char *probe_filter = "probe(k, 42)";
	const char *probe_name = "probe";
	const char *list_contains = "list_contains";
	const auto filter_kind = DUCKDB_V2_INDEX_STRATEGY_KIND_FILTER;

	// The first strategy is filled in after many more were added.
	auto type = MakeScanIndexType(fx, "early_probe", record);
	duckdb_v2_index_strategy_handle first = nullptr;
	REQUIRE(duckdb_v2_index_type_add_strategy(type, filter_kind, LOOKUP_EQUAL, &first, nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	for (idx_t i = 0; i < 100; i++) {
		auto strategy = AddFilterStrategy(type, LOOKUP_IN, list_contains, 1);
		// Distinct argument types keep the strategies apart.
		for (idx_t argument = 0; argument < i + 2; argument++) {
			AddArgumentType(fx.factory, strategy, DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER);
		}
	}
	const char *probe_eq_name = "probe_eq";
	REQUIRE(duckdb_v2_index_strategy_set_function_name(first, probe_eq_name, strlen(probe_eq_name), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	CreateIndexedTable(fx, "early_tbl", "early_probe");
	REQUIRE(LookupValues(fx.conn, "early_tbl", probe_eq_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.strategy_id == LOOKUP_EQUAL);

	// A setter after the registration succeeds, and leaves the registered index type as it is.
	REQUIRE(duckdb_v2_index_strategy_set_function_name(first, probe_name, strlen(probe_name), nullptr) ==
	        DUCKDB_V2_ERROR_NONE);
	REQUIRE(LookupValues(fx.conn, "early_tbl", probe_eq_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 2);
	REQUIRE(LookupValues(fx.conn, "early_tbl", probe_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 2);

	// The next registration of the handle has the change.
	const char *late_name = "late_probe";
	REQUIRE(duckdb_v2_index_type_set_name(type, late_name, strlen(late_name), nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);
	CreateIndexedTable(fx, "late_tbl", "late_probe");
	REQUIRE(LookupValues(fx.conn, "late_tbl", probe_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 3);
	REQUIRE(LookupValues(fx.conn, "late_tbl", probe_eq_filter) == std::vector<int32_t> {84});
	REQUIRE(record.scan_states == 3);
}

TEST_CASE("V2 index type: commits during the build of an index reach it", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	ExecSQL(fx.conn, "CREATE TABLE built AS SELECT * FROM plain");

	{
		HeldIndexBuild build(fx, record, "CREATE INDEX built_idx ON built USING lookup (k)");
		REQUIRE(build.reached_append);
		// The build has read the table: these commits are not part of what it read.
		ExecSQL(fx.conn, "INSERT INTO built VALUES (1000, 1), (NULL, 2)");
		ExecSQL(fx.conn, "UPDATE built SET k = 2000 WHERE k = 5");
		ExecSQL(fx.conn, "DELETE FROM built WHERE k = 7");
		ExecSQL(fx.conn, "INSERT INTO built VALUES (3000, 3)");
		ExecSQL(fx.conn, "DELETE FROM built WHERE k = 3000");
		REQUIRE(build.Finish() == DUCKDB_V2_ERROR_NONE);
	}

	// The index holds the rows of the table, without the NULL keys.
	std::vector<int32_t> expected_keys;
	for (int32_t key = 0; key < 100; key++) {
		if (key != 5 && key != 7) {
			expected_keys.push_back(key);
		}
	}
	expected_keys.push_back(1000);
	expected_keys.push_back(2000);
	REQUIRE(LookupIndexKeys(*record.last_index.load()) == expected_keys);

	// And its scans find them.
	const auto scan_states = record.scan_states;
	REQUIRE(LookupValues(fx.conn, "built", "k = 1000") == std::vector<int32_t> {1});
	REQUIRE(LookupValues(fx.conn, "built", "k = 2000") == std::vector<int32_t> {10});
	REQUIRE(LookupValues(fx.conn, "built", "k = 42") == std::vector<int32_t> {84});
	REQUIRE(LookupValues(fx.conn, "built", "k = 5").empty());
	REQUIRE(LookupValues(fx.conn, "built", "k = 7").empty());
	REQUIRE(LookupValues(fx.conn, "built", "k = 3000").empty());
	REQUIRE(record.scan_states == scan_states + 6);
}

TEST_CASE("V2 index type: an append that fails after the build fails CREATE INDEX", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	ExecSQL(fx.conn, "CREATE TABLE built AS SELECT * FROM plain");
	const char *create_index = "CREATE INDEX built_idx ON built USING lookup (k)";

	{
		HeldIndexBuild build(fx, record, create_index);
		REQUIRE(build.reached_append);
		ExecSQL(fx.conn, "INSERT INTO built VALUES (1000, 1)");
		// The append that waits is the last one of the build: the next one appends the commit.
		record.fail_append = true;
		REQUIRE(build.Finish() == DUCKDB_V2_ERROR_INPUT_INVALID);
	}
	record.fail_append = false;

	// The table has no index, and nothing of the failed build follows it.
	auto scan_states = record.scan_states;
	ExecSQL(fx.conn, "INSERT INTO built VALUES (1001, 2)");
	REQUIRE(LookupValues(fx.conn, "built", "k = 1000") == std::vector<int32_t> {1});
	REQUIRE(record.scan_states == scan_states);

	ExecSQL(fx.conn, create_index);
	REQUIRE(LookupValues(fx.conn, "built", "k = 1000") == std::vector<int32_t> {1});
	REQUIRE(LookupValues(fx.conn, "built", "k = 1001") == std::vector<int32_t> {2});
	REQUIRE(record.scan_states == scan_states + 2);
}

} // namespace test_capi_v2
