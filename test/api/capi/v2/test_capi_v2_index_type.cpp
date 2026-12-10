#include "test_capi_v2.hpp"

#include <algorithm>
#include <cstring>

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
		record.key_types.push_back(Render(type));
		duckdb_v2_logical_type_destroy(&type);
	}

	idx_t option_count = 0;
	duckdb_v2_index_info_get_option_count(info, &option_count, nullptr);
	record.options.clear();
	for (idx_t i = 0; i < option_count; i++) {
		duckdb_v2_index_info_get_option_name(info, i, &name, &name_length, nullptr);
		duckdb_v2_value_handle value = nullptr;
		duckdb_v2_index_info_get_option_value(info, i, &value, nullptr);
		record.options.push_back(std::string(name, name_length) + "=" + Render(value));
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
struct LookupRecord {
	bool decline = false;
	// Scan every row whose key is in the same ten as the key looked up.
	bool superset = false;
	bool fail_match = false;
	bool fail_init = false;
	bool fail_scan = false;
	// Leave the scan without a scan state.
	bool skip_scan_state = false;
	// Set the scan state twice.
	bool replace_scan_state = false;
	// Report more row ids than the vector has room for.
	bool overreport = false;
	idx_t scans_without_state = 0;
	idx_t bind_states = 0;
	idx_t bind_destroys = 0;
	idx_t scan_states = 0;
	idx_t scan_destroys = 0;
	idx_t scanned_rows = 0;
	idx_t predicate_count = 0;
	idx_t table_rows = 0;
	idx_t row_limit = 0;
	idx_t init_row_limit = 0;
	bool claimed_optional = true;
	bool saw_context = false;
	DUCKDB_V2_ERROR claim_out_of_bounds = DUCKDB_V2_ERROR_NONE;
};

// The state of one lookup index: its rows.
struct LookupIndex {
	std::vector<IndexRow> rows;
};

struct LookupBind {
	LookupRecord *record;
	int32_t key;
};

struct LookupCursor {
	LookupRecord *record;
	idx_t offset;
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
	duckdb_v2_index_info_set_state(info, new LookupIndex(), nullptr);
}

void LookupDestroy(duckdb_v2_index_info_handle info) {
	delete &LookupIndexOf(info);
}

void LookupAppend(duckdb_v2_index_info_handle info, duckdb_v2_data_chunk_handle keys, duckdb_v2_vector_handle row_ids,
                  duckdb_v2_error_info_handle *) {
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

DUCKDB_V2_EXPRESSION_TYPE ExpressionTypeOf(duckdb_v2_expression_handle expression) {
	auto type = DUCKDB_V2_EXPRESSION_TYPE_INVALID;
	duckdb_v2_expression_get_type(expression, &type, nullptr);
	return type;
}

// Matches "key 0 = INTEGER constant".
bool TryGetLookupKey(duckdb_v2_expression_handle predicate, int32_t &key) {
	if (ExpressionTypeOf(predicate) != DUCKDB_V2_EXPRESSION_TYPE_COMPARE_EQUAL) {
		return false;
	}
	duckdb_v2_expression_handle left = nullptr;
	duckdb_v2_expression_handle right = nullptr;
	duckdb_v2_expression_get_child(predicate, 0, &left, nullptr);
	duckdb_v2_expression_get_child(predicate, 1, &right, nullptr);
	if (ExpressionTypeOf(left) != DUCKDB_V2_EXPRESSION_TYPE_BOUND_REF ||
	    ExpressionTypeOf(right) != DUCKDB_V2_EXPRESSION_TYPE_VALUE_CONSTANT) {
		return false;
	}
	idx_t key_index = 1;
	duckdb_v2_expression_bound_ref_get_index(left, &key_index, nullptr);
	if (key_index != 0) {
		return false;
	}
	duckdb_v2_value_handle value = nullptr;
	duckdb_v2_expression_constant_get_value(right, &value, nullptr);
	auto rc = GetTypedValue(value, &key);
	duckdb_v2_value_destroy(&value);
	return rc == DUCKDB_V2_ERROR_NONE;
}

void DestroyLookupBind(void *data) {
	auto bind = static_cast<LookupBind *>(data);
	bind->record->bind_destroys++;
	delete bind;
}

void DestroyLookupCursor(void *data) {
	auto cursor = static_cast<LookupCursor *>(data);
	cursor->record->scan_destroys++;
	delete cursor;
}

void LookupScanMatch(duckdb_v2_index_info_handle info, duckdb_v2_index_scan_match_info_handle match,
                     duckdb_v2_context_handle context, duckdb_v2_error_info_handle *err) {
	auto &record = LookupRecordOf(info);
	record.saw_context = context != nullptr;
	duckdb_v2_index_scan_match_get_predicate_count(match, &record.predicate_count, nullptr);
	duckdb_v2_index_scan_match_get_table_row_count(match, &record.table_rows, nullptr);
	duckdb_v2_index_scan_match_get_row_limit(match, &record.row_limit, nullptr);
	record.claim_out_of_bounds = duckdb_v2_index_scan_match_claim_predicate(match, record.predicate_count, nullptr);
	if (record.decline) {
		return;
	}
	for (idx_t i = 0; i < record.predicate_count; i++) {
		duckdb_v2_expression_handle predicate = nullptr;
		duckdb_v2_index_scan_match_get_predicate(match, i, &predicate, nullptr);
		int32_t key = 0;
		if (!TryGetLookupKey(predicate, key)) {
			continue;
		}
		duckdb_v2_index_scan_match_predicate_is_optional(match, i, &record.claimed_optional, nullptr);
		duckdb_v2_index_scan_match_claim_predicate(match, i, nullptr);
		duckdb_v2_index_scan_match_set_exact(match, !record.superset, nullptr);
		duckdb_v2_opaque bind_state {new LookupBind {&record, key}, DestroyLookupBind, nullptr};
		duckdb_v2_index_scan_match_set_bind_state(match, &bind_state, nullptr);
		record.bind_states++;
		break;
	}
	if (record.fail_match) {
		FailIndexCallback(err, "the index cannot match");
	}
}

void LookupScanInit(duckdb_v2_index_info_handle, duckdb_v2_index_scan_init_info_handle init, duckdb_v2_context_handle,
                    duckdb_v2_error_info_handle *err) {
	void *bind_state = nullptr;
	duckdb_v2_index_scan_init_info_get_bind_state(init, &bind_state, nullptr);
	auto &record = *static_cast<LookupBind *>(bind_state)->record;
	duckdb_v2_index_scan_init_info_get_row_limit(init, &record.init_row_limit, nullptr);
	if (record.skip_scan_state) {
		return;
	}
	const idx_t state_count = record.replace_scan_state ? 2 : 1;
	for (idx_t i = 0; i < state_count; i++) {
		duckdb_v2_opaque scan_state {new LookupCursor {&record, 0}, DestroyLookupCursor, nullptr};
		duckdb_v2_index_scan_init_info_set_scan_state(init, &scan_state, nullptr);
		record.scan_states++;
	}
	if (record.fail_init) {
		FailIndexCallback(err, "the index cannot start a scan");
	}
}

void LookupScan(duckdb_v2_index_info_handle info, duckdb_v2_index_scan_info_handle scan, duckdb_v2_context_handle,
                duckdb_v2_error_info_handle *err) {
	void *bind_state = nullptr;
	duckdb_v2_index_scan_info_get_bind_state(scan, &bind_state, nullptr);
	auto &bind = *static_cast<LookupBind *>(bind_state);
	auto &record = *bind.record;
	void *scan_state = nullptr;
	duckdb_v2_index_scan_info_get_scan_state(scan, &scan_state, nullptr);
	if (!scan_state) {
		// Without a scan state the scan reports nothing, which ends it.
		record.scans_without_state++;
		return;
	}
	auto &cursor = *static_cast<LookupCursor *>(scan_state);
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
		const bool matches = record.superset ? row.first / 10 == bind.key / 10 : row.first == bind.key;
		if (matches) {
			row_id_data[written++] = row.second;
		}
	}
	record.scanned_rows += written;
	duckdb_v2_index_scan_info_set_count(scan, record.overreport ? capacity + 1 : written, nullptr);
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

// Registers the lookup index type and creates a table `tbl` with a lookup index on `k`, and its copy `plain` without.
void CreateLookupTables(EnvFixture &fx, LookupRecord &record) {
	auto type = MakeLookupIndexType(fx, "lookup", record);
	REQUIRE(duckdb_v2_index_type_set_scan_match_callback(type, LookupScanMatch, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_scan_init_callback(type, LookupScanInit, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_index_type_set_scan_callback(type, LookupScan, nullptr) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
	duckdb_v2_index_type_destroy(&type);

	ExecSQL(fx.conn, "CREATE TABLE tbl (k INTEGER, v INTEGER)");
	ExecSQL(fx.conn, "INSERT INTO tbl SELECT i, i * 2 FROM range(100) t(i)");
	ExecSQL(fx.conn, "INSERT INTO tbl VALUES (NULL, -1)");
	ExecSQL(fx.conn, "CREATE TABLE plain AS SELECT * FROM tbl");
	ExecSQL(fx.conn, "CREATE INDEX lookup_idx ON tbl USING lookup (k)");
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

	// The index was offered the predicate in key space, and its scan produced the one row.
	REQUIRE(record.bind_states == 2);
	REQUIRE(record.scan_states == 2);
	REQUIRE(record.scanned_rows == 2);
	REQUIRE(record.predicate_count == 1);
	REQUIRE_FALSE(record.claimed_optional);
	REQUIRE(record.table_rows == 101);
	REQUIRE(record.row_limit > 0);
	REQUIRE(record.init_row_limit == record.row_limit);
	REQUIRE(record.saw_context);
	REQUIRE(record.claim_out_of_bounds == DUCKDB_V2_ERROR_INPUT_INVALID);
	// Both states of a scan are destroyed when it ends.
	REQUIRE(record.bind_destroys == 2);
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

	// So are the filters the index was not offered.
	const char *other_filter = "k = 42 AND v = 0";
	REQUIRE(LookupValues(fx.conn, "tbl", other_filter).empty());
	REQUIRE(record.scan_states == 2);
}

TEST_CASE("V2 index type: a scan match callback declines", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);

	// By choice.
	record.decline = true;
	const char *filter = "k = 42";
	REQUIRE(LookupValues(fx.conn, "tbl", filter) == LookupValues(fx.conn, "plain", filter));
	REQUIRE(record.predicate_count == 1);
	record.decline = false;

	// For a predicate it has no use for.
	const char *range_filter = "k > 97";
	REQUIRE(LookupValues(fx.conn, "tbl", range_filter) == LookupValues(fx.conn, "plain", range_filter));
	REQUIRE(record.bind_states == 0);
	REQUIRE(record.scan_states == 0);
}

TEST_CASE("V2 index type: scan callback errors fail the query", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	const char *query = "SELECT v FROM tbl WHERE k = 42";
	std::string error_text;

	// The match callback, after it set its bind state.
	record.fail_match = true;
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(error_text.find("the index cannot match") != std::string::npos);
	REQUIRE(record.bind_states == 1);
	REQUIRE(record.bind_destroys == 1);
	REQUIRE(record.scan_states == 0);
	record.fail_match = false;

	// The init callback, after it set its scan state.
	record.fail_init = true;
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(error_text.find("the index cannot start a scan") != std::string::npos);
	REQUIRE(record.bind_destroys == 2);
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.scan_destroys == 1);
	record.fail_init = false;

	// The scan callback.
	record.fail_scan = true;
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(error_text.find("the index cannot scan") != std::string::npos);
	REQUIRE(record.bind_destroys == 3);
	REQUIRE(record.scan_destroys == 2);
	record.fail_scan = false;

	// The index still answers.
	REQUIRE(RunIndexSql(fx.conn, query, error_text) == DUCKDB_V2_ERROR_NONE);
	REQUIRE(record.bind_states == 4);
	REQUIRE(record.bind_destroys == 4);
	REQUIRE(record.scan_states == 3);
	REQUIRE(record.scan_destroys == 3);
}

TEST_CASE("V2 index type: a scan above the row limit is abandoned", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	CreateLookupTables(fx, record);
	ExecSQL(fx.conn, "SET index_scan_percentage = 0");
	ExecSQL(fx.conn, "SET index_scan_max_count = 5");
	// The scan produces the ten rows around the key.
	record.superset = true;
	const char *filter = "k = 42";

	REQUIRE(LookupValues(fx.conn, "tbl", filter) == LookupValues(fx.conn, "plain", filter));
	REQUIRE(record.row_limit == 5);
	REQUIRE(record.scanned_rows == 10);
	REQUIRE(record.bind_states == 1);
	REQUIRE(record.bind_destroys == 1);
	REQUIRE(record.scan_states == 1);
	REQUIRE(record.scan_destroys == 1);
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

	// Without a scan state the scan callback finds null; without a count the scan ends.
	record.skip_scan_state = true;
	REQUIRE(LookupValues(fx.conn, "tbl", filter).empty());
	REQUIRE(record.scans_without_state == 1);
	REQUIRE(record.scan_states == 3);
	REQUIRE(record.bind_states == 3);
	REQUIRE(record.bind_destroys == 3);
}

TEST_CASE("V2 index type: scan callbacks come as three", "[capi_v2][index_type]") {
	LookupRecord record;
	EnvFixture fx;
	const char *refusal = "all three or not at all";

	// Only some of them.
	{
		auto type = MakeLookupIndexType(fx, "match_only", record);
		REQUIRE(duckdb_v2_index_type_set_scan_match_callback(type, LookupScanMatch, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_error_info_handle err = nullptr;
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ConsumeIndexTypeError(err).find(refusal) != std::string::npos);

		REQUIRE(duckdb_v2_index_type_set_scan_callback(type, LookupScan, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, &err) == DUCKDB_V2_ERROR_INPUT_INVALID);
		REQUIRE(ConsumeIndexTypeError(err).find(refusal) != std::string::npos);

		// All three register.
		REQUIRE(duckdb_v2_index_type_set_scan_init_callback(type, LookupScanInit, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_NONE);
		duckdb_v2_index_type_destroy(&type);
	}
	// All three, without a create callback.
	{
		auto type = MakeIndexType(fx.factory, "scan_only");
		REQUIRE(duckdb_v2_index_type_set_scan_match_callback(type, LookupScanMatch, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_index_type_set_scan_init_callback(type, LookupScanInit, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_index_type_set_scan_callback(type, LookupScan, nullptr) == DUCKDB_V2_ERROR_NONE);
		REQUIRE(duckdb_v2_instance_register_index_type(fx.instance, type, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
		duckdb_v2_index_type_destroy(&type);
	}
	REQUIRE(duckdb_v2_index_type_set_scan_match_callback(nullptr, LookupScanMatch, nullptr) ==
	        DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_match_get_predicate_count(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_init_info_get_row_limit(nullptr, nullptr, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
	REQUIRE(duckdb_v2_index_scan_info_set_count(nullptr, 0, nullptr) == DUCKDB_V2_ERROR_INPUT_INVALID);
}

} // namespace test_capi_v2
