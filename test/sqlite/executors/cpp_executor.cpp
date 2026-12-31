//! The C++ API executors: the blocking path the runner always used (cpp_blocking) and the
//! submit + stream drain path (cpp_submit_stream, the DUCKDB_ALTERNATIVE_VERIFY behaviour).

#include "query_executor.hpp"

#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/result_format.hpp"
#include "sqllogic_test_runner.hpp"

namespace duckdb {

namespace {

//! Drain a submitted query through the non-blocking consumer API, so the submit-stream executor
//! exercises the stream end to end. A statement that expands into several has no metadata before its result
//! statement is bound, so the metadata is read only once a row or the end of the stream arrived
static unique_ptr<QueryResult> DrainStream(unique_ptr<QueryResult> handle) {
	auto client_properties = handle->client_properties;
	QueryResultStream<> stream(std::move(handle));
	unique_ptr<ColumnDataCollection> collection;
	ColumnDataAppendState append_state;
	auto start_collection = [&]() {
		collection = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), stream.GetTypes());
		collection->InitializeAppend(append_state);
	};
	while (true) {
		unique_ptr<DataChunk> chunk;
		auto state = stream.TryFetch(chunk);
		if (state == QueryResultState::READY) {
			if (!collection) {
				start_collection();
			}
			collection->Append(append_state, *chunk);
			continue;
		}
		if (IsTerminal(state)) {
			break;
		}
		if (stream.ExecuteTask() == QueryResultState::BLOCKED) {
			stream.WaitForTask();
		}
	}
	if (stream.HasError()) {
		return make_uniq<QueryResult>(stream.GetErrorObject());
	}
	if (!collection) {
		start_collection();
	}
	return make_uniq<QueryResult>(stream.GetStatementType(), stream.GetStatementProperties(), stream.GetNames(),
	                              std::move(collection), client_properties);
}

//! Whether the database can safely be restarted: no prepared statements, open transactions, temporary
//! objects or extra attached databases on any connection.
static bool CanRestartImpl(Connection &conn) {
	auto &connection_manager = conn.context->db->GetConnectionManager();
	auto &db_manager = DatabaseManager::Get(*conn.context->db);
	auto &connection_list = connection_manager.GetConnectionListReference();

	// do we have any databases attached (aside from the main database)?
	auto databases = db_manager.GetDatabases();
	idx_t database_count = 0;
	for (auto &db_ref : databases) {
		auto &db = *db_ref;
		if (db.IsSystem()) {
			continue;
		}
		database_count++;
	}
	if (database_count > 1) {
		return false;
	}
	for (auto &conn_ref : connection_list) {
		auto &conn = conn_ref.first.get();
		// do we have any prepared statements?
		if (!conn.client_data->prepared_statements.Empty()) {
			return false;
		}
		// we are currently inside a transaction?
		if (conn.transaction.HasActiveTransaction()) {
			return false;
		}
		// do we have any temporary objects?
		auto &temp = conn.client_data->temporary_objects;
		auto &temp_catalog = temp->GetCatalog().Cast<DuckCatalog>();
		vector<reference<DuckSchemaEntry>> schemas;
		temp_catalog.ScanSchemas(VisibilityBound::AllCommitted(),
		                         [&](DuckSchemaEntry &schema) { schemas.push_back(schema); });
		if (schemas.size() != 1) {
			return false;
		}
		auto &temp_schema = schemas[0].get();
		vector<CatalogType> catalog_types {CatalogType::TABLE_ENTRY,      CatalogType::VIEW_ENTRY,
		                                   CatalogType::INDEX_ENTRY,      CatalogType::SEQUENCE_ENTRY,
		                                   CatalogType::TYPE_ENTRY,       CatalogType::MACRO_ENTRY,
		                                   CatalogType::TABLE_MACRO_ENTRY};
		bool found_temp_object = false;
		for (auto &catalog_type : catalog_types) {
			temp_schema.Scan(catalog_type, VisibilityBound::AllCommitted(), [&](CatalogEntry &entry) {
				if (entry.internal) {
					return;
				}
				found_temp_object = true;
			});
			if (found_temp_object) {
				return false;
			}
		}
	}
	return true;
}

class CppExecutorDatabase;

class CppExecutorConnection : public ExecutorConnection {
public:
	CppExecutorConnection(ExecutorDatabase &database_p, SQLLogicTestRunner &runner, unique_ptr<Connection> connection)
	    : ExecutorConnection(database_p), runner(runner), connection(std::move(connection)) {
	}

	ExecutorOutcome ExecuteStatement(const string &sql) override {
		// a result the runner did not release (a path without a result check) must not stay alive
		// while the next statement runs
		last_result.reset();
		QueryParameters parameters;
		parameters.format = ChunkFormat::BufferManaged();
		try {
			last_result = Run(sql, parameters);
		} catch (std::exception &ex) {
			last_result = make_uniq<QueryResult>(ErrorData(ex));
		}
		if (last_result->HasError()) {
			return ExecutorOutcome::Error(last_result->GetError(),
			                              last_result->GetErrorObject().Type() == ExceptionType::INTERRUPT);
		}
		return ExecutorOutcome::Success();
	}

	bool TryGetResult(ExecutorResultText &out) override {
		if (!last_result || last_result->HasError()) {
			return false;
		}
		auto &result = *last_result;
		out.row_count = result.RowCount();
		out.column_count = result.ColumnCount();
		for (auto &name : result.GetNames()) {
			out.names.push_back(name.GetIdentifierName());
		}
		out.types = result.GetTypes();
		out.values.resize(out.row_count * out.column_count);
		auto rows = result.Collection().GetRows();
		try {
			for (idx_t r = 0; r < out.row_count; r++) {
				for (idx_t c = 0; c < out.column_count; c++) {
					out.values[r * out.column_count + c] = ConvertValue(rows.GetValue(c, r), out.types[c]);
				}
			}
		} catch (std::exception &ex) {
			// a throwing render (Value::CastAs) fails the comparison with the message instead of escaping
			ErrorData error(ex);
			out.values.clear();
			out.render_error = error.Message();
		}
		return true;
	}

	void ReleaseResult() override {
		last_result.reset();
	}

	void Interrupt() override {
		connection->Interrupt();
	}

	void ClearInterrupt() override {
		if (connection->context->IsInterrupted()) {
			// The interrupt may have raced with a successful query completion. Clear the flag so it cannot
			// spuriously abort the next statement. The IsInterrupted check keeps an INTERRUPTS_SUPPRESSED
			// state intact, and if the query was aborted the engine already cleared the flag.
			connection->context->ClearInterrupt();
		}
	}

	void BeginTransaction() override {
		connection->BeginTransaction();
	}
	void Commit() override {
		connection->Commit();
	}
	void Rollback() override {
		connection->Rollback();
	}

	bool CanRestartDatabase(const string &sql) override {
		return EngineConnectionCanRestart(*connection, sql);
	}

	optional_ptr<Connection> TryGetEngineConnection() override {
		return connection.get();
	}

protected:
	//! The execution seam the submit-stream executor overrides.
	virtual unique_ptr<QueryResult> Run(const string &sql, QueryParameters &parameters) {
		return connection->context->Query(sql, parameters);
	}

	//! One value as sqllogictest text, matching the historic DuckDBConvertResult rendering.
	string ConvertValue(Value value, const LogicalType &sql_type) {
		if (value.IsNull()) {
			return "NULL";
		}
		auto &context = *connection->context;
		if (runner.original_sqlite_test) {
			// sqlite test hashes want us to convert floating point numbers to integers
			switch (sql_type.id()) {
			case LogicalTypeId::DECIMAL:
			case LogicalTypeId::FLOAT:
			case LogicalTypeId::DOUBLE:
				return value.CastAs(context, LogicalType::BIGINT).ToString();
			default:
				break;
			}
		}
		switch (sql_type.id()) {
		case LogicalTypeId::BOOLEAN:
			return BooleanValue::Get(value) ? "1" : "0";
		default: {
			string str = value.CastAs(context, LogicalType::VARCHAR).ToString();
			if (str.empty()) {
				return "(empty)";
			}
			return StringUtil::Replace(str, string("\0", 1), "\\0");
		}
		}
	}

	SQLLogicTestRunner &runner;
	unique_ptr<Connection> connection;
	unique_ptr<QueryResult> last_result;
};

//! The submit + stream drain connection: counts the statements, submits single statements as text and
//! drains them through the non-blocking consumer API; everything else takes the blocking path.
class CppSubmitStreamConnection : public CppExecutorConnection {
public:
	using CppExecutorConnection::CppExecutorConnection;

protected:
	unique_ptr<QueryResult> Run(const string &sql, QueryParameters &parameters) override {
		auto ccontext = connection->context;
		// A submission takes a single statement, and only the engine's own parse is profiled, so the
		// text is counted here and submitted as text. A parse failure takes the blocking path, which
		// reports it with its location and type, and runs text that only parses after a LOAD
		idx_t statement_count = 0;
		try {
			statement_count = connection->ExtractStatements(sql, false).size();
		} catch (std::exception &) {
		}
		if (statement_count != 1) {
			return ccontext->Query(sql, parameters);
		}
		auto handle = ccontext->Submit(sql, parameters);
		if (handle->HasError()) {
			return handle;
		}
		if (handle->MetadataAvailable() &&
		    handle->GetStatementProperties().return_type != StatementReturnType::QUERY_RESULT) {
			handle->Complete();
			return handle;
		}
		return DrainStream(std::move(handle));
	}
};

class CppExecutorDatabase : public ExecutorDatabase {
public:
	CppExecutorDatabase(SQLLogicTestRunner &runner, unique_ptr<DuckDB> db, bool submit_stream)
	    : runner(runner), db(std::move(db)), submit_stream(submit_stream) {
	}

	unique_ptr<ExecutorConnection> Connect() override {
		auto connection = make_uniq<Connection>(*db);
		if (submit_stream) {
			return make_uniq<CppSubmitStreamConnection>(*this, runner, std::move(connection));
		}
		return make_uniq<CppExecutorConnection>(*this, runner, std::move(connection));
	}

	optional_ptr<DuckDB> TryGetEngineDatabase() override {
		return db.get();
	}

private:
	SQLLogicTestRunner &runner;
	unique_ptr<DuckDB> db;
	bool submit_stream;
};

class CppExecutor : public QueryExecutor {
public:
	explicit CppExecutor(bool submit_stream) : submit_stream(submit_stream) {
	}

	string Name() const override {
		return submit_stream ? "cpp_submit_stream" : "cpp_blocking";
	}

	bool ResultsAreChecked() const override {
		return true;
	}

	unique_ptr<ExecutorDatabase> OpenDatabase(SQLLogicTestRunner &runner, const string &path) override {
		auto db = make_uniq<DuckDB>(path, runner.config.get());
		return make_uniq<CppExecutorDatabase>(runner, std::move(db), submit_stream);
	}

	vector<string> SessionInitStatements() const override {
		if (submit_stream) {
			// the streamed PIVOT shape differs; the historic alternative-verify sessions pinned it off
			return {"SET pivot_filter_threshold=0"};
		}
		return {};
	}

private:
	bool submit_stream;
};

} // namespace

//! Restart preserving the session state (settings, search path, query log), the way the runner
//! historically did; shared by every executor whose engine runs in process.
void RestartEngineDatabasePreservingSession(SQLLogicTestRunner &runner, bool load_extensions) {
	auto engine_db = runner.db->TryGetEngineDatabase();
	auto engine_con = runner.con->TryGetEngineConnection();
	D_ASSERT(engine_db && engine_con);
	runner.config->options = engine_db->instance->config.options;
	runner.config->user_settings = engine_db->instance->config.user_settings;
	auto client_config = ClientConfig::GetConfig(*engine_con->context);
	auto catalog_search_paths = engine_con->context->client_data->catalog_search_path->GetSetPaths();
	string low_query_writer_path;
	if (engine_con->context->client_data->log_query_writer) {
		low_query_writer_path = engine_con->context->client_data->log_query_writer->path;
	}

	runner.LoadDatabase(runner.dbpath, load_extensions);

	engine_con = runner.con->TryGetEngineConnection();
	ClientConfig::GetConfig(*engine_con->context) = client_config;

	runner.con->BeginTransaction();
	engine_con->context->client_data->catalog_search_path->Set(catalog_search_paths, CatalogSetPathType::SET_SCHEMAS);
	runner.con->Commit();
	if (!low_query_writer_path.empty()) {
		engine_con->context->client_data->log_query_writer =
		    make_uniq<BufferedFileWriter>(FileSystem::GetFileSystem(*engine_con->context),
		                                  engine_con->context->GetContext(), low_query_writer_path, 1 << 1 | 1 << 5);
	}
}

bool EngineConnectionCanRestart(Connection &conn, const string &sql) {
	try {
		conn.ExtractStatements(sql, false);
	} catch (...) {
		// text that does not parse takes the normal path, which reports the error with its location
		return false;
	}
	return CanRestartImpl(conn);
}

void RegisterBuiltinQueryExecutors(QueryExecutorRegistry &registry) {
	registry.Register(make_uniq<CppExecutor>(false));
#ifdef DUCKDB_ALTERNATIVE_VERIFY
	// the alternative-verify execution path: reachable only in DUCKDB_ALTERNATIVE_VERIFY builds,
	// where it is the default executor, exactly as the path was selected before
	registry.Register(make_uniq<CppExecutor>(true));
#endif
}

} // namespace duckdb
