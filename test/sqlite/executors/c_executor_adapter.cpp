//! The C executor adapter: wraps a duckdb_executor_definition (duckdb_query_executor.h) into the
//! runner's QueryExecutor / ExecutorDatabase / ExecutorConnection and implements the C registration
//! surface over the QueryExecutorRegistry. Built-in executors and C-registered ones hand out the
//! same handle type.

#include "duckdb_query_executor.h"
#include "query_executor.hpp"

#include "duckdb/main/config.hpp"
#include "sqllogic_test_runner.hpp"

#include <cstring>

//! The handle: the registry entry's executor plus, for duckdb_register_executor handles, the name to
//! unregister on release. Allocated by the registration functions, freed by duckdb_unregister_executor.
struct duckdb_executor_handle_t {
	duckdb::QueryExecutor *executor;
	std::string name;
	bool owns_registration;
};

namespace duckdb {

namespace {

//! A deep copy of a client definition: the registration does not borrow the caller's struct.
struct CopiedDefinition {
	duckdb_executor_definition callbacks;
	string name;
	vector<string> session_init_statements;
};

//! Takes a callback error, frees it with duckdb_free and renders a message.
static string ConsumeError(char *error, const string &fallback) {
	if (!error) {
		return fallback;
	}
	string result(error);
	duckdb_free(error);
	return result.empty() ? fallback : result;
}

class CDefinitionConnection : public ExecutorConnection {
public:
	CDefinitionConnection(ExecutorDatabase &database_p, const CopiedDefinition &definition, void *connection)
	    : ExecutorConnection(database_p), definition(definition), connection(connection) {
	}

	~CDefinitionConnection() override {
		definition.callbacks.disconnect(definition.callbacks.state, connection);
	}

	ExecutorOutcome ExecuteStatement(const string &sql) override {
		char *error = nullptr;
		auto code = definition.callbacks.execute_statement(connection, sql.c_str(), sql.size(), &error);
		if (code == DUCKDB_EXECUTOR_SUCCESS) {
			if (error) {
				duckdb_free(error);
			}
			return ExecutorOutcome::Success();
		}
		return ExecutorOutcome::Error(ConsumeError(error, "executor '" + definition.name + "' reported an error"),
		                              code == DUCKDB_EXECUTOR_ERROR_INTERRUPTED);
	}

	bool TryGetResult(ExecutorResultText &out) override {
		if (!definition.callbacks.try_get_result) {
			return false;
		}
		duckdb_executor_result result;
		std::memset(&result, 0, sizeof(result));
		if (!definition.callbacks.try_get_result(connection, &result)) {
			return false;
		}
		CopyResult(result, out);
		if (definition.callbacks.free_result) {
			definition.callbacks.free_result(connection, &result);
		}
		return true;
	}

	void Interrupt() override {
		definition.callbacks.interrupt(connection);
	}

	void ClearInterrupt() override {
		if (definition.callbacks.clear_interrupt) {
			definition.callbacks.clear_interrupt(connection);
			return;
		}
		auto engine_con = TryGetEngineConnection();
		if (engine_con && engine_con->context->IsInterrupted()) {
			engine_con->context->ClearInterrupt();
		}
	}

	bool CanRestartDatabase(const string &sql) override {
		if (definition.callbacks.can_restart) {
			return definition.callbacks.can_restart(connection, sql.c_str(), sql.size());
		}
		// an executor that exposes its engine connection gets the engine's restart check for free
		auto engine_con = TryGetEngineConnection();
		if (engine_con) {
			return EngineConnectionCanRestart(*engine_con, sql);
		}
		return false;
	}

	optional_ptr<Connection> TryGetEngineConnection() override {
		if (!definition.callbacks.try_get_engine_connection) {
			return nullptr;
		}
		auto engine_connection = definition.callbacks.try_get_engine_connection(connection);
		if (!engine_connection) {
			return nullptr;
		}
		// a duckdb_connection of the host's own libduckdb is the engine's Connection
		return reinterpret_cast<Connection *>(engine_connection);
	}

private:
	void CopyResult(const duckdb_executor_result &result, ExecutorResultText &out) {
		if (result.render_error) {
			out.render_error = result.render_error;
			return;
		}
		out.column_count = result.column_count;
		out.row_count = result.row_count;
		for (uint64_t c = 0; c < result.column_count; c++) {
			auto name = result.names ? result.names[c] : nullptr;
			out.names.push_back(name ? name : "");
		}
		if (result.type_names) {
			// the types feed only the comparison's numeric-tolerance fallback: a type the parser does
			// not accept (or a missing array) degrades the comparison to text, it never fails anything
			try {
				vector<LogicalType> types;
				for (uint64_t c = 0; c < result.column_count; c++) {
					if (!result.type_names[c]) {
						throw std::runtime_error("missing type name");
					}
					types.push_back(DBConfig::ParseLogicalType(result.type_names[c]));
				}
				out.types = std::move(types);
			} catch (std::exception &) {
				out.types.clear();
			}
		}
		auto value_count = result.column_count * result.row_count;
		out.values.reserve(value_count);
		for (uint64_t index = 0; index < value_count; index++) {
			auto value = result.values ? result.values[index] : nullptr;
			out.values.push_back(value ? value : "NULL");
		}
	}

	const CopiedDefinition &definition;
	void *connection;
};

class CDefinitionDatabase : public ExecutorDatabase {
public:
	CDefinitionDatabase(const CopiedDefinition &definition, void *database)
	    : definition(definition), database(database) {
		ProbeEngineDatabase();
	}

	~CDefinitionDatabase() override {
		engine_db.reset();
		definition.callbacks.close_database(definition.callbacks.state, database);
	}

	unique_ptr<ExecutorConnection> Connect() override {
		void *connection = nullptr;
		char *error = nullptr;
		if (definition.callbacks.connect(definition.callbacks.state, database, &connection, &error) !=
		    DUCKDB_EXECUTOR_SUCCESS) {
			throw std::runtime_error(ConsumeError(error, "executor '" + definition.name + "' failed to connect"));
		}
		return make_uniq<CDefinitionConnection>(*this, definition, connection);
	}

	optional_ptr<DuckDB> TryGetEngineDatabase() override {
		return engine_db.get();
	}

private:
	//! The engine database behind an in-process executor, reached through a probe connection: the
	//! runner's harness setup (static test extensions, temp directory) must apply to it.
	void ProbeEngineDatabase() {
		if (!definition.callbacks.try_get_engine_connection) {
			return;
		}
		void *probe = nullptr;
		char *error = nullptr;
		if (definition.callbacks.connect(definition.callbacks.state, database, &probe, &error) !=
		    DUCKDB_EXECUTOR_SUCCESS) {
			if (error) {
				duckdb_free(error);
			}
			return;
		}
		auto engine_connection = definition.callbacks.try_get_engine_connection(probe);
		if (engine_connection) {
			auto &conn = *reinterpret_cast<Connection *>(engine_connection);
			engine_db = make_uniq<DuckDB>(*conn.context->db);
		}
		definition.callbacks.disconnect(definition.callbacks.state, probe);
	}

	const CopiedDefinition &definition;
	void *database;
	unique_ptr<DuckDB> engine_db;
};

class CDefinitionExecutor : public QueryExecutor {
public:
	explicit CDefinitionExecutor(CopiedDefinition definition_p) : definition(std::move(definition_p)) {
	}

	string Name() const override {
		return definition.name;
	}

	bool ResultsAreChecked() const override {
		return definition.callbacks.results_are_checked;
	}

	unique_ptr<ExecutorDatabase> OpenDatabase(SQLLogicTestRunner &runner, const string &path) override {
		vector<string> option_names;
		vector<string> option_values;
		CollectOpenOptions(runner, option_names, option_values);
		vector<const char *> name_pointers;
		vector<const char *> value_pointers;
		for (idx_t index = 0; index < option_names.size(); index++) {
			name_pointers.push_back(option_names[index].c_str());
			value_pointers.push_back(option_values[index].c_str());
		}

		duckdb_executor_open_config config;
		std::memset(&config, 0, sizeof(config));
		config.struct_size = sizeof(config);
		config.path = path.c_str();
		config.option_count = option_names.size();
		config.option_names = name_pointers.data();
		config.option_values = value_pointers.data();
		config.original_sqlite_test = runner.original_sqlite_test;

		void *database = nullptr;
		char *error = nullptr;
		if (definition.callbacks.open_database(definition.callbacks.state, &config, &database, &error) !=
		    DUCKDB_EXECUTOR_SUCCESS) {
			throw std::runtime_error(
			    ConsumeError(error, "executor '" + definition.name + "' failed to open the database"));
		}
		return make_uniq<CDefinitionDatabase>(definition, database);
	}

	vector<string> SessionInitStatements() const override {
		return definition.session_init_statements;
	}

private:
	//! The DBConfig options the test run requests, as (name, value) text. Every explicitly set option
	//! of the runner's config crosses the boundary; the typed checkpoint threshold is passed along
	//! because the test harness assigns it directly rather than through a named set.
	static void CollectOpenOptions(SQLLogicTestRunner &runner, vector<string> &names, vector<string> &values) {
		auto &config = *runner.config;
		for (idx_t index = 0; index < DBConfig::GetOptionCount(); index++) {
			auto option = DBConfig::GetOptionByIndex(index);
			if (!option || !option->setting_idx.IsValid()) {
				continue;
			}
			auto setting_index = option->setting_idx.GetIndex();
			if (!config.user_settings.IsSet(setting_index)) {
				continue;
			}
			Value value;
			if (!config.user_settings.TryGetSetting(setting_index, value) || value.IsNull()) {
				continue;
			}
			names.push_back(option->name);
			values.push_back(value.ToString());
		}
		names.push_back("checkpoint_threshold");
		values.push_back(to_string(config.options.checkpoint_wal_size) + " bytes");
	}

	CopiedDefinition definition;
};

//! Validates and deep-copies a client definition, honoring its struct_size.
static unique_ptr<CopiedDefinition> CopyDefinition(const duckdb_executor_definition &input, string &error) {
	if (input.struct_size == 0) {
		error = "duckdb_executor_definition::struct_size must be set to sizeof(duckdb_executor_definition)";
		return nullptr;
	}
	auto result = make_uniq<CopiedDefinition>();
	std::memset(&result->callbacks, 0, sizeof(result->callbacks));
	std::memcpy(&result->callbacks, &input, MinValue<uint64_t>(input.struct_size, sizeof(result->callbacks)));
	result->callbacks.struct_size = sizeof(result->callbacks);

	auto &def = result->callbacks;
	if (!def.name || !def.name[0]) {
		error = "an executor definition requires a name";
		return nullptr;
	}
	result->name = def.name;
	if (!def.open_database || !def.close_database || !def.connect || !def.disconnect || !def.execute_statement ||
	    !def.interrupt) {
		error = "an executor definition requires open_database, close_database, connect, disconnect, "
		        "execute_statement and interrupt";
		return nullptr;
	}
	if (def.results_are_checked && (!def.try_get_result || !def.free_result)) {
		error = "a results_are_checked executor requires try_get_result and free_result";
		return nullptr;
	}
	for (uint64_t index = 0; index < def.session_init_count; index++) {
		if (!def.session_init_statements || !def.session_init_statements[index]) {
			error = "session_init_statements must hold session_init_count non-NULL statements";
			return nullptr;
		}
		result->session_init_statements.emplace_back(def.session_init_statements[index]);
	}
	// the copied statements are reached through the vector, never through the caller's array
	def.session_init_statements = nullptr;
	return result;
}

static char *AllocateError(const string &message) {
	auto result = reinterpret_cast<char *>(duckdb_malloc(message.size() + 1));
	if (result) {
		std::memcpy(result, message.c_str(), message.size() + 1);
	}
	return result;
}

} // namespace

QueryExecutor &GetQueryExecutorFromHandle(duckdb_executor_handle_t &handle) {
	return *handle.executor;
}

} // namespace duckdb

//===--------------------------------------------------------------------===//
// The C registration surface
//===--------------------------------------------------------------------===//

extern "C" {

duckdb_executor_handle duckdb_register_executor(const duckdb_executor_definition *definition, char **out_error) {
	using namespace duckdb;
	if (out_error) {
		*out_error = nullptr;
	}
	if (!definition) {
		if (out_error) {
			*out_error = AllocateError("duckdb_register_executor requires a definition");
		}
		return nullptr;
	}
	string error;
	auto copied = CopyDefinition(*definition, error);
	if (!copied) {
		if (out_error) {
			*out_error = AllocateError(error);
		}
		return nullptr;
	}
	auto name = copied->name;
	auto executor = make_uniq<CDefinitionExecutor>(std::move(*copied));
	auto executor_pointer = executor.get();
	try {
		QueryExecutorRegistry::Instance().Register(std::move(executor));
	} catch (std::exception &ex) {
		if (out_error) {
			*out_error = AllocateError(ex.what());
		}
		return nullptr;
	}
	return new duckdb_executor_handle_t {executor_pointer, name, true};
}

duckdb_executor_handle duckdb_lookup_executor(const char *name) {
	using namespace duckdb;
	if (!name) {
		return nullptr;
	}
	auto executor = QueryExecutorRegistry::Instance().TryGet(name);
	if (!executor) {
		return nullptr;
	}
	return new duckdb_executor_handle_t {executor.get(), name, false};
}

void duckdb_unregister_executor(duckdb_executor_handle handle) {
	using namespace duckdb;
	if (!handle) {
		return;
	}
	if (handle->owns_registration) {
		QueryExecutorRegistry::Instance().Remove(handle->name);
	}
	delete handle;
}

const char *duckdb_executor_name(duckdb_executor_handle handle) {
	if (!handle) {
		return nullptr;
	}
	return handle->name.c_str();
}

} // extern "C"
