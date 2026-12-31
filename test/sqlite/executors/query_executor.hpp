//===----------------------------------------------------------------------===//
//                         DuckDB
//
// executors/query_executor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/no_destructor.hpp"

//! The C registration interface's executor handle (duckdb_query_executor.h).
struct duckdb_executor_handle_t;

namespace duckdb {

class SQLLogicTestRunner;
class ExecutorDatabase;
class ExecutorConnection;

//! The outcome of executing one sqllogic statement through an executor path.
struct ExecutorOutcome {
	bool ok = true;
	//! The full rendered error message ("<Type> Error: ...") when !ok.
	string error_message;
	//! The failure is a query interrupt: the watchdog uses this to tell a timeout from a genuine error.
	bool interrupted = false;

	static ExecutorOutcome Success() {
		return ExecutorOutcome();
	}
	static ExecutorOutcome Error(string message, bool interrupted = false) {
		ExecutorOutcome result;
		result.ok = false;
		result.error_message = std::move(message);
		result.interrupted = interrupted;
		return result;
	}
};

//! The rows of the last executed statement, rendered as text by the executor itself. The value-to-string
//! conversion is part of what the corpus checks on a client path, so it belongs to the executor.
struct ExecutorResultText {
	idx_t column_count = 0;
	idx_t row_count = 0;
	vector<string> names;
	//! The result's logical types, when the path can provide them. Used only for the comparison's
	//! numeric-tolerance fallback; empty means unavailable and the comparison degrades to text.
	vector<LogicalType> types;
	//! Row-major values, one string per value; NULL renders as "NULL".
	vector<string> values;
	//! Rendering the rows to text failed (e.g. a throwing cast): the message, to fail the comparison
	//! with instead of escaping the executor as an exception. Empty means the rows are usable.
	string render_error;
};

//! One connection through an executor path. Created by ExecutorDatabase::Connect; the runner's named
//! connections, concurrentloop workers and the main connection are all instances of this.
class ExecutorConnection {
public:
	explicit ExecutorConnection(ExecutorDatabase &database) : database(database) {
	}
	virtual ~ExecutorConnection() = default;

	//! Executes `sql` (which may contain several statements) through the path and drains any results
	//! fully. Whether chunks are fetched, stepped, streamed as Arrow or materialized - and whether
	//! anything is stored for TryGetResult - is executor policy.
	virtual ExecutorOutcome ExecuteStatement(const string &sql) = 0;
	//! The rows of the last ExecuteStatement as text; only when the executor checks results.
	virtual bool TryGetResult(ExecutorResultText &out) {
		return false;
	}
	//! The runner is done with the last statement's result (rendered and checked): an executor that
	//! retained it for TryGetResult releases it here, so a result never outlives its statement's check.
	virtual void ReleaseResult() {
	}
	//! Interrupts the running statement (the watchdog calls this from another thread).
	virtual void Interrupt() = 0;
	//! Clears a pending interrupt that raced a successful completion, so it cannot abort the next
	//! statement. Called once after every watchdog-guarded statement whose watchdog fired.
	virtual void ClearInterrupt() {
	}

	//! Transaction statements the runner itself issues (restart bookkeeping).
	virtual void BeginTransaction() {
		ExecuteStatement("BEGIN TRANSACTION");
	}
	virtual void Commit() {
		ExecuteStatement("COMMIT");
	}
	virtual void Rollback() {
		ExecuteStatement("ROLLBACK");
	}

	//! Whether the database can be restarted before running `sql` (no open transaction, prepared
	//! statements, temporary objects or extra attached databases, and `sql` parses). Restarting is an
	//! optional capability: the default declines and the runner skips the reload.
	virtual bool CanRestartDatabase(const string &sql) {
		return false;
	}

	//! The engine connection behind this path, when it runs in process. The runner uses it only for
	//! harness utilities (casting comparison values, reading SET VARIABLE values); a path that cannot
	//! provide one degrades those utilities, it never changes what is executed.
	virtual optional_ptr<Connection> TryGetEngineConnection() {
		return nullptr;
	}

	ExecutorDatabase &database;
};

//! One open database through an executor path.
class ExecutorDatabase {
public:
	virtual ~ExecutorDatabase() = default;

	virtual unique_ptr<ExecutorConnection> Connect() = 0;
	//! The engine database behind this path, when it runs in process. Used for harness setup
	//! (static test extensions, temp directory, linked-extension loading); nullptr degrades those.
	virtual optional_ptr<DuckDB> TryGetEngineDatabase() {
		return nullptr;
	}
};

//! An executor: one way of driving statements through the engine, mirroring how a class of clients
//! consumes DuckDB. Stateless; OpenDatabase creates the per-test state.
class QueryExecutor {
public:
	virtual ~QueryExecutor() = default;

	virtual string Name() const = 0;
	//! Whether query-block rows are compared. When false, the runner executes the query, asserts
	//! success and skips the row comparison (the full drain still exercises the path).
	virtual bool ResultsAreChecked() const = 0;
	//! Opens the database under test. `runner` carries the configuration (DBConfig, dbpath,
	//! original_sqlite_test) the opened database must honor.
	virtual unique_ptr<ExecutorDatabase> OpenDatabase(SQLLogicTestRunner &runner, const string &path) = 0;
	//! Restarts the database under test in place (the sqllogic `restart` command and forced reloads).
	//! The default closes and reopens through the runner; the C++ executor preserves session state
	//! the way the runner historically did.
	virtual void RestartDatabase(SQLLogicTestRunner &runner, bool load_extensions);
	//! Session SET statements this executor needs on every new connection.
	virtual vector<string> SessionInitStatements() const {
		return {};
	}
};

//! The executor registry: the baked-in executors plus any runtime-registered ones (the C registration
//! interface, duckdb_query_executor.h), all behind the same name lookup.
class QueryExecutorRegistry {
public:
	static QueryExecutorRegistry &Instance();

	//! Registers an executor under its name; refuses duplicates.
	void Register(unique_ptr<QueryExecutor> executor);
	//! The executor registered under `name`, or nullptr.
	optional_ptr<QueryExecutor> TryGet(const string &name);
	//! Removes the executor registered under `name`; it must not be running tests. Returns whether an
	//! entry was removed.
	bool Remove(const string &name);
	//! All registered names, for error messages.
	vector<string> Names();

private:
	mutex lock;
	vector<unique_ptr<QueryExecutor>> executors;
};

//! The executor behind a C registration handle. Defined with the C executor adapter.
QueryExecutor &GetQueryExecutorFromHandle(duckdb_executor_handle_t &handle);

//! The executor selected by the test configuration (the "executor" config key). Fails the test run
//! with the known names when the name is not registered.
QueryExecutor &GetSelectedQueryExecutor();

//! Whether the engine database behind `conn` can be restarted before running `sql`; shared by the
//! in-process executors. Defined with the C++ executor.
bool EngineConnectionCanRestart(Connection &conn, const string &sql);

} // namespace duckdb
