//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/adbc/wrappers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#ifndef DUCKDB_V2_API_ALLOW_UNSTABLE
#define DUCKDB_V2_API_ALLOW_UNSTABLE 1
#endif
#include "duckdb_v2.h"

#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace duckdb_adbc {
struct DuckDBAdbcStreamWrapper;
struct DuckDBAdbcStatementWrapper;
} // namespace duckdb_adbc

namespace duckdb {

struct DuckDBAdbcConnectionWrapper {
	duckdb_v2_connection_handle connection = nullptr;
	std::unordered_map<std::string, std::string> options;
	//! A cancel and a max_execution_time timeout raise the same exception type, and errors_as_json rewrites the
	//! message that would tell them apart. Cleared when a statement starts executing
	std::atomic<bool> cancel_requested {false};

	//! The transaction state of the connection, kept up to date by the callbacks the driver registers on it, so that
	//! it also follows a BEGIN, COMMIT or ROLLBACK that is run as a statement. Whether a transaction is open:
	std::atomic<bool> transaction_active {false};
	//! Whether the connection commits each statement on its own. A statement that leaves a transaction open behind it
	//! has turned that off, so this is what the last statement left, also while the next one is still running.
	std::atomic<bool> auto_commit {true};
	//! Set when a transaction is rolled back. Cleared before a COMMIT, which the engine turns into a rollback when an
	//! earlier error invalidated the transaction.
	std::atomic<bool> transaction_rolled_back {false};
	//! The last error of a statement in the open transaction, which is what invalidated it if it is invalidated
	std::mutex transaction_error_mutex;
	std::string transaction_error;
	//! What the driver wants done with the context of the connection by the statement it runs next, if anything
	std::atomic<void *> context_task {nullptr};

	//! Register a stream wrapper so it can be materialized if another query runs on this connection.
	void RegisterStream(duckdb_adbc::DuckDBAdbcStreamWrapper *stream);
	//! Unregister a stream wrapper.
	void UnregisterStream(duckdb_adbc::DuckDBAdbcStreamWrapper *stream);
	//! Materialize all active streams, fetching remaining data into memory.
	void MaterializeStreams();
	//! Ends every open stream on this connection, which then reports `reason` once its materialized arrays are read
	void CloseStreams(const char *reason);
	//! Detach all streams from this connection and clear the list (called on connection release).
	void DetachAndClearStreams();

	//! Numbers the executions on this connection. DuckDB runs one query per connection at a time, so the connection
	//! has a single query progress; `running_execution` says which execution it belongs to, 0 when none is running.
	//! A statement reads that progress only for its own execution, so one that has finished keeps reporting its own
	//! completion rather than the progress of whatever ran next. These are atomics because ADBC requires
	//! AdbcStatementGetOptionDouble to be thread-safe, and it is read while another thread executes.
	std::atomic<uint64_t> execution_counter {0};
	std::atomic<uint64_t> running_execution {0};

	//! Take the connection's query progress for a new execution, and return that execution's number (never 0).
	uint64_t BeginExecution() {
		auto execution = ++execution_counter;
		running_execution = execution;
		return execution;
	}
	//! Whether `execution` is the one running on this connection.
	bool IsRunning(uint64_t execution) const {
		return execution != 0 && running_execution == execution;
	}
	//! End `execution`, and record on the statement that ran it whether it completed. Does nothing once the execution
	//! has ended, so the first ending wins and a later execution keeps the progress. `statement` is null for a query
	//! that no statement owns, and is only used while the registry below still holds it.
	void FinishExecution(duckdb_adbc::DuckDBAdbcStatementWrapper *statement, uint64_t execution, bool completed);

	//! The statements created on this connection. A result stream reaches the statement that produced it through this
	//! registry rather than by following a pointer, because a stream can outlive its statement.
	void RegisterStatement(duckdb_adbc::DuckDBAdbcStatementWrapper *statement);
	void UnregisterStatement(duckdb_adbc::DuckDBAdbcStatementWrapper *statement);
	//! Tell the statements that this connection is gone, so they stop reading its query progress.
	void DetachAndClearStatements();

private:
	std::mutex stream_mutex;
	std::vector<duckdb_adbc::DuckDBAdbcStreamWrapper *> active_streams;
	std::mutex statement_mutex;
	std::vector<duckdb_adbc::DuckDBAdbcStatementWrapper *> statements;
};
} // namespace duckdb
