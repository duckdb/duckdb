//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/active_query_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/result_lifetime.hpp"
#include "duckdb/common/progress_bar/progress_bar.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_parameters.hpp"
#include "duckdb/planner/statement_preprocessor.hpp"
#include "duckdb/storage/block_allocator/query_activity.hpp"

namespace duckdb {
class BaseQueryResult;
class CopyOutputLifecycle;
class QueryResult;

enum class QueryEnd : uint8_t { SUCCESS, ERROR, ABANDONED };

//! Keeps file records through executor teardown and the final outcome of the user statement.
struct QueryCopyOutputs {
	~QueryCopyOutputs();
	void Finish(QueryEnd outcome) noexcept;

	vector<shared_ptr<CopyOutputLifecycle>> writes;
	optional_ptr<CopyOutputLifecycle> standalone;
};

//! The user statement a connection runs, from its submission until a call ends it. A statement that expands into
//! several runs them one after another, each with its own executor, as one query
struct ActiveQueryContext {
public:
	ActiveQueryContext(PreprocessedStatement statements_p, BlockAllocator &allocator)
	    : allocator_activity(allocator), statements(std::move(statements_p.statements)) {
	}

	//! Declared first so query-owned allocations are released before activity ends.
	BlockAllocatorQueryActivity allocator_activity;
	//! The text of the statement that is running
	string query;
	//! Prepared statement data of the statement that is running
	shared_ptr<PreparedStatementData> prepared;
	//! The executor of the statement that is running
	unique_ptr<Executor> executor;
	//! The progress bar of the statement that is running
	unique_ptr<ProgressBar> progress_bar;
	//! Whether a collector built the open result, which has no way to end the query
	bool collector_built_result = false;
	//! The format every statement of the query is submitted in; null is the chunk format
	shared_ptr<ResultFormat> format;
	//! The consumer's retention decision, applied to the result statement's buffer when it is created
	ResultLifetime retention = ResultLifetime::UNDECIDED;
	//! Whether the statement whose rows the result carries has started
	bool result_statement_started = false;
	//! The handle of a statement that expands into several, which the statement producing the result fills in
	optional_ptr<QueryResult> handle;
	//! Whether the statements run inside the submission, where a result collector may build its own result object
	bool inside_submission = false;
	//! Whether the statement runs on the CONNECT-ed database, outside the local transaction
	bool outside_local_transaction = false;
	//! Whether the registered states saw the begin of the running statement and not yet its end
	bool statement_began = false;
	//! The writes of the statement that is running, which stay in the transaction when the statement fails
	atomic<idx_t> writes {0};
	//! COPY sinks can initialize on different workers.
	mutex copy_output_lock;
	unique_ptr<QueryCopyOutputs> copy_outputs;

public:
	void SetOpenResult(BaseQueryResult &result) {
		open_result = &result;
	}
	bool IsOpenResult(BaseQueryResult &result) {
		return open_result == &result;
	}
	bool HasOpenResult() const {
		return open_result != nullptr;
	}
	//! Whether the user's statement expanded into several
	bool ExpandsIntoSeveral() const {
		// Started statements stay in the list, moved out
		return statements.size() > 1;
	}
	bool HasNextStatement() const {
		return next_statement < statements.size();
	}
	unique_ptr<SQLStatement> TakeNextStatement() {
		D_ASSERT(HasNextStatement());
		return std::move(statements[next_statement++]);
	}
	//! Records the databases a statement of the query read and modified
	void RecordDatabases(const StatementProperties &properties) {
		MergeDatabases(properties, databases);
	}
	//! Whether a statement of the query that started modifies a database
	bool Wrote() const {
		return !databases.IsReadOnly();
	}
	//! The properties of the statement that produces the result, describing the databases of the whole query
	StatementProperties QueryProperties(StatementProperties properties) const {
		MergeDatabases(databases, properties);
		return properties;
	}

private:
	//! The currently open result
	BaseQueryResult *open_result = nullptr;
	//! The statements the user's statement preprocessed into
	vector<unique_ptr<SQLStatement>> statements;
	//! The index of the statement that starts next
	idx_t next_statement = 0;
	//! The databases the statements that already ran read and modified
	StatementProperties databases;

private:
	static void MergeDatabases(const StatementProperties &source, StatementProperties &target) {
		for (auto &entry : source.read_databases) {
			target.read_databases.insert(entry);
		}
		for (auto &entry : source.modified_databases) {
			auto inserted = target.modified_databases.insert(entry);
			if (!inserted.second) {
				inserted.first->second.modifications |= entry.second.modifications;
			}
		}
	}
};

} // namespace duckdb
