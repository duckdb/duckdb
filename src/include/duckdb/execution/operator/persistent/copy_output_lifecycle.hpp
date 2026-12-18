//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/copy_output_lifecycle.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/physical_operator_states.hpp"

namespace duckdb {

class ClientContext;

enum class CopyOutputOwnership : uint8_t {
	//! The path is protected or the consumer has accepted it.
	PRESERVE,
	//! Core is responsible for removing the path on failure or if it remains unaccepted.
	REMOVE_ON_FAILURE
};

//! The statement owns newly created files until it succeeds or a consumer accepts them for rollback.
class CopyOutputLifecycle {
	friend struct QueryCopyOutputs;

public:
	explicit CopyOutputLifecycle(ClientContext &context);
	~CopyOutputLifecycle();

public:
	//! Get the current execution's file records from either physical COPY writer.
	static shared_ptr<CopyOutputLifecycle> Get(const PhysicalOperator &writer);
	void RegisterFile(string path) DUCKDB_EXCLUDES(lock);
	void RegisterCreatedDirectory(string path) DUCKDB_EXCLUDES(lock);
	void MoveFile(const string &source, const string &target) DUCKDB_EXCLUDES(lock);
	void MarkFinalized() noexcept DUCKDB_EXCLUDES(lock);
	//! Accept a batch of finalized paths after recording them for rollback. The entire batch must belong to this write.
	void AcceptFiles(const vector<string> &paths) DUCKDB_EXCLUDES(lock);

private:
	void FinishStatement(bool publish_finalized) noexcept DUCKDB_EXCLUDES(lock);
	CopyOutputOwnership GetOwnership(const string &path) const DUCKDB_EXCLUDES(lock);
	void Cleanup(bool publish_finalized) DUCKDB_EXCLUDES(lock);

private:
	ClientContext &context;
	annotated_mutex lock;
	unordered_map<string, CopyOutputOwnership> files DUCKDB_GUARDED_BY(lock);
	vector<string> created_directories DUCKDB_GUARDED_BY(lock);
	enum class State : uint8_t { WRITING, FINALIZED, PUBLISHED, ABORTED };
	State state DUCKDB_GUARDED_BY(lock) = State::WRITING;
};

class CopyToFileSinkState : public GlobalSinkState {
public:
	CopyToFileSinkState(ClientContext &context, const PhysicalOperator &writer);

	//! Released after the derived writer state drains file tasks and closes its handles.
	shared_ptr<CopyOutputLifecycle> output_lifecycle;
};

} // namespace duckdb
