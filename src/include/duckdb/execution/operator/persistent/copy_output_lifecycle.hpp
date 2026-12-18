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
enum class CopyFunctionReturnType : uint8_t;

enum class CopyOutputOwnership : uint8_t {
	//! The path is protected or the consumer has accepted it.
	PRESERVE,
	//! Core is responsible for removing the path on failure or if it remains unaccepted.
	REMOVE_ON_FAILURE
};

//! Shared by the writer and its consumer's execution state. The last owner cleans any pending output.
//! The ClientContext must outlive both owners.
class CopyOutputLifecycle {
public:
	explicit CopyOutputLifecycle(ClientContext &context, bool require_file_acceptance = false);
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
	CopyOutputOwnership GetOwnership(const string &path) const DUCKDB_EXCLUDES(lock);
	void Cleanup() DUCKDB_EXCLUDES(lock);

private:
	ClientContext &context;
	annotated_mutex lock;
	unordered_map<string, CopyOutputOwnership> files DUCKDB_GUARDED_BY(lock);
	vector<string> created_directories DUCKDB_GUARDED_BY(lock);
	const bool require_file_acceptance;
	bool finalized DUCKDB_GUARDED_BY(lock) = false;
};

class CopyToFileSinkState : public GlobalSinkState {
public:
	CopyToFileSinkState(ClientContext &context, CopyFunctionReturnType return_type, bool require_file_acceptance);

	//! Released after the derived writer state drains file tasks and closes its handles.
	shared_ptr<CopyOutputLifecycle> output_lifecycle;
};

} // namespace duckdb
