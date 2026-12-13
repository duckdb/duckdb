//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/copy_output_lifecycle.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class BaseFileSystem;
class ClientContext;

enum class CopyOutputOwnership : uint8_t {
	//! Preserve the path because this query cannot prove that it created it.
	PRESERVE,
	//! Remove the path if the query fails.
	REMOVE_ON_FAILURE
};

class CopyOutputLifecycle {
public:
	explicit CopyOutputLifecycle(ClientContext &context, bool fsync = false);
	~CopyOutputLifecycle();

public:
	//! Registers an output file that is about to be opened, returning whether its writer syncs it before closing it
	bool RegisterFile(string path) DUCKDB_EXCLUDES(lock);
	void RegisterCreatedDirectory(string path) DUCKDB_EXCLUDES(lock);
	//! Registers the files an overwrite is about to remove, whose directories are synced with the output
	void RegisterRemovedFiles(const vector<string> &paths) DUCKDB_EXCLUDES(lock);
	//! Renames a registered file and moves its cleanup to the new path, unless the rename replaced an existing file
	void MoveFile(const string &path, const string &new_path) DUCKDB_EXCLUDES(lock);
	//! With FSYNC, syncs the directories of the synced files, of the created directories and of the removed files
	void SyncDirectories() DUCKDB_EXCLUDES(lock);
	void MarkSuccessful() noexcept DUCKDB_EXCLUDES(lock);

private:
	struct FileEntry {
		string path;
		CopyOutputOwnership ownership = CopyOutputOwnership::PRESERVE;
		//! Whether the file and the directory holding its name are synced to stable storage
		bool synced = false;
		//! The file system of a synced file, which syncs the directory holding its name
		optional_ptr<BaseFileSystem> file_system;
	};
	//! The file systems that sync a directory, which are those of the paths this COPY changed in it
	using directory_file_systems_t = map<string, reference_set_t<BaseFileSystem>>;

private:
	CopyOutputOwnership GetOwnership(const string &path) const DUCKDB_EXCLUDES(lock);
	optional_ptr<BaseFileSystem> GetSyncedFileSystem(const string &path) DUCKDB_EXCLUDES(lock);
	bool IsDirectorySynced(const string &directory, BaseFileSystem &file_system) DUCKDB_EXCLUDES(lock);
	//! Adds the directory of a path, which the file system of the path syncs
	void AddDirectoryPath(directory_file_systems_t &directories, const string &path) const;
	void Cleanup() DUCKDB_EXCLUDES(lock);

private:
	ClientContext &context;
	//! Whether the output is synced to stable storage, which fsync_mode none turns off
	const bool fsync;
	annotated_mutex lock;
	vector<FileEntry> files DUCKDB_GUARDED_BY(lock);
	vector<string> created_directories DUCKDB_GUARDED_BY(lock);
	//! The directories an overwrite removed files from, which are synced with the output
	directory_file_systems_t removed_file_directories DUCKDB_GUARDED_BY(lock);
	//! The file systems that synced a directory before an existing file of theirs, where a later file skips that sync
	directory_file_systems_t synced_directories DUCKDB_GUARDED_BY(lock);
	bool successful DUCKDB_GUARDED_BY(lock) = false;
};

} // namespace duckdb
