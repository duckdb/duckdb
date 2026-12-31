//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/database_handle.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/storage_options.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/memory_mapped_file.hpp"

namespace duckdb {
struct StorageManagerOptions;

enum class DatabaseOpenMode { OPEN_EXISTING_FILE, CREATE_NEW_FILE };

struct DatabaseHandle {
	explicit DatabaseHandle(unique_ptr<FileHandle> handle);
	explicit DatabaseHandle(unique_ptr<MemoryMappedFile> mmap_handle);

	//! Open a fresh handle for the database file. For read-only non-on-disk (e.g. remote) files, a header prefix in
	//! `options.prefetched` (from file-type detection) is adopted to serve the initial header reads from memory.
	//! On-disk and writable handles always read headers after acquiring the file lock. With a client in `context`, the
	//! file is opened through that client's file system, so the handle uses its settings and logger.
	static unique_ptr<DatabaseHandle> Open(Context &context, AttachedDatabase &db, const string &path,
	                                       const StorageManagerOptions &options, DatabaseOpenMode open_mode);
	bool OnDiskFile() const;
	void ClearPrefetchedHeader();

	void CheckMagicBytes(Context &context);
	void Read(Context &context, FileBuffer &block, uint64_t location) const;
	void Write(Context &context, FileBuffer &block, uint64_t location);
	void Sync();

	void Truncate(idx_t new_size);
	void Trim(idx_t offset, idx_t length);
	idx_t GetFileSize();
	//! The number of bytes that blocks can be stored in: the size of the file, or of the mapping in MAP mode
	idx_t GetBlockStorageSize();

	FileHandle &GetFileHandle();

private:
	//! Throws if a write at [required_size] would exceed the mmap reserve. No-op otherwise.
	void EnsureMappedSize(idx_t required_size) const;

	static unique_ptr<DatabaseHandle> OpenMemoryMap(Context &context, AttachedDatabase &db, const string &path,
	                                                const StorageManagerOptions &options, DatabaseOpenMode open_mode);
	static unique_ptr<DatabaseHandle> OpenFile(Context &context, AttachedDatabase &db, const string &path,
	                                           const StorageManagerOptions &options, DatabaseOpenMode open_mode);

private:
	//! The file handle
	unique_ptr<FileHandle> handle;
	//! Memory-mapped view of the file in MAP mode. Mutually exclusive with `handle`.
	unique_ptr<MemoryMappedFile> mmap_handle;
	//! Bytes prefetched from offset 0; reads fully covered by it are served from memory, the rest go to `handle`.
	shared_ptr<const string> prefetched_header;
};

} // namespace duckdb
