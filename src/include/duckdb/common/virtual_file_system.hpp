//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/virtual_file_system.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/base_file_system.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/mutex.hpp"

namespace duckdb {
struct FileSystemRegistry;
class DatabaseInstance;
class ClientContext;
class Context;
class CompressedStreamFileSystem;

struct RegisteredFileSystem {
	string name;
	//! Extension that registered the file system through its loader, else empty
	string extension_name;
	//! True for the default file system, which exists without being registered
	bool internal;
};

//! The root of the file systems of a database: it picks the file system that handles a path from the registered
//! protocol handlers, applies compression and pipes on top, and holds the registry of the file systems and their
//! compression. It is not a BaseFileSystem itself: the files it opens belong to the file system that handled them.
class VirtualFileSystem {
public:
	DUCKDB_API VirtualFileSystem();
	DUCKDB_API explicit VirtualFileSystem(unique_ptr<BaseFileSystem> &&inner_file_system);
	DUCKDB_API ~VirtualFileSystem();

	//! The root file system of a database
	DUCKDB_API static VirtualFileSystem &Get(DatabaseInstance &db);
	DUCKDB_API static VirtualFileSystem &Get(ClientContext &context);

	//! Opens a file with the file system that handles the path, and applies compression and pipes on top of it
	DUCKDB_API unique_ptr<FileHandle> OpenFile(Context &context, const OpenFileInfo &file, FileOpenFlags flags);
	//! Applies compression and pipes on top of a handle that was opened uncompressed
	DUCKDB_API unique_ptr<FileHandle> WrapOpenedFile(Context &context, unique_ptr<FileHandle> handle,
	                                                 const OpenFileInfo &file, const FileOpenFlags &flags);
	//! The file system that handles a path: a registered sub-system, or the default file system. Throws if it is
	//! disabled. The overload with a context first loads the extension that provides the file system, if any.
	DUCKDB_API BaseFileSystem &FindFileSystem(const string &path);
	DUCKDB_API BaseFileSystem &FindFileSystem(Context &context, const string &path);

	//! Registers a sub-file-system. ExtensionLoader::RegisterFileSystem passes its extension's name as
	//! extension_name, attributing the file system to that extension.
	DUCKDB_API void RegisterSubSystem(unique_ptr<BaseFileSystem> fs, string extension_name = string());
	//! Set the file system that opens files with a compression; the database sets it
	DUCKDB_API void SetCompressedFileSystem(unique_ptr<CompressedStreamFileSystem> fs);
	DUCKDB_API void UnregisterSubSystem(const string &name);
	DUCKDB_API unique_ptr<BaseFileSystem> ExtractSubSystem(const string &name);
	//! Destroys the sub-systems registered by extensions without allocating. Edits the registry in place, so only
	//! call it while the database shuts down and nothing else can read the registry.
	DUCKDB_API void ReleaseExtensionSubSystems();
	DUCKDB_API vector<string> ListSubSystems();
	//! The default file system and the registered sub-file-systems, with the extension that registered each one
	DUCKDB_API vector<RegisteredFileSystem> ListRegisteredSubSystems();

	DUCKDB_API void SetDisabledFileSystems(const vector<string> &names);
	DUCKDB_API vector<string> GetDisabledFileSystems();
	DUCKDB_API bool SubSystemIsDisabled(const string &name);
	DUCKDB_API bool IsDisabledForPath(const string &path);

	//! The codec a file opened with the compression is decompressed (or compressed) with, empty if it is opened as it
	//! is. Throws if the compression has no functions
	DUCKDB_API static string FindCodec(ClientContext &client_context, const FileCompressionType &compression,
	                                   const string &path, bool for_writing);

	//! The file system of paths no sub-system handles. Does not check whether it is disabled.
	DUCKDB_API BaseFileSystem &GetDefaultFileSystem();

	DUCKDB_API std::string GetName() const;

private:
	BaseFileSystem &FindFileSystem(shared_ptr<FileSystemRegistry> &registry, const string &path,
	                               optional_ptr<DatabaseInstance> autoload_db);
	optional_ptr<BaseFileSystem> FindFileSystemInternal(FileSystemRegistry &registry, const string &path);

private:
	mutex registry_lock;
	shared_ptr<FileSystemRegistry> file_system_registry;
	vector<unique_ptr<BaseFileSystem>> unregistered_file_systems;
	//! The file system of the files opened with a compression
	unique_ptr<CompressedStreamFileSystem> compressed_file_system;
};

} // namespace duckdb
