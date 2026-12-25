#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/logging/file_system_logger.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/transaction/transaction_context.hpp"

namespace duckdb::capiv2 {

struct CV2VirtualFileSystemCallbacks {
	duckdb_v2_vfs_claim_callback_fn claim = nullptr;
	duckdb_v2_vfs_file_open_callback_fn open = nullptr;
	duckdb_v2_vfs_file_close_callback_fn close = nullptr;
	duckdb_v2_vfs_file_abort_callback_fn abort = nullptr;
	duckdb_v2_vfs_file_read_at_callback_fn read_at = nullptr;
	duckdb_v2_vfs_file_write_at_callback_fn write_at = nullptr;
	duckdb_v2_vfs_file_stat_callback_fn stat = nullptr;
	duckdb_v2_vfs_file_sync_callback_fn sync = nullptr;
	duckdb_v2_vfs_file_truncate_callback_fn truncate = nullptr;
	duckdb_v2_vfs_stat_callback_fn stat_path = nullptr;
	duckdb_v2_vfs_list_callback_fn list = nullptr;
	duckdb_v2_vfs_glob_callback_fn glob = nullptr;
	duckdb_v2_vfs_remove_file_callback_fn remove_file = nullptr;
	duckdb_v2_vfs_create_directory_callback_fn create_directory = nullptr;
	duckdb_v2_vfs_remove_directory_callback_fn remove_directory = nullptr;
	duckdb_v2_vfs_move_callback_fn move = nullptr;
};

// Everything the builder collects. Copied into the engine-side file system at registration, so the builder can be
// changed or destroyed afterwards without affecting what was registered. The user data is shared rather than copied,
// so its destructor runs once both are gone.
struct CV2VirtualFileSystemConfig {
	string name;
	vector<string> prefixes;
	CV2VirtualFileSystemCallbacks callbacks;
	shared_ptr<CV2UserData> user_data;
	//! Whether a path can be a pipe, see `VFS_PROPERTY_HAS_PIPES`.
	bool has_pipes = true;

	bool IsWritable() const {
		return callbacks.write_at != nullptr;
	}
	bool CanRead() const {
		return callbacks.read_at != nullptr;
	}
};

class CV2VirtualFileSystem;

static optional_ptr<ClientContext> &ConnectionOperationClient() {
	static thread_local optional_ptr<ClientContext> client;
	return client;
}

CV2FileSystemOperation::CV2FileSystemOperation(const CV2FileSystem &slot) : previous(ConnectionOperationClient()) {
	ConnectionOperationClient() = slot.of_connection ? slot.query.TryGetClientContext() : nullptr;
}

CV2FileSystemOperation::CV2FileSystemOperation() : previous(ConnectionOperationClient()) {
	ConnectionOperationClient() = nullptr;
}

CV2FileSystemOperation::~CV2FileSystemOperation() {
	ConnectionOperationClient() = previous;
}

optional_ptr<ClientContext> CV2FileSystemOperation::ConnectionClient() {
	return ConnectionOperationClient();
}

// The context of an operation the engine performs for a client while it holds the client's lock: in a query, or as
// one ends. A call through it uses the active transaction, or after a commit runs in one of its own, without taking
// the lock again. While a transaction ends no other can begin, so a call that needs one fails.
class CV2EngineOperationContext final : public CV2Context {
public:
	explicit CV2EngineOperationContext(ClientContext &context) : CV2Context(context) {
	}

	void WithContext(const std::function<void(ClientContext &)> &fn) override {
		auto &transaction = context.transaction;
		if (transaction.HasActiveTransaction() || !transaction.IsAutoCommit()) {
			fn(context);
			return;
		}
		if (transaction.IsEnding()) {
			// What the registered states are told when a transaction ends cannot begin another.
			throw TransactionException("No transaction is active while a transaction ends, and none can begin to "
			                           "serve a call through the context of a file system callback");
		}
		transaction.BeginTransaction();
		try {
			fn(context);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			transaction.Rollback(error);
			throw;
		}
		transaction.Commit();
	}
};

// What every callback receives about the operation it serves: the context when there is one, and the way back to
// the file system.
class CV2VirtualFileSystemInfo {
public:
	optional_ptr<Context> context;
	optional_ptr<CV2VirtualFileSystem> owner;
	//! Whether the operation came through a connection's file system, decided when it reached this file system.
	bool from_connection = false;
	//! The client context as a handle, built the first time a callback asks for it.
	unique_ptr<CV2Context> context_handle;

	auto ContextHandle() -> duckdb_v2_context_handle {
		auto client = context ? context->TryGetClientContext() : nullptr;
		if (!client) {
			return nullptr;
		}
		if (!context_handle) {
			// Only a caller outside the client's queries may take the client's lock: the engine already holds it.
			if (from_connection) {
				context_handle = make_uniq<CV2ConnectionContext>(*client);
			} else {
				context_handle = make_uniq<CV2EngineOperationContext>(*client);
			}
		}
		return Convert(context_handle.get());
	}
};

// The per-operation handle of every callback but open. Nothing in it yet, so one shared instance serves them all.
struct CV2VirtualFileOperationInfo {};

template <class HANDLE>
static HANDLE EmptyOperationInfo() {
	static CV2VirtualFileOperationInfo info;
	return reinterpret_cast<HANDLE>(&info);
}

// An open file, along with the position the engine's sequential reads and writes continue from.
class CV2VirtualFile final : public FileHandle {
public:
	CV2VirtualFile(CV2VirtualFileSystem &fs, string path, FileOpenFlags flags, CV2UserData data);
	~CV2VirtualFile() override;

	void Close() override;
	bool CanSeek() override {
		return is_seekable;
	}

	void *Data() const {
		return data.GetData();
	}

public:
	CV2UserData data;
	bool closed = false;
	//! Where the engine's sequential reads and writes continue, since the file system keeps no cursor. For a file
	//! that is not seekable it is also where the previous call ended, which is the only place the next may start.
	idx_t position = 0;
	//! The end of the file as far as the writes through this handle moved it, for appending.
	std::atomic<idx_t> end {0};
	//! Reported by the open callback; see FILE_PROPERTY.
	bool is_seekable = true;
	bool is_on_disk = false;
	//! What was known about the file when it was opened. Kept only for a file system without a stat callback, which
	//! it answers for.
	FileMetadata metadata;
	//! Whether the file was written or truncated since, which makes that metadata stale.
	std::atomic<bool> written {false};
	//! What the file callbacks receive. Without a per-call context from the engine it is fixed for the file's life.
	CV2VirtualFileSystemInfo op_info;
};

// The open callback's own handle: the open request it answers.
class CV2VirtualFileOpenInfo {
public:
	//! Owned as soon as it is attached, so it is destroyed on every path out of the open.
	CV2UserData data;
	bool is_seekable = true;
	bool is_on_disk = false;
};

static auto Convert(duckdb_v2_vfs_info_handle info) -> CV2VirtualFileSystemInfo * {
	return reinterpret_cast<CV2VirtualFileSystemInfo *>(info);
}
static auto Convert(CV2VirtualFileSystemInfo *info) -> duckdb_v2_vfs_info_handle {
	return reinterpret_cast<duckdb_v2_vfs_info_handle>(info);
}
static auto Convert(duckdb_v2_vfs_file_open_info_handle info) -> CV2VirtualFileOpenInfo * {
	return reinterpret_cast<CV2VirtualFileOpenInfo *>(info);
}
static auto Convert(CV2VirtualFileOpenInfo *info) -> duckdb_v2_vfs_file_open_info_handle {
	return reinterpret_cast<duckdb_v2_vfs_file_open_info_handle>(info);
}

static vector<DUCKDB_V2_FILE_FLAG> FlagList(const FileOpenFlags &flags);

// Takes ownership of what a callback reported through an out parameter, which it may have left null.
static unique_ptr<CV2FileMetadata> AdoptReported(duckdb_v2_file_metadata_handle metadata) {
	return unique_ptr<CV2FileMetadata>(Convert(metadata));
}
static unique_ptr<CV2FileListing> AdoptReported(duckdb_v2_file_listing_handle listing) {
	return unique_ptr<CV2FileListing>(Convert(listing));
}

// Runs a callback against a fresh error slot, handing back what it reported for the caller to decide on.
template <class FN>
static CV2ErrorInfo VfsTryInvokeCallback(FN &&fn) {
	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	// What the callback does is not the operation that reached this file system.
	CV2FileSystemOperation callback_operation;
	fn(err_ptr);
	return err;
}

// Runs a callback against a fresh error slot and rethrows whatever it reported.
template <class FN>
static void VfsInvokeCallback(FN &&fn) {
	auto err = VfsTryInvokeCallback(std::forward<FN>(fn));
	if (err.HasError()) {
		err.ThrowAsException();
	}
}

// The engine-side file system: routes every engine call to the matching callback, and fills in what the callbacks
// leave out (the position of sequential reads and writes, plain paths without a glob callback, try-removal).
class CV2VirtualFileSystem final : public BaseFileSystem {
public:
	CV2VirtualFileSystem(CV2VirtualFileSystemConfig config_p, DatabaseInstance &db)
	    : config(std::move(config_p)), db(db) {
	}

	string GetName() const override {
		return config.name;
	}

	bool CanHandleFile(const string &path) override {
		for (auto &prefix : config.prefixes) {
			if (StringUtil::StartsWith(path, prefix)) {
				return true;
			}
		}
		if (!config.callbacks.claim) {
			return false;
		}
		bool result = false;
		auto info = SystemInfo(nullptr);
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			config.callbacks.claim(Convert(&info), EmptyOperationInfo<duckdb_v2_vfs_claim_info_handle>(), path.data(),
			                       path.size(), &result, &err);
		});
		return result;
	}

	void *UserData() const {
		return config.user_data ? config.user_data->GetData() : nullptr;
	}

	//! The file system as a borrowed consumer handle, for callbacks that delegate: one for the life of this file
	//! system, on the database's context, built the first time a callback asks for it.
	CV2FileSystem &Delegate() {
		lock_guard<mutex> guard(delegate_lock);
		if (!delegate) {
			auto &services = db.GetContext();
			delegate = make_uniq<CV2FileSystem>(services.GetFileSystem(), services);
		}
		return *delegate;
	}

	bool IsCAPIFileSystem() const override {
		return true;
	}

	//===--------------------------------------------------------------------===//
	// Open / close
	//===--------------------------------------------------------------------===//
protected:
	bool SupportsOpenFileExtended() const override {
		return true;
	}

	unique_ptr<FileHandle> OpenFileExtended(Context &context, const OpenFileInfo &file, FileOpenFlags flags) override {
		auto &cb = config.callbacks;
		if (flags.OpenForWriting() || flags.OpenForAppending()) {
			if (!config.IsWritable()) {
				throw PermissionException("File system \"%s\" is read-only: it has no \"write at\" callback, so "
				                          "\"%s\" cannot be opened for writing",
				                          config.name, file.path);
			}
		}
		if (flags.OpenForReading() && !config.CanRead()) {
			throw PermissionException("File system \"%s\" is write-only: it has no \"read at\" callback, so \"%s\" "
			                          "cannot be opened for reading",
			                          config.name, file.path);
		}

		CV2VirtualFileOpenInfo info;
		// A handle shared between clients outlives the client opening it, so its open must not see that client.
		auto system_info = SystemInfo(flags.MultiClientAccess() ? nullptr : &context);
		auto flag_list = FlagList(flags);
		// What a listing knew about the file and the caller's hints, for the callback to read.
		auto metadata = CV2FileMetadata::FromOptions(file);
		unique_ptr<CV2FileMetadata> reported;

		auto err = VfsTryInvokeCallback([&](duckdb_v2_error_info_handle err) {
			duckdb_v2_file_metadata_handle out_metadata = nullptr;
			cb.open(Convert(&system_info), Convert(&info), file.path.data(), file.path.size(), flag_list.data(),
			        flag_list.size(), ConvertView(&metadata), &out_metadata, &err);
			reported = AdoptReported(out_metadata);
		});
		if (err.HasError()) {
			// Whatever the callback attached is destroyed with `info`.
			if (err.code == DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND && flags.ReturnNullIfNotExists()) {
				return nullptr;
			}
			if (err.code == DUCKDB_V2_ERROR_IO_FILE_EXISTS && flags.ReturnNullIfExists()) {
				return nullptr;
			}
			err.ThrowAsException();
		}
		if (!info.data.GetData()) {
			// The state is all a file callback receives about the file, so an open without it is a bug.
			throw InvalidInputException("The open callback of file system \"%s\" returned without attaching file data "
			                            "for \"%s\"",
			                            config.name, file.path);
		}

		auto handle = make_uniq<CV2VirtualFile>(*this, file.path, flags, std::move(info.data));
		handle->op_info = SystemInfo(nullptr);
		try {
			if (reported) {
				RequireNoPipe(reported->data, file.path, "The open callback");
			} else if (!cb.stat) {
				// Then what the open was given is what the engine knows about the file.
				RequireNoPipe(metadata.data, file.path, "The metadata given to the open");
			}
			handle->is_seekable = info.is_seekable;
			handle->is_on_disk = info.is_on_disk;
			if (!cb.stat) {
				handle->metadata = reported ? std::move(reported->data) : std::move(metadata.data);
			}
			if (flags.OpenForAppending()) {
				handle->end = NumericCast<idx_t>(GetFileSize(*handle));
				handle->position = handle->end;
			}
		} catch (...) {
			// The file is open, so it is closed, or for a write abandoned, as any other failed open is.
			auto error = std::current_exception();
			try {
				if (flags.OpenForWriting() || flags.OpenForAppending()) {
					AbortFileWrite(*handle);
				} else {
					handle->Close();
				}
			} catch (...) { // NOLINT: the error of the open is the one to report
			}
			std::rethrow_exception(error);
		}
		handle->TryAddLogger(context);
		DUCKDB_LOG_FILE_SYSTEM_OPEN((*handle));
		return std::move(handle);
	}

public:
	void CloseFile(CV2VirtualFile &handle) {
		if (!config.callbacks.close) {
			return;
		}
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			config.callbacks.close(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_close_info_handle>(),
			                       handle.Data(), &err);
		});
	}

	bool CanAbort() const {
		return config.callbacks.abort != nullptr;
	}

	void AbortFileWrite(FileHandle &handle_p) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		if (!CanAbort()) {
			handle.Close();
			return;
		}
		if (handle.closed) {
			return;
		}
		// Abort takes the place of close, so the close callback never sees an aborted file.
		handle.closed = true;
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			config.callbacks.abort(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_abort_info_handle>(),
			                       handle.Data(), &err);
		});
	}

	//===--------------------------------------------------------------------===//
	// I/O
	//===--------------------------------------------------------------------===//
	void Read(FileHandle &handle_p, void *buffer, int64_t nr_bytes, idx_t location) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		auto total = NumericCast<idx_t>(nr_bytes);
		// The engine's contract here is all or nothing.
		auto done = ReadUpTo(handle, buffer, total, location);
		if (done < total) {
			throw IOException("Could not read all bytes from file \"%s\": wanted %llu bytes at offset %llu, but "
			                  "the file ended after %llu",
			                  handle.path, total, location, done);
		}
	}

	//! Reads at an offset until the buffer is full or the file ends, which is what `file_read_at` promises.
	idx_t ReadUpTo(CV2VirtualFile &handle, void *buffer, idx_t total, idx_t location) {
		auto *out = static_cast<data_ptr_t>(buffer);
		// The callback may come up short anywhere, and only a zero says that the file ended.
		idx_t done = 0;
		while (done < total) {
			auto read = ReadAt(handle, out + done, total - done, location + done);
			if (read == 0) {
				break;
			}
			done += read;
		}
		return done;
	}

	void Write(FileHandle &handle_p, void *buffer, int64_t nr_bytes, idx_t location) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		auto total = NumericCast<idx_t>(nr_bytes);
		auto *data = static_cast<const_data_ptr_t>(buffer);
		// The callback may come up short; the engine's contract here is all or nothing.
		idx_t done = 0;
		while (done < total) {
			auto written = WriteAt(handle, data + done, total - done, location + done);
			if (written == 0) {
				throw IOException("Could not write all bytes to file \"%s\": wanted %llu bytes, but only %llu could "
				                  "be written",
				                  handle.path, total, done);
			}
			done += written;
		}
	}

	// The file system keeps no cursor: the engine's sequential reads and writes are served at a position kept here.
	int64_t Read(FileHandle &handle_p, void *buffer, int64_t nr_bytes) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		// One offset read at the position: short reads and a zero at the end are what the engine wants.
		auto bytes_read = ReadAt(handle, buffer, NumericCast<idx_t>(nr_bytes), handle.position);
		if (handle.is_seekable) {
			handle.position += bytes_read;
		}
		return NumericCast<int64_t>(bytes_read);
	}

	int64_t Write(FileHandle &handle_p, void *buffer, int64_t nr_bytes) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		// Every sequential write to a file opened for appending lands at its end.
		auto location = handle.flags.OpenForAppending() ? handle.end.load() : handle.position;
		Write(handle, buffer, nr_bytes, location);
		if (handle.is_seekable) {
			handle.position = location + NumericCast<idx_t>(nr_bytes);
		}
		return nr_bytes;
	}

	void Seek(FileHandle &handle_p, idx_t location) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		RequireOpen(handle, "seek");
		if (!handle.is_seekable && location != handle.position) {
			throw NotImplementedException("File \"%s\" of file system \"%s\" is not seekable", handle.path,
			                              config.name);
		}
		handle.position = location;
	}

	idx_t SeekPosition(FileHandle &handle_p) override {
		return handle_p.Cast<CV2VirtualFile>().position;
	}

	int64_t GetFileSize(FileHandle &handle) override {
		auto metadata = Stat(handle.Cast<CV2VirtualFile>());
		if (metadata.file_size < 0) {
			throw IOException("The size of \"%s\" is not known to file system \"%s\", and this operation needs it",
			                  handle.path, config.name);
		}
		return metadata.file_size;
	}

	timestamp_t GetLastModifiedTime(FileHandle &handle) override {
		return Stat(handle.Cast<CV2VirtualFile>()).last_modification_time;
	}

	string GetVersionTag(FileHandle &handle) override {
		return Stat(handle.Cast<CV2VirtualFile>()).version_tag;
	}

	FileType GetFileType(FileHandle &handle) override {
		return Stat(handle.Cast<CV2VirtualFile>()).file_type;
	}

	FileMetadata Stats(FileHandle &handle) override {
		return Stat(handle.Cast<CV2VirtualFile>());
	}

	void FileSync(FileHandle &handle_p) override {
		if (!config.callbacks.sync) {
			return;
		}
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		RequireOpen(handle, "sync");
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			config.callbacks.sync(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_sync_info_handle>(),
			                      handle.Data(), &err);
		});
	}

	void Truncate(FileHandle &handle_p, int64_t new_size) override {
		auto &handle = handle_p.Cast<CV2VirtualFile>();
		auto &cb = config.callbacks;
		RequireOpen(handle, "truncate");
		RequireCallback(cb.truncate, "truncate");
		handle.written = true;
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.truncate(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_truncate_info_handle>(),
			            handle.Data(), NumericCast<idx_t>(new_size), &err);
		});
		// Only a truncate that happened moves the end that appends continue from.
		handle.end = NumericCast<idx_t>(new_size);
	}

	bool OnDiskFile(FileHandle &handle) override {
		return handle.Cast<CV2VirtualFile>().is_on_disk;
	}

	bool CanSeek() override {
		// Asked without a file in hand; the callers that matter ask the handle, which knows.
		return true;
	}

	//===--------------------------------------------------------------------===//
	// Paths
	//===--------------------------------------------------------------------===//
	optional<FileMetadata> GetStatsIfExists(Context &context, const OpenFileInfo &file) override {
		if (!config.callbacks.stat_path) {
			// The engine's own way: open the file and ask it.
			return BaseFileSystem::GetStatsIfExists(context, file);
		}
		return StatPath(context, file.path);
	}

	bool FileExists(Context &context, const string &filename) override {
		if (!config.callbacks.stat_path) {
			// Open it to find out; a file system that cannot read has no way to tell.
			if (!config.CanRead()) {
				return false;
			}
			auto stats = BaseFileSystem::GetStatsIfExists(context, OpenFileInfo(filename));
			return stats && stats->file_type == FileType::FILE_TYPE_REGULAR;
		}
		return HasType(StatPath(context, filename), FileType::FILE_TYPE_REGULAR);
	}

	bool DirectoryExists(Context &context, const string &directory) override {
		if (!config.callbacks.stat_path) {
			// A directory with something in it exists. An empty listing proves nothing, since a backend without
			// directories lists a missing one as empty.
			CV2FileListing listing;
			return config.callbacks.list && TryList(context, directory, listing) && !listing.entries.empty();
		}
		return HasType(StatPath(context, directory), FileType::FILE_TYPE_DIR);
	}

	bool IsPipe(Context &context, const string &filename) override {
		// Asked on every open, so a file system that declares it has no pipes, or cannot stat paths, is not asked.
		if (!config.has_pipes || !config.callbacks.stat_path) {
			return false;
		}
		return HasType(StatPath(context, filename), FileType::FILE_TYPE_FIFO);
	}

	void RemoveFile(Context &context, const string &filename) override {
		auto &cb = config.callbacks;
		RequireCallback(cb.remove_file, "remove file");
		auto path = SystemInfo(&context);
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.remove_file(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_remove_file_info_handle>(), filename.data(),
			               filename.size(), &err);
		});
	}

	bool TryRemoveFile(Context &context, const string &filename) override {
		auto &cb = config.callbacks;
		RequireCallback(cb.remove_file, "remove file");
		auto path = SystemInfo(&context);
		auto err = VfsTryInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.remove_file(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_remove_file_info_handle>(), filename.data(),
			               filename.size(), &err);
		});
		if (!err.HasError()) {
			return true;
		}
		if (err.code == DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND) {
			return false;
		}
		err.ThrowAsException();
	}

	void CreateDirectory(Context &context, const string &directory) override {
		CreateDirectoryExtended(context, directory, {CreateDirectoryMode::SINGLE});
	}

	bool CreateDirectoryExtended(Context &context, const string &directory,
	                             const CreateDirectoryOptions &options) override {
		auto &cb = config.callbacks;
		RequireCallback(cb.create_directory, "create directory");
		auto path = SystemInfo(&context);
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.create_directory(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_create_directory_info_handle>(),
			                    directory.data(), directory.size(), &err);
		});
		// The callback does not say whether it created the directory or found it there, so nothing may remove it.
		return false;
	}

	void RemoveDirectory(Context &context, const string &directory) override {
		RemoveDirectoryExtended(context, directory, {RemoveDirectoryMode::RECURSIVE});
	}

	bool RemoveDirectoryExtended(Context &context, const string &directory,
	                             const RemoveDirectoryOptions &options) override {
		if (options.mode == RemoveDirectoryMode::SINGLE) {
			// The callback removes everything inside, which a single removal must never do: decline it.
			return false;
		}
		auto &cb = config.callbacks;
		RequireCallback(cb.remove_directory, "remove directory");
		auto path = SystemInfo(&context);
		auto err = VfsTryInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.remove_directory(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_remove_directory_info_handle>(),
			                    directory.data(), directory.size(), &err);
		});
		if (err.HasError()) {
			// The engine's way of saying that the directory was not there.
			if (err.code == DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND) {
				return false;
			}
			err.ThrowAsException();
		}
		return true;
	}

	void MoveFile(Context &context, const string &source, const string &target) override {
		auto &cb = config.callbacks;
		RequireCallback(cb.move, "move");
		// The engine routes a move by its source alone.
		if (!CanHandleFile(target)) {
			throw NotImplementedException("Cannot move \"%s\" to \"%s\": the target is not on file system \"%s\"",
			                              source, target, config.name);
		}
		auto path = SystemInfo(&context);
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.move(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_move_info_handle>(), source.data(), source.size(),
			        target.data(), target.size(), &err);
		});
	}

protected:
	bool SupportsListFilesExtended() const override {
		return true;
	}

	bool ListFilesExtended(Context &context, const string &directory,
	                       const std::function<void(OpenFileInfo &info)> &callback) override {
		CV2FileListing listing;
		if (!TryList(context, directory, listing)) {
			return false;
		}
		for (auto &entry : listing.entries) {
			auto info = ToOpenFileInfo(entry, "The list callback");
			callback(info);
		}
		return true;
	}

	bool SupportsGlobExtended() const override {
		return true;
	}

	unique_ptr<MultiFileList> GlobFilesExtended(Context &context, const string &path,
	                                            const FileGlobInput &input) override {
		auto &cb = config.callbacks;
		vector<OpenFileInfo> result;
		if (cb.glob) {
			unique_ptr<CV2FileListing> listing;
			auto pattern = SystemInfo(&context);
			VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
				duckdb_v2_file_listing_handle out_listing = nullptr;
				cb.glob(Convert(&pattern), EmptyOperationInfo<duckdb_v2_vfs_glob_info_handle>(), path.data(),
				        path.size(), &out_listing, &err);
				listing = AdoptReported(out_listing);
			});
			if (listing) {
				for (auto &entry : listing->entries) {
					result.push_back(ToOpenFileInfo(entry, "The glob callback"));
				}
			}
		} else if (!cb.stat_path || IsOpenable(StatPath(context, path))) {
			// Globbing is opt-in: without the callback every path names one file, whatever characters it holds.
			// Without a stat callback there is no way to check that it exists, so let the open fail.
			result.emplace_back(path);
		}
		return make_uniq<SimpleMultiFileList>(std::move(result));
	}

public:
	CV2VirtualFileSystemConfig config;

private:
	DatabaseInstance &db;
	mutex delegate_lock;
	unique_ptr<CV2FileSystem> delegate;

	template <class FN>
	void RequireCallback(FN callback, const char *what) const {
		if (!callback) {
			throw NotImplementedException("File system \"%s\" has no \"%s\" callback", config.name, what);
		}
	}

	CV2VirtualFileSystemInfo SystemInfo(optional_ptr<Context> context) {
		CV2VirtualFileSystemInfo info;
		info.context = context;
		info.owner = this;
		auto connection_client = CV2FileSystemOperation::ConnectionClient();
		info.from_connection = context && connection_client && context->TryGetClientContext() == connection_client;
		return info;
	}

	OpenFileInfo ToOpenFileInfo(const CV2FileListing::Entry &entry, const char *source) const {
		RequireNoPipe(entry.metadata->data, entry.path, source);
		OpenFileInfo info(entry.path);
		info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		entry.metadata->FillOptions(*info.extended_info);
		return info;
	}

	//! A file that was closed or aborted reaches no callback any more.
	void RequireOpen(const CV2VirtualFile &handle, const char *what) const {
		if (handle.closed) {
			throw IOException("Cannot %s file \"%s\" of file system \"%s\": it was closed", what, handle.path,
			                  config.name);
		}
	}

	//! A file that is not seekable is only ever read or written from where the previous call ended.
	void RequireSequential(CV2VirtualFile &handle, const char *what, idx_t location) const {
		if (!handle.is_seekable && location != handle.position) {
			throw NotImplementedException("Cannot %s file \"%s\" at offset %llu: file system \"%s\" reports it as "
			                              "not seekable, and the previous call ended at offset %llu",
			                              what, handle.path, location, config.name, handle.position);
		}
	}

	idx_t ReadAt(CV2VirtualFile &handle, void *buffer, idx_t count, idx_t location) {
		auto &cb = config.callbacks;
		RequireOpen(handle, "read");
		RequireCallback(cb.read_at, "read at");
		RequireSequential(handle, "read", location);
		idx_t bytes_read = 0;
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.read_at(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_read_at_info_handle>(),
			           handle.Data(), buffer, count, location, &bytes_read, &err);
		});
		if (bytes_read > count) {
			throw IOException("The read at callback of file system \"%s\" reported %llu bytes read into a buffer "
			                  "of %llu",
			                  config.name, bytes_read, count);
		}
		if (!handle.is_seekable) {
			handle.position += bytes_read;
		}
		DUCKDB_LOG_FILE_SYSTEM_READ(handle, bytes_read, location);
		return bytes_read;
	}

	idx_t WriteAt(CV2VirtualFile &handle, const_data_ptr_t buffer, idx_t count, idx_t location) {
		auto &cb = config.callbacks;
		RequireOpen(handle, "write");
		RequireCallback(cb.write_at, "write at");
		RequireSequential(handle, "write", location);
		handle.written = true;
		idx_t written = 0;
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			cb.write_at(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_write_at_info_handle>(),
			            handle.Data(), buffer, count, location, &written, &err);
		});
		if (written > count) {
			throw IOException("The write at callback of file system \"%s\" reported %llu bytes written from a "
			                  "buffer of %llu",
			                  config.name, written, count);
		}
		if (!handle.is_seekable) {
			handle.position += written;
		}
		DUCKDB_LOG_FILE_SYSTEM_WRITE(handle, written, location);
		// Several threads may write disjoint ranges at once, so the end only ever moves forward.
		auto end = handle.end.load();
		while (location + written > end && !handle.end.compare_exchange_weak(end, location + written)) {
		}
		return written;
	}

	//! What is known about an open file, which is a regular file unless it was said to be a pipe.
	FileMetadata Stat(CV2VirtualFile &handle) {
		auto &cb = config.callbacks;
		CV2FileMetadata info;
		if (cb.stat) {
			RequireOpen(handle, "stat");
			unique_ptr<CV2FileMetadata> reported;
			VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
				duckdb_v2_file_metadata_handle out_metadata = nullptr;
				cb.stat(Convert(&handle.op_info), EmptyOperationInfo<duckdb_v2_vfs_file_stat_info_handle>(),
				        handle.Data(), &out_metadata, &err);
				reported = AdoptReported(out_metadata);
			});
			if (reported) {
				info = std::move(*reported);
			}
		} else {
			info.data = handle.metadata;
			if (handle.written) {
				// Writes have moved the file on from what the open knew.
				info.data.file_size = -1;
				info.data.last_modification_time = timestamp_t::ninfinity();
				info.data.version_tag.clear();
			}
		}
		if (cb.stat) {
			// Without it, the open checked what the handle holds.
			RequireNoPipe(info.data, handle.path, "The file stat callback");
		}
		if (info.data.file_type != FileType::FILE_TYPE_FIFO) {
			info.data.file_type = FileType::FILE_TYPE_REGULAR;
		}
		return std::move(info.data);
	}

	//! A file system that declared it has no pipes must not report one: `IsPipe` already answered no for its paths.
	void RequireNoPipe(const FileMetadata &metadata, const string &path, const char *source) const {
		if (config.has_pipes || metadata.file_type != FileType::FILE_TYPE_FIFO) {
			return;
		}
		throw InvalidInputException("%s reported \"%s\" as a pipe, but file system \"%s\" declared "
		                            "VFS_PROPERTY_HAS_PIPES false",
		                            source, path, config.name);
	}

	static bool HasType(const optional<FileMetadata> &metadata, FileType type) {
		return metadata && metadata->file_type == type;
	}

	//! Whether a path names something to open as a file: a regular file or a pipe.
	static bool IsOpenable(const optional<FileMetadata> &metadata) {
		return HasType(metadata, FileType::FILE_TYPE_REGULAR) || HasType(metadata, FileType::FILE_TYPE_FIFO);
	}

	//! What the stat callback reports about a path, or nothing for a path that does not exist.
	optional<FileMetadata> StatPath(Context &context, const string &path_p) {
		auto &cb = config.callbacks;
		RequireCallback(cb.stat_path, "stat");
		auto path = SystemInfo(&context);
		unique_ptr<CV2FileMetadata> reported;
		bool exists = false;
		VfsInvokeCallback([&](duckdb_v2_error_info_handle err) {
			duckdb_v2_file_metadata_handle out_metadata = nullptr;
			cb.stat_path(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_stat_info_handle>(), path_p.data(),
			             path_p.size(), &out_metadata, &exists, &err);
			reported = AdoptReported(out_metadata);
		});
		if (!exists) {
			if (reported) {
				throw InvalidInputException("The stat callback of file system \"%s\" described \"%s\" without "
				                            "reporting that it exists",
				                            config.name, path_p);
			}
			return nullopt;
		}
		CV2FileMetadata info;
		if (reported) {
			info = std::move(*reported);
		}
		if (!info.HasType()) {
			info.data.file_type = FileType::FILE_TYPE_REGULAR;
		}
		RequireNoPipe(info.data, path_p, "The stat callback");
		return std::move(info.data);
	}

	//! Fills the listing, or reports false for a directory the file system says does not exist.
	bool TryList(Context &context, const string &directory, CV2FileListing &listing) {
		auto &cb = config.callbacks;
		RequireCallback(cb.list, "list");
		auto path = SystemInfo(&context);
		unique_ptr<CV2FileListing> reported;
		auto err = VfsTryInvokeCallback([&](duckdb_v2_error_info_handle err) {
			duckdb_v2_file_listing_handle out_listing = nullptr;
			cb.list(Convert(&path), EmptyOperationInfo<duckdb_v2_vfs_list_info_handle>(), directory.data(),
			        directory.size(), &out_listing, &err);
			reported = AdoptReported(out_listing);
		});
		if (!err.HasError()) {
			if (reported) {
				listing = std::move(*reported);
			}
			return true;
		}
		if (err.code == DUCKDB_V2_ERROR_IO_FILE_NOT_FOUND) {
			return false;
		}
		err.ThrowAsException();
	}
};

CV2VirtualFile::CV2VirtualFile(CV2VirtualFileSystem &fs, string path_p, FileOpenFlags flags_p, CV2UserData data_p)
    : FileHandle(fs, std::move(path_p), flags_p), data(std::move(data_p)) {
}

CV2VirtualFile::~CV2VirtualFile() {
	// Storage destroys its handles without closing them, so an unclosed file is closed: only AbortWrite aborts.
	try {
		Close();
	} catch (...) { // NOLINT: a destructor must not throw
	}
}

void CV2VirtualFile::Close() {
	if (closed) {
		return;
	}
	closed = true;
	DUCKDB_LOG_FILE_SYSTEM_CLOSE((*this));
	file_system.Cast<CV2VirtualFileSystem>().CloseFile(*this);
}

// The builder. Holds the configuration until registration copies it into a fresh engine-side file system.
class CV2VirtualFileSystemBuilder {
public:
	explicit CV2VirtualFileSystemBuilder(DatabaseInstance &db) : db(db) {
	}

	void Register() {
		auto &cb = config.callbacks;
		if (config.name.empty()) {
			throw InvalidInputException("File system name cannot be empty.");
		}
		if (config.prefixes.empty() && !cb.claim) {
			throw InvalidInputException("A prefix or a claim callback must be set for the file system.");
		}
		if (!cb.open) {
			throw InvalidInputException("Open callback must be set for the file system.");
		}
		if (!config.CanRead() && !config.IsWritable()) {
			throw InvalidInputException(
			    "Read at callback must be set for the file system, unless it is a write-only sink with a write at "
			    "callback.");
		}
		auto fs = make_uniq<CV2VirtualFileSystem>(config, db);
		VirtualFileSystem::Get(db).RegisterSubSystem(std::move(fs), extension_name);
	}

public:
	CV2VirtualFileSystemConfig config;
	//! The extension registering the file system, empty for a connection's.
	string extension_name;

private:
	DatabaseInstance &db;
};

static auto Convert(duckdb_v2_vfs_handle fs) -> CV2VirtualFileSystemBuilder * {
	return reinterpret_cast<CV2VirtualFileSystemBuilder *>(fs);
}
static auto Convert(CV2VirtualFileSystemBuilder *fs) -> duckdb_v2_vfs_handle {
	return reinterpret_cast<duckdb_v2_vfs_handle>(fs);
}

// The engine bit behind one C flag. The C enum is a list of names rather than a bitmask, so each value maps to
// exactly one engine flag and anything else is a caller error.
static idx_t FileFlagBit(DUCKDB_V2_FILE_FLAG flag) {
	switch (flag) {
	case DUCKDB_V2_FILE_FLAG_READ:
		return FileOpenFlags::FILE_FLAGS_READ;
	case DUCKDB_V2_FILE_FLAG_WRITE:
		return FileOpenFlags::FILE_FLAGS_WRITE;
	case DUCKDB_V2_FILE_FLAG_CREATE:
		return FileOpenFlags::FILE_FLAGS_FILE_CREATE;
	case DUCKDB_V2_FILE_FLAG_CREATE_NEW:
		return FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW;
	case DUCKDB_V2_FILE_FLAG_APPEND:
		return FileOpenFlags::FILE_FLAGS_APPEND;
	case DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE:
		return FileOpenFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
	case DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS:
		return FileOpenFlags::FILE_FLAGS_PARALLEL_ACCESS;
	case DUCKDB_V2_FILE_FLAG_PRIVATE:
		return FileOpenFlags::FILE_FLAGS_PRIVATE;
	case DUCKDB_V2_FILE_FLAG_DISABLE_LOGGING:
		return FileOpenFlags::FILE_FLAGS_DISABLE_LOGGING;
	default:
		// Includes FILE_FLAG_INVALID, which names no behaviour.
		throw InvalidInputException("'%d' is not a file flag.", static_cast<int>(flag));
	}
}

static bool HasFlag(FileOpenFlags flags, DUCKDB_V2_FILE_FLAG flag) {
	switch (flag) {
	case DUCKDB_V2_FILE_FLAG_SHARED_LOCK:
		return flags.Lock() == FileLockType::READ_LOCK;
	case DUCKDB_V2_FILE_FLAG_EXCLUSIVE_LOCK:
		return flags.Lock() == FileLockType::WRITE_LOCK;
	default:
		return (flags.GetFlagsInternal() & FileFlagBit(flag)) != 0;
	}
}

// Every flag that is set, in enum order.
static vector<DUCKDB_V2_FILE_FLAG> FlagList(const FileOpenFlags &flags) {
	static constexpr DUCKDB_V2_FILE_FLAG ALL_FLAGS[] = {DUCKDB_V2_FILE_FLAG_READ,
	                                                    DUCKDB_V2_FILE_FLAG_WRITE,
	                                                    DUCKDB_V2_FILE_FLAG_CREATE,
	                                                    DUCKDB_V2_FILE_FLAG_CREATE_NEW,
	                                                    DUCKDB_V2_FILE_FLAG_APPEND,
	                                                    DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE,
	                                                    DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS,
	                                                    DUCKDB_V2_FILE_FLAG_SHARED_LOCK,
	                                                    DUCKDB_V2_FILE_FLAG_EXCLUSIVE_LOCK,
	                                                    DUCKDB_V2_FILE_FLAG_PRIVATE,
	                                                    DUCKDB_V2_FILE_FLAG_DISABLE_LOGGING};
	vector<DUCKDB_V2_FILE_FLAG> result;
	for (auto flag : ALL_FLAGS) {
		if (HasFlag(flags, flag)) {
			result.push_back(flag);
		}
	}
	return result;
}

optional<idx_t> TryReadVirtualFileAt(FileHandle &handle, void *buffer, idx_t count, idx_t location) {
	// Every handle this file system opens is a CV2VirtualFile.
	if (!handle.file_system.IsCAPIFileSystem()) {
		return nullopt;
	}
	auto &file = handle.Cast<CV2VirtualFile>();
	return file.file_system.Cast<CV2VirtualFileSystem>().ReadUpTo(file, buffer, count, location);
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_vfs_create_with_connection(duckdb_v2_connection_handle connection,
                                                     duckdb_v2_vfs_handle *file_system,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(connection);
	DUCKDB_CHECK_ARG(file_system);
	*file_system = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &db = *Convert(connection)->context->db;
		auto builder = duckdb::make_uniq<CV2VirtualFileSystemBuilder>(db);
		*file_system = Convert(builder.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_vfs_create_with_extension(duckdb_v2_extension_handle extension,
                                                    duckdb_v2_vfs_handle *file_system,
                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(file_system);
	*file_system = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &loader = GetExtensionLoader(extension);
		auto builder = duckdb::make_uniq<CV2VirtualFileSystemBuilder>(loader.GetDatabaseInstance());
		builder->extension_name = loader.GetRegisteredExtensionName().GetIdentifierName();
		*file_system = Convert(builder.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_name(duckdb_v2_vfs_handle file_system, const char *name, idx_t name_length,
                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(err,
	                        [&]() { Convert(file_system)->config.name = duckdb::string(Convert(name, name_length)); });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_add_prefix(duckdb_v2_vfs_handle file_system, const char *prefix, idx_t prefix_length,
                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(prefix, prefix_length);
	return WithErrorHandler(err, [&]() {
		auto value = duckdb::string(Convert(prefix, prefix_length));
		if (value.empty()) {
			throw duckdb::InvalidInputException("A file system prefix cannot be empty.");
		}
		Convert(file_system)->config.prefixes.push_back(std::move(value));
	});
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_user_data(duckdb_v2_vfs_handle file_system, duckdb_v2_opaque *data,
                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		Convert(file_system)->config.user_data =
		    duckdb::make_shared_ptr<CV2UserData>(data->ptr, data->destroy, data->equals);
	});
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_property(duckdb_v2_vfs_handle file_system, DUCKDB_V2_VFS_PROPERTY property,
                                           bool value, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() {
		auto &config = Convert(file_system)->config;
		switch (property) {
		case DUCKDB_V2_VFS_PROPERTY_HAS_PIPES:
			config.has_pipes = value;
			break;
		default:
			throw duckdb::InvalidInputException("'%d' is not a virtual file system property.",
			                                    static_cast<int>(property));
		}
	});
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_claim_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_claim_callback_fn callback,
                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.claim = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_file_open_callback(duckdb_v2_vfs_handle file_system,
                                                     duckdb_v2_vfs_file_open_callback_fn callback,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.open = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_close_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_file_close_callback_fn callback,
                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.close = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_abort_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_file_abort_callback_fn callback,
                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.abort = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_read_at_callback(duckdb_v2_vfs_handle file_system,
                                        duckdb_v2_vfs_file_read_at_callback_fn callback,
                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.read_at = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_write_at_callback(duckdb_v2_vfs_handle file_system,
                                         duckdb_v2_vfs_file_write_at_callback_fn callback,
                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.write_at = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_stat_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_file_stat_callback_fn callback,
                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.stat = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_sync_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_file_sync_callback_fn callback,
                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.sync = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_file_truncate_callback(duckdb_v2_vfs_handle file_system,
                                         duckdb_v2_vfs_file_truncate_callback_fn callback,
                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.truncate = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_stat_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_stat_callback_fn callback,
                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.stat_path = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_list_callback(duckdb_v2_vfs_handle file_system,
                                                duckdb_v2_vfs_list_callback_fn callback,
                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.list = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_glob_callback(duckdb_v2_vfs_handle file_system,
                                                duckdb_v2_vfs_glob_callback_fn callback,
                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.glob = callback; });
}

DUCKDB_V2_ERROR
duckdb_v2_vfs_set_remove_file_callback(duckdb_v2_vfs_handle file_system, duckdb_v2_vfs_remove_file_callback_fn callback,
                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.remove_file = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_create_directory_callback(duckdb_v2_vfs_handle file_system,
                                                            duckdb_v2_vfs_create_directory_callback_fn callback,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.create_directory = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_remove_directory_callback(duckdb_v2_vfs_handle file_system,
                                                            duckdb_v2_vfs_remove_directory_callback_fn callback,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.remove_directory = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_set_move_callback(duckdb_v2_vfs_handle file_system,
                                                duckdb_v2_vfs_move_callback_fn callback,
                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->config.callbacks.move = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_file_open_set_data(duckdb_v2_vfs_file_open_info_handle info, duckdb_v2_opaque *data,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		// Assigning destroys whatever was attached before.
		Convert(info)->data = CV2UserData(data->ptr, data->destroy, data->equals);
	});
}

DUCKDB_V2_ERROR duckdb_v2_vfs_file_open_set_property(duckdb_v2_vfs_file_open_info_handle info,
                                                     DUCKDB_V2_FILE_PROPERTY property, bool value,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		auto &open_info = *Convert(info);
		switch (property) {
		case DUCKDB_V2_FILE_PROPERTY_IS_SEEKABLE:
			open_info.is_seekable = value;
			break;
		case DUCKDB_V2_FILE_PROPERTY_IS_ON_DISK:
			open_info.is_on_disk = value;
			break;
		default:
			throw duckdb::InvalidInputException("'%d' is not a file property.", static_cast<int>(property));
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_vfs_info_get_user_data(duckdb_v2_vfs_info_handle info, void **data,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->owner->UserData(); });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_info_get_file_system(duckdb_v2_vfs_info_handle info,
                                                   duckdb_v2_file_system_handle *file_system,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(file_system);
	*file_system = nullptr;
	return WithErrorHandler(err, [&]() { *file_system = Convert(&Convert(info)->owner->Delegate()); });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_info_try_get_context(duckdb_v2_vfs_info_handle info, duckdb_v2_context_handle *context,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(context);
	*context = nullptr;
	return WithErrorHandler(err, [&]() { *context = Convert(info)->ContextHandle(); });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_register(duckdb_v2_vfs_handle file_system, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	return WithErrorHandler(err, [&]() { Convert(file_system)->Register(); });
}

DUCKDB_V2_ERROR duckdb_v2_vfs_destroy(duckdb_v2_vfs_handle *file_system) {
	return WithErrorHandler(nullptr, [&]() {
		if (!file_system) {
			return;
		}
		if (*file_system) {
			delete Convert(*file_system);
			*file_system = nullptr;
		}
	});
}
