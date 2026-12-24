#include "duckdb/main/capi_v2/capi_v2_internal.hpp"

#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/main/context.hpp"

namespace duckdb::capiv2 {

// A lock request rides alongside the bit flags; exclusive wins over shared whichever order they are applied in.
static void SetLock(FileOpenFlags &flags, FileLockType lock) {
	if (flags.Lock() == FileLockType::WRITE_LOCK) {
		return;
	}
	auto caching = flags.GetCachingMode();
	flags = FileOpenFlags(flags.GetFlagsInternal(), lock, flags.Compression());
	flags.SetCachingMode(caching);
}

// Applies one C flag to the engine's flag set. The C enum is a list of names rather than a bitmask, so each value
// maps to exactly one engine flag and anything else is a caller error.
static void ApplyFileFlag(FileOpenFlags &flags, DUCKDB_V2_FILE_FLAG flag) {
	switch (flag) {
	case DUCKDB_V2_FILE_FLAG_READ:
		flags |= FileOpenFlags::FILE_FLAGS_READ;
		break;
	case DUCKDB_V2_FILE_FLAG_WRITE:
		flags |= FileOpenFlags::FILE_FLAGS_WRITE;
		break;
	case DUCKDB_V2_FILE_FLAG_CREATE:
		flags |= FileOpenFlags::FILE_FLAGS_FILE_CREATE;
		break;
	case DUCKDB_V2_FILE_FLAG_CREATE_NEW:
		flags |= FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW;
		break;
	case DUCKDB_V2_FILE_FLAG_APPEND:
		flags |= FileOpenFlags::FILE_FLAGS_APPEND;
		break;
	case DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE:
		flags |= FileOpenFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
		break;
	case DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS:
		flags |= FileOpenFlags::FILE_FLAGS_PARALLEL_ACCESS;
		break;
	case DUCKDB_V2_FILE_FLAG_SHARED_LOCK:
		SetLock(flags, FileLockType::READ_LOCK);
		break;
	case DUCKDB_V2_FILE_FLAG_EXCLUSIVE_LOCK:
		SetLock(flags, FileLockType::WRITE_LOCK);
		break;
	case DUCKDB_V2_FILE_FLAG_EXTERNAL_FILE_CACHE:
		flags.SetCachingMode(CachingMode::ALWAYS_CACHE);
		break;
	case DUCKDB_V2_FILE_FLAG_PRIVATE:
		flags |= FileOpenFlags::FILE_FLAGS_PRIVATE;
		break;
	case DUCKDB_V2_FILE_FLAG_DISABLE_LOGGING:
		flags |= FileOpenFlags::FILE_FLAGS_DISABLE_LOGGING;
		break;
	default:
		// Includes FILE_FLAG_INVALID, which names no behaviour.
		throw InvalidInputException("'%d' is not a file flag.", static_cast<int>(flag));
	}
}

static bool IsFileType(DUCKDB_V2_FILE_TYPE type) {
	switch (type) {
	case DUCKDB_V2_FILE_TYPE_REGULAR:
	case DUCKDB_V2_FILE_TYPE_DIRECTORY:
	case DUCKDB_V2_FILE_TYPE_PIPE:
	case DUCKDB_V2_FILE_TYPE_OTHER:
		return true;
	default:
		return false;
	}
}

static const CV2FileListing::Entry &EntryAt(duckdb_v2_file_listing_view_handle listing, idx_t index,
                                            const char *function) {
	auto &entries = Convert(listing)->entries;
	if (index >= entries.size()) {
		throw InvalidInputException("Index out of bounds in %s", function);
	}
	return entries[index];
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_context_get_file_system(duckdb_v2_context_handle context,
                                                  duckdb_v2_file_system_handle *out_file_system,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(context);
	DUCKDB_CHECK_ARG(out_file_system);
	*out_file_system = nullptr;
	return WithErrorHandler(err, [&]() { *out_file_system = Convert(&Convert(context)->file_system); });
}

DUCKDB_V2_ERROR duckdb_v2_instance_get_file_system(duckdb_v2_instance_handle instance,
                                                   duckdb_v2_file_system_handle *out_file_system,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(instance);
	DUCKDB_CHECK_ARG(out_file_system);
	*out_file_system = nullptr;
	return WithErrorHandler(err, [&]() { *out_file_system = Convert(&Convert(instance)->file_system); });
}

DUCKDB_V2_ERROR duckdb_v2_connection_get_file_system(duckdb_v2_connection_handle conn,
                                                     duckdb_v2_file_system_handle *out_file_system,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(out_file_system);
	*out_file_system = nullptr;
	return WithErrorHandler(err, [&]() { *out_file_system = Convert(&Convert(conn)->context_handle.file_system); });
}

DUCKDB_V2_ERROR duckdb_v2_file_system_open(duckdb_v2_file_system_handle file_system, const char *file_path,
                                           idx_t file_path_length, const DUCKDB_V2_FILE_FLAG *flags, idx_t flag_count,
                                           duckdb_v2_file_metadata_view_handle metadata,
                                           duckdb_v2_file_handle *out_file_handle, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(file_path, file_path_length);
	DUCKDB_CHECK_ARG(out_file_handle);
	*out_file_handle = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		if (!flags || flag_count == 0) {
			throw duckdb::InvalidInputException(
			    "No flags were passed, so the open cannot say whether the file is being read or written.");
		}
		duckdb::FileOpenFlags open_flags;
		for (idx_t i = 0; i < flag_count; i++) {
			ApplyFileFlag(open_flags, flags[i]);
		}
		if (open_flags.GetCachingMode() != duckdb::CachingMode::NO_CACHING &&
		    (open_flags.OpenForWriting() || open_flags.OpenForAppending())) {
			throw duckdb::InvalidInputException("Only a file opened for reading can be read through the external file "
			                                    "cache.");
		}

		duckdb::OpenFileInfo info(duckdb::string(Convert(file_path, file_path_length)));
		if (metadata && !Convert(metadata)->IsEmpty()) {
			// An absent extended info is meaningfully different from an empty one.
			info.extended_info = duckdb::make_shared_ptr<duckdb::ExtendedOpenFileInfo>();
			Convert(metadata)->FillOptions(*info.extended_info);
		}

		if (slot.shared) {
			// The engine then keeps no client's context in what it opens, as for its own shared files.
			open_flags |= duckdb::FileOpenFlags::FILE_FLAGS_MULTI_CLIENT_ACCESS;
		}
		// The context's own FileSystem passes its context itself, which is how a remote file system reaches
		// settings and secrets.
		auto handle = slot.fs.OpenFile(info, open_flags);
		if (!handle) {
			throw duckdb::IOException("Failed to open file: %s", info.path);
		}
		auto &file_context = slot.shared ? slot.query.GetDatabase().GetContext() : slot.query;
		auto file = duckdb::make_uniq<CV2File>(file_context);
		file->handle = std::move(handle);
		*out_file_handle = Convert(file.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_stat(duckdb_v2_file_system_handle file_system, const char *path,
                                           idx_t path_length, duckdb_v2_file_metadata_handle *metadata, bool *exists,
                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_ARG(exists);
	*metadata = nullptr;
	*exists = false;
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		auto engine_metadata =
		    slot.fs.GetStatsIfExists(duckdb::OpenFileInfo(duckdb::string(Convert(path, path_length))));
		if (!engine_metadata) {
			return;
		}
		auto result = duckdb::make_uniq<CV2FileMetadata>(std::move(*engine_metadata));
		if (!result->HasType()) {
			// It exists, and the engine could not say what it is.
			result->data.file_type = CV2FileMetadata::ToEngineType(DUCKDB_V2_FILE_TYPE_OTHER);
		}
		*metadata = Convert(result.release());
		*exists = true;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_list(duckdb_v2_file_system_handle file_system, const char *path,
                                           idx_t path_length, duckdb_v2_file_listing_handle *listing,
                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	DUCKDB_CHECK_ARG(listing);
	*listing = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		auto p = duckdb::string(Convert(path, path_length));
		auto result = duckdb::make_uniq<CV2FileListing>();
		auto found = slot.fs.ListFiles(p, [&](duckdb::OpenFileInfo &info) { result->Add(info); });
		if (!found) {
			// A directory that is there but could not be listed, for want of permission say, is not a missing one.
			if (slot.fs.DirectoryExists(p)) {
				throw duckdb::IOException("Could not list directory \"%s\"", p);
			}
			throw duckdb::FileNotFoundException("Cannot list \"%s\": no such directory", p);
		}
		*listing = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_create_directory(duckdb_v2_file_system_handle file_system, const char *path,
                                                       idx_t path_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		slot.fs.CreateDirectoryExtended(duckdb::string(Convert(path, path_length)),
		                                {duckdb::CreateDirectoryMode::RECURSIVE});
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_remove_directory(duckdb_v2_file_system_handle file_system, const char *path,
                                                       idx_t path_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		auto p = duckdb::string(Convert(path, path_length));
		if (slot.fs.RemoveDirectoryExtended(p, {duckdb::RemoveDirectoryMode::RECURSIVE})) {
			return;
		}
		if (slot.fs.DirectoryExists(p)) {
			throw duckdb::IOException("Could not remove directory \"%s\"", p);
		}
		throw duckdb::FileNotFoundException("Cannot remove \"%s\": no such directory", p);
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_path_exists(duckdb_v2_file_system_handle file_system, const char *path,
                                                  idx_t path_length, bool *out_exists,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	DUCKDB_CHECK_ARG(out_exists);
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		*out_exists = slot.fs.FileExists(duckdb::string(Convert(path, path_length)));
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_path_is_remote(duckdb_v2_file_system_handle file_system, const char *path,
                                                     idx_t path_length, bool *out_is_remote,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	DUCKDB_CHECK_ARG(out_is_remote);
	return WithErrorHandler(
	    err, [&]() { *out_is_remote = duckdb::FileSystem::IsRemoteFile(duckdb::string(Convert(path, path_length))); });
}

DUCKDB_V2_ERROR duckdb_v2_file_system_path_expand(duckdb_v2_file_system_handle file_system, const char *path,
                                                  idx_t path_length, duckdb_v2_text_sink_fn sink, void *user_data,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	DUCKDB_CHECK_ARG(sink);
	return WithErrorHandler(err, [&]() {
		duckdb::string expanded;
		{
			auto &slot = *Convert(file_system);
			CV2FileSystemOperation operation(slot);
			expanded = slot.fs.ExpandPath(duckdb::string(Convert(path, path_length)));
		}
		InvokeTextSink(sink, expanded, user_data);
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_path_glob(duckdb_v2_file_system_handle file_system, const char *pattern,
                                                idx_t pattern_length,
                                                duckdb_v2_file_system_path_glob_callback_fn callback, void *user_data,
                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(pattern, pattern_length);
	DUCKDB_CHECK_ARG(callback);
	return WithErrorHandler(err, [&]() {
		duckdb::vector<duckdb::OpenFileInfo> matches;
		{
			auto &slot = *Convert(file_system);
			CV2FileSystemOperation operation(slot);
			matches = slot.fs.Glob(duckdb::string(Convert(pattern, pattern_length)));
		}
		for (auto &match : matches) {
			CV2ErrorInfo info;
			auto handle = Convert(&info);
			callback(match.path.data(), match.path.size(), user_data, &handle);
			if (info.HasError()) {
				info.ThrowAsException();
			}
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_path_move(duckdb_v2_file_system_handle file_system, const char *source,
                                                idx_t source_length, const char *target, idx_t target_length,
                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(source, source_length);
	DUCKDB_CHECK_STR_ARG(target, target_length);
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		slot.fs.MoveFile(duckdb::string(Convert(source, source_length)),
		                 duckdb::string(Convert(target, target_length)));
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_system_path_remove(duckdb_v2_file_system_handle file_system, const char *path,
                                                  idx_t path_length, bool *out_removed,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file_system);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		auto &slot = *Convert(file_system);
		CV2FileSystemOperation operation(slot);
		auto removed = slot.fs.TryRemoveFile(duckdb::string(Convert(path, path_length)));
		if (out_removed) {
			*out_removed = removed;
		}
	});
}

//----------------------------------------------------------------------------------------------------------------------
// File
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_file_read(duckdb_v2_file_handle file, void *buffer, idx_t buffer_size, idx_t *bytes_read,
                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(buffer);
	DUCKDB_CHECK_ARG(bytes_read);
	return WithErrorHandler(err, [&]() {
		auto &f = *Convert(file);
		*bytes_read = duckdb::NumericCast<idx_t>(f.Handle().Read(f.query, buffer, buffer_size));
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_write(duckdb_v2_file_handle file, const void *buffer, idx_t buffer_size,
                                     idx_t *bytes_written, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(buffer);
	DUCKDB_CHECK_ARG(bytes_written);
	return WithErrorHandler(err, [&]() {
		// The engine's Write takes a mutable pointer but does not write through it.
		auto *data = const_cast<void *>(buffer); // NOLINT: the engine's signature is not const-correct
		auto &f = *Convert(file);
		*bytes_written = duckdb::NumericCast<idx_t>(f.Handle().Write(f.query, data, buffer_size));
	});
}

namespace {

//! How much of a read of `count` bytes at `location` lies before the end of the file, as it reports it now.
idx_t ClampToEnd(CV2File &f, idx_t count, idx_t location) {
	auto size = duckdb::NumericCast<idx_t>(f.Handle().GetFileSize());
	f.known_size = size;
	return location >= size ? 0 : duckdb::MinValue<idx_t>(count, size - location);
}

//! Reads at `location` through the file's position, which is put back afterwards.
idx_t ReadThroughPosition(CV2File &f, void *buffer, idx_t count, idx_t location) {
	duckdb::lock_guard<duckdb::mutex> guard(f.position_lock);
	auto &handle = f.Handle();
	auto position = handle.SeekPosition();
	auto *out = static_cast<duckdb::data_ptr_t>(buffer);
	idx_t done = 0;
	try {
		handle.Seek(location);
		while (done < count) {
			auto read = handle.Read(f.query, out + done, count - done);
			if (read <= 0) {
				break;
			}
			done += duckdb::NumericCast<idx_t>(read);
		}
	} catch (...) {
		handle.Seek(position);
		throw;
	}
	handle.Seek(position);
	return done;
}

//! A file that cannot seek, such as a pipe, is only read and written at its position.
void RequireSeekable(CV2File &f, const char *what) {
	if (!f.Handle().CanSeek()) {
		throw duckdb::NotImplementedException("Cannot %s file \"%s\" at an offset: it is not seekable", what,
		                                      f.Handle().GetPath());
	}
}

} // namespace

DUCKDB_V2_ERROR duckdb_v2_file_read_at(duckdb_v2_file_handle file, void *buffer, idx_t buffer_size, idx_t location,
                                       idx_t *bytes_read, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(buffer);
	DUCKDB_CHECK_ARG(bytes_read);
	*bytes_read = 0;
	return WithErrorHandler(err, [&]() {
		auto &f = *Convert(file);
		// Reading a file that cannot seek would move its position.
		RequireSeekable(f, "read");
		// A registered file system reads like pread, and says where the file ends without being asked its size.
		if (auto read = TryReadVirtualFileAt(f.Handle(), buffer, buffer_size, location)) {
			*bytes_read = *read;
			return;
		}
		// The engine's positional read is all or nothing, so a read crossing the end of the file is clamped to it.
		auto count = buffer_size;
		if (count > duckdb::NumericLimits<idx_t>::Maximum() - location || location + count > f.known_size) {
			// The file may have grown since it last reported its size.
			count = ClampToEnd(f, buffer_size, location);
		}
		if (count > 0) {
			try {
				f.Handle().Read(f.query, buffer, count, location);
			} catch (duckdb::IOException &) {
				// The file may have shrunk since, through another handle: retry once up to where it ends now.
				auto clamped = ClampToEnd(f, buffer_size, location);
				if (clamped >= count) {
					throw;
				}
				count = clamped;
				if (count > 0) {
					f.Handle().Read(f.query, buffer, count, location);
				}
			}
		}
		if (count == 0 && buffer_size > 0 && f.known_size == 0) {
			// A special file, such as one in /proc, reports a size of 0 whatever it holds.
			count = ReadThroughPosition(f, buffer, buffer_size, location);
		}
		*bytes_read = count;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_write_at(duckdb_v2_file_handle file, const void *buffer, idx_t buffer_size,
                                        idx_t location, idx_t *bytes_written, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(buffer);
	DUCKDB_CHECK_ARG(bytes_written);
	*bytes_written = 0;
	return WithErrorHandler(err, [&]() {
		auto *data = const_cast<void *>(buffer); // NOLINT: the engine's signature is not const-correct
		auto &f = *Convert(file);
		// Writing a file that cannot seek would move its position.
		RequireSeekable(f, "write");
		// The engine's positional write is all or nothing.
		f.Handle().Write(f.query, data, buffer_size, location);
		*bytes_written = buffer_size;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_tell(duckdb_v2_file_handle file, idx_t *position, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(position);
	return WithErrorHandler(err, [&]() { *position = Convert(file)->Handle().SeekPosition(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_size(duckdb_v2_file_handle file, idx_t *size, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(size);
	return WithErrorHandler(err, [&]() { *size = Convert(file)->Handle().GetFileSize(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_create(duckdb_v2_file_metadata_handle *metadata,
                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	*metadata = nullptr;
	return WithErrorHandler(err, [&]() { *metadata = Convert(duckdb::make_uniq<CV2FileMetadata>().release()); });
}

DUCKDB_V2_ERROR duckdb_v2_file_stat(duckdb_v2_file_handle file, duckdb_v2_file_metadata_handle *metadata,
                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	DUCKDB_CHECK_ARG(metadata);
	*metadata = nullptr;
	return WithErrorHandler(err, [&]() {
		auto result = duckdb::make_uniq<CV2FileMetadata>(Convert(file)->Handle().Stats());
		*metadata = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_seek(duckdb_v2_file_handle file, idx_t position, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	return WithErrorHandler(err, [&]() { Convert(file)->Handle().Seek(position); });
}

DUCKDB_V2_ERROR duckdb_v2_file_sync(duckdb_v2_file_handle file, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	return WithErrorHandler(err, [&]() { Convert(file)->Handle().Sync(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_truncate(duckdb_v2_file_handle file, idx_t size, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	return WithErrorHandler(err, [&]() {
		auto &f = *Convert(file);
		f.Handle().Truncate(FileSizeFromCaller(size, "The size to truncate to"));
		// What a read knew about the end of the file is gone.
		f.known_size = 0;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_abort(duckdb_v2_file_handle file, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	return WithErrorHandler(err, [&]() { Convert(file)->Handle().AbortWrite(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_close(duckdb_v2_file_handle file, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(file);
	return WithErrorHandler(err, [&]() { Convert(file)->Handle().Close(); });
}

//----------------------------------------------------------------------------------------------------------------------
// File Metadata
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_file_metadata_as_view(duckdb_v2_file_metadata_handle metadata,
                                                duckdb_v2_file_metadata_view_handle *view,
                                                duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_ARG(view);
	*view = nullptr;
	return WithErrorHandler(err, [&]() { *view = ConvertView(Convert(metadata)); });
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_view_get_type(duckdb_v2_file_metadata_view_handle metadata,
                                                      DUCKDB_V2_FILE_TYPE *type, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { *type = Convert(metadata)->Type(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_view_get_size(duckdb_v2_file_metadata_view_handle metadata, idx_t *size,
                                                      bool *is_known, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_ARG(size);
	DUCKDB_CHECK_ARG(is_known);
	return WithErrorHandler(err, [&]() {
		auto &info = *Convert(metadata);
		*is_known = info.HasSize();
		*size = info.HasSize() ? duckdb::NumericCast<idx_t>(info.data.file_size) : 0;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_view_get_last_modified(duckdb_v2_file_metadata_view_handle metadata,
                                                               int64_t *last_modified, bool *is_known,
                                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_ARG(last_modified);
	DUCKDB_CHECK_ARG(is_known);
	return WithErrorHandler(err, [&]() {
		auto &info = *Convert(metadata);
		*is_known = info.HasLastModified();
		*last_modified = info.HasLastModified() ? info.data.last_modification_time.value : 0;
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_view_get_version_tag(duckdb_v2_file_metadata_view_handle metadata,
                                                             const char **version_tag, idx_t *version_tag_length,
                                                             bool *is_known, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_ARG(version_tag);
	DUCKDB_CHECK_ARG(version_tag_length);
	DUCKDB_CHECK_ARG(is_known);
	*version_tag = nullptr;
	*version_tag_length = 0;
	return WithErrorHandler(err, [&]() {
		auto &info = *Convert(metadata);
		*is_known = info.HasVersionTag();
		if (info.HasVersionTag()) {
			SetStringOut(version_tag, version_tag_length, info.data.version_tag);
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_view_get_value(duckdb_v2_file_metadata_view_handle metadata, const char *name,
                                                       idx_t name_length, duckdb_v2_value_handle *value,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	DUCKDB_CHECK_ARG(value);
	*value = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &values = Convert(metadata)->data.extended_file_info;
		auto entry = values.find(duckdb::string(Convert(name, name_length)));
		if (entry != values.end()) {
			*value = Convert(new duckdb::Value(entry->second));
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_set_value(duckdb_v2_file_metadata_handle metadata, const char *name,
                                                  idx_t name_length, duckdb_v2_value_handle value,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	DUCKDB_CHECK_ARG(value);
	return WithErrorHandler(err, [&]() {
		auto key = duckdb::string(Convert(name, name_length));
		if (key.empty()) {
			throw duckdb::InvalidInputException("A file metadata value name cannot be empty.");
		}
		if (CV2FileMetadata::IsReservedName(key)) {
			throw duckdb::InvalidInputException("\"%s\" names one of the typed fields of the file metadata, which "
			                                    "has a setter of its own",
			                                    key);
		}
		Convert(metadata)->data.extended_file_info[key] = *Convert(value);
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_copy(duckdb_v2_file_metadata_handle target,
                                             duckdb_v2_file_metadata_view_handle source,
                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(target);
	DUCKDB_CHECK_ARG(source);
	return WithErrorHandler(err, [&]() {
		auto &target_metadata = *Convert(target);
		auto &source_metadata = *Convert(source);
		if (&target_metadata != &source_metadata) {
			target_metadata = source_metadata;
		}
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_set_type(duckdb_v2_file_metadata_handle metadata, DUCKDB_V2_FILE_TYPE type,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	return WithErrorHandler(err, [&]() {
		if (!IsFileType(type)) {
			throw duckdb::InvalidInputException("'%d' is not a file type.", static_cast<int>(type));
		}
		Convert(metadata)->data.file_type = CV2FileMetadata::ToEngineType(type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_set_size(duckdb_v2_file_metadata_handle metadata, idx_t size,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	return WithErrorHandler(err,
	                        [&]() { Convert(metadata)->data.file_size = FileSizeFromCaller(size, "The file size"); });
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_set_last_modified(duckdb_v2_file_metadata_handle metadata,
                                                          int64_t last_modified, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	return WithErrorHandler(
	    err, [&]() { Convert(metadata)->data.last_modification_time = duckdb::timestamp_t(last_modified); });
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_set_version_tag(duckdb_v2_file_metadata_handle metadata,
                                                        const char *version_tag, idx_t version_tag_length,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(metadata);
	DUCKDB_CHECK_STR_ARG(version_tag, version_tag_length);
	return WithErrorHandler(
	    err, [&]() { Convert(metadata)->data.version_tag = duckdb::string(Convert(version_tag, version_tag_length)); });
}

DUCKDB_V2_ERROR duckdb_v2_file_metadata_destroy(duckdb_v2_file_metadata_handle *metadata) {
	return WithErrorHandler(nullptr, [&]() {
		if (!metadata) {
			return;
		}
		if (*metadata) {
			delete Convert(*metadata);
			*metadata = nullptr;
		}
	});
}

//----------------------------------------------------------------------------------------------------------------------
// File Listing
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_file_listing_create(duckdb_v2_file_listing_handle *listing,
                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	*listing = nullptr;
	return WithErrorHandler(err, [&]() { *listing = Convert(duckdb::make_uniq<CV2FileListing>().release()); });
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_add_entry(duckdb_v2_file_listing_handle listing, const char *path,
                                                 idx_t path_length, DUCKDB_V2_FILE_TYPE type,
                                                 duckdb_v2_file_metadata_view_handle metadata,
                                                 duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	DUCKDB_CHECK_STR_ARG(path, path_length);
	return WithErrorHandler(err, [&]() {
		if (!IsFileType(type)) {
			throw duckdb::InvalidInputException("'%d' is not a file type.", static_cast<int>(type));
		}
		auto entry_path = duckdb::string(Convert(path, path_length));
		if (entry_path.empty()) {
			throw duckdb::InvalidInputException("A listing entry cannot have an empty path.");
		}
		CV2FileMetadata entry_metadata;
		if (metadata) {
			entry_metadata = *Convert(metadata);
		}
		entry_metadata.data.file_type = CV2FileMetadata::ToEngineType(type);
		Convert(listing)->Add(std::move(entry_path), std::move(entry_metadata));
	});
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_as_view(duckdb_v2_file_listing_handle listing,
                                               duckdb_v2_file_listing_view_handle *view,
                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	DUCKDB_CHECK_ARG(view);
	*view = nullptr;
	return WithErrorHandler(err, [&]() { *view = ConvertView(Convert(listing)); });
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_view_get_entry_count(duckdb_v2_file_listing_view_handle listing, idx_t *count,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(listing)->entries.size(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_view_get_entry_path(duckdb_v2_file_listing_view_handle listing, idx_t index,
                                                           const char **path, idx_t *path_length,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	DUCKDB_CHECK_ARG(path);
	DUCKDB_CHECK_ARG(path_length);
	*path = nullptr;
	*path_length = 0;
	const char *function = __func__;
	return WithErrorHandler(err, [&]() { SetStringOut(path, path_length, EntryAt(listing, index, function).path); });
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_view_get_entry_type(duckdb_v2_file_listing_view_handle listing, idx_t index,
                                                           DUCKDB_V2_FILE_TYPE *type,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	DUCKDB_CHECK_ARG(type);
	const char *function = __func__;
	return WithErrorHandler(err, [&]() { *type = EntryAt(listing, index, function).metadata->Type(); });
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_view_get_entry_metadata(duckdb_v2_file_listing_view_handle listing, idx_t index,
                                                               duckdb_v2_file_metadata_view_handle *metadata,
                                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(listing);
	DUCKDB_CHECK_ARG(metadata);
	*metadata = nullptr;
	const char *function = __func__;
	return WithErrorHandler(err, [&]() { *metadata = ConvertView(EntryAt(listing, index, function).metadata.get()); });
}

DUCKDB_V2_ERROR duckdb_v2_file_listing_destroy(duckdb_v2_file_listing_handle *listing) {
	return WithErrorHandler(nullptr, [&]() {
		if (!listing) {
			return;
		}
		if (*listing) {
			delete Convert(*listing);
			*listing = nullptr;
		}
	});
}

//----------------------------------------------------------------------------------------------------------------------
// Destroy
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_file_destroy(duckdb_v2_file_handle *file_handle) {
	return WithErrorHandler(nullptr, [&]() {
		if (!file_handle) {
			return;
		}
		if (*file_handle) {
			auto file = Convert(*file_handle);
			*file_handle = nullptr;
			// Close explicitly: a file system may treat a handle destroyed unclosed as an abandoned write.
			std::exception_ptr close_error;
			try {
				if (file->handle) {
					file->handle->Close();
				}
			} catch (...) {
				close_error = std::current_exception();
			}
			delete file;
			if (close_error) {
				std::rethrow_exception(close_error);
			}
		}
	});
}
