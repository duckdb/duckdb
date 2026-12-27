#include "duckdb/execution/operator/persistent/copy_output_lifecycle.hpp"
#include "duckdb/common/virtual_file_system.hpp"

#include "duckdb/common/enums/file_sync_mode.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings/storage.hpp"

#include <algorithm>

namespace duckdb {

CopyOutputLifecycle::CopyOutputLifecycle(ClientContext &context_p, bool fsync_p)
    : context(context_p), fsync(fsync_p && Settings::Get<FsyncModeSetting>(context_p) != FileSyncMode::NONE) {
}

CopyOutputLifecycle::~CopyOutputLifecycle() {
	try {
		Cleanup();
	} catch (...) { // NOLINT
	}
}

CopyOutputOwnership CopyOutputLifecycle::GetOwnership(const string &path) const {
	auto &fs = FileSystem::GetFileSystem(context);
	// checking a remote path costs a request for every output file, so a remote output is kept like an existing one
	if (fs.IsRemoteFile(path) || fs.FileExists(path) || fs.DirectoryExists(path) || fs.IsPipe(path)) {
		return CopyOutputOwnership::PRESERVE;
	}
	return CopyOutputOwnership::REMOVE_ON_FAILURE;
}

void CopyOutputLifecycle::Cleanup() {
	vector<string> files_to_remove;
	vector<string> directories_to_remove;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		if (successful) {
			return;
		}
		for (auto &file : files) {
			if (file.ownership == CopyOutputOwnership::REMOVE_ON_FAILURE) {
				files_to_remove.push_back(std::move(file.path));
			}
		}
		directories_to_remove = std::move(created_directories);
	}

	auto &fs = FileSystem::GetFileSystem(context);
	if (!files_to_remove.empty()) {
		try {
			fs.RemoveFiles(files_to_remove);
		} catch (...) { // NOLINT
			for (auto &file : files_to_remove) {
				try {
					fs.TryRemoveFile(file);
				} catch (...) { // NOLINT
				}
			}
		}
	}

	std::sort(directories_to_remove.begin(), directories_to_remove.end(), [](const string &left, const string &right) {
		if (left.size() != right.size()) {
			return left.size() > right.size();
		}
		return left < right;
	});
	directories_to_remove.erase(std::unique(directories_to_remove.begin(), directories_to_remove.end()),
	                            directories_to_remove.end());
	for (auto &directory : directories_to_remove) {
		try {
			fs.RemoveDirectoryExtended(directory, {RemoveDirectoryMode::SINGLE});
		} catch (...) { // NOLINT
		}
	}
}

static string ParentDirectory(FileSystem &fs, const string &path) {
	auto separator = fs.PathSeparator(path);
	auto end = path.find_last_not_of(separator);
	if (end == string::npos) {
		return path;
	}
	auto pos = path.find_last_of(separator, end);
	if (pos == string::npos) {
		return ".";
	}
	// the separators that end a scheme stay, so the directory keeps the file system of the path
	auto scheme_end = path.find_last_not_of(separator, pos);
	if (scheme_end != string::npos && path[scheme_end] == ':') {
		return path.substr(0, pos + 1);
	}
	return pos == 0 ? separator : path.substr(0, pos);
}

// The file system that handles a path, which syncs the directory of that path
static BaseFileSystem &FindFileSystem(ClientContext &context, const string &path) {
	return VirtualFileSystem::Get(context).FindFileSystem(context.GetContext(), path);
}

bool CopyOutputLifecycle::RegisterFile(string path) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto ownership = GetOwnership(path);
	// remote files and pipes are not synced
	auto synced = fsync && !fs.IsRemoteFile(path) && !fs.IsPipe(path);
	optional_ptr<BaseFileSystem> file_system;
#ifndef _WIN32
	if (synced) {
		auto directory = ParentDirectory(fs, path);
		// a directory the session may not access fails before the file is opened
		fs.VerifyCanAccessDirectory(directory);
		// the file system that opens the file syncs its directory, also after a rename
		file_system = FindFileSystem(context, path);
		if (ownership == CopyOutputOwnership::PRESERVE && !IsDirectorySynced(directory, *file_system)) {
			// a directory that cannot be synced fails before its first existing file is overwritten
			fs.SyncDirectory(directory, file_system);
			annotated_lock_guard<annotated_mutex> guard(lock);
			synced_directories[directory].insert(*file_system);
		}
	}
#endif
	annotated_lock_guard<annotated_mutex> guard(lock);
	files.push_back({std::move(path), ownership, file_system});
	return synced;
}

void CopyOutputLifecycle::RegisterCreatedDirectory(string path) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	created_directories.push_back(std::move(path));
}

void CopyOutputLifecycle::RegisterRemovedFiles(const vector<string> &paths) {
	if (!fsync) {
		return;
	}
	directory_file_systems_t directories;
	for (auto &path : paths) {
		if (!FileSystem::IsRemoteFile(path)) {
			// the file system of a file is found before the removal, as a claim can end with the file
			AddDirectoryPath(directories, path);
		}
	}
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &directory : directories) {
		removed_file_directories[directory.first].insert(directory.second.begin(), directory.second.end());
	}
}

optional_ptr<BaseFileSystem> CopyOutputLifecycle::GetSyncedFileSystem(const string &path) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &file : files) {
		if (file.path == path) {
			return file.file_system;
		}
	}
	return nullptr;
}

bool CopyOutputLifecycle::IsDirectorySynced(const string &directory, BaseFileSystem &file_system) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = synced_directories.find(directory);
	return entry != synced_directories.end() && entry->second.find(file_system) != entry->second.end();
}

void CopyOutputLifecycle::AddDirectoryPath(directory_file_systems_t &directories, const string &path) const {
	auto &fs = FileSystem::GetFileSystem(context);
	directories[ParentDirectory(fs, path)].insert(FindFileSystem(context, path));
}

void CopyOutputLifecycle::MoveFile(const string &path, const string &new_path) {
	auto &fs = FileSystem::GetFileSystem(context);
#ifndef _WIN32
	auto file_system = GetSyncedFileSystem(path);
	if (file_system) {
		// a directory that cannot be synced fails before the rename publishes the file
		fs.SyncDirectory(ParentDirectory(fs, new_path), file_system);
	}
#endif
	// the replacement of an existing file is kept on failure, as the replaced file is gone
	auto replaced = GetOwnership(new_path) == CopyOutputOwnership::PRESERVE;
	fs.MoveFile(path, new_path);
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &file : files) {
		if (file.path == path) {
			file.path = new_path;
			if (replaced) {
				file.ownership = CopyOutputOwnership::PRESERVE;
			}
		}
	}
}

void CopyOutputLifecycle::SyncDirectories() {
#ifndef _WIN32
	if (!fsync) {
		return;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	vector<string> created;
	directory_file_systems_t directories;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		directories = removed_file_directories;
		for (auto &file : files) {
			if (file.file_system) {
				directories[ParentDirectory(fs, file.path)].insert(*file.file_system);
			}
		}
		for (auto &directory : created_directories) {
			if (!FileSystem::IsRemoteFile(directory)) {
				created.push_back(directory);
			}
		}
	}
	for (auto &directory : created) {
		AddDirectoryPath(directories, directory);
	}
	// a directory is synced once by every file system that changed it
	for (auto &directory : directories) {
		for (auto &file_system : directory.second) {
			fs.SyncDirectory(directory.first, file_system.get());
		}
	}
#endif
}

void CopyOutputLifecycle::MarkSuccessful() noexcept {
	annotated_lock_guard<annotated_mutex> guard(lock);
	successful = true;
}

} // namespace duckdb
