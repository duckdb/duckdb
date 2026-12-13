#include "duckdb/execution/operator/persistent/copy_output_lifecycle.hpp"

#include "duckdb/common/enums/file_sync_mode.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"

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
#ifndef _WIN32
	if (synced) {
		auto directory = ParentDirectory(fs, path);
		// a directory the session may not access fails before the file is opened
		fs.VerifyCanAccessDirectory(directory);
		if (ownership == CopyOutputOwnership::PRESERVE) {
			auto &file_system = FindFileSystem(context, path);
			if (!IsDirectorySynced(directory, file_system)) {
				// a directory that cannot be synced fails before its first existing file is overwritten
				fs.SyncDirectory(directory, path);
				annotated_lock_guard<annotated_mutex> guard(lock);
				synced_directories[directory].insert(file_system);
			}
		}
	}
#endif
	annotated_lock_guard<annotated_mutex> guard(lock);
	files.push_back({std::move(path), ownership, synced});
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
	directory_paths_t directories;
	for (auto &path : paths) {
		if (!FileSystem::IsRemoteFile(path)) {
			AddDirectoryPath(directories, path);
		}
	}
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &directory : directories) {
		removed_file_directories[directory.first].insert(directory.second.begin(), directory.second.end());
	}
}

bool CopyOutputLifecycle::IsSynced(const string &path) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	for (auto &file : files) {
		if (file.path == path) {
			return file.synced;
		}
	}
	return false;
}

bool CopyOutputLifecycle::IsDirectorySynced(const string &directory, BaseFileSystem &file_system) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = synced_directories.find(directory);
	return entry != synced_directories.end() && entry->second.find(file_system) != entry->second.end();
}

void CopyOutputLifecycle::AddDirectoryPath(directory_paths_t &directories, const string &path) const {
	auto &fs = FileSystem::GetFileSystem(context);
	directories[ParentDirectory(fs, path)].emplace(FindFileSystem(context, path), path);
}

void CopyOutputLifecycle::MoveFile(const string &path, const string &new_path) {
	auto &fs = FileSystem::GetFileSystem(context);
#ifndef _WIN32
	if (IsSynced(path)) {
		// a directory that cannot be synced fails before the rename publishes the file
		fs.SyncDirectory(ParentDirectory(fs, new_path), path);
		// the file system of the old path renames the file, so it syncs the directory at the end as well
		RegisterRemovedFiles({path});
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
	vector<string> paths;
	directory_paths_t directories;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		for (auto &file : files) {
			if (file.synced) {
				paths.push_back(file.path);
			}
		}
		for (auto &directory : created_directories) {
			if (!FileSystem::IsRemoteFile(directory)) {
				paths.push_back(directory);
			}
		}
		directories = removed_file_directories;
	}
	for (auto &path : paths) {
		AddDirectoryPath(directories, path);
	}
	// a directory is synced once by every file system that has a path in it
	for (auto &directory : directories) {
		for (auto &path : directory.second) {
			fs.SyncDirectory(directory.first, path.second);
		}
	}
#endif
}

void CopyOutputLifecycle::MarkSuccessful() noexcept {
	annotated_lock_guard<annotated_mutex> guard(lock);
	successful = true;
}

} // namespace duckdb
