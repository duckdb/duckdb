#include "duckdb/execution/operator/persistent/copy_output_lifecycle.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/main/client_context.hpp"

#include <algorithm>

namespace duckdb {

CopyToFileSinkState::CopyToFileSinkState(ClientContext &context, const PhysicalOperator &writer)
    : output_lifecycle(context.RegisterCopyOutput(writer)) {
}

shared_ptr<CopyOutputLifecycle> CopyOutputLifecycle::Get(const PhysicalOperator &writer) {
	if (writer.type != PhysicalOperatorType::COPY_TO_FILE && writer.type != PhysicalOperatorType::BATCH_COPY_TO_FILE) {
		throw InternalException("Expected a COPY TO file writer");
	}
	return writer.sink_state->Cast<CopyToFileSinkState>().output_lifecycle;
}

CopyOutputLifecycle::CopyOutputLifecycle(ClientContext &context_p) : context(context_p) {
}

CopyOutputLifecycle::~CopyOutputLifecycle() {
	FinishStatement(false);
}

void CopyOutputLifecycle::FinishStatement(bool publish_finalized) noexcept {
	try {
		Cleanup(publish_finalized);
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

void CopyOutputLifecycle::Cleanup(bool publish_finalized) {
	vector<string> files_to_remove;
	vector<string> directories_to_remove;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		if (state == State::PUBLISHED || state == State::ABORTED) {
			return;
		}
		if (publish_finalized && state == State::FINALIZED) {
			state = State::PUBLISHED;
			return;
		}
		state = State::ABORTED;
		for (auto &file : files) {
			if (file.second == CopyOutputOwnership::REMOVE_ON_FAILURE) {
				files_to_remove.push_back(file.first);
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

void CopyOutputLifecycle::RegisterFile(string path) {
	auto ownership = GetOwnership(path);
	annotated_lock_guard<annotated_mutex> guard(lock);
	files.emplace(std::move(path), ownership);
}

void CopyOutputLifecycle::MoveFile(const string &source, const string &target) {
	auto &fs = FileSystem::GetFileSystem(context);
	if (source == target) {
		fs.MoveFile(source, target);
		return;
	}
	auto ownership = GetOwnership(target);
	annotated_lock_guard<annotated_mutex> guard(lock);
	// Allocate the destination record before the rename. A failed rename leaves the source under cleanup.
	auto &destination = files.emplace(target, CopyOutputOwnership::PRESERVE).first->second;
	auto original = files.find(source);
	fs.MoveFile(source, target);
	if (original != files.end()) {
		destination = ownership;
		files.erase(original);
	}
}

void CopyOutputLifecycle::RegisterCreatedDirectory(string path) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	created_directories.push_back(std::move(path));
}

void CopyOutputLifecycle::MarkFinalized() noexcept {
	annotated_lock_guard<annotated_mutex> guard(lock);
	D_ASSERT(state == State::WRITING);
	state = State::FINALIZED;
}

void CopyOutputLifecycle::AcceptFiles(const vector<string> &paths) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (state != State::FINALIZED && state != State::PUBLISHED) {
		throw InvalidInputException("COPY files can only be accepted after the write has finalized");
	}
	// Validate the whole batch before transferring any of its files.
	for (auto &path : paths) {
		if (files.find(path) == files.end()) {
			throw InvalidInputException("Cannot accept unregistered COPY output file \"%s\"", path);
		}
	}
	for (auto &path : paths) {
		files.at(path) = CopyOutputOwnership::PRESERVE;
	}
}

} // namespace duckdb
