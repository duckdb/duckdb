#include "duckdb/execution/operator/csv_scanner/csv_sequential_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer.hpp"

namespace duckdb {

CSVSequentialBufferManager::CSVSequentialBufferManager(ClientContext &context_p, const CSVReaderOptions &options,
                                                       const OpenFileInfo &file_p, bool per_file_single_threaded_p,
                                                       unique_ptr<CSVFileHandle> file_handle_p)
    : CSVBufferManager(context_p, options, file_p, per_file_single_threaded_p, std::move(file_handle_p)) {
	is_pipe = file_handle->IsPipe();
	Initialize();
}

void CSVSequentialBufferManager::Initialize() {
	if (cached_buffers.empty()) {
		cached_buffers.emplace_back(make_shared_ptr<CSVBuffer>(context, buffer_size, *file_handle, global_csv_pos));
		last_buffer = cached_buffers.front();
	}
}

bool CSVSequentialBufferManager::ReadNextAndCacheIt() {
	D_ASSERT(last_buffer);
	for (idx_t i = 0; i < 2; i++) {
		if (!last_buffer->IsCSVFileLastBuffer()) {
			auto maybe_last_buffer = last_buffer->Next(*file_handle, buffer_size);
			if (!maybe_last_buffer) {
				last_buffer->last_buffer = true;
				return false;
			}
			last_buffer = std::move(maybe_last_buffer);
			cached_buffers.emplace_back(last_buffer);
			return true;
		}
	}
	return false;
}

void CSVSequentialBufferManager::Restart() {
	cached_buffers.clear();
	reset_when_possible.clear();
	file_handle->Reset();
	last_buffer = nullptr;
	done = false;
	global_csv_pos = 0;
	Initialize();
}

shared_ptr<CSVBufferHandle> CSVSequentialBufferManager::GetBuffer(const idx_t pos) {
	lock_guard<mutex> parallel_lock(main_mutex);
	const bool buffer_released = pos < cached_buffers.size() && !cached_buffers[pos];
	if (cached_buffers.empty() || buffer_released) {
		// The buffers were released by an earlier scan of this file (a recursive CTE, a prepared statement that is
		// executed again). That scan may have stopped anywhere in the file, so we read it from the start again. The
		// cache can also be emptied after this scan has skipped its first rows: the global state of the earlier scan
		// is only destroyed once the one of this scan exists
		if (!is_pipe) {
			Restart();
		} else if (pos == 0 || buffer_released) {
			// a pipe cannot be read again. Its first buffer is cached when the manager is created, so an empty
			// cache also means that an earlier scan released it
			throw InvalidInputException("Recursive CTEs are not allowed when using piped csv files");
		}
	}
	while (pos >= cached_buffers.size()) {
		if (done) {
			return nullptr;
		}
		if (!ReadNextAndCacheIt()) {
			done = true;
		} else if (cached_buffers.size() <= pos) {
			// we are reading our way to a buffer further into the file, as after a restart: the buffers on the way
			// are treated like the ones behind the reader
			UnpinPrevious(cached_buffers.size() - 1);
		}
	}
	UnpinPrevious(pos);
	return cached_buffers[pos]->Pin(*file_handle);
}

void CSVSequentialBufferManager::UnpinPrevious(const idx_t pos) {
	if (pos == 0) {
		return;
	}
	if (ReleasesBehindReader()) {
		// The one thread that reads this file never returns to a buffer it has moved past, and it holds its own pin
		// on what it still parses. These buffers cannot be read from the file again, so unpinning them is not enough:
		// they would stay in memory, or be written to the temporary directory, until the file is done
		cached_buffers[pos - 1].reset();
		return;
	}
	// The scanners hold their own pin on the buffers they read. Without ours, a buffer nobody reads at the moment can
	// be written to the temporary directory
	if (cached_buffers[pos - 1]) {
		cached_buffers[pos - 1]->Unpin();
	}
}

CSVBufferResidency CSVSequentialBufferManager::GetBufferResidency(const idx_t pos,
                                                                  shared_ptr<CSVBufferHandle> &handle) {
	lock_guard<mutex> parallel_lock(main_mutex);
	if (cached_buffers.empty() && !is_pipe) {
		// emptied by an earlier scan of this file - GetBuffer reads the file again
		return CSVBufferResidency::NEEDS_LOAD;
	}
	if (pos < cached_buffers.size()) {
		if (!cached_buffers[pos]) {
			// released by an earlier scan of this file - GetBuffer reads the file again
			return CSVBufferResidency::NEEDS_LOAD;
		}
		if (!cached_buffers[pos]->IsInMemory()) {
			return CSVBufferResidency::NEEDS_LOAD;
		}
		UnpinPrevious(pos);
		handle = cached_buffers[pos]->Pin(*file_handle);
		return CSVBufferResidency::IN_MEMORY;
	}
	if (!cached_buffers.empty() && cached_buffers.back() && cached_buffers.back()->last_buffer) {
		done = true;
	}
	if (done) {
		return CSVBufferResidency::END_OF_FILE;
	}
	return CSVBufferResidency::NEEDS_LOAD;
}

void CSVSequentialBufferManager::ResetBuffer(const idx_t buffer_idx, const idx_t scan_generation_p) {
	lock_guard<mutex> parallel_lock(main_mutex);
	if (scan_generation_p != scan_generation) {
		// A scanner of an earlier scan of this file, which is destroyed after the next scan has started (a recursive
		// CTE). The cache now holds the buffers of that scan: releasing them makes it read the file again
		return;
	}
	if (buffer_idx >= cached_buffers.size()) {
		// Nothing to reset
		return;
	}
	if (ReleasesBehindReader()) {
		if (cached_buffers.size() == 1 && cached_buffers[0]) {
			// the scan never left the first buffer, which the next scan of the file can use as it is
			return;
		}
		// The one scan of this file is over - it released the buffers behind it, the remaining ones go with it. The
		// next scan of the file starts from an empty cache, see GetBuffer
		cached_buffers.clear();
		reset_when_possible.clear();
		last_buffer = nullptr;
		return;
	}
	D_ASSERT(cached_buffers[buffer_idx]);
	if (buffer_idx == 0 && cached_buffers.size() > 1) {
		cached_buffers[buffer_idx].reset();
		idx_t cur_buffer = buffer_idx + 1;
		while (reset_when_possible.find(cur_buffer) != reset_when_possible.end()) {
			cached_buffers[cur_buffer].reset();
			reset_when_possible.erase(cur_buffer);
			cur_buffer++;
		}
		return;
	}
	// We only reset if previous one was also already reset
	if (buffer_idx == 0 || cached_buffers[buffer_idx - 1]) {
		reset_when_possible.insert(buffer_idx);
		return;
	}
	if (cached_buffers[buffer_idx]->last_buffer) {
		// We clear the whole shebang
		cached_buffers.clear();
		reset_when_possible.clear();
		return;
	}
	cached_buffers[buffer_idx].reset();
	idx_t cur_buffer = buffer_idx + 1;
	while (reset_when_possible.find(cur_buffer) != reset_when_possible.end()) {
		cached_buffers[cur_buffer].reset();
		reset_when_possible.erase(cur_buffer);
		cur_buffer++;
	}
}

void CSVSequentialBufferManager::StartScan(bool per_file_single_threaded_p) {
	lock_guard<mutex> parallel_lock(main_mutex);
	per_file_single_threaded = per_file_single_threaded_p;
	scan_generation++;
	// The buffers an earlier scan asked to release are not released behind this scan: it reads them itself
	reset_when_possible.clear();
}

bool CSVSequentialBufferManager::Done() const {
	lock_guard<mutex> parallel_lock(main_mutex);
	return done;
}

void CSVSequentialBufferManager::ResetBufferManager() {
	if (!file_handle->IsPipe()) {
		// If this is not a pipe we reset the buffer manager and restart it when doing the actual scan
		Restart();
	}
}

bool CSVSequentialBufferManager::ReleasesBehindReader() const {
	// A pipe cannot be read again. It keeps the buffers it had before: unpinned behind the reader, and its first
	// buffer cached for the next scan
	return per_file_single_threaded && !sniffing && !is_pipe;
}

} // namespace duckdb
