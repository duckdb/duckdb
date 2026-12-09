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

void CSVSequentialBufferManager::ReadNextAndCacheIt(unique_lock<mutex> &parallel_lock, const optional_idx target_pos) {
	D_ASSERT(parallel_lock.owns_lock() && !reading);
	D_ASSERT(last_buffer);
	if (last_buffer->IsCSVFileLastBuffer()) {
		done = true;
		return;
	}
	// Reading decompresses up to a buffer of the file. The lock is not held meanwhile: the scanners of the file take
	// it for the buffers that are cached, and so does whoever asks whether its next buffer is
	const auto previous_buffer = last_buffer;
	const auto buffer_count = cached_buffers.size();
	reading = true;
	shared_ptr<CSVBuffer> next_buffer;
	parallel_lock.unlock();
	try {
		next_buffer = previous_buffer->Next(*file_handle, buffer_size);
	} catch (...) {
		parallel_lock.lock();
		FinishRead(parallel_lock);
		throw;
	}
	parallel_lock.lock();
	try {
		if (last_buffer != previous_buffer || cached_buffers.size() != buffer_count) {
			// the scan this buffer was read for is over, and its buffers were released
		} else if (!next_buffer) {
			last_buffer->last_buffer = true;
			done = true;
		} else {
			cached_buffers.emplace_back(next_buffer);
			last_buffer = std::move(next_buffer);
			if (target_pos.IsValid() && cached_buffers.size() <= target_pos.GetIndex()) {
				// we are reading our way to a buffer further into the file, as after a restart: the buffers on the
				// way are treated like the ones behind the reader
				UnpinPrevious(cached_buffers.size() - 1);
			}
		}
	} catch (...) {
		// the threads that wait for this read do not wait for it forever
		FinishRead(parallel_lock);
		throw;
	}
	FinishRead(parallel_lock);
}

void CSVSequentialBufferManager::FinishRead(unique_lock<mutex> &parallel_lock) {
	reading = false;
	read_finished.notify_all();
	// Every route that reads the file ends here: a scan that waits for this buffer does not have to know who read it.
	// The listener reschedules tasks, which takes the lock of the executor. The executor holds that lock while it
	// asks the scan for its progress, and the scan asks us while it holds its own: the listener is called without
	// our lock
	const auto listener = read_listener.lock();
	if (!listener) {
		return;
	}
	parallel_lock.unlock();
	listener->InputAdvanced();
	parallel_lock.lock();
}

void CSVSequentialBufferManager::SetReadListener(const weak_ptr<InputListener> &listener,
                                                 const idx_t first_scan_buffer_p) {
	lock_guard<mutex> parallel_lock(main_mutex);
	read_listener = listener;
	windowed_scan = true;
	scan_window_buffers = ScanWindowBuffersForThreads();
	first_scan_buffer = first_scan_buffer_p;
	window_start = 0;
	if (is_pipe) {
		// cannot be read again: it keeps what it has read, as before
		return;
	}
	// The buffers before the first part hold rows that were skipped. No part starts in them and no scan returns
	// them, so they would be kept until the file is done. A later scan of the file finds them released and reads
	// the file from its start, see GetBuffer
	for (idx_t buffer_idx = 0; buffer_idx < first_scan_buffer && buffer_idx < cached_buffers.size(); buffer_idx++) {
		cached_buffers[buffer_idx].reset();
	}
}

idx_t CSVSequentialBufferManager::ScanWindowBuffers() const {
	lock_guard<mutex> parallel_lock(main_mutex);
	return windowed_scan ? scan_window_buffers : ScanWindowBuffersForThreads();
}

idx_t CSVSequentialBufferManager::ScanWindowStart() {
	// the buffers before the first part of the scan were released when the window was set up, but for a pipe
	window_start = MaxValue(window_start, first_scan_buffer);
	while (window_start < cached_buffers.size() && !cached_buffers[window_start]) {
		window_start++;
	}
	return window_start;
}

bool CSVSequentialBufferManager::InScanWindow(const idx_t buffer_idx) {
	lock_guard<mutex> parallel_lock(main_mutex);
	if (!windowed_scan || cached_buffers.empty()) {
		// an empty cache is read from the start of the file by the scan that asks, see GetBuffer
		return true;
	}
	return buffer_idx < ScanWindowStart() + scan_window_buffers;
}

void CSVSequentialBufferManager::BuffersReleased() {
	if (!windowed_scan) {
		return;
	}
	// ResetBuffer is called with the lock of the scan of the file held, and so are we: the listener only takes note
	const auto listener = read_listener.lock();
	if (listener) {
		listener->InputReleased();
	}
}

void CSVSequentialBufferManager::Restart() {
	cached_buffers.clear();
	reset_when_possible.clear();
	window_start = 0;
	file_handle->Reset();
	last_buffer = nullptr;
	done = false;
	global_csv_pos = 0;
	Initialize();
}

shared_ptr<CSVBufferHandle> CSVSequentialBufferManager::GetBuffer(const idx_t pos) {
	unique_lock<mutex> parallel_lock(main_mutex);
	while (true) {
		const bool buffer_released = pos < cached_buffers.size() && !cached_buffers[pos];
		const bool restart = cached_buffers.empty() || buffer_released;
		if (!restart && pos < cached_buffers.size()) {
			break;
		}
		if (reading) {
			// another thread is reading the next buffer - what we need is known when it is done
			read_finished.wait(parallel_lock);
			continue;
		}
		if (restart) {
			// The buffers were released by an earlier scan of this file (a recursive CTE, a prepared statement that
			// is executed again). That scan may have stopped anywhere in the file, so we read it from the start
			// again. The cache can also be emptied after this scan has skipped its first rows: the global state of
			// the earlier scan is only destroyed once the one of this scan exists
			if (!is_pipe) {
				Restart();
				continue;
			}
			if (pos == 0 || buffer_released) {
				// a pipe cannot be read again. Its first buffer is cached when the manager is created, so an empty
				// cache also means that an earlier scan released it
				throw InvalidInputException("Recursive CTEs are not allowed when using piped csv files");
			}
		}
		if (done) {
			return nullptr;
		}
		if (cached_buffers.empty()) {
			// a pipe whose cache was emptied, asked for a buffer behind its first one: there is nothing to read on
			// from
			return nullptr;
		}
		// the lock was released meanwhile: look at the cache again
		ReadNextAndCacheIt(parallel_lock, pos);
	}
	UnpinPrevious(pos);
	return cached_buffers[pos]->Pin(*file_handle);
}

bool CSVSequentialBufferManager::TryGetBufferInfo(const idx_t pos, idx_t &actual_size, bool &is_last_buffer) {
	lock_guard<mutex> parallel_lock(main_mutex);
	if (pos >= cached_buffers.size() || !cached_buffers[pos]) {
		return false;
	}
	actual_size = cached_buffers[pos]->GetBufferSize();
	is_last_buffer = cached_buffers[pos]->IsCSVFileLastBuffer();
	return true;
}

bool CSVSequentialBufferManager::IsBufferAvailable(const idx_t pos) {
	lock_guard<mutex> parallel_lock(main_mutex);
	// Only a buffer behind the ones that were read so far is not. A buffer that an earlier scan released makes
	// GetBuffer read the file from its start, which is not something to read ahead
	return pos < cached_buffers.size() || cached_buffers.empty() || done;
}

bool CSVSequentialBufferManager::ReadAhead(const idx_t pos, const idx_t scan_generation_p) {
	unique_lock<mutex> parallel_lock(main_mutex);
	if (scan_generation_p != scan_generation) {
		// asked for by an earlier scan of the file
		return true;
	}
	if (reading) {
		return false;
	}
	if (pos != cached_buffers.size() || !last_buffer || done) {
		// read meanwhile, or not the next buffer: a caller that asked before the buffer it waited for was read must
		// not read another one, which nothing has asked for
		return true;
	}
	if (windowed_scan && pos > ScanWindowStart() + scan_window_buffers) {
		// Behind the buffer the rows of the window end in. No part that is handed out waits for it, see
		// InScanWindow: reading it would have the file keep more than RetainedBufferLimit buffers
		return true;
	}
	ReadNextAndCacheIt(parallel_lock);
	return true;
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
		window_start = 0;
		last_buffer = nullptr;
		return;
	}
	D_ASSERT(cached_buffers[buffer_idx]);
	// the first buffer of the scan has no buffer before it whose parts could still read on into it
	const bool first_of_scan = buffer_idx == 0 || (windowed_scan && buffer_idx == first_scan_buffer);
	if (first_of_scan && cached_buffers.size() > buffer_idx + 1) {
		cached_buffers[buffer_idx].reset();
		idx_t cur_buffer = buffer_idx + 1;
		while (reset_when_possible.find(cur_buffer) != reset_when_possible.end()) {
			cached_buffers[cur_buffer].reset();
			reset_when_possible.erase(cur_buffer);
			cur_buffer++;
		}
		BuffersReleased();
		return;
	}
	// We only reset if previous one was also already reset
	if (first_of_scan || cached_buffers[buffer_idx - 1]) {
		reset_when_possible.insert(buffer_idx);
		return;
	}
	if (cached_buffers[buffer_idx]->last_buffer) {
		// We clear the whole shebang
		cached_buffers.clear();
		reset_when_possible.clear();
		window_start = 0;
		BuffersReleased();
		return;
	}
	cached_buffers[buffer_idx].reset();
	idx_t cur_buffer = buffer_idx + 1;
	while (reset_when_possible.find(cur_buffer) != reset_when_possible.end()) {
		cached_buffers[cur_buffer].reset();
		reset_when_possible.erase(cur_buffer);
		cur_buffer++;
	}
	BuffersReleased();
}

void CSVSequentialBufferManager::StartScan(bool per_file_single_threaded_p) {
	lock_guard<mutex> parallel_lock(main_mutex);
	per_file_single_threaded = per_file_single_threaded_p;
	scan_generation++;
	// The buffers an earlier scan asked to release are not released behind this scan: it reads them itself
	reset_when_possible.clear();
	// and the earlier scan is not told about what this one reads
	read_listener.reset();
	windowed_scan = false;
	first_scan_buffer = 0;
	window_start = 0;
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
