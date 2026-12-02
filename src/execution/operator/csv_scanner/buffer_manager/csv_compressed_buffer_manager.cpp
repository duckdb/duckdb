#include "duckdb/execution/operator/csv_scanner/csv_compressed_buffer_manager.hpp"

#include "duckdb/common/compression/compressed_file_reader.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer.hpp"
#include "duckdb/parallel/async_result.hpp"

namespace duckdb {

CSVCompressedBufferManager::CSVCompressedBufferManager(ClientContext &context_p, const CSVReaderOptions &options,
                                                       const OpenFileInfo &file_p, bool per_file_single_threaded_p,
                                                       unique_ptr<CSVFileHandle> file_handle_p)
    : CSVBufferManager(context_p, options, file_p, per_file_single_threaded_p, std::move(file_handle_p)),
      reader(*file_handle->GetCompressedReader()) {
	D_ASSERT(reader.BlockSize() == buffer_size);
}

bool CSVCompressedBufferManager::HasPredictableBufferRanges() const {
	return true;
}

shared_ptr<CSVBufferHandle> CSVCompressedBufferManager::GetBuffer(const idx_t buffer_idx) {
	unique_lock<mutex> guard(main_mutex);
	bool helped = false;
	while (true) {
		if (buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx]) {
			UnpinPrevious(buffer_idx);
			return cached_buffers[buffer_idx]->Pin(*file_handle);
		}
		if (loading.find(buffer_idx) != loading.end()) {
			// another thread decodes this buffer: help it, then wait for it
			if (!helped) {
				helped = true;
				guard.unlock();
				reader.HelpDecode(buffer_idx);
				guard.lock();
				continue;
			}
			load_cv.wait(guard);
			continue;
		}
		if (buffer_idx < decoded.size() && decoded[buffer_idx]) {
			if (done && buffer_idx >= cached_buffers.size()) {
				return nullptr;
			}
			throw InternalException("CSV buffer %llu of \"%s\" is needed again after it was released", buffer_idx,
			                        GetFilePath());
		}
		if (buffer_idx > 0 && !reader.GetBlockExtent(buffer_idx).exists) {
			return nullptr;
		}
		break;
	}
	loading.insert(buffer_idx);
	guard.unlock();
	shared_ptr<CSVBuffer> buffer;
	try {
		buffer = make_shared_ptr<CSVBuffer>(context, reader, buffer_size, buffer_idx);
	} catch (...) {
		guard.lock();
		loading.erase(buffer_idx);
		load_cv.notify_all();
		throw;
	}
	guard.lock();
	loading.erase(buffer_idx);
	load_cv.notify_all();
	if (decoded.size() <= buffer_idx) {
		decoded.resize(buffer_idx + 1, false);
	}
	decoded[buffer_idx] = true;
	// the compressed bytes the decoding read count as read from storage
	auto progress = reader.GetProgress();
	if (progress > counted_progress) {
		file_handle->AddStoredBytesRead(progress - counted_progress);
		counted_progress = progress;
	}
	file_handle->AddUncompressedBytesRead(buffer->GetBufferSize());
	if (buffer->GetBufferSize() == 0 && buffer_idx > 0) {
		// the file ends with the buffer before, which was full
		if (buffer_idx - 1 < cached_buffers.size() && cached_buffers[buffer_idx - 1]) {
			cached_buffers[buffer_idx - 1]->last_buffer = true;
		}
		done = true;
		return nullptr;
	}
	if (cached_buffers.size() <= buffer_idx) {
		cached_buffers.resize(buffer_idx + 1);
	}
	cached_buffers[buffer_idx] = buffer;
	if (buffer->last_buffer) {
		done = true;
	}
	UnpinPrevious(buffer_idx);
	return buffer->Pin(*file_handle);
}

void CSVCompressedBufferManager::UnpinPrevious(const idx_t buffer_idx) {
	if (buffer_idx != 0 && (sniffing || per_file_single_threaded) && buffer_idx - 1 < cached_buffers.size() &&
	    cached_buffers[buffer_idx - 1]) {
		// when parsing in parallel the scans unpin the buffers themselves
		cached_buffers[buffer_idx - 1]->Unpin();
	}
}

CSVBufferResidency CSVCompressedBufferManager::GetBufferResidency(const idx_t buffer_idx,
                                                                  shared_ptr<CSVBufferHandle> &handle) {
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx]) {
		UnpinPrevious(buffer_idx);
		handle = cached_buffers[buffer_idx]->Pin(*file_handle);
		return CSVBufferResidency::IN_MEMORY;
	}
	if (loading.find(buffer_idx) != loading.end()) {
		return CSVBufferResidency::NEEDS_LOAD;
	}
	if ((done && buffer_idx >= cached_buffers.size()) ||
	    (buffer_idx > 0 && !reader.GetBlockExtent(buffer_idx).exists)) {
		return CSVBufferResidency::END_OF_FILE;
	}
	return CSVBufferResidency::NEEDS_LOAD;
}

CSVBufferExtent CSVCompressedBufferManager::GetBufferExtent(const idx_t buffer_idx) {
	auto block_extent = reader.GetBlockExtent(buffer_idx);
	CSVBufferExtent extent;
	extent.exists = block_extent.exists || buffer_idx == 0;
	extent.size = block_extent.size;
	extent.is_last = block_extent.is_last;
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx]) {
		// the buffer was decoded, which tells whether it was the last one even for an exact multiple
		extent.size = cached_buffers[buffer_idx]->GetBufferSize();
		extent.is_last = cached_buffers[buffer_idx]->last_buffer;
	} else if (done && buffer_idx >= cached_buffers.size()) {
		extent.exists = false;
	}
	return extent;
}

vector<unique_ptr<AsyncTask>> CSVCompressedBufferManager::ScheduleBufferLoad(const idx_t buffer_idx) {
	{
		lock_guard<mutex> guard(main_mutex);
		if ((buffer_idx < decoded.size() && decoded[buffer_idx]) || loading.find(buffer_idx) != loading.end()) {
			return vector<unique_ptr<AsyncTask>>();
		}
	}
	// the I/O reads the compressed data of the buffer, the scan decodes it
	return reader.ScheduleIO(buffer_idx);
}

void CSVCompressedBufferManager::ResetBuffer(const idx_t buffer_idx) {
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx >= cached_buffers.size() || !cached_buffers[buffer_idx]) {
		// Nothing to reset
		return;
	}
	// a buffer is released once the one before it was: the parts that start there can still read into it. Buffers
	// are decoded out of order, so the one before may not have been decoded yet
	const bool previous_released =
	    buffer_idx == 0
	        ? cached_buffers.size() > 1
	        : decoded[buffer_idx - 1] && (buffer_idx - 1 >= cached_buffers.size() || !cached_buffers[buffer_idx - 1]);
	if (!previous_released) {
		reset_when_possible.insert(buffer_idx);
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

bool CSVCompressedBufferManager::Done() const {
	lock_guard<mutex> guard(main_mutex);
	return done;
}

void CSVCompressedBufferManager::ResetBufferManager() {
	unique_lock<mutex> guard(main_mutex);
	load_cv.wait(guard, [&]() { return loading.empty(); });
	cached_buffers.clear();
	reset_when_possible.clear();
	decoded.clear();
	done = false;
	counted_progress = 0;
	file_handle->Reset();
}

} // namespace duckdb
