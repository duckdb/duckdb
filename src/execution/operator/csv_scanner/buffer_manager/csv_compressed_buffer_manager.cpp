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
	shared_ptr<CSVBufferHandle> result;
	TryGetBuffer(buffer_idx, nullptr, result);
	return result;
}

bool CSVCompressedBufferManager::TryLoadBuffer(const idx_t buffer_idx, const InterruptState &interrupt_state) {
	shared_ptr<CSVBufferHandle> result;
	return TryGetBuffer(buffer_idx, &interrupt_state, result);
}

bool CSVCompressedBufferManager::TryPinDecoded(const idx_t buffer_idx, shared_ptr<CSVBufferHandle> &result) {
	if (buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx]) {
		result = PinCached(buffer_idx);
		return true;
	}
	if (buffer_idx < decoded.size() && decoded[buffer_idx]) {
		if (PastLastBuffer(buffer_idx)) {
			result = nullptr;
			return true;
		}
		throw InternalException("CSV buffer %llu of \"%s\" is needed again after it was released", buffer_idx,
		                        GetFilePath());
	}
	if (buffer_idx > 0 && !reader.GetBlockExtent(buffer_idx).exists) {
		result = nullptr;
		return true;
	}
	return false;
}

bool CSVCompressedBufferManager::TryGetBuffer(const idx_t buffer_idx,
                                              optional_ptr<const InterruptState> interrupt_state,
                                              shared_ptr<CSVBufferHandle> &result) {
	if (!TryDecodeBuffer(buffer_idx, interrupt_state, result, false)) {
		return false;
	}
	if (!result || buffer_idx == 0) {
		return true;
	}
	// the start search of a scanner at the buffer needs the last byte of the buffer before, decoded here if it was not
	shared_ptr<CSVBufferHandle> before;
	return TryDecodeBuffer(buffer_idx - 1, interrupt_state, before, true);
}

bool CSVCompressedBufferManager::TryDecodeBuffer(const idx_t buffer_idx,
                                                 optional_ptr<const InterruptState> interrupt_state,
                                                 shared_ptr<CSVBufferHandle> &result, const bool only_end) {
	shared_ptr<CSVBuffer> buffer;
	// every thread that decodes into the buffer pins it: once it is decoded, only the handles of its users pin it
	shared_ptr<CSVBufferHandle> decode_pin;
	{
		lock_guard<mutex> guard(main_mutex);
		if (only_end && buffer_idx < decoded.size() && decoded[buffer_idx]) {
			// the last byte of a decoded buffer outlives its release
			return true;
		}
		if (NeededAgain(buffer_idx)) {
			// a scan only needs a buffer until it releases it: another scan of the file started, e.g. a recursive CTE
			ResetDecoded();
		}
		if (TryPinDecoded(buffer_idx, result)) {
			return true;
		}
		auto entry = pending.find(buffer_idx);
		if (entry != pending.end()) {
			buffer = entry->second;
			decode_pin = buffer->Pin(*file_handle);
		}
	}
	if (!buffer) {
		// threads that need the buffer at the same time decode into the buffer of the first one
		auto allocated = make_shared_ptr<CSVBuffer>(context, buffer_size, buffer_idx);
		lock_guard<mutex> guard(main_mutex);
		if (only_end && buffer_idx < decoded.size() && decoded[buffer_idx]) {
			return true;
		}
		if (TryPinDecoded(buffer_idx, result)) {
			return true;
		}
		buffer = pending.emplace(buffer_idx, std::move(allocated)).first->second;
		decode_pin = buffer->Pin(*file_handle);
	}
	idx_t size;
	if (!reader.TryDecode(buffer_idx, decode_pin->handle.GetDataMutable(), interrupt_state, size)) {
		return false;
	}
	const char last_byte = size > 0 ? decode_pin->Ptr()[size - 1] : '\0';
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx >= decoded.size() || !decoded[buffer_idx]) {
		FinishBuffer(buffer_idx, std::move(buffer), size, last_byte);
	} else if (only_end) {
		return true;
	}
	if (!TryPinDecoded(buffer_idx, result)) {
		throw InternalException("CSV buffer %llu of \"%s\" was not decoded", buffer_idx, GetFilePath());
	}
	return true;
}

void CSVCompressedBufferManager::FinishBuffer(const idx_t buffer_idx, shared_ptr<CSVBuffer> buffer, idx_t size,
                                              char last_byte) {
	pending.erase(buffer_idx);
	if (decoded.size() <= buffer_idx) {
		decoded.resize(buffer_idx + 1, false);
	}
	decoded[buffer_idx] = true;
	if (size > 0) {
		// the last byte outlives the buffer: it is the context the start search behind the buffer reads on from
		if (last_bytes.size() <= buffer_idx) {
			last_bytes.resize(buffer_idx + 1, '\0');
		}
		last_bytes[buffer_idx] = last_byte;
	}
	buffer->SetDecodedSize(size, size < buffer_size || reader.GetBlockExtent(buffer_idx).is_last);
	// buffers are decoded out of order: the ones before the end that were not decoded yet still exist
	const idx_t past_end = size == 0             ? buffer_idx
	                       : buffer->last_buffer ? buffer_idx + 1
	                                             : NumericLimits<idx_t>::Maximum();
	if (past_end != NumericLimits<idx_t>::Maximum() && (!end_buffer.IsValid() || past_end < end_buffer.GetIndex())) {
		end_buffer = past_end;
	}
	// the compressed bytes the decoding read count as read from storage
	auto progress = reader.GetProgress();
	if (progress > counted_progress) {
		file_handle->AddStoredBytesRead(progress - counted_progress);
		counted_progress = progress;
	}
	file_handle->AddUncompressedBytesRead(size);
	if (size == 0 && buffer_idx > 0) {
		// the file ends with the buffer before, which was full
		if (buffer_idx - 1 < cached_buffers.size() && cached_buffers[buffer_idx - 1]) {
			cached_buffers[buffer_idx - 1]->last_buffer = true;
		}
		done = true;
		return;
	}
	if (cached_buffers.size() <= buffer_idx) {
		cached_buffers.resize(buffer_idx + 1);
	}
	cached_buffers[buffer_idx] = std::move(buffer);
	if (cached_buffers[buffer_idx]->last_buffer) {
		done = true;
	}
}

shared_ptr<CSVBufferHandle> CSVCompressedBufferManager::PinCached(const idx_t buffer_idx) {
	auto &buffer = *cached_buffers[buffer_idx];
	auto handle = buffer.Pin(*file_handle);
	// the handle keeps the buffer pinned while it is used: a buffer that is only cached can be spilled
	buffer.Unpin();
	if (single_scanner && buffer_idx >= 2) {
		// a single scanner never returns to the buffers behind the one before this one
		ReleaseBufferInternal(buffer_idx - 2);
	}
	return handle;
}

CSVBufferResidency CSVCompressedBufferManager::GetBufferResidency(const idx_t buffer_idx,
                                                                  shared_ptr<CSVBufferHandle> &handle) {
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx]) {
		handle = PinCached(buffer_idx);
		return CSVBufferResidency::IN_MEMORY;
	}
	if (PastLastBuffer(buffer_idx) || (buffer_idx > 0 && !reader.GetBlockExtent(buffer_idx).exists)) {
		return CSVBufferResidency::END_OF_FILE;
	}
	return CSVBufferResidency::NEEDS_LOAD;
}

bool CSVCompressedBufferManager::PastLastBuffer(const idx_t buffer_idx) const {
	return end_buffer.IsValid() && buffer_idx >= end_buffer.GetIndex();
}

bool CSVCompressedBufferManager::NeededAgain(const idx_t buffer_idx) const {
	const bool cached = buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx];
	return buffer_idx < decoded.size() && decoded[buffer_idx] && !cached && !PastLastBuffer(buffer_idx);
}

void CSVCompressedBufferManager::ResetDecoded() {
	last_bytes.clear();
	if (!pending.empty()) {
		throw InternalException("CSV buffers of \"%s\" are decoded again while others are being decoded",
		                        GetFilePath());
	}
	cached_buffers.clear();
	reset_when_possible.clear();
	decoded.clear();
	done = false;
	end_buffer = optional_idx();
	counted_progress = 0;
	file_handle->Reset();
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
	} else if (PastLastBuffer(buffer_idx)) {
		extent.exists = false;
	}
	return extent;
}

vector<unique_ptr<AsyncTask>> CSVCompressedBufferManager::ScheduleBufferLoad(const idx_t buffer_idx) {
	{
		lock_guard<mutex> guard(main_mutex);
		if (buffer_idx < decoded.size() && decoded[buffer_idx]) {
			return vector<unique_ptr<AsyncTask>>();
		}
	}
	// the I/O reads the compressed data of the buffer, the scan decodes it
	return reader.ScheduleIO(buffer_idx);
}

void CSVCompressedBufferManager::ResetBuffer(const idx_t buffer_idx) {
	lock_guard<mutex> guard(main_mutex);
	ReleaseBufferInternal(buffer_idx);
}

void CSVCompressedBufferManager::ReleaseBufferInternal(const idx_t buffer_idx) {
	if (buffer_idx >= cached_buffers.size() || !cached_buffers[buffer_idx]) {
		// Nothing to reset
		return;
	}
	// a buffer is released once the one before it was: the parts that start there can still read into it. Buffers
	// are decoded out of order, so the one before may not have been decoded yet
	const bool previous_released = buffer_idx == 0 || (decoded[buffer_idx - 1] && !cached_buffers[buffer_idx - 1]);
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

bool CSVCompressedBufferManager::GetBufferEnd(idx_t buffer_idx, CSVBufferEnd &buffer_end, bool) {
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx >= decoded.size() || !decoded[buffer_idx] || buffer_idx >= last_bytes.size()) {
		return false;
	}
	// only the last byte, the context the start search of the rules without exact ends reads on from
	buffer_end.last_byte = last_bytes[buffer_idx];
	buffer_end.known = true;
	buffer_end.read = true;
	return true;
}

void CSVCompressedBufferManager::SetSingleScanner(const bool single_scanner_p) {
	lock_guard<mutex> guard(main_mutex);
	single_scanner = single_scanner_p;
}

bool CSVCompressedBufferManager::Done() const {
	lock_guard<mutex> guard(main_mutex);
	return done;
}

void CSVCompressedBufferManager::ResetBufferManager() {
	lock_guard<mutex> guard(main_mutex);
	pending.clear();
	ResetDecoded();
}

} // namespace duckdb
