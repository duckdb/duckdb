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
	TryGetBuffer(buffer_idx, nullptr, &result);
	return result;
}

bool CSVCompressedBufferManager::TryLoadBuffer(const idx_t buffer_idx, const InterruptState &interrupt_state) {
	shared_ptr<CSVBufferHandle> result;
	return TryGetBuffer(buffer_idx, &interrupt_state, &result);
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
                                              optional_ptr<shared_ptr<CSVBufferHandle>> result) {
	// A buffer that continues the decoder of the one before it is decoded once that one was. The scan that needs
	// this buffer does not leave that to the scan of the buffer before: a scan whose pipeline has finished, below a
	// LIMIT, never asks for its buffer, and the scans behind it would wait for it forever. The buffers before this
	// one that are decoded on their own are not waited for, and are left to their scans
	while (true) {
		idx_t before;
		{
			lock_guard<mutex> guard(main_mutex);
			if (result && NeededAgain(buffer_idx)) {
				// A scan only needs a buffer until it releases it: another scan of the file started, e.g. a recursive
				// CTE. Reset before looking at the buffers before this one: they are decoded again as well, and
				// the decoder starts over with the first of them
				ResetDecoded();
			}
			if (IsDecoded(buffer_idx) || done || PastLastBuffer(buffer_idx) ||
			    reader.DecodesIndependently(buffer_idx)) {
				break;
			}
			for (before = decoded_frontier; before < buffer_idx; before++) {
				if (!IsDecoded(before) && !reader.DecodesIndependently(before)) {
					break;
				}
			}
		}
		if (before >= buffer_idx) {
			break;
		}
		// decoded for the scans of its parts: they may have decoded and returned it meanwhile
		if (!TryDecodeBuffer(before, interrupt_state, nullptr)) {
			return false;
		}
	}
	return TryDecodeBuffer(buffer_idx, interrupt_state, result);
}

bool CSVCompressedBufferManager::TryDecodeBuffer(const idx_t buffer_idx,
                                                 optional_ptr<const InterruptState> interrupt_state,
                                                 optional_ptr<shared_ptr<CSVBufferHandle>> result) {
	//! Whether there is nothing left to do, with the lock held. A caller that does not use the buffer only needs
	//! it to be decoded
	const auto finished = [&]() {
		if (result) {
			return TryPinDecoded(buffer_idx, *result);
		}
		return IsDecoded(buffer_idx);
	};
	shared_ptr<CSVBuffer> buffer;
	// every thread that decodes into the buffer pins it: once it is decoded, only the handles of its users pin it
	shared_ptr<CSVBufferHandle> decode_pin;
	{
		lock_guard<mutex> guard(main_mutex);
		if (finished()) {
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
		if (finished()) {
			return true;
		}
		buffer = pending.emplace(buffer_idx, std::move(allocated)).first->second;
		decode_pin = buffer->Pin(*file_handle);
	}
	idx_t size;
	if (!reader.TryDecode(buffer_idx, decode_pin->handle.GetDataMutable(), interrupt_state, size)) {
		return false;
	}
	shared_ptr<InputListener> listener;
	{
		lock_guard<mutex> guard(main_mutex);
		if (buffer_idx >= decoded.size() || !decoded[buffer_idx]) {
			FinishBuffer(buffer_idx, std::move(buffer), size);
			if (reading_ahead == optional_idx(buffer_idx)) {
				// the threads that are woken now can ask for the next buffer
				reading_ahead = optional_idx();
			}
			listener = read_listener.lock();
		}
		if (!finished()) {
			throw InternalException("CSV buffer %llu of \"%s\" was not decoded", buffer_idx, GetFilePath());
		}
	}
	if (listener) {
		// whoever decoded the buffer: a scan that waits for it does not have to know. Called without our lock, the
		// listener reschedules tasks
		listener->InputAdvanced();
	}
	return true;
}

bool CSVCompressedBufferManager::IsDecoded(const idx_t buffer_idx) const {
	return buffer_idx < decoded.size() && decoded[buffer_idx];
}

bool CSVCompressedBufferManager::TryGetBufferInfo(const idx_t buffer_idx, idx_t &actual_size, bool &is_last_buffer) {
	lock_guard<mutex> guard(main_mutex);
	if (buffer_idx < cached_buffers.size() && cached_buffers[buffer_idx]) {
		actual_size = cached_buffers[buffer_idx]->GetBufferSize();
		is_last_buffer = cached_buffers[buffer_idx]->IsCSVFileLastBuffer();
		return true;
	}
	if (!IsDecoded(buffer_idx) || PastLastBuffer(buffer_idx)) {
		return false;
	}
	// Decoded, and returned by the scans of its parts before the next part was asked for. The reader knows its size.
	// Without it the next part would be handed out whether its buffer was decoded or not, and its scan would wait
	// for a scan of the buffer before to decode that one
	const auto extent = reader.GetBlockExtent(buffer_idx);
	actual_size = extent.size;
	is_last_buffer = extent.is_last || end_buffer == optional_idx(buffer_idx + 1);
	return true;
}

bool CSVCompressedBufferManager::IsBufferAvailable(const idx_t buffer_idx) {
	lock_guard<mutex> guard(main_mutex);
	if (done || PastLastBuffer(buffer_idx) || IsDecoded(buffer_idx)) {
		return true;
	}
	// A buffer that is decoded on its own is decoded by the scans that need it, several at a time. Only the buffers
	// that continue the decoder of the buffer before them are waited for
	return reader.DecodesIndependently(buffer_idx);
}

bool CSVCompressedBufferManager::ReadAhead(const idx_t buffer_idx, const idx_t scan_generation_p) {
	{
		lock_guard<mutex> guard(main_mutex);
		if (scan_generation_p != scan_generation) {
			return true;
		}
		if (reading_ahead.IsValid()) {
			return false;
		}
		if (done || PastLastBuffer(buffer_idx) || IsDecoded(buffer_idx)) {
			// decoded meanwhile
			return true;
		}
		if (BehindScanWindow(buffer_idx, ScanWindowStart())) {
			return true;
		}
		reading_ahead = buffer_idx;
	}
	//! The threads that were told that another thread decodes wait for the listener to be told. TryGetBuffer does
	//! that when it decodes the buffer. It is done here when the buffer was not decoded: the read failed
	const auto finish = [&]() {
		shared_ptr<InputListener> listener;
		{
			lock_guard<mutex> guard(main_mutex);
			if (reading_ahead != optional_idx(buffer_idx)) {
				return;
			}
			reading_ahead = optional_idx();
			listener = read_listener.lock();
		}
		if (listener) {
			listener->InputAdvanced();
		}
	};
	try {
		// not pinned: the scans of the buffer may have decoded and returned it by the time we get to it
		TryGetBuffer(buffer_idx, nullptr, nullptr);
	} catch (...) {
		finish();
		throw;
	}
	finish();
	return true;
}

void CSVCompressedBufferManager::SetReadListener(const weak_ptr<InputListener> &listener,
                                                 const idx_t first_scan_buffer_p) {
	lock_guard<mutex> guard(main_mutex);
	SetScanWindow(listener, first_scan_buffer_p, true);
}

idx_t CSVCompressedBufferManager::ScanWindowStart() {
	window_start = MaxValue(window_start, first_scan_buffer);
	while (window_start < cached_buffers.size() && !cached_buffers[window_start] && window_start < decoded.size() &&
	       decoded[window_start]) {
		window_start++;
	}
	return window_start;
}

bool CSVCompressedBufferManager::InScanWindow(const idx_t buffer_idx) {
	lock_guard<mutex> guard(main_mutex);
	return StartsInScanWindow(buffer_idx, ScanWindowStart());
}

void CSVCompressedBufferManager::StartScan(bool per_file_single_threaded_p) {
	lock_guard<mutex> guard(main_mutex);
	StartScanLocked(per_file_single_threaded_p);
	// the buffers an earlier scan asked to release are not released behind this scan
	reset_when_possible.clear();
}

void CSVCompressedBufferManager::FinishBuffer(const idx_t buffer_idx, shared_ptr<CSVBuffer> buffer, idx_t size) {
	pending.erase(buffer_idx);
	if (decoded.size() <= buffer_idx) {
		decoded.resize(buffer_idx + 1, false);
	}
	decoded[buffer_idx] = true;
	while (IsDecoded(decoded_frontier)) {
		decoded_frontier++;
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
	// The buffer keeps the pin it was allocated with. The thread that decoded it holds its own, and so does every
	// scan that asks for it: a buffer that was decoded for the scans behind it and is only cached can be spilled
	buffer->Unpin();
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
	if (buffer_idx > 0 && per_file_single_threaded && !sniffing && cached_buffers[buffer_idx - 1]) {
		// The one thread that reads this file does not return to a buffer it has moved past, and it holds its own
		// pin on what it still parses. A cached buffer cannot be evicted without a temporary directory, so the file
		// would stay in memory as a whole. Another scan of the file decodes it again, see NeededAgain
		cached_buffers[buffer_idx - 1].reset();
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
	if (!pending.empty()) {
		throw InternalException("CSV buffers of \"%s\" are decoded again while others are being decoded",
		                        GetFilePath());
	}
	cached_buffers.clear();
	reset_when_possible.clear();
	decoded.clear();
	decoded_frontier = 0;
	done = false;
	end_buffer = optional_idx();
	counted_progress = 0;
	window_start = 0;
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

void CSVCompressedBufferManager::ResetBuffer(const idx_t buffer_idx, const idx_t scan_generation_p) {
	lock_guard<mutex> guard(main_mutex);
	if (scan_generation_p != scan_generation) {
		// a scan that was abandoned returns a buffer after the next scan of the file has started, which decodes the
		// buffers it needs itself
		return;
	}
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
	ScanWindowMoved();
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
