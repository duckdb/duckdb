#include "duckdb/execution/operator/csv_scanner/scanner_boundary.hpp"
#include "duckdb/common/printer.hpp"
namespace duckdb {

CSVPosition::CSVPosition(idx_t buffer_idx_p, idx_t buffer_pos_p) : buffer_idx(buffer_idx_p), buffer_pos(buffer_pos_p) {
}
CSVPosition::CSVPosition() {
}

CSVBoundary::CSVBoundary(idx_t buffer_idx_p, idx_t buffer_pos_p, idx_t boundary_idx_p, idx_t end_pos_p)
    : buffer_idx(buffer_idx_p), buffer_pos(buffer_pos_p), boundary_idx(boundary_idx_p), end_pos(end_pos_p) {
}
CSVBoundary::CSVBoundary() : buffer_idx(0), buffer_pos(0), boundary_idx(0), end_pos(NumericLimits<idx_t>::Maximum()) {
}

CSVIterator::CSVIterator() : buffer_size(0), is_set(false) {
}

void CSVBoundary::Print() const {
#ifndef DUCKDB_DISABLE_PRINT
	Printer::PrintF("---Boundary: %d\n", boundary_idx);
	Printer::PrintF("Buffer Index: %d\n", buffer_idx);
	Printer::PrintF("Buffer Pos: %d\n", buffer_pos);
	Printer::PrintF("End Pos: %d\n", end_pos);
	Printer::PrintF("------------\n", end_pos);
#endif
}

void CSVIterator::Print() const {
#ifndef DUCKDB_DISABLE_PRINT
	boundary.Print();
	Printer::PrintF("Is set: %s\n", is_set ? "true" : "false");
#endif
}

idx_t CSVIterator::BytesPerThread(const CSVReaderOptions &reader_options) {
	const idx_t buffer_size = reader_options.buffer_size_option.GetValue();
	const idx_t max_row_size = reader_options.maximum_line_size.GetValue();
	const idx_t bytes_per_thread = buffer_size / ROWS_PER_BUFFER * ROWS_PER_THREAD;
	if (bytes_per_thread < max_row_size) {
		// If we are setting up the buffer size directly, we must make sure each thread will read the full buffer.
		return max_row_size;
	}
	if (bytes_per_thread == 0) {
		// Bytes per thread can never be zero, but it might happen if max_row_size = 0
		// Not sure why a human being would do that...
		return 1;
	}
	return bytes_per_thread;
}

CSVNextBoundary CSVIterator::PlanNext(idx_t buffer_actual_size, bool is_last_buffer, idx_t bytes_per_thread) const {
	if (is_last_buffer && boundary.buffer_pos + bytes_per_thread > buffer_actual_size) {
		// 1) We are done with the current file
		return CSVNextBoundary::NONE;
	}
	if (boundary.buffer_pos + bytes_per_thread >= buffer_actual_size) {
		// 2) We still have data to scan in this file, we must move the buffer
		return CSVNextBoundary::NEXT_BUFFER;
	}
	// 3) We are not done with the current buffer, hence we just move where we start within the buffer
	return CSVNextBoundary::SAME_BUFFER;
}

bool CSVIterator::Next(CSVBufferManager &buffer_manager, const CSVReaderOptions &reader_options) {
	if (!is_set) {
		return false;
	}
	const auto bytes_per_thread = BytesPerThread(reader_options);

	// If we are calling next this is not the first one anymore
	first_one = false;
	boundary.boundary_idx++;
	// Figure out the shape of our start buffer
	idx_t buffer_actual_size;
	bool is_last_buffer;
	const bool known_ranges = buffer_manager.HasKnownBufferRanges();
	const bool predictable_ranges = buffer_manager.HasPredictableBufferRanges();
	if (known_ranges) {
		// We know exactly the layout of the buffers, can do the whole shebang without IO
		buffer_actual_size = buffer_manager.KnownBufferSize(boundary.buffer_idx);
		is_last_buffer = boundary.buffer_idx + 1 == buffer_manager.KnownBufferCount();
	} else if (predictable_ranges) {
		// The buffers that were not loaded yet are full, parts past the end of the file are found empty when scanned
		auto extent = buffer_manager.GetBufferExtent(boundary.buffer_idx);
		if (!extent.exists) {
			return false;
		}
		buffer_actual_size = extent.size;
		is_last_buffer = extent.is_last;
	} else {
		auto buffer = buffer_manager.GetBuffer(boundary.buffer_idx);
		buffer_actual_size = buffer->actual_size;
		is_last_buffer = buffer->is_last_buffer;
	}
	switch (PlanNext(buffer_actual_size, is_last_buffer, bytes_per_thread)) {
	case CSVNextBoundary::NONE:
		return false;
	case CSVNextBoundary::NEXT_BUFFER:
		boundary.buffer_idx++;
		boundary.buffer_pos = 0;
		// Verify this buffer really exists
		if (known_ranges) {
			if (boundary.buffer_idx >= buffer_manager.KnownBufferCount()) {
				return false;
			}
		} else if (predictable_ranges) {
			if (!buffer_manager.GetBufferExtent(boundary.buffer_idx).exists) {
				return false;
			}
		} else {
			auto next_buffer = buffer_manager.GetBuffer(boundary.buffer_idx);
			if (!next_buffer) {
				return false;
			}
		}
		break;
	case CSVNextBoundary::SAME_BUFFER:
		boundary.buffer_pos += bytes_per_thread;
		break;
	}
	boundary.end_pos = boundary.buffer_pos + bytes_per_thread;
	SetCurrentPositionToBoundary();
	return true;
}

//! The buffer a scan of [buffer_pos, buffer_pos + bytes_per_thread) in the given buffer runs into, if it was not read
//! yet: the scan ends with the row that crosses the end of its buffer
static optional_idx UnreadBufferBehind(CSVBufferManager &buffer_manager, idx_t buffer_idx, idx_t buffer_pos,
                                       idx_t bytes_per_thread) {
	idx_t buffer_actual_size;
	bool is_last_buffer;
	if (!buffer_manager.TryGetBufferInfo(buffer_idx, buffer_actual_size, is_last_buffer)) {
		// released by an earlier scan, or behind the end of the file: Next deals with it
		return optional_idx();
	}
	if (!is_last_buffer && buffer_pos + bytes_per_thread >= buffer_actual_size &&
	    !buffer_manager.IsBufferAvailable(buffer_idx + 1)) {
		return buffer_idx + 1;
	}
	return optional_idx();
}

optional_idx CSVIterator::PendingBuffer(CSVBufferManager &buffer_manager,
                                        const CSVReaderOptions &reader_options) const {
	if (!is_set || buffer_manager.HasKnownBufferRanges()) {
		return optional_idx();
	}
	if (!buffer_manager.IsBufferAvailable(boundary.buffer_idx)) {
		// a file that is decoded in blocks has not decoded its first one when it was opened without sniffing it
		return boundary.buffer_idx;
	}
	return UnreadBufferBehind(buffer_manager, boundary.buffer_idx, boundary.buffer_pos, BytesPerThread(reader_options));
}

optional_idx CSVIterator::NextBuffer(CSVBufferManager &buffer_manager, const CSVReaderOptions &reader_options) const {
	if (!is_set || buffer_manager.HasKnownBufferRanges()) {
		return optional_idx();
	}
	idx_t buffer_actual_size;
	bool is_last_buffer;
	if (!buffer_manager.TryGetBufferInfo(boundary.buffer_idx, buffer_actual_size, is_last_buffer)) {
		if (!buffer_manager.HasPredictableBufferRanges()) {
			return optional_idx();
		}
		// A buffer that is decoded on its own is handed out before it is decoded. As in Next, it is full unless
		// the file is known to end in it
		const auto extent = buffer_manager.GetBufferExtent(boundary.buffer_idx);
		if (!extent.exists) {
			return optional_idx();
		}
		buffer_actual_size = extent.size;
		is_last_buffer = extent.is_last;
	}
	switch (PlanNext(buffer_actual_size, is_last_buffer, BytesPerThread(reader_options))) {
	case CSVNextBoundary::NONE:
		return optional_idx();
	case CSVNextBoundary::NEXT_BUFFER:
		return boundary.buffer_idx + 1;
	case CSVNextBoundary::SAME_BUFFER:
		return boundary.buffer_idx;
	}
	throw InternalException("Unknown CSVNextBoundary");
}

optional_idx CSVIterator::NextPendingBuffer(CSVBufferManager &buffer_manager,
                                            const CSVReaderOptions &reader_options) const {
	if (!is_set || buffer_manager.HasKnownBufferRanges()) {
		return optional_idx();
	}
	// what Next gets from the buffer it pins, without pinning it
	idx_t buffer_actual_size;
	bool is_last_buffer;
	if (!buffer_manager.TryGetBufferInfo(boundary.buffer_idx, buffer_actual_size, is_last_buffer)) {
		// released by an earlier scan, or not a file that is read front to back: Next deals with it
		return optional_idx();
	}
	const auto bytes_per_thread = BytesPerThread(reader_options);
	switch (PlanNext(buffer_actual_size, is_last_buffer, bytes_per_thread)) {
	case CSVNextBoundary::NONE:
		return optional_idx();
	case CSVNextBoundary::NEXT_BUFFER:
		if (!buffer_manager.IsBufferAvailable(boundary.buffer_idx + 1)) {
			return boundary.buffer_idx + 1;
		}
		return UnreadBufferBehind(buffer_manager, boundary.buffer_idx + 1, 0, bytes_per_thread);
	case CSVNextBoundary::SAME_BUFFER:
		return UnreadBufferBehind(buffer_manager, boundary.buffer_idx, boundary.buffer_pos + bytes_per_thread,
		                          bytes_per_thread);
	}
	throw InternalException("Unknown CSVNextBoundary");
}

bool CSVIterator::IsBoundarySet() const {
	return is_set;
}
idx_t CSVIterator::GetEndPos() const {
	return boundary.end_pos;
}

idx_t CSVIterator::GetBufferIdx() const {
	return pos.buffer_idx;
}

idx_t CSVIterator::GetBoundaryIdx() const {
	return boundary.boundary_idx;
}

void CSVIterator::SetCurrentPositionToBoundary() {
	pos.buffer_idx = boundary.buffer_idx;
	pos.buffer_pos = boundary.buffer_pos;
}

void CSVIterator::SetCurrentBoundaryToPosition(bool single_threaded, const CSVReaderOptions &reader_options) {
	if (single_threaded) {
		is_set = false;
		return;
	}
	const auto bytes_per_thread = BytesPerThread(reader_options);

	boundary.buffer_idx = pos.buffer_idx;
	if (pos.buffer_pos == 0) {
		boundary.end_pos = bytes_per_thread;
	} else {
		boundary.end_pos = ((pos.buffer_pos + bytes_per_thread - 1) / bytes_per_thread) * bytes_per_thread;
	}

	boundary.buffer_pos = boundary.end_pos - bytes_per_thread;
	is_set = true;
}

void CSVIterator::SetStart(idx_t start) {
	boundary.buffer_pos = start;
}

void CSVIterator::SetEnd(idx_t pos) {
	boundary.end_pos = pos;
}

void CSVIterator::CheckIfDone() {
	if (IsBoundarySet() && (pos.buffer_idx > boundary.buffer_idx || pos.buffer_pos > boundary.buffer_pos)) {
		done = true;
	}
}

idx_t CSVIterator::GetGlobalCurrentPos() const {
	return pos.buffer_pos + buffer_size * pos.buffer_idx;
}

} // namespace duckdb
