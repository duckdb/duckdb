//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/csv_compressed_buffer_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"

namespace duckdb {
class CompressedFileReader;

//! Buffer manager for compressed files that are read in blocks of decompressed data: buffer k is block k of the
//! CompressedFileReader. Every buffer but the last is full, so the parts of the file are handed out before it is
//! decompressed. A buffer is decoded by the threads that need it - in parallel where the format allows it. A thread
//! whose buffer waits for other threads (e.g. for the buffer before it to be decoded) parks its task
class CSVCompressedBufferManager : public CSVBufferManager {
public:
	CSVCompressedBufferManager(ClientContext &context, const CSVReaderOptions &options, const OpenFileInfo &file,
	                           bool per_file_single_threaded, unique_ptr<CSVFileHandle> file_handle);

	shared_ptr<CSVBufferHandle> GetBuffer(const idx_t buffer_idx) override;
	bool TryLoadBuffer(const idx_t buffer_idx, const InterruptState &interrupt_state) override;
	CSVBufferResidency GetBufferResidency(const idx_t buffer_idx, shared_ptr<CSVBufferHandle> &handle) override;
	void ResetBuffer(const idx_t buffer_idx) override;
	bool Done() const override;
	void ResetBufferManager() override;
	bool HasPredictableBufferRanges() const override;
	CSVBufferExtent GetBufferExtent(const idx_t buffer_idx) override;
	vector<unique_ptr<AsyncTask>> ScheduleBufferLoad(const idx_t buffer_idx) override;
	//! The last byte of a decoded buffer, the context the start search of the rules without exact ends needs
	bool GetBufferEnd(idx_t buffer_idx, CSVBufferEnd &buffer_end, bool through_inexact = false) override;
	void SetSingleScanner(bool single_scanner) override;

private:
	//! Decode a buffer and pin it, parking the calling task if the decode waits for other threads and it has an
	//! interrupt state. Returns false if it was parked. The buffer before it is decoded as well, for its last byte
	bool TryGetBuffer(const idx_t buffer_idx, optional_ptr<const InterruptState> interrupt_state,
	                  shared_ptr<CSVBufferHandle> &result);
	//! The same for the buffer alone, with only_end without pinning a buffer whose last byte is known
	bool TryDecodeBuffer(const idx_t buffer_idx, optional_ptr<const InterruptState> interrupt_state,
	                     shared_ptr<CSVBufferHandle> &result, bool only_end);
	//! Pin a buffer that was decoded, or find it past the end of the file, with the lock held. Returns false if it
	//! still has to be decoded
	bool TryPinDecoded(const idx_t buffer_idx, shared_ptr<CSVBufferHandle> &result);
	void FinishBuffer(const idx_t buffer_idx, shared_ptr<CSVBuffer> buffer, idx_t size, char last_byte);
	//! Release the buffers a single scanner moved past, with the lock held
	void ReleaseBufferInternal(const idx_t buffer_idx);
	//! Whether the file ends before the buffer, as the end of the file was decoded, with the lock held
	bool PastLastBuffer(const idx_t buffer_idx) const;
	//! Whether a buffer that was released is needed again, by another scan of the file, with the lock held
	bool NeededAgain(const idx_t buffer_idx) const;
	//! Decode the buffers again from the start of the file, with the lock held
	void ResetDecoded();
	//! Pins a cached buffer, with the lock held. Only the returned handle keeps it pinned
	shared_ptr<CSVBufferHandle> PinCached(const idx_t buffer_idx);

	CompressedFileReader &reader;
	//! The buffers that are being decoded, by every thread that needs them
	unordered_map<idx_t, shared_ptr<CSVBuffer>> pending;
	//! The buffers that were decoded, a decoded buffer is not decoded again (until the manager is reset)
	vector<bool> decoded;
	unordered_set<idx_t> reset_when_possible;
	//! The last byte of every decoded buffer, kept past the buffer release
	vector<char> last_bytes;
	//! Whether one scanner reads the file in the scan that runs, unset while the file is sniffed
	bool single_scanner = false;
	//! Whether the last buffer was decoded
	bool done = false;
	//! The first buffer past the end of the file, once a buffer that holds the end or lies past it was decoded
	optional_idx end_buffer;
	//! The progress of the reader that was counted as bytes read from storage
	idx_t counted_progress = 0;
};

} // namespace duckdb
