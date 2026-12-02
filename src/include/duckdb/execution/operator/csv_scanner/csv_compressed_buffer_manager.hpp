//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/csv_compressed_buffer_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/condition_variable.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"

namespace duckdb {
class CompressedFileReader;

//! Buffer manager for compressed files that are read in blocks of decompressed data: buffer k is block k of the
//! CompressedFileReader. Every buffer but the last is full, so the parts of the file are handed out before it is
//! decompressed. A buffer is decoded by the thread that needs it first - in parallel where the format allows it
class CSVCompressedBufferManager : public CSVBufferManager {
public:
	CSVCompressedBufferManager(ClientContext &context, const CSVReaderOptions &options, const OpenFileInfo &file,
	                           bool per_file_single_threaded, unique_ptr<CSVFileHandle> file_handle);

	shared_ptr<CSVBufferHandle> GetBuffer(const idx_t buffer_idx) override;
	CSVBufferResidency GetBufferResidency(const idx_t buffer_idx, shared_ptr<CSVBufferHandle> &handle) override;
	void ResetBuffer(const idx_t buffer_idx) override;
	bool Done() const override;
	void ResetBufferManager() override;
	bool HasPredictableBufferRanges() const override;
	CSVBufferExtent GetBufferExtent(const idx_t buffer_idx) override;
	vector<unique_ptr<AsyncTask>> ScheduleBufferLoad(const idx_t buffer_idx) override;

private:
	//! Releases the pin of the predecessor of an accessed buffer
	void UnpinPrevious(const idx_t buffer_idx);

	CompressedFileReader &reader;
	//! Signalled when a buffer was decoded
	condition_variable load_cv;
	//! The buffers being decoded
	unordered_set<idx_t> loading;
	//! The buffers that were decoded, a decoded buffer is not decoded again (until the manager is reset)
	vector<bool> decoded;
	unordered_set<idx_t> reset_when_possible;
	//! Whether the last buffer was decoded
	bool done = false;
	//! The progress of the reader that was counted as bytes read from storage
	idx_t counted_progress = 0;
};

} // namespace duckdb
