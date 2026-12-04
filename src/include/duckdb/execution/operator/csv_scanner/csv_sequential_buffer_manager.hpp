//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/csv_sequential_buffer_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/condition_variable.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"

namespace duckdb {

//! Buffer manager for sequential sources (pipes, compressed or non-utf-8 files)
class CSVSequentialBufferManager : public CSVBufferManager {
public:
	CSVSequentialBufferManager(ClientContext &context, const CSVReaderOptions &options, const OpenFileInfo &file,
	                           bool per_file_single_threaded, unique_ptr<CSVFileHandle> file_handle);

	shared_ptr<CSVBufferHandle> GetBuffer(const idx_t buffer_idx) override;
	CSVBufferResidency GetBufferResidency(const idx_t buffer_idx, shared_ptr<CSVBufferHandle> &handle) override;
	void ResetBuffer(const idx_t buffer_idx, const idx_t scan_generation) override;
	bool TryGetBufferInfo(const idx_t buffer_idx, idx_t &actual_size, bool &is_last_buffer) override;
	bool IsBufferAvailable(const idx_t buffer_idx) override;
	bool ReadAhead(const idx_t buffer_idx) override;
	bool Done() const override;
	void ResetBufferManager() override;
	void StartScan(bool per_file_single_threaded) override;

private:
	void Initialize();
	//! Reads the buffer behind the last one and caches it. The lock is released while the file is read, so the cache
	//! can be asked for the buffers it holds in the meantime. Returns false at the end of the file
	bool ReadNextAndCacheIt(unique_lock<mutex> &parallel_lock);
	//! Releases the chain's own pin on the predecessor of an accessed buffer
	void UnpinPrevious(const idx_t pos);
	//! Whether the buffers behind the one thread that reads this file are released rather than kept cached
	bool ReleasesBehindReader() const;
	//! Reads the file from the start again
	void Restart();

	//! The last buffer it was accessed
	shared_ptr<CSVBuffer> last_buffer;
	idx_t global_csv_pos = 0;
	//! If this buffer manager is done (i.e., no more buffers to read beyond the ones that were cached
	bool done = false;
	unordered_set<idx_t> reset_when_possible;
	//! Whether a thread is reading the next buffer. The file is read by one thread at a time
	bool reading = false;
	//! Signalled when that thread is done
	condition_variable read_finished;
	bool is_pipe;
};

} // namespace duckdb
