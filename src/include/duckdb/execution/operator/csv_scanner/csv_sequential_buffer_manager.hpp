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
	bool ReadAhead(const idx_t buffer_idx, const idx_t scan_generation) override;
	void SetReadListener(const weak_ptr<InputListener> &listener, idx_t first_scan_buffer = 0) override;
	bool InScanWindow(const idx_t buffer_idx) override;
	idx_t ScanWindowBuffers() const override;
	bool Done() const override;
	void ResetBufferManager() override;
	void StartScan(bool per_file_single_threaded) override;

private:
	void Initialize();
	//! Reads the buffer behind the last one and caches it. The lock is released while the file is read, so the cache
	//! can be asked for the buffers it holds in the meantime, and again while the listener is told. A caller that reads
	//! its way to target_pos does not keep the buffers before it
	void ReadNextAndCacheIt(unique_lock<mutex> &parallel_lock, optional_idx target_pos = optional_idx());
	//! Releases the chain's own pin on the predecessor of an accessed buffer
	void UnpinPrevious(const idx_t pos);
	//! Whether the buffers behind the one thread that reads this file are released rather than kept cached
	bool ReleasesBehindReader() const;
	//! Reads the file from the start again
	void Restart();
	//! A read is over, whatever came of it: wake the threads that wait for it and tell the listener
	void FinishRead(unique_lock<mutex> &parallel_lock);
	//! The first buffer of the scan window: the first one that the scan can still return
	idx_t ScanWindowStart();
	//! Buffers were released, so the scan window may have moved on
	void BuffersReleased();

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
	//! Told when a buffer was read, see SetReadListener. Belongs to the scan that was started last
	weak_ptr<InputListener> read_listener;
	//! Whether the scan that was started last stays within a window of the file, see InScanWindow
	bool windowed_scan = false;
	//! The size of that window, see ScanWindowBuffers
	idx_t scan_window_buffers = MIN_SCAN_WINDOW_BUFFERS;
	//! The buffer the first part of that scan starts in. The buffers before it are never returned
	idx_t first_scan_buffer = 0;
	//! The first buffer of the scan window as of the last time it was asked for, see ScanWindowStart
	idx_t window_start = 0;
	bool is_pipe;
};

} // namespace duckdb
