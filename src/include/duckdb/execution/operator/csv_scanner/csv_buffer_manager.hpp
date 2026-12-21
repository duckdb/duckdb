//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/client_context.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_file_handle.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_reader_options.hpp"

#include "duckdb/common/multi_file/pending_input.hpp"

namespace duckdb {
class AsyncTask;
class CSVBuffer;
class CSVStateMachine;
class InterruptState;

//! Residency of a buffer
enum class CSVBufferResidency : uint8_t {
	IN_MEMORY,  //! The buffer is loaded
	NEEDS_LOAD, //! The buffer is not materialized or was evicted
	END_OF_FILE //! The buffer position lies past the end of the file
};

//! What is known about a buffer of a file with predictable buffer ranges, without loading it
struct CSVBufferExtent {
	//! False once the file is known to end before the buffer
	bool exists = true;
	//! The size of the buffer, buffers that were not loaded yet are assumed full
	idx_t size = 0;
	bool is_last = false;
};

//! This class is used to manage the CSV buffers.  Buffers are cached when used for auto detection.
//! When parsing, buffer are not cached and just returned.
//! A CSV Buffer Manager is created for each separate CSV File.
class CSVBufferManager : public enable_shared_from_this<CSVBufferManager> {
public:
	CSVBufferManager(ClientContext &context, const CSVReaderOptions &options, const OpenFileInfo &file,
	                 bool per_file_single_threaded, unique_ptr<CSVFileHandle> file_handle);
	virtual ~CSVBufferManager() = default;

	//! Opens the file and creates the buffer manager matching its layout
	static shared_ptr<CSVBufferManager> Open(ClientContext &context, const CSVReaderOptions &options,
	                                         const OpenFileInfo &file, bool per_file_single_threaded = false,
	                                         unique_ptr<CSVFileHandle> file_handle = nullptr);

	//! Returns a buffer from a buffer id (starting from 0). If it's in the auto-detection then we cache new buffers
	//! Otherwise we remove them from the cache if they are already there, or just return them bypassing the cache.
	virtual shared_ptr<CSVBufferHandle> GetBuffer(const idx_t buffer_idx) = 0;
	//! Load a buffer, or park the calling task through interrupt_state if the load waits for other threads. Returns
	//! false if the task was parked: it is woken once they made progress, and loads the buffer by calling this again.
	//! Defaults to GetBuffer
	virtual bool TryLoadBuffer(const idx_t buffer_idx, const InterruptState &interrupt_state);
	//! Pins and returns the buffer if that requires no I/O, otherwise only reports the buffer's residency
	virtual CSVBufferResidency GetBufferResidency(const idx_t buffer_idx, shared_ptr<CSVBufferHandle> &handle) = 0;
	//! Called when a scanner no longer needs a buffer. scan_generation is the scan the scanner belongs to
	virtual void ResetBuffer(const idx_t buffer_idx, const idx_t scan_generation) = 0;
	//! For a file that is read front to back: whether this buffer was read, and if so its size and whether the file
	//! ends with it. Does not pin the buffer and does not read the file. Every buffer of another file counts as read,
	//! its scanners load it
	virtual bool TryGetBufferInfo(const idx_t buffer_idx, idx_t &actual_size, bool &is_last_buffer) {
		return false;
	}
	//! Whether GetBuffer returns this buffer without reading the file up to it first. Only a file that is read front
	//! to back has buffers that are not
	virtual bool IsBufferAvailable(const idx_t buffer_idx) {
		return true;
	}
	//! Reads this buffer of a file that is read front to back when it is the one behind the buffers read so far,
	//! without holding the lock of the buffer manager while it does. Does nothing when the buffer was read
	//! meanwhile, or when scan_generation is not the scan that was started last. Returns false when another thread
	//! is reading the file at the moment
	virtual bool ReadAhead(const idx_t buffer_idx, const idx_t scan_generation) {
		return true;
	}
	//! Tells the listener whenever a buffer of a file that is read front to back was read, whoever asked for it,
	//! until the next scan of the file starts. The scan then stays within a window of the file, see InScanWindow:
	//! first_scan_buffer is the buffer its first part starts in
	virtual void SetReadListener(const weak_ptr<InputListener> &listener, idx_t first_scan_buffer = 0) {
	}
	//! Whether a part that starts in this buffer may be handed out. A file that is read front to back keeps a buffer
	//! until the parts of every buffer before it are done. With a listener, parts start in the first
	//! ScanWindowBuffers buffers it keeps, and ReadAhead reads one buffer further, for the rows that end there. A
	//! row is no longer than a buffer, so the scan of a part reads no further either, and the file keeps
	//! RetainedBufferLimit buffers at most. The listener is told when the window moves on
	virtual bool InScanWindow(const idx_t buffer_idx) {
		return true;
	}
	//! The number of buffers of a file that is read front to back that parts can start in at one time: a part for
	//! every thread, in SCAN_WINDOW_BYTES at most, and no less than MIN_SCAN_WINDOW_BUFFERS. The first buffer of the
	//! window is returned once its parts are done and the next part was handed out, which starts in the second.
	//! A scan with a listener keeps the size it started with, whatever the number of threads is set to meanwhile:
	//! the file is admitted with a charge for that size
	idx_t ScanWindowBuffers() const;
	//! The most buffers such a file keeps: the ones of the window, and the one the rows of its last buffer end in
	idx_t RetainedBufferLimit() const {
		return ScanWindowBuffers() + 1;
	}
	//! What those buffers take in memory, which is what the admission of the file is charged
	idx_t ReadAheadCharge() const;
	//! The size of the scan window for the number of threads there are now
	idx_t ScanWindowBuffersForThreads() const;
	static constexpr idx_t MIN_SCAN_WINDOW_BUFFERS = 2;
	static constexpr idx_t SCAN_WINDOW_BYTES = 64ULL * 1024 * 1024;
	//! If this buffer manager is done. In the context of a buffer manager it means that it read all buffers at least
	//! once.
	virtual bool Done() const = 0;
	//! Resets the buffer manager so the file can be scanned again from the top (e.g., a recursive CTE rescan)
	virtual void ResetBufferManager() = 0;
	//! Whether every buffer but the last is full, so the parts of the file can be handed out before it is read. The
	//! end of the file is found by reading it: parts past the end are found empty when scanned
	virtual bool HasPredictableBufferRanges() const;
	//! For files with predictable buffer ranges, what is known about a buffer without loading it
	virtual CSVBufferExtent GetBufferExtent(const idx_t buffer_idx);
	//! Tasks for the async I/O pool that load the buffer, or the data it is loaded from. None if it is in memory
	virtual vector<unique_ptr<AsyncTask>> ScheduleBufferLoad(const idx_t buffer_idx);

	//! unique_ptr to the file handle, gets stolen after sniffing
	unique_ptr<CSVFileHandle> file_handle;

	//! Whether buffer byte ranges follow deterministically from the file size
	bool HasKnownBufferRanges() const;
	//! For files with known buffer ranges, the number of buffers in the file
	idx_t KnownBufferCount() const;
	//! For files with known buffer range, the actual size of a given buffer
	idx_t KnownBufferSize(const idx_t buffer_idx) const;

	//! Returns the buffer size set for this CSV buffer manager
	idx_t GetBufferSize() const;
	//! The memory one buffer takes: a buffer is allocated as a block, which is no smaller than the blocks of the
	//! database and has a header
	idx_t GetBufferAllocationSize() const;
	//! Returns the number of buffers in the cached_buffers cache
	idx_t BufferCount() const;

	string GetFilePath() const;

	bool IsBlockUnloaded(idx_t block_idx);

	//! Starts a scan of the file and tells the buffer manager how the file is scanned. A buffer manager that is kept
	//! in bind data is scanned once per execution, and the scanners of the earlier scan can still be alive
	virtual void StartScan(bool per_file_single_threaded);
	//! The scan that was started last
	idx_t ScanGeneration() const;

	ClientContext &context;
	bool sniffing = false;

protected:
	//! StartScan, with the lock held
	void StartScanLocked(bool per_file_single_threaded);
	//! Has the scan that was started last tell the listener and stay within a window, with the lock held. The
	//! buffers before the first part hold rows that were skipped: no part starts in them and no scan returns them,
	//! so they are released here unless the file cannot be read again
	void SetScanWindow(const weak_ptr<InputListener> &listener, idx_t first_scan_buffer, bool release_skipped);
	//! Whether a part may start in the buffer, for a window that starts at window_start, with the lock held
	bool StartsInScanWindow(idx_t buffer_idx, idx_t window_start) const {
		return !windowed_scan || buffer_idx < window_start + scan_window_buffers;
	}
	//! Whether the buffer lies behind the one the rows of such a window end in, with the lock held. No part that is
	//! handed out waits for it: reading it would have the file keep more than RetainedBufferLimit buffers
	bool BehindScanWindow(idx_t buffer_idx, idx_t window_start) const {
		return windowed_scan && buffer_idx > window_start + scan_window_buffers;
	}
	//! Tells the listener that buffers were returned, so the window may have moved on. Called with the lock of the
	//! scan of the file held, and with ours: the listener only takes note
	void ScanWindowMoved();

	//! Whether one thread reads the whole file
	bool per_file_single_threaded;
	//! Counts the scans of the file
	idx_t scan_generation = 0;
	//! The file this Buffer Manager refers to
	const OpenFileInfo file;
	//! The cached buffers
	vector<shared_ptr<CSVBuffer>> cached_buffers;
	//! The size of the buffer, if the csv file has a smaller size than this, we will use that instead to malloc less
	idx_t buffer_size;
	//! The size of a part of the file that is handed to one thread
	idx_t bytes_per_thread;
	//! Because the buffer manager can be accessed in Parallel we need a mutex.
	mutable mutex main_mutex;
	//! Told when a buffer was read or returned, see SetReadListener. Belongs to the scan that was started last
	weak_ptr<InputListener> read_listener;
	//! Whether the scan that was started last stays within a window of the file, see InScanWindow
	bool windowed_scan = false;
	//! The size of that window, see ScanWindowBuffers
	idx_t scan_window_buffers = MIN_SCAN_WINDOW_BUFFERS;
	//! The buffer the first part of that scan starts in. The buffers before it are never returned
	idx_t first_scan_buffer = 0;
	//! The first buffer of the scan window as of the last time it was asked for
	idx_t window_start = 0;
};

} // namespace duckdb
