//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/scanner_boundary.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_file_handle.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_state_machine.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"

//! We all need boundaries every now and then, CSV Scans also need them
//! This class keeps track of what a scan should read, so which buffer and from where to where
//! As in real life, much like my childhood country, the rules are not really enforced.
//! So the end boundaries of a Scanner Boundary can and will be pushed.
//! In practice this means that a scanner is tolerated to read one line over it's end.
namespace duckdb {

//! Where the boundary after a given one is
enum class CSVNextBoundary : uint8_t {
	NONE,        //! the file is done
	SAME_BUFFER, //! further into the same buffer
	NEXT_BUFFER  //! at the start of the next buffer, if there is one
};

//! Information stored in the buffer
struct CSVBoundary {
	CSVBoundary(idx_t buffer_idx, idx_t buffer_pos, idx_t boundary_idx, idx_t end_pos);
	CSVBoundary();
	void Print() const;
	//! Start Buffer index of the file where we start scanning
	idx_t buffer_idx = 0;
	//! Start Buffer position of the buffer of the file where we start scanning
	//! This position moves as we move through the buffer
	idx_t buffer_pos = 0;
	//! The boundary index relative to the total scan, only used for parallel reading to enforce
	//! Insertion Order
	idx_t boundary_idx = 0;
	//! Last position this iterator should read.
	idx_t end_pos;
};

struct CSVPosition {
	CSVPosition(idx_t buffer_idx, idx_t buffer_pos);
	CSVPosition();
	//! Start Buffer index of the file where we start scanning
	idx_t buffer_idx = 0;
	//! Start Buffer position of the buffer of the file where we start scanning
	//! This position moves as we move through the buffer
	idx_t buffer_pos = 0;
};
struct CSVIterator {
public:
	CSVIterator();

	void Print() const;
	//! Moves the boundary to the next one to be scanned, if there are no next boundaries, it returns False
	//! Otherwise, if there are boundaries, it returns True
	bool Next(CSVBufferManager &buffer_manager, const CSVReaderOptions &reader_options);
	//! The buffer that has to be read before the boundary Next moves to is scanned, if any: the one it starts in, or
	//! the one behind it when the boundary reaches the end of its buffer, where its scan reads on to complete its
	//! last row. Only a file that is read front to back has such buffers. Whoever hands out the boundary then
	//! decides when the file is read, rather than the scan of the boundary. Does not read the file and does not pin
	//! a buffer
	optional_idx NextPendingBuffer(CSVBufferManager &buffer_manager, const CSVReaderOptions &reader_options) const;
	//! The buffer the boundary Next moves to starts in, if there is one and the buffer this one is in was read. Does
	//! not read the file and does not pin a buffer
	optional_idx NextBuffer(CSVBufferManager &buffer_manager, const CSVReaderOptions &reader_options) const;
	//! The same for this boundary, which was not handed out yet: the first one of a file
	optional_idx PendingBuffer(CSVBufferManager &buffer_manager, const CSVReaderOptions &reader_options) const;
	//! Where the boundary after this one is, given the size of the buffer this one is in and whether the file ends
	//! with it. Next and NextPendingBuffer both go by this
	CSVNextBoundary PlanNext(idx_t buffer_actual_size, bool is_last_buffer, idx_t bytes_per_thread) const;
	//! If boundary is set
	bool IsBoundarySet() const;

	//! Getters
	idx_t GetEndPos() const;
	idx_t GetBufferIdx() const;
	idx_t GetBoundaryIdx() const;

	void SetCurrentPositionToBoundary();

	void SetCurrentBoundaryToPosition(bool single_threaded, const CSVReaderOptions &reader_options);

	void SetStart(idx_t pos);
	void SetEnd(idx_t pos);

	// Gets the current position for the file
	idx_t GetGlobalCurrentPos() const;

	//! Checks if we are done with this iterator
	void CheckIfDone();

	static idx_t BytesPerThread(const CSVReaderOptions &reader_options);

	//! A thread's boundary is ROWS_PER_THREAD / ROWS_PER_BUFFER of the buffer size, and at least one maximum line size
	static constexpr idx_t ROWS_PER_BUFFER = 16;
	static constexpr idx_t ROWS_PER_THREAD = 4;

	CSVPosition pos;

	bool done = false;

	bool first_one = true;

	idx_t buffer_size;

private:
	//! The original setting
	CSVBoundary boundary;
	//! Sometimes life knows no boundaries.
	//! The boundaries don't have to be set for single-threaded execution.
	bool is_set;
};
} // namespace duckdb
