//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector.hpp"

#include <chrono>
#include <condition_variable>
#include <exception>
#include <mutex>

namespace duckdb {

class ClientContext;
class ColumnDataCollection;
class ColumnWriter;

//! Content-defined page boundaries for one row group: the value indices opening a new page, per CDC-cut top-level
//! column, per input chunk of that column. ParquetCdcScan produces them; the page preparation only reads them.
class ParquetCdcBoundaries {
public:
	struct ColumnCuts {
		idx_t column_index = 0;
		vector<vector<idx_t>> cuts_per_chunk;
	};

	const ColumnCuts *FindColumn(idx_t column_index) const {
		for (auto &column : columns) {
			if (column.column_index == column_index) {
				return &column;
			}
		}
		return nullptr;
	}

	vector<ColumnCuts> columns;
};

class ParquetCdcScanOrder;

//! One batch's place in the boundary scan. Nothing about taking one waits, and a batch that fails while holding
//! one ends the scan for the batches behind it rather than leaving them waiting for a turn nobody will release.
class ParquetCdcScanTicket {
public:
	ParquetCdcScanTicket(ParquetCdcScanOrder &order_p, idx_t batch_index_p);
	~ParquetCdcScanTicket();

	ParquetCdcScanTicket(const ParquetCdcScanTicket &) = delete;

	//! Waits for the batches ahead of this one, then holds the turn until EndScan. Throws what an earlier batch
	//! failed with, if one did, and gives up when the query is interrupted.
	void WaitForTurn(ClientContext &context);
	//! Hands the turn on. Idempotent, and does nothing for a ticket that never scanned.
	void EndScan();
	//! Call from a handler around the scan: records why it stopped, so the batches queued behind it are failed
	//! with that reason. Only sound inside a catch, where current_exception is the exception being handled -
	//! during a bare unwind it can come back empty, so a ticket also breaks the order on its own going away.
	void Abandon();

private:
	friend class ParquetCdcScanOrder;

	ParquetCdcScanOrder &order;
	idx_t batch_index;
	//! Set only once the turn is actually held, so a ticket that died in the wait does not hand on a turn it
	//! never had - that would let two batches roll the chunkers at the same time
	bool scanning = false;
	int uncaught;
};

//! Content-defined page cuts depend on every value before them, so they have to be taken in the order the file
//! sees its rows in even though the batches they come from are prepared in parallel. This hands the scan out to
//! one batch at a time, in batch index order. Only the scan is covered: the statistics, dictionary and compression
//! work a prepare does with the cuts stays concurrent. See ParquetWriter::ScanRowGroup.
class ParquetCdcScanOrder {
public:
	//! Take this batch's place in line. Costs nothing when nothing is ahead of it.
	ParquetCdcScanTicket Acquire(idx_t batch_index);
	//! Whether a batch is holding or waiting for a turn, which a caller already running in file order (the flush
	//! path of a copy that hands out no batch indices) has to have to itself
	bool Scanning() const;

private:
	friend class ParquetCdcScanTicket;

	void WaitForTurn(ParquetCdcScanTicket &ticket, ClientContext &context);
	void EndScan(idx_t batch_index);
	void Leave();
	//! Records why the scan stopped, for whoever is waiting to be rethrown at
	void Fail(const std::exception_ptr &error_p);
	[[noreturn]] void ThrowFailure() const;

	//! The turn is on a condition variable nobody else can wake, so the wait polls for the query interrupt: a
	//! batch can fail upstream of the scan, and the ones behind it would sit here until the query was cancelled
	static constexpr std::chrono::milliseconds TURN_POLL {50};

	mutable std::mutex lock;
	std::condition_variable cv;
	idx_t next_batch_index = 0;
	idx_t tickets = 0;
	bool broken = false;
	std::exception_ptr error;
};

//! Takes the content-defined page cuts of a row group: rolls the chunkers of every eligible column over the
//! values in file order, without writing anything. Eligibility is the column writer's say alone (its
//! CutsByContent), so the columns this scans and the pages that consume these cuts can never disagree about it.
class ParquetCdcScan {
public:
	static unique_ptr<ParquetCdcBoundaries> Scan(const vector<unique_ptr<ColumnWriter>> &column_writers,
	                                             ColumnDataCollection &buffer, ClientContext &context);
};

} // namespace duckdb
