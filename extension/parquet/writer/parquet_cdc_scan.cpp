#include "writer/parquet_cdc_scan.hpp"

#include "column_writer.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

ParquetCdcScanTicket::ParquetCdcScanTicket(ParquetCdcScanOrder &order_p, idx_t batch_index_p)
    : order(order_p), batch_index(batch_index_p), uncaught(std::uncaught_exceptions()) {
}

ParquetCdcScanTicket::~ParquetCdcScanTicket() {
	if (std::uncaught_exceptions() > uncaught) {
		order.Fail(std::current_exception());
	}
	if (scanning) {
		order.EndScan(batch_index);
	}
	order.Leave();
}

void ParquetCdcScanTicket::WaitForTurn(ClientContext &context) {
	// only once the turn is held: a ticket that throws in the wait must not hand on a turn it never took
	order.WaitForTurn(*this, context);
	scanning = true;
}

void ParquetCdcScanTicket::Abandon() {
	order.Fail(std::current_exception());
}

void ParquetCdcScanTicket::EndScan() {
	if (scanning) {
		order.EndScan(batch_index);
		scanning = false;
	}
}

ParquetCdcScanTicket ParquetCdcScanOrder::Acquire(idx_t batch_index) {
	std::lock_guard<std::mutex> guard(lock);
	tickets++;
	return ParquetCdcScanTicket(*this, batch_index);
}

bool ParquetCdcScanOrder::Scanning() const {
	std::lock_guard<std::mutex> guard(lock);
	return tickets > 0;
}

void ParquetCdcScanOrder::Leave() {
	std::lock_guard<std::mutex> guard(lock);
	D_ASSERT(tickets > 0);
	tickets--;
}

void ParquetCdcScanOrder::WaitForTurn(ParquetCdcScanTicket &ticket, ClientContext &context) {
	std::unique_lock<std::mutex> guard(lock);
	auto index = ticket.batch_index;
	if (index < next_batch_index) {
		throw InternalException("Content-defined page cuts were requested twice for batch %llu", index);
	}
	// A batch can fail upstream of its scan, or the query can be cancelled while this waits, and no one else can
	// wake this condition variable - so the wait is what notices, through the usual interrupt path
	while (!cv.wait_for(guard, TURN_POLL, [&]() { return broken || index == next_batch_index; })) {
		context.InterruptCheck();
	}
	if (broken) {
		ThrowFailure();
	}
}

void ParquetCdcScanOrder::EndScan(idx_t batch_index) {
	std::lock_guard<std::mutex> guard(lock);
	D_ASSERT(next_batch_index == batch_index);
	next_batch_index++;
	cv.notify_all();
}

void ParquetCdcScanOrder::Fail(const std::exception_ptr &error_p) {
	std::lock_guard<std::mutex> guard(lock);
	if (!error) {
		error = error_p;
	}
	broken = true;
	cv.notify_all();
}

void ParquetCdcScanOrder::ThrowFailure() const {
	if (error) {
		std::rethrow_exception(error);
	}
	throw IOException("Content-defined page cuts were abandoned after an earlier batch failed");
}

unique_ptr<ParquetCdcBoundaries> ParquetCdcScan::Scan(const vector<unique_ptr<ColumnWriter>> &column_writers,
                                                      ColumnDataCollection &buffer, ClientContext &context) {
	auto result = make_uniq<ParquetCdcBoundaries>();
	for (idx_t col_idx = 0; col_idx < buffer.ColumnCount(); col_idx++) {
		auto &col_writer = *column_writers[col_idx];
		if (!col_writer.CutsByContent()) {
			continue;
		}
		// a transform rewrites the values Prepare sees, and these cuts are taken from the values before it
		D_ASSERT(!col_writer.HasTransform());
		ParquetCdcBoundaries::ColumnCuts cuts;
		cuts.column_index = col_idx;
		vector<column_t> column_ids = {NumericCast<column_t>(col_idx)};
		for (auto &chunk : buffer.Chunks(column_ids)) {
			context.InterruptCheck();
			cuts.cuts_per_chunk.push_back(col_writer.RollCdcChunk(chunk.data[0], chunk.size()));
		}
		result->columns.push_back(std::move(cuts));
	}
	return result;
}

} // namespace duckdb
