#include "writer/parquet_cdc_scan.hpp"

#include "column_writer.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

unique_ptr<ParquetCdcBoundaries> ParquetCdcScan::Scan(const vector<unique_ptr<ColumnWriter>> &column_writers,
                                                      ColumnDataCollection &buffer, ClientContext &context) {
	D_ASSERT(buffer.ColumnCount() == column_writers.size());
	auto result = make_uniq<ParquetCdcBoundaries>();
	// use the same grouping as PrepareRowGroup so scan and prepare see identical chunks
	static constexpr idx_t COLUMNS_PER_PASS = 8;
	for (idx_t col_idx = 0; col_idx < buffer.ColumnCount(); col_idx += COLUMNS_PER_PASS) {
		const auto next = MinValue<idx_t>(buffer.ColumnCount() - col_idx, COLUMNS_PER_PASS);
		vector<column_t> column_ids;
		vector<idx_t> cut_column_ids;
		vector<idx_t> cut_result_ids;
		vector<reference<ColumnWriter>> col_writers;
		for (idx_t i = 0; i < next; i++) {
			auto &col_writer = *column_writers[col_idx + i];
			column_ids.emplace_back(col_idx + i);
			if (!col_writer.CutsByContent()) {
				continue;
			}
			if (col_writer.HasTransform()) {
				throw NotImplementedException("Content-defined chunking is not supported for transformed column '%s'",
				                              col_writer.Schema().name);
			}
			ParquetCdcBoundaries::ColumnCuts cuts;
			cuts.column_index = col_idx + i;
			cut_column_ids.push_back(i);
			cut_result_ids.push_back(result->columns.size());
			col_writers.emplace_back(col_writer);
			result->columns.push_back(std::move(cuts));
		}
		if (col_writers.empty()) {
			continue;
		}
		idx_t row_offset = 0;
		for (auto &chunk : buffer.Chunks(column_ids)) {
			context.InterruptCheck();
			for (idx_t i = 0; i < col_writers.size(); i++) {
				auto &cuts = result->columns[cut_result_ids[i]];
				for (auto cut : col_writers[i].get().RollCdcChunk(chunk.data[cut_column_ids[i]], chunk.size())) {
					cuts.cut_positions.push_back(row_offset + cut);
				}
			}
			row_offset += chunk.size();
		}
	}
	return result;
}

} // namespace duckdb
