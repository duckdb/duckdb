//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;
class ColumnDataCollection;
class ColumnWriter;

//! Content-defined page boundaries for one row group: the row-group-relative value indices opening a new page,
//! per CDC-cut top-level column. ParquetCdcScan produces them; page preparation only reads them.
class ParquetCdcBoundaries {
public:
	struct ColumnCuts {
		idx_t column_index = 0;
		vector<idx_t> cut_positions;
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

//! Takes the content-defined page cuts of a row group: rolls the chunkers of every eligible column over the
//! values in file order, without writing anything. COPY owns that order; see PhysicalBatchCopyToFile.
class ParquetCdcScan {
public:
	static unique_ptr<ParquetCdcBoundaries> Scan(const vector<unique_ptr<ColumnWriter>> &column_writers,
	                                             ColumnDataCollection &buffer, ClientContext &context);
};

} // namespace duckdb
