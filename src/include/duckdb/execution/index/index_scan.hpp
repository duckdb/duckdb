//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/column_index.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/index/index_type.hpp"

namespace duckdb {

class ColumnList;
class IndexEntry;
class TableFilterSet;

//! The table scan an index scan answers
struct IndexScanTableInput {
	ClientContext &context;
	const ColumnList &columns;
	//! The columns the table scan reads; the filters refer to them by position
	const vector<ColumnIndex> &scan_columns;
	const TableFilterSet &filters;
	//! The number of rows in the table
	idx_t table_rows;
	//! What the scanning transaction sees
	VisibilityBound visibility_bound;
	//! The number of rows in the transaction-local storage (used when local_entry is provided)
	idx_t local_table_rows = 0;
};

//! The row ids collected by an index scan
struct IndexScanOutput {
	//! Sorted, distinct row ids matching the scan keys
	unsafe_vector<row_t> row_ids;
	//! True if the optional local index was probed and completed within its row limit
	bool scanned_local = false;
};

//! Scans an index of any type through the scan callbacks of its index type
class IndexScan {
public:
	//! Whether the index type can be scanned
	static bool HasScanCallbacks(const IndexType &index_type);
	//! Matches the filters against the filter strategies of the index type and collects the sorted, distinct row ids
	//! of the scan for the matching ones. The rows are a superset of the visible rows satisfying the filters.
	//! Returns false if the main index is not used: it declines, or produces more row ids than the limit it sets.
	//! Main and local_entry apply their row limits independently; if local_entry fails, TryScan still returns true
	//! with output.scanned_local == false so the caller can fall back to scanning local storage.
	static bool TryScan(const IndexScanTableInput &input, const IndexType &index_type, IndexEntry &entry,
	                    IndexScanOutput &output, optional_ptr<IndexEntry> local_entry = nullptr);
};

} // namespace duckdb
