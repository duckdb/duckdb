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
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/storage/table/index_entry.hpp"

#include <functional>

namespace duckdb {

class BoundIndex;
class ColumnList;
struct DataTableInfo;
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
};

//! An index of the table that a scan with the filters of the table scan can use, with the scan of the index itself
//! initialized. The handle excludes writers while the candidate lives.
struct IndexScanCandidate {
	IndexScanCandidate(const IndexType &index_type, IndexReadHandle<BoundIndex> handle);
	~IndexScanCandidate();

	const IndexType &index_type;
	IndexReadHandle<BoundIndex> handle;
	//! The filters the index type has a filter strategy for
	vector<IndexScanKey> scan_keys;
	unique_ptr<IndexScanState> state;
	//! The row limit the scan init of the index sets, which covers its deltas as well. Unset means no limit.
	optional_idx row_limit;
};

//! Scans an index of any type through the scan callbacks of its index type
class IndexScan {
public:
	//! Whether the index type can be scanned
	static bool HasScanCallbacks(const IndexType &index_type);
	//! Offers the callback the indexes of the table that a scan with the filters can use, in the order the table scan
	//! probes them, until the callback accepts one by returning true. Binds the unbound indexes of the scannable
	//! types first. Returns whether an index was accepted.
	static bool TryCandidates(const IndexScanTableInput &input, DataTableInfo &info,
	                          const std::function<bool(IndexScanCandidate &)> &callback);
	//! Collects the sorted, distinct row ids of the scan of the candidate and its deltas. The rows are a superset of
	//! the visible rows satisfying the filters. Returns false if the index produces more row ids than its limit.
	static bool Scan(const IndexScanTableInput &input, IndexScanCandidate &candidate, unsafe_vector<row_t> &row_ids);
};

} // namespace duckdb
