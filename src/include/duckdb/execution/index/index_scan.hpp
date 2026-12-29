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
#include "duckdb/common/projection_index.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/index/index_type.hpp"

namespace duckdb {

class ColumnList;
class Expression;
class IndexEntry;
class TableFilterSet;

//! A candidate to probe an index below a projection while leaving the filter and projection in place.
struct IndexLookup {
	unique_ptr<Expression> predicate;
	//! Map references in the predicate from scan outputs to scan column positions.
	vector<ProjectionIndex> columns;
};

//! The table scan an index scan answers
struct IndexScanTableInput {
	ClientContext &context;
	const ColumnList &columns;
	//! The columns the table scan reads; the filters refer to them by position
	const vector<ColumnIndex> &scan_columns;
	optional_ptr<const TableFilterSet> filters;
	optional_ptr<const IndexLookup> lookup;
	//! The number of rows in the table
	idx_t table_rows;
	//! What the scanning transaction sees
	VisibilityBound visibility_bound;
};

//! Scans an index of any type through the scan callbacks of its index type
class IndexScan {
public:
	//! Whether the index type can be scanned
	static bool HasScanCallbacks(const IndexType &index_type);
	//! Matches the filters against the filter strategies of the index type and collects the sorted, distinct row ids
	//! of the scan for the matching ones. The rows are a superset of the visible rows satisfying the filters.
	//! Returns false if the index is not used: it declines, or produces more row ids than the limit it sets.
	static bool TryScan(const IndexScanTableInput &input, const IndexType &index_type, IndexEntry &entry,
	                    unsafe_vector<row_t> &row_ids);
};

} // namespace duckdb
