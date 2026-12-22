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

//! What planning tells of the indexes a table scan with the filters probes (IndexScan::PlanCandidates)
enum class IndexScanPlan : uint8_t {
	//! No index is accepted
	NONE,
	//! An index is accepted, with the row limit its scan would set
	ACCEPTED,
	//! Only a scan tells: the table scan probes an index whose type does not answer at planning time
	UNKNOWN
};

//! An index of the table that a scan with the filters of the table scan can use. At scan time the scan of the index
//! itself is initialized (IndexScan::TryCandidates); at planning time it is not (IndexScan::PlanCandidates). The
//! handle excludes writers while the candidate lives.
struct IndexScanCandidate {
	IndexScanCandidate(const IndexType &index_type, IndexReadHandle<BoundIndex> handle);
	~IndexScanCandidate();

	const IndexType &index_type;
	IndexReadHandle<BoundIndex> handle;
	//! The filters the index type has a filter strategy for
	vector<IndexScanKey> scan_keys;
	//! The initialized scan of the index, at scan time only
	unique_ptr<IndexScanState> state;
	//! The row limit the scan init, or at planning time the scan plan, of the index sets, which covers its deltas as
	//! well. Unset means no limit.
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
	//! Offers the callback the indexes that TryCandidates offers, in the same order, without starting a scan: a
	//! candidate has no state, and its row limit is the one the plan callback of its index type sets. Binds only the
	//! unbound indexes of the types with a plan callback. Stops at an index the table scan probes whose type has no
	//! plan callback, as only a scan tells whether the table scan uses it.
	static IndexScanPlan PlanCandidates(const IndexScanTableInput &input, DataTableInfo &info,
	                                    const std::function<bool(IndexScanCandidate &)> &callback);
	//! Collects the sorted, distinct row ids of the scan of the candidate and its deltas. The rows are a superset of
	//! the visible rows satisfying the filters. Returns false if the index produces more row ids than its limit.
	static bool Scan(const IndexScanTableInput &input, IndexScanCandidate &candidate, unsafe_vector<row_t> &row_ids);
};

} // namespace duckdb
