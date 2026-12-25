//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/statement_table_snapshots.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"

namespace duckdb {

//! The table snapshots of the running statement: its scans of a table all see the same row ids
class StatementTableSnapshots {
public:
	//! The snapshot the statement scans the table from - its first scan of the table takes it
	CollectionScanSnapshot Get(const shared_ptr<RowGroupCollection> &collection);
	//! Lets go of the snapshots, the statement ended
	void Clear();

private:
	struct TableSnapshot {
		shared_ptr<RowGroupCollection> collection;
		CollectionScanSnapshot snapshot;
	};

private:
	mutex lock;
	//! The snapshot of each table the running statement has scanned
	reference_map_t<RowGroupCollection, TableSnapshot> snapshots;
};

} // namespace duckdb
