#include "duckdb/storage/table/statement_table_snapshots.hpp"

namespace duckdb {

CollectionScanSnapshot StatementTableSnapshots::Get(const shared_ptr<RowGroupCollection> &collection) {
	lock_guard<mutex> guard(lock);
	auto live = collection->SnapshotForScan();
	auto entry = snapshots.find(*collection);
	if (entry == snapshots.end()) {
		snapshots.emplace(*collection, TableSnapshot {collection, live});
		return live;
	}
	auto &first = entry->second.snapshot;
	if (first.row_id_version == live.row_id_version) {
		return live;
	}
	// a checkpoint gave the rows new row ids since the first scan: the statement keeps reading them where they were
	auto result = first;
	result.stale = true;
	return result;
}

void StatementTableSnapshots::Clear() {
	lock_guard<mutex> guard(lock);
	snapshots.clear();
}

} // namespace duckdb
