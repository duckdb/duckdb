//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/table_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/reservoir_sample.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/storage/statistics/column_statistics.hpp"
#include "duckdb/storage/storage_index.hpp"
#include "duckdb/storage/storage_lock.hpp"

namespace duckdb {
class ColumnList;
class PersistentTableData;
class Serializer;
class Deserializer;

class TableStatisticsLock {
public:
	explicit TableStatisticsLock(StorageLock &l) : guard(l) {
	}

	annotated_lock_guard<StorageLock> guard;
};

class TableStatisticsSharedLock {
public:
	explicit TableStatisticsSharedLock(StorageLock &l) : guard(l) {
	}

	TableStatisticsSharedLock(const TableStatisticsSharedLock &) = delete;
	TableStatisticsSharedLock &operator=(const TableStatisticsSharedLock &) = delete;
	TableStatisticsSharedLock(TableStatisticsSharedLock &&) = delete;
	TableStatisticsSharedLock &operator=(TableStatisticsSharedLock &&) = delete;

	annotated_shared_lock<StorageLock> guard;
};

class TableStatistics {
public:
	void Initialize(const vector<LogicalType> &types, PersistentTableData &data);
	void InitializeEmpty(const vector<LogicalType> &types);
	void InitializeEmpty(const TableStatistics &other);

	void InitializeAddColumn(TableStatistics &parent, const LogicalType &new_column_type);
	void InitializeRemoveColumn(TableStatistics &parent, idx_t removed_column);
	void InitializeAlterType(TableStatistics &parent, idx_t changed_idx, const LogicalType &new_type);
	void InitializeAddConstraint(TableStatistics &parent);

	void MergeStats(TableStatistics &other);
	void MergeStats(idx_t i, BaseStatistics &stats);
	void MergeStats(TableStatisticsLock &lock, idx_t i, BaseStatistics &stats,
	                StatsMergeType merge_type = StatsMergeType::MERGE_STATS);

	void CopyStats(TableStatistics &other) const;
	void CopyStats(TableStatisticsLock &lock, TableStatistics &other) const;
	unique_ptr<BaseStatistics> CopyStats(const StorageIndex &i) const;
	//! Get a reference to the stats - this requires us to hold the lock.
	//! The reference can only be safely accessed while the lock is held
	ColumnStatistics &GetStats(TableStatisticsLock &lock, idx_t i);
	const ColumnStatistics &GetStats(TableStatisticsSharedLock &lock, idx_t i) const;
	//! Get a reference to the table sample - this requires us to hold the lock.
	// BlockingSample &GetTableSampleRef(TableStatisticsLock &lock);
	//! Take ownership of the sample, needed for merging. Requires the lock
	unique_ptr<BlockingSample> GetTableSample(TableStatisticsLock &lock);
	void SetTableSample(TableStatisticsLock &lock, unique_ptr<BlockingSample> sample);

	void DestroyTableSample(TableStatisticsLock &lock) const;
	void AppendToTableSample(TableStatisticsLock &lock, unique_ptr<BlockingSample> sample);

	bool Empty() const;

	unique_ptr<TableStatisticsLock> GetLock();
	unique_ptr<TableStatisticsSharedLock> GetSharedLock() const;

	void Serialize(Serializer &serializer) const;
	void Deserialize(Deserializer &deserializer, ColumnList &columns);

private:
	void CopyStatsInternal(TableStatistics &other) const;

private:
	//! The statistics lock
	shared_ptr<StorageLock> stats_lock;
	//! Column statistics
	vector<shared_ptr<ColumnStatistics>> column_stats;
	//! The table sample
	unique_ptr<BlockingSample> table_sample;
};

} // namespace duckdb
