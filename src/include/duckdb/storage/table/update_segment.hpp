//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/update_segment.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/storage_lock.hpp"
#include "duckdb/storage/statistics/segment_statistics.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/transaction/undo_buffer_allocator.hpp"
#include "duckdb/transaction/transaction_data.hpp"

namespace duckdb {
class ColumnData;
class DataTable;
class DuckTableEntry;
struct SelectionVector;
class Vector;
struct UpdateInfo;
struct UpdateNode;
struct UpdateStringHeap;
struct UndoBufferAllocator;

//! The updates to one column of a row group
//! Per vector, a root holds the newest values and a chain holds the older ones
class UpdateSegment {
public:
	explicit UpdateSegment(ColumnData &column_data);
	~UpdateSegment();

public:
	const LogicalType &GetType() const {
		return type;
	}
	const vector<column_t> &GetNestedColumnPath() const {
		return nested_column_path;
	}

	bool HasUpdates() const;
	bool HasUncommittedUpdates(idx_t vector_index);
	bool HasUpdates(idx_t vector_index) const;
	bool HasUpdates(idx_t start_row_idx, idx_t end_row_idx);

	void FetchUpdates(TransactionData transaction, idx_t vector_index, Vector &result);
	//! Fetch the latest values for the tuples of an UpdateInfo, written densely into result
	void FetchCommitted(UpdateInfo &info, Vector &result);
	void FetchCommittedRange(idx_t start_row, idx_t count, Vector &result);
	void FetchRange(TransactionData transaction, idx_t start_row, idx_t count, Vector &result, idx_t result_offset = 0);
	//! Returns false without modifying state if base_data is null and the target vector has no update node yet.
	bool Update(TransactionData transaction, DuckTableEntry &table_entry, idx_t column_index, Vector &update,
	            row_t *ids, idx_t count, optional_ptr<const Vector> base_data, idx_t row_group_start);
	void FetchRows(TransactionData transaction, const idx_t *offsets, const SelectionVector &sel, idx_t count,
	               Vector &result, idx_t result_offset);

	void RollbackUpdate(UpdateInfo &info);
	void CleanupUpdateInternal(const StorageLockKey &lock, UpdateInfo &info);
	void CleanupUpdate(UpdateInfo &info);

	unique_ptr<BaseStatistics> GetStatistics();

private:
	//! Merge the statistics of an update into those of the segment
	void MergeStatistics(const SegmentStatistics &update_stats);

	//! The type of the column
	LogicalType type;
	//! The column indexes from below the top-level column down to this column
	vector<column_t> nested_column_path;
	//! The buffer manager the root node allocates from
	BufferManager &buffer_manager;
	//! The lock for the update segment
	mutable StorageLock lock;
	//! The root node (if any)
	unique_ptr<UpdateNode> root;
	//! Update statistics
	SegmentStatistics stats;
	//! Stats lock
	mutex stats_lock;
	//! Internal type size
	idx_t type_size;

public:
	typedef void (*merge_update_function_t)(UpdateInfo &info, UnifiedVectorFormat &update, row_t *ids, idx_t count,
	                                        const SelectionVector &sel, idx_t vector_offset);
	typedef void (*save_undo_function_t)(UpdateInfo &source, UpdateInfo &root, row_t *ids, idx_t count,
	                                     const SelectionVector &sel, idx_t vector_offset, UpdateInfo &target);
	typedef void (*rollback_update_function_t)(UpdateInfo &root, UpdateInfo &rollback_info);
	typedef void (*fetch_update_function_t)(const SnapshotView &view, UpdateInfo &info, Vector &result);
	typedef void (*fetch_committed_function_t)(UpdateInfo &root, UpdateInfo &info, Vector &result);
	typedef void (*fetch_range_function_t)(optional_ptr<const SnapshotView> view, UpdateInfo &info, idx_t start,
	                                       idx_t end, idx_t result_offset, Vector &result);
	typedef void (*fetch_rows_function_t)(const SnapshotView &view, UpdateInfo &info, const idx_t *offsets,
	                                      const SelectionVector &sel, idx_t fetch_offset, idx_t count,
	                                      idx_t vector_offset, Vector &result, idx_t result_offset);
	typedef idx_t (*statistics_update_function_t)(UpdateSegment *segment, SegmentStatistics &stats,
	                                              UnifiedVectorFormat &update, idx_t count, SelectionVector &sel);
	typedef idx_t (*get_effective_updates_t)(UnifiedVectorFormat &update_format, idx_t count, SelectionVector &sel,
	                                         const Vector &base_data);

private:
	merge_update_function_t merge_update_function;
	save_undo_function_t save_undo_function;
	rollback_update_function_t rollback_update_function;
	fetch_update_function_t fetch_update_function;
	fetch_committed_function_t fetch_committed_function;
	fetch_range_function_t fetch_range_function;
	fetch_rows_function_t fetch_rows_function;
	statistics_update_function_t statistics_update_function;
	get_effective_updates_t get_effective_updates;

private:
	void FetchRangeInternal(optional_ptr<const SnapshotView> view, idx_t start_row, idx_t count, Vector &result,
	                        idx_t result_offset);
	UndoBufferPointer GetUpdateNode(StorageLockKey &lock, idx_t vector_idx) const;
	void InitializeUpdateInfo(idx_t vector_idx);
	void ReallocateRootInfoIfNeeded(UpdateInfo &current_info, idx_t update_count, idx_t vector_index);
	void CompactStringHeapIfNeeded(UpdateInfo &root_info, idx_t vector_index, idx_t new_size);
	void ReleaseStringHeapIfUnused(const StorageLockKey &lock, UpdateInfo &root_info, idx_t vector_index);
	void AddStringHeapReference(const StorageLockKey &lock, idx_t vector_index, Vector &result) const;
};

//! Holds the non-inlined strings of the update infos of a single vector
struct UpdateStringHeap {
	explicit UpdateStringHeap(Allocator &allocator,
	                          idx_t initial_capacity = ArenaAllocator::ARENA_ALLOCATOR_INITIAL_CAPACITY);

	ArenaAllocator allocator;
	//! The total size of the strings added to the heap
	idx_t size = 0;
	//! The size of the strings in the heap when it was created, or last compacted
	idx_t compacted_size = 0;

public:
	string_t AddString(const string_t &str);
};

struct UpdateNode {
	explicit UpdateNode(BufferManager &manager);
	~UpdateNode();

	UndoBufferAllocator allocator;
	vector<UndoBufferPointer> info;
	//! For strings - the heap of each vector. Scans hold a reference, so a heap can be replaced when compacting it
	vector<shared_ptr<UpdateStringHeap>> string_heaps;
};

} // namespace duckdb
