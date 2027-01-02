//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/table_index_list.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/enums/index_removal_type.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/storage_lock.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/storage/index.hpp"

#include <condition_variable>

namespace duckdb {

enum class ForeignKeyType : uint8_t;

class ConflictManager;
class ConflictInfo;
class IndexEntry;
class TableIndexList;
template <class TARGET>
class IndexReadHandle;
template <class TARGET>
class IndexWriteHandle;
class IndexBinder;
struct IndexStorageInfo;
struct DataTableInfo;
struct IndexCheckpointResult;
template <class T>
class TableIndexIterationHelper;
class TableIndexWriter;

class TableIndexList {
public:
	~TableIndexList();

	//! Iterates over shared ownership of stable index entries while holding the entry-list lock in shared mode.
	TableIndexIterationHelper<shared_ptr<IndexEntry>> IndexEntries() const;
	//! Same as IndexEntries(), skipping the entries of indexes that are being built.
	TableIndexIterationHelper<shared_ptr<IndexEntry>> BuiltIndexEntries() const;
	//! Adds an index entry to the list of index entries, and returns it.
	shared_ptr<IndexEntry> AddIndex(unique_ptr<Index> index, idx_t index_oid, ConstraintCheckMode check_mode);
	//! Adds the entry of an index being built (requires the commit lock)
	shared_ptr<IndexEntry> AddBuildingIndex(const BoundIndex &index_template, transaction_t build_commit,
	                                        transaction_t build_transaction, idx_t build_query);
	//! Adds the entry of an index without deltas that is being built: the placeholder buffers its changes
	shared_ptr<IndexEntry> AddBuildingIndex(unique_ptr<UnboundIndex> placeholder, transaction_t build_commit,
	                                        transaction_t build_transaction, idx_t build_query);
	//! Returns the entry being built by the query of the transaction, if any
	shared_ptr<IndexEntry> FindBuildingIndex(transaction_t build_transaction, idx_t build_query) const;
	//! Removes the entry if it is still being built
	void RemoveBuildingIndex(const IndexEntry &entry);
	//! Installs the built index into its building entry, making it visible to readers
	void FinishBuild(IndexEntry &entry, unique_ptr<BoundIndex> index, idx_t index_oid, ConstraintCheckMode check_mode);
	//! Returns the number of indexes that are not being built
	idx_t CountBuiltIndexes() const;
	//! Initializes the transaction-local delete and append indexes and returns the index change version observed.
	uint64_t InitializeLocalIndexes(TableIndexList &delete_indexes, TableIndexList &append_indexes) const;
	//! Removes the transaction-local indexes of the indexes that are no longer in this list.
	void RemoveDroppedLocalIndexes(TableIndexList &local_indexes) const;
	//! Returns a monotonic version incremented on every change to the index list.
	uint64_t GetIndexChangeVersion() const {
		return index_change_version.load(std::memory_order_acquire);
	}
	//! Appends a table chunk with generated row IDs, using delete and checkpoint indexes where required.
	ErrorData Append(optional_ptr<TableIndexList> delete_indexes, DataChunk &chunk, row_t row_start,
	                 IndexAppendMode append_mode, optional_idx active_checkpoint);
	//! Reverts an append to all index entries.
	void RevertAppend(DataChunk &chunk, Vector &row_ids);
	//! Reverts an append with generated row IDs starting at row_start.
	void RevertAppend(DataChunk &chunk, row_t row_start);
	//! Appends deleted rows to all unique indexes.
	void AppendToDeleteIndexes(DataChunk &chunk, Vector &row_ids);
	//! Applies a removal or removal rollback to the index entries added before the bound.
	//! A removal made by a commit passes its commit id.
	void RemoveFromIndexes(DataChunk &chunk, Vector &row_ids, IndexRemovalType removal_type,
	                       optional_idx active_checkpoint = optional_idx(),
	                       VisibilityBound bound = VisibilityBound::IncludingUncommitted(),
	                       transaction_t commit_id = 0);
	//! Removes all index entries and releases any storage the indexes own.
	void Clear();
	//! Removes an index entry from the list of index entries and release any storage the index owns.
	void RemoveIndex(idx_t index_oid);
	//! Returns the entry matching the index OID.
	shared_ptr<IndexEntry> FindEntry(const IndexEntry &index) const;
	shared_ptr<IndexEntry> FindEntry(idx_t index_oid) const;
	//! Binds unbound indexes possibly present after loading an extension. An index whose stored keys bind to other
	//! types here is refused, or left unbound when skip_mismatched_keys is set, for a read that can do without it.
	void Bind(ClientContext &context, DataTableInfo &table_info, const optional<string> &index_type = {},
	          bool skip_mismatched_keys = false);
	//! Returns true, if there are no index entries.
	bool Empty() const {
		return Count() == 0;
	}
	//! Returns the number of index entries.
	idx_t Count() const {
		annotated_shared_lock lock(index_entries_lock);
		return index_entries.size();
	}
	//! Returns true, if there are unbound indexes.
	bool HasUnbound() const {
		annotated_shared_lock lock(index_entries_lock);
		return unbound_count != 0;
	}
	//! Returns true if an unbound index has buffered WAL operations.
	bool HasBufferedReplays() const;
	//! Returns true, if there are unique indexes.
	bool HasUniqueIndexes() const {
		return unique_column_mask.load(std::memory_order_acquire) != 0;
	}
	//! Verifies all unique ART indexes that are not deferred, optionally recording conflicts.
	void VerifyUniqueIndexes(optional_ptr<const TableIndexList> delete_indexes, DataChunk &chunk,
	                         optional_ptr<ConflictManager> manager) const;
	//! Vacuums all bound indexes.
	void Vacuum();
	//! Rebuilds all indexes with chunks supplied by the scan callback.
	void Rebuild(const IndexRebuildScan &scan);
	//! Verifies the buffers of all bound indexes and their delete deltas.
	void VerifyBuffers() const;
	//! Throws if an index covers one of the updated columns, as an update in place does not reach it.
	void VerifyUpdate(const vector<PhysicalIndex> &column_ids, const Identifier &table_name) const;
	//! Returns table storage metadata for all indexes.
	vector<IndexInfo> GetStorageInfo() const;
	//! Returns the combined in-memory size of all bound indexes.
	idx_t GetInMemorySize() const;
	//! Returns the set of distinct index types across all bound indexes.
	unordered_set<string> DistinctIndexTypes() const;
	//! Returns true if every index is bound and has the given type (vacuously true for an empty list).
	bool AllIndexesBoundOfType(const string &index_type) const;
	//! Overwrite this list with the other list.
	void Move(TableIndexList &other) DUCKDB_NO_THREAD_SAFETY_ANALYSIS {
		D_ASSERT(this != &other);
		annotated_unique_lock lock(index_entries_lock, std::defer_lock);
		annotated_unique_lock other_lock(other.index_entries_lock, std::defer_lock);
		std::lock(lock, other_lock);
		D_ASSERT(index_entries.empty());
		index_entries = std::move(other.index_entries);
		unbound_count = other.unbound_count;
		other.unbound_count = 0;
		const auto moved_mask = other.unique_column_mask.load(std::memory_order_relaxed);
		other.unique_column_mask.store(0, std::memory_order_release);
		unique_column_mask.store(moved_mask, std::memory_order_release);
		index_change_version.fetch_add(1, std::memory_order_release);
		other.index_change_version.fetch_add(1, std::memory_order_release);
	}
	//! Merge any changes added to deltas during a checkpoint back into the main indexes
	void MergeCheckpointDeltas(optional_idx checkpoint_id) const;
	//! Returns true, if all indexes
	//! Find the foreign key matching the keys.
	shared_ptr<IndexEntry> FindForeignKeyIndex(const vector<PhysicalIndex> &fk_keys, const ForeignKeyType fk_type);
	//! Verify a foreign key constraint.
	void VerifyForeignKey(optional_ptr<const TableIndexList> delete_indexes, const vector<PhysicalIndex> &fk_keys,
	                      DataChunk &chunk, ConflictManager &conflict_manager);
	//! Persist index buffers and install replacements before returning their metadata.
	vector<shared_ptr<const IndexStorageInfo>> Checkpoint(TableIndexWriter &writer);
	//! Returns the physical table columns of the indexes added before the bound (by default all).
	unordered_set<column_t> GetIndexedColumns(VisibilityBound bound = VisibilityBound::IncludingUncommitted()) const;
	//! Returns the column sets of unique indexes matching the conflict target.
	vector<unordered_set<column_t>> GetConflictTargetColumns(const ConflictInfo &conflict_info) const;
	//! Returns true if every physical column of every unique index is present in sorted_columns.
	bool AllUniqueColumnsIn(const vector<column_t> &sorted_columns) const;
	//! Get the combined column ids of the unique indexes.
	unordered_set<column_t> GetUniqueIndexColumns() const;
	//! Get the sorted, deduplicated column ids of the unique indexes.
	vector<column_t> GetSortedUniqueIndexColumns() const;
	//! Serializes the index matching the OID for the write-ahead log, if it exists.
	unique_ptr<IndexStorageInfo> SerializeToWAL(idx_t index_oid, const StorageVersion version);

public:
	//! Initialize an index_chunk from a table.
	static void InitializeIndexChunk(DataChunk &index_chunk, const vector<LogicalType> &table_types,
	                                 vector<StorageIndex> &mapped_column_ids, DataTableInfo &data_table_info);
	//! Reference the indexed columns of a table chunk.
	static void ReferenceIndexChunk(DataChunk &table_chunk, DataChunk &index_chunk,
	                                vector<StorageIndex> &mapped_column_ids);

private:
	static constexpr column_t UNIQUE_COLUMN_MASK_LIMIT = 63;
	static constexpr uint64_t UNIQUE_COLUMN_OVERFLOW = uint64_t(1) << UNIQUE_COLUMN_MASK_LIMIT;

	static uint64_t ComputeUniqueColumnMask(const Index &index);
	void RecomputeUniqueColumnMask() DUCKDB_REQUIRES(index_entries_lock);

	template <class>
	friend class TableIndexIterationHelper;

	//! A shared lock to prevent concurrent changes to the index entries.
	//! Fair, so that a steady stream of index scans cannot starve writers.
	mutable StorageLock index_entries_lock;
	//! Synchronizes threads waiting for an in-progress index bind to finish.
	std::condition_variable_any bind_cv;
	//! The index entries of the table.
	vector<shared_ptr<IndexEntry>> index_entries DUCKDB_GUARDED_BY(index_entries_lock);
	//! Contains the number of unbound indexes.
	idx_t unbound_count DUCKDB_GUARDED_BY(index_entries_lock) = 0;
	//! Monotonic version incremented under index_entries_lock on every index list change.
	atomic<uint64_t> index_change_version {0};
	//! Bitmask of physical columns (< 63) covered by unique indexes; bit 63 marks overflow (>= 63 or empty).
	atomic<uint64_t> unique_column_mask {0};
};

template <class T>
class TableIndexIterationHelper {
public:
	TableIndexIterationHelper(const TableIndexList &index_list, bool skip_building_p);

private:
	annotated_shared_lock<StorageLock> lock;
	const vector<shared_ptr<IndexEntry>> &index_entries;
	bool skip_building;

private:
	class TableIndexIterator {
	public:
		TableIndexIterator(optional_ptr<const vector<shared_ptr<IndexEntry>>> index_entries, bool skip_building_p);

		optional_ptr<const vector<shared_ptr<IndexEntry>>> index_entries;
		optional_idx index;
		bool skip_building;

	public:
		TableIndexIterator &operator++();
		bool operator!=(const TableIndexIterator &other) const;
		T operator*() const;

	private:
		void Advance();
		void SkipBuilding();
	};

public:
	TableIndexIterator begin() { // NOLINT: match stl API
		return TableIndexIterator(&index_entries, skip_building);
	}
	TableIndexIterator end() { // NOLINT: match stl API
		return TableIndexIterator(nullptr, skip_building);
	}
};

template <>
shared_ptr<IndexEntry> TableIndexIterationHelper<shared_ptr<IndexEntry>>::TableIndexIterator::operator*() const;

} // namespace duckdb
