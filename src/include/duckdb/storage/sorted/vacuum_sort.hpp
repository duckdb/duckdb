//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/sorted/vacuum_sort.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/memory_tag.hpp"
#include "duckdb/common/index_vector.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/execution/physical_operator_states.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/storage/sorted/sort_metadata.hpp"

namespace duckdb {

class DataTable;
class DuckTableEntry;
class RowGroup;
class RowGroupCollection;
class Sort;
class StorageLockKey;
class ThreadContext;
class AttachedDatabase;
class BlockHandle;
class BlockManager;
struct PersistentColumnData;

class SortFingerprintState {
public:
	explicit SortFingerprintState(AttachedDatabase &database);
	~SortFingerprintState();
	string Fingerprint(ClientContext &context, RowGroup &group, row_t row_start, const vector<column_t> &dependencies);
	static bool IsCurrent(const string &fingerprint);

private:
	struct CachedBlock {
		shared_ptr<BlockHandle> handle;
		map<pair<idx_t, idx_t>, string> ranges;
	};
	string HashRange(ClientContext &context, block_id_t block_id, idx_t offset, idx_t length, MemoryTag tag);
	void HashColumn(ClientContext &context, const PersistentColumnData &column, vector<string> &digests);

private:
	//! Outlive the cached handles, including on query error or detach.
	shared_ptr<AttachedDatabase> database;
	BlockManager &block_manager;
	SerializationOptions options;
	unordered_map<block_id_t, CachedBlock> blocks;
};

class VacuumSortInput {
public:
	VacuumSortInput(ClientContext &context, const vector<BoundOrderByNode> &orders, vector<LogicalType> types,
	                bool include_row_ids = false);
	~VacuumSortInput();

	void Prepare(RowGroupCollection &collection);
	void Prepare(RowGroupCollection &collection, idx_t first_segment, idx_t end_segment);
	void SinkRange(RowGroupCollection &collection, idx_t first_segment, idx_t end_segment);
	bool Scan(DataChunk &chunk);
	idx_t Count() const;

private:
	void Finalize();

private:
	ClientContext &context;
	vector<LogicalType> types;
	vector<StorageIndex> column_ids;
	unique_ptr<Sort> sort;
	unique_ptr<GlobalSinkState> global_sink;
	unique_ptr<GlobalSourceState> global_source;
	unique_ptr<LocalSourceState> local_source;
	unique_ptr<ThreadContext> output_thread;
	idx_t output_count = 0;
	bool finished = false;
};

class VacuumSortRequest {
public:
	VacuumSortRequest(DuckTableEntry &table, vector<BoundOrderByNode> orders);
	~VacuumSortRequest();

	void Prepare(ClientContext &context);
	bool Matches(const DataTable &storage) const;
	bool Matches(const RowGroupCollection &collection) const;
	void RetainVacuumLock(unique_ptr<StorageLockKey> lock);
	void ReleaseVacuumLock();
	unique_lock<mutex> TryAdmitRewrite(ClientContext &context, ClientContext &checkpoint_context);
	bool CanRewrite() const {
		return rewrite_admitted;
	}
	VacuumSortInput &Input();
	void MarkCompleted();
	bool Completed() const {
		return completed;
	}
	void AddARTTime(uint64_t elapsed_us) {
		art_us += elapsed_us;
	}
	uint64_t ARTTime() const {
		return art_us;
	}
	uint64_t WaitTime() const {
		return wait_us;
	}

private:
	DuckTableEntry &table;
	vector<BoundOrderByNode> orders;
	unique_ptr<StorageLockKey> vacuum_lock;
	unique_ptr<VacuumSortInput> input;
	bool completed = false;
	bool rewrite_admitted = false;
	uint64_t art_us = 0;
	uint64_t wait_us = 0;
};

vector<SortGroupProgress> CaptureSortProgress(ClientContext &context, DuckTableEntry &table,
                                              const vector<column_t> &dependencies, hugeint_t run_id);
void ExecuteFullTableSort(ClientContext &context, DuckTableEntry &table, BoundSortKeys keys);

} // namespace duckdb
