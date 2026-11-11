//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/sorted/sort_maintenance.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/storage/sorted/sort_metadata.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/storage/sorted/vacuum_sort.hpp"
#include "duckdb/storage/sorted/sort_observation.hpp"

namespace duckdb {

class ClientContext;
class DuckTableEntry;

struct SortLayoutSummary {
	idx_t row_groups = 0;
	idx_t rows = 0;
	idx_t progress_records = 0;
	idx_t valid_groups = 0;
	idx_t ordered_rows = 0;
	idx_t runs = 0;
	idx_t max_overlap_depth = 0;
	idx_t unknown_ranges = 0;
};

SortLayoutSummary InspectSortLayout(ClientContext &context, DuckTableEntry &table, const TableSortRule &rule,
                                    const BoundSortKeys &keys, SortFingerprintState &fingerprints);

struct VacuumSortWindow {
	idx_t first_segment;
	idx_t end_segment;
	idx_t input_groups;
	idx_t output_groups;
	row_t range_start;
	row_t range_end;
	hugeint_t run_id;
	unique_ptr<VacuumSortInput> input;
	vector<SortGroupProgress> progress;
};

class VacuumSortMaintenance {
public:
	VacuumSortMaintenance(ClientContext &context, DuckTableEntry &table, TableSortRule rule, BoundSortKeys keys,
	                      bool remap_indexes);
	static unique_ptr<VacuumSortMaintenance> TryCreate(ClientContext &context, DuckTableEntry &table,
	                                                   const TableSortRule &rule, bool full_checkpoint);
	void Prepare(RowGroupCollection &collection, SortFingerprintState &fingerprints);
	optional_ptr<VacuumSortWindow> FindWindow(idx_t segment_idx);
	void RecordGroup(idx_t segment_idx, row_t row_start, RowGroup &group);
	void ReleaseInputs();
	void QueueProgress(ClientContext &owner, SortFingerprintState &fingerprints);
	void AddWaitTime(uint64_t elapsed_us);
	void AddARTTime(uint64_t elapsed_us);
	void ReportSkipped(const string &reason);
	void ReportError(const string &error);

private:
	ClientContext &context;
	DuckTableEntry &table;
	TableSortRule rule;
	BoundSortKeys keys;
	bool remap_indexes;
	vector<VacuumSortWindow> windows;
	atomic<uint64_t> art_us {0};
	SortTableMetrics metrics;
};

void LogSortMaintenanceError(ClientContext &context, const string &message) noexcept;

} // namespace duckdb
