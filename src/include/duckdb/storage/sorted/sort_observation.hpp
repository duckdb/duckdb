//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/sorted/sort_observation.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/sorted/sort_metadata.hpp"
#include "duckdb/common/enums/checkpoint_type.hpp"
#include "duckdb/common/types/timestamp.hpp"

namespace duckdb {
class AttachedDatabase;

struct SortTableMetrics {
	//! Monotonic attempt order; last_attempt is only the displayed wall-clock time.
	uint64_t attempt_start = 0;
	idx_t vacuum_tasks = 0;
	idx_t explicit_sorts = 0;
	idx_t rows_rewritten = 0;
	uint64_t maintenance_us = 0;
	uint64_t art_us = 0;
	uint64_t wait_us = 0;
	timestamp_t last_attempt = timestamp_t(0);
	string status;
	string skip_reason;
	string last_error;
};

struct SortTableObservation {
	hugeint_t rule_id;
	uint64_t rule_version;
	SortTableMetrics metrics;
};

struct SortCheckpointMetrics {
	idx_t full_checkpoints = 0;
	idx_t concurrent_checkpoints = 0;
	idx_t failed_checkpoints = 0;
	uint64_t checkpoint_us = 0;
	uint64_t wait_us = 0;
	string last_error;
};

uint64_t SortMaintenanceNow();

class SortObservation {
public:
	static void RecordTable(DuckTableEntry &table, const TableSortRule &rule, const SortTableMetrics &delta) noexcept;
	static void QueueExplicitSort(ClientContext &context, DuckTableEntry &table,
	                              const optional<TableSortRule> &previous_rule, const TableSortRule &rule,
	                              const SortTableMetrics &metrics) noexcept;
	static void ProgressError(AttachedDatabase &db, const TableSortRule &rule, uint64_t attempt_start,
	                          const string &error) noexcept;
	static SortTableMetrics ReadTable(AttachedDatabase &db, const TableSortRule &rule);
	static vector<SortTableObservation> ReadTables(AttachedDatabase &db);
	static void RecordCheckpoint(AttachedDatabase &db, CheckpointType type, uint64_t elapsed_us, uint64_t wait_us,
	                             const string &error = string()) noexcept;
	static SortCheckpointMetrics ReadCheckpoint(AttachedDatabase &db);
};

} // namespace duckdb
