//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statistics/scan_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/distinct_statistics.hpp"

namespace duckdb {

//! Accumulate bounds and a complete distinct sketch for one scan column.
struct ScanStatistics {
	unique_ptr<BaseStatistics> stats;
	unique_ptr<DistinctStatistics> distinct;

	void Merge(unique_ptr<BaseStatistics> other, unique_ptr<DistinctStatistics> other_distinct);
	unique_ptr<BaseStatistics> Finalize(optional_ptr<unique_ptr<DistinctStatistics>> output = nullptr);
};

} // namespace duckdb
