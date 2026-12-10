//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/cast/cast_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/cast/default_casts.hpp"

namespace duckdb {

struct CastStatistics {
	static bool CanPropagate(const LogicalType &source, const LogicalType &target);
	static unique_ptr<BaseStatistics> TryPropagate(const BaseStatistics &stats, const LogicalType &source,
	                                               const LogicalType &target);
	static unique_ptr<BaseStatistics> Propagate(CastStatisticsInput &input);
	//! Nested casts keep the structure of their source, and propagate the statistics of the children through
	//! their child casts (see CastStatisticsInput::PropagateChild)
	static unique_ptr<BaseStatistics> PropagateListToList(CastStatisticsInput &input);
	static unique_ptr<BaseStatistics> PropagateArrayToArray(CastStatisticsInput &input);
	static unique_ptr<BaseStatistics> PropagateStructToStruct(CastStatisticsInput &input);
};

} // namespace duckdb
