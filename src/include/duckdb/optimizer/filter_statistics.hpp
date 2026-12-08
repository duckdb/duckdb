//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/filter_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class LogicalOperator;
class Optimizer;

class FilterStatisticsOptimizer {
public:
	explicit FilterStatisticsOptimizer(Optimizer &optimizer);

	//! Simplify filters and report whether a predicate was rewritten.
	bool Optimize(unique_ptr<LogicalOperator> &plan);

private:
	bool HasResidualFilter(const LogicalOperator &op) const;
	bool ContainsEarlyStatisticsBarrier(LogicalOperator &op) const;
	//! Whether a filter or join condition of the plan reads a scanned column that holds only NULLs
	bool ComparesAllNullColumn(LogicalOperator &plan) const;

private:
	Optimizer &optimizer;
};

} // namespace duckdb
