//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/limit_pushdown_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/common/unique_ptr.hpp"

namespace duckdb {

//! Pushes a constant LIMIT (plus constant OFFSET) into the table scan below it, as a row-limit hint.
//! The limit operator is kept. The scan may use the hint to stop early, but does not have to.
class LimitPushdownScan {
public:
	//! Set the scan row limit on every scan directly below a qualifying limit
	static void Optimize(LogicalOperator &op);

private:
	static void TryPushLimit(LogicalOperator &limit_op);
};

} // namespace duckdb
