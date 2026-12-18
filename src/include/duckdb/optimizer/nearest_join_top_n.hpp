//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/nearest_join_top_n.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class ColumnBindingReplacer;
class LogicalNearestJoin;
class Optimizer;

//! Rewrites a nearest join that ranks its target once, for a single left row that the ranking does not reference,
//! into a LIMIT over an ORDER BY of the target
class NearestJoinTopN {
public:
	explicit NearestJoinTopN(Optimizer &optimizer);

	void Optimize(unique_ptr<LogicalOperator> &plan);

private:
	void VisitOperator(unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> &root);
	//! Whether the join ranks its target once
	static bool CanOptimize(LogicalNearestJoin &join);
	//! Returns the replacement of the join, and adds the bindings it replaces
	unique_ptr<LogicalOperator> Rewrite(LogicalNearestJoin &join, ColumnBindingReplacer &replacer);

private:
	Optimizer &optimizer;
};

} // namespace duckdb
