//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/remove_redundant_order.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class LogicalAggregate;

//! Removes ORDER BY operators whose output order is discarded by the operators above them, e.g. a sorted subquery
//! below a GROUP BY, a DISTINCT, a join, a set operation or another ORDER BY.
class RemoveRedundantOrder {
public:
	void Optimize(unique_ptr<LogicalOperator> &op);

	//! Whether the order of the input of an aggregate does not reach its result: a hash aggregate sinks in parallel,
	//! an ungrouped aggregate sinks in order when one of its aggregates reads the rows in order
	static bool AggregateDiscardsOrder(const LogicalAggregate &aggr);
	//! Whether no operator reads the order of the children of op, given whether one reads the order of op itself
	//! (order_discarded). Sorts, hash aggregates, joins and the hash-based set operations discard the order of their
	//! input, row-wise operators pass the decision on and everything else may read its input in order
	static bool ChildOrderDiscarded(const LogicalOperator &op, bool order_discarded);

private:
	//! Visit op; order_discarded is true when no operator above op reads the order of its output
	void Optimize(unique_ptr<LogicalOperator> &op, bool order_discarded);
};

} // namespace duckdb
