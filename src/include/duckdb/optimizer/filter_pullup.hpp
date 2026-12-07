//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/filter_pullup.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class ClientContext;

class FilterPullup {
public:
	//! The context is needed for the collations an EXCEPT / INTERSECT compares its columns with
	explicit FilterPullup(optional_ptr<ClientContext> context = nullptr, bool pullup = false, bool add_column = false,
	                      optional_ptr<const column_binding_set_t> computed_keys = nullptr,
	                      bool has_fallible_filter = false)
	    : context(context), computed_keys(computed_keys), has_fallible_filter(has_fallible_filter), can_pullup(pullup),
	      can_add_column(add_column) {
	}

	//! Perform filter pullup
	unique_ptr<LogicalOperator> Rewrite(unique_ptr<LogicalOperator> op);

private:
	optional_ptr<ClientContext> context;
	vector<unique_ptr<Expression>> filters_expr_pullup;
	optional_ptr<const column_binding_set_t> computed_keys;
	bool has_fallible_filter;

	// only pull up filters when there is a fork
	bool can_pullup = false;

	// Whether a projection can carry additional columns needed by pulled filters.
	bool can_add_column = false;

private:
	// Generate logical filters pulled up
	unique_ptr<LogicalOperator> GeneratePullupFilter(unique_ptr<LogicalOperator> child,
	                                                 vector<unique_ptr<Expression>> &expressions);

	//! Pull up a LogicalFilter op
	unique_ptr<LogicalOperator> PullupFilter(unique_ptr<LogicalOperator> op);
	//! Pull up filter in a LogicalProjection op
	unique_ptr<LogicalOperator> PullupProjection(unique_ptr<LogicalOperator> op);
	//! Pull up filter in a LogicalCrossProduct op
	unique_ptr<LogicalOperator> PullupCrossProduct(unique_ptr<LogicalOperator> op);
	//! Pullup a filter in a LogicalJoin
	unique_ptr<LogicalOperator> PullupJoin(unique_ptr<LogicalOperator> op);
	//! Pullup filter in a left join
	unique_ptr<LogicalOperator> PullupFromLeft(unique_ptr<LogicalOperator> op);
	//! Pullup filter in a semi join, with the filters on the left that the filters on the right imply
	unique_ptr<LogicalOperator> PullupSemiJoin(unique_ptr<LogicalOperator> op);
	//! Pullup filter in an inner join
	unique_ptr<LogicalOperator> PullupInnerJoin(unique_ptr<LogicalOperator> op);
	//! Pullup the filters on the partitions of a window
	unique_ptr<LogicalOperator> PullupWindow(unique_ptr<LogicalOperator> op);
	//! Derive key constraints, retaining the original filters below the operator.
	unique_ptr<LogicalOperator> PullupAggregate(unique_ptr<LogicalOperator> op);
	unique_ptr<LogicalOperator> PullupUnion(unique_ptr<LogicalOperator> op);
	unique_ptr<LogicalOperator> ReturnConstraints(unique_ptr<LogicalOperator> op,
	                                              vector<unique_ptr<Expression>> constraints);
	//! Pullup filter in LogicalIntersect or LogicalExcept op
	unique_ptr<LogicalOperator> PullupSetOperation(unique_ptr<LogicalOperator> op);
	//! Pullup filter in both sides of a join
	unique_ptr<LogicalOperator> PullupBothSide(unique_ptr<LogicalOperator> op);

	//! Finish pull up at this operator
	unique_ptr<LogicalOperator> FinishPullup(unique_ptr<LogicalOperator> op);
}; // end FilterPullup

} // namespace duckdb
