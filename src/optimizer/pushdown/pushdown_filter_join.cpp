#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/subquery/has_volatile_expressions.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

unique_ptr<LogicalOperator> FilterPushdown::PushdownFilterJoin(unique_ptr<LogicalOperator> op) {
	auto &join = op->Cast<LogicalJoin>();

	FilterPushdown right_pushdown(optimizer, projection_mode, inside_secure_view);
	bool has_volatile_filter = false;
	if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN && !filters.empty()) {
		// a right row that matches a left row passes what the filters imply for the right side
		vector<reference<const Expression>> left_filters;
		for (auto &filter : filters) {
			left_filters.push_back(*filter->filter);
			has_volatile_filter = has_volatile_filter || filter->filter->IsVolatile();
		}
		vector<unique_ptr<Expression>> right_filters;
		FilterCombiner::GenerateJoinFilters(op->Cast<LogicalComparisonJoin>().conditions, left_filters, JoinSide::RIGHT,
		                                    [&](unique_ptr<Expression> right_filter) {
			                                    right_filters.push_back(
			                                        BarForChild(std::move(right_filter), *op->children[1]));
		                                    });
		// The filtering MARK path must not prune the input to volatile right-side expressions.
		if (!right_filters.empty() &&
		    (join.join_type != JoinType::MARK || !HasVolatileExpressionsIgnoringError(*op->children[1]))) {
			op->children[1] = AddLogicalFilter(std::move(op->children[1]), std::move(right_filters));
		}
	}
	right_pushdown.RewriteChild(*op, 1);
	// Keep the proof local to this left input and all of its pending filters.
	bool left_is_nonvolatile =
	    op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN && input_is_nonvolatile && !has_volatile_filter;
	// A SEMI join or a required TRUE marker keeps only left rows with a match.
	// Pending left filters are not yet part of the child inspected by GenerateJoinFilters.
	if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN && join.join_type != JoinType::ANTI &&
	    !has_volatile_filter) {
		auto left_filters = GenerateJoinFilters(op->Cast<LogicalComparisonJoin>(), input_is_nonvolatile);
		// Only a nonempty result certifies that inference checked the entire left input.
		left_is_nonvolatile = left_is_nonvolatile || !left_filters.empty();
		for (auto &left_filter : left_filters) {
			left_filter = BarForChild(std::move(left_filter), *op->children[0]);
		}
		op->children[0] = AddLogicalFilter(std::move(op->children[0]), std::move(left_filters));
	}
	D_ASSERT(!combiner.HasFilters());
	FilterPushdown left_pushdown(optimizer, projection_mode, inside_secure_view);
	left_pushdown.filters = std::move(filters);
	left_pushdown.input_is_nonvolatile = left_is_nonvolatile;
	left_pushdown.RewriteChild(*op, 0);

	bool left_empty = op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
	bool right_empty = op->children[1]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
	if (left_empty && right_empty) {
		// both empty: return empty result
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}
	// filter pushdown happens before join order optimization, so right_anti and right_semi are not possible yet here
	if (left_empty) {
		// left child is empty result
		switch (join.join_type) {
		case JoinType::ANTI:
		case JoinType::SEMI:
			return make_uniq<LogicalEmptyResult>(std::move(op));
		default:
			break;
		}
	} else if (right_empty) {
		// right child is empty result
		switch (join.join_type) {
		case JoinType::ANTI:
			// nothing to match against: every left row passes, keep the join's output layout
			return LogicalJoin::PromoteJoinSide(std::move(op->children[0]), std::move(join.left_projection_map));
		case JoinType::SEMI:
			return make_uniq<LogicalEmptyResult>(std::move(op));
		default:
			break;
		}
	}
	return op;
}

} // namespace duckdb
