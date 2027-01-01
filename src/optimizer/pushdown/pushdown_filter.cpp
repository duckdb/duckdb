#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

//! Whether a constant stands behind a volatile predicate, whose evaluation stripping the tree would drop
static bool HasConstantBehindVolatile(const vector<unique_ptr<Expression>> &expressions) {
	bool volatile_seen = false;
	for (auto &expr : expressions) {
		if (expr->IsVolatile()) {
			volatile_seen = true;
		} else if (volatile_seen && expr->IsFoldable()) {
			return true;
		}
	}
	return false;
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownFilter(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_FILTER);
	auto &filter = op->Cast<LogicalFilter>();
	if (filter.HasProjectionMap()) {
		if (!filter.expressions.empty()) {
			return FinishPushdown(std::move(op));
		}
		vector<unique_ptr<Expression>> remain_expressions;
		for (idx_t i = 0; i < filters.size(); i++) {
			if (!filters[i]->filter->CanThrow() && !filters[i]->filter->IsVolatile()) {
				continue;
			}
			remain_expressions.push_back(std::move(filters[i]->filter));
			filters.erase_at(i--);
		}
		// Preserve the output layout and the evaluation boundary of unsafe predicates.
		RewriteChild(*op, 0);
		return AddLogicalFilter(std::move(op), std::move(remain_expressions));
	}
	if (HasConstantBehindVolatile(filter.expressions)) {
		// the constant may empty the result only after the volatile predicate in front of it was evaluated
		return FinishPushdown(std::move(op));
	}
	// filter: gather the filters and remove the filter from the set of operations. its own expressions go before the
	// filters pushed down from above, so that a secure view's barred predicates stay ahead of the ones pushed into it
	auto pushed_filters = std::move(filters);
	filters.clear();
	for (auto &expression : filter.expressions) {
		if (AddFilter(std::move(expression)) == FilterResult::UNSATISFIABLE) {
			// filter statically evaluates to false, strip tree
			return make_uniq<LogicalEmptyResult>(std::move(op));
		}
	}
	filters = std::move(pushed_filters);
	if (PushFilters() == FilterResult::UNSATISFIABLE) {
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}
	GenerateFilters();
	return Rewrite(std::move(filter.children[0]));
}

} // namespace duckdb
