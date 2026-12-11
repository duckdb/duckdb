#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"

namespace duckdb {

unique_ptr<LogicalOperator> FilterPushdown::PushdownUnnest(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_UNNEST);
	auto &unnest = op->Cast<LogicalUnnest>();
	auto child_pushdown = CreateChildPushdown();
	vector<unique_ptr<Expression>> remain_expressions;
	for (auto &filter : filters) {
		// UNNEST can drop or duplicate input rows before the predicate is evaluated.
		if (filter->bindings.count(unnest.unnest_index) || filter->filter->IsVolatile() ||
		    (preserve_join_filter_evaluation && filter->filter->CanThrow())) {
			remain_expressions.push_back(std::move(filter->filter));
			continue;
		}
		if (child_pushdown.AddFilter(std::move(filter->filter)) == FilterResult::UNSATISFIABLE) {
			return make_uniq<LogicalEmptyResult>(std::move(op));
		}
	}
	child_pushdown.GenerateFilters();
	// now push into children
	op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
	if (op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
		// child returns an empty result: generate an empty result here too
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}
	return AddLogicalFilter(std::move(op), std::move(remain_expressions));
}

} // namespace duckdb
