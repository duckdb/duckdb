#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/planner/operator/logical_nearest_join.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

unique_ptr<LogicalOperator> FilterPushdown::PushdownNearestJoin(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_NEAREST_JOIN);
	unordered_set<TableIndex> left_bindings;
	LogicalJoin::GetTableReferences(*op->children[0], left_bindings);

	// every left row is ranked independently, so filters on the left side can be pushed down
	// filters on the right side change which rows rank first, so they have to stay above the join
	auto left_pushdown = CreateChildPushdown();
	for (idx_t i = 0; i < filters.size(); i++) {
		auto &bindings = filters[i]->bindings;
		const bool left_only =
		    !bindings.empty() && std::all_of(bindings.begin(), bindings.end(),
		                                     [&](TableIndex index) { return left_bindings.count(index) > 0; });
		// a volatile filter is evaluated once per joined row
		if (left_only && !filters[i]->filter->IsVolatile()) {
			left_pushdown.filters.push_back(std::move(filters[i]));
			filters.erase_at(i);
			i--;
		}
	}
	op->children[0] = left_pushdown.Rewrite(std::move(op->children[0]));
	auto right_pushdown = CreateChildPushdown();
	op->children[1] = right_pushdown.Rewrite(std::move(op->children[1]));
	return PushFinalFilters(std::move(op));
}

} // namespace duckdb
