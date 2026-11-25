#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"

namespace duckdb {

unique_ptr<LogicalOperator> FilterPushdown::PushdownMarkJoin(unique_ptr<LogicalOperator> op,
                                                             unordered_set<TableIndex> &left_bindings,
                                                             unordered_set<TableIndex> &right_bindings) {
	auto &join = op->Cast<LogicalComparisonJoin>();
	D_ASSERT(join.join_type == JoinType::MARK);
	right_bindings.insert(join.mark_index);
	FilterPushdown left_pushdown(optimizer, projection_mode, inside_secure_view);
	FilterPushdown right_pushdown(optimizer, projection_mode, inside_secure_view);
	bool has_volatile_filter = false;
	for (idx_t i = 0; i < filters.size(); i++) {
		if (JoinSide::GetJoinSide(filters[i]->bindings, left_bindings, right_bindings) == JoinSide::LEFT) {
			left_pushdown.filters.push_back(std::move(filters[i]));
			filters.erase_at(i--);
		} else {
			has_volatile_filter = has_volatile_filter || filters[i]->filter->IsVolatile();
		}
	}
	for (auto &filter : filters) {
		if (!has_volatile_filter && IsMarkFilter(join, *filter->filter)) {
			// Use the SEMI filtering semantics, retaining the MARK operator and its output layout.
			return PushFinalFilters(left_pushdown.PushdownFilterJoin(std::move(op)));
		}
	}
	left_pushdown.RewriteChild(*op, 0);
	right_pushdown.RewriteChild(*op, 1);
	return PushFinalFilters(std::move(op));
}

} // namespace duckdb
