#include "duckdb/optimizer/cte_filter_pusher.hpp"

#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"

namespace duckdb {

//! The late CTE pass attaches predicates without another ordinary filter-pushdown pass to combine them.
static vector<unique_ptr<Expression>> GetNormalizedJoinFilters(Optimizer &optimizer, LogicalComparisonJoin &join) {
	FilterCombiner combiner(optimizer);
	vector<unique_ptr<Expression>> result;
	for (auto &filter : FilterPushdown::GenerateJoinFilters(join)) {
		if (combiner.AddConjuncts(std::move(filter)) == FilterResult::UNSATISFIABLE) {
			result.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
			return result;
		}
	}
	combiner.GenerateFilters([&](unique_ptr<Expression> filter) { result.push_back(std::move(filter)); });
	FilterCombiner::DeduplicateFilters(result);
	return result;
}

//! A SEMI join, or a MARK join below a filter requiring its marker to be TRUE
static optional_ptr<LogicalComparisonJoin> FilteringJoin(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		return join.join_type == JoinType::SEMI && op.children.size() == 2 ? &join : nullptr;
	}
	if (op.type != LogicalOperatorType::LOGICAL_FILTER ||
	    op.children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return nullptr;
	}
	auto &join = op.children[0]->Cast<LogicalComparisonJoin>();
	// Inferred CTE pruning must not change which rows reach another volatile conjunct.
	for (auto &expr : op.expressions) {
		if (expr->IsVolatile()) {
			return nullptr;
		}
	}
	for (auto &expr : op.expressions) {
		if (FilterPushdown::IsMarkFilter(join, *expr)) {
			return &join;
		}
	}
	return nullptr;
}

void CTEFilterPusher::GenerateSemiJoinFilters(LogicalOperator &op) {
	if (cte_info_map.empty()) {
		return;
	}
	// children first, so that a nested join has filtered its left side before the join above searches that side
	for (auto &child : op.children) {
		GenerateSemiJoinFilters(*child);
	}
	auto join = FilteringJoin(op);
	if (!join) {
		return;
	}
	// the left side is a reference of a materialized CTE whose other references are all filtered
	optional_ptr<LogicalOperator> ref_op = join->children[0].get();
	optional_ptr<LogicalOperator> ref_filter;
	if (ref_op->type == LogicalOperatorType::LOGICAL_FILTER && !ref_op->Cast<LogicalFilter>().HasProjectionMap()) {
		ref_filter = ref_op;
		ref_op = ref_op->children[0].get();
	}
	if (ref_op->type != LogicalOperatorType::LOGICAL_CTE_REF) {
		return;
	}
	auto &cte_ref = ref_op->Cast<LogicalCTERef>();
	auto entry = cte_info_map.find(to_string(cte_ref.cte_index.index));
	if (entry == cte_info_map.end() || cte_ref.is_recurring || cte_ref.correlated_columns != 0) {
		return;
	}
	auto &info = *entry->second;
	if (info.references.size() != info.filters.size() + (ref_filter ? 0 : 1)) {
		return;
	}

	auto left_filters = GetNormalizedJoinFilters(optimizer, *join);
	if (left_filters.empty()) {
		return;
	}
	if (ref_filter) {
		for (auto &left_filter : left_filters) {
			ref_filter->expressions.push_back(std::move(left_filter));
		}
		FilterCombiner::DeduplicateFilters(ref_filter->expressions);
		return;
	}
	// Keep the conjunction together so the CTE consumer disjunction can reduce (A AND B) OR A to A.
	auto filter = make_uniq<LogicalFilter>();
	if (left_filters.size() == 1) {
		filter->expressions = std::move(left_filters);
	} else {
		auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
		conjunction->GetChildrenMutable() = std::move(left_filters);
		filter->expressions.push_back(std::move(conjunction));
	}
	filter->children.push_back(std::move(join->children[0]));
	info.filters.push_back(*filter);
	info.all_cte_refs_are_filtered = true;
	join->children[0] = std::move(filter);
}

} // namespace duckdb
