#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/optimizer/aggregate_filter_extractor.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

static bool CanInlineGroupBindings(LogicalAggregate &aggr, const Expression &expr) {
	bool can_inline = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &colref) {
		D_ASSERT(colref.Depth() == 0);
		auto &group_expr = aggr.GetExpression(colref.Binding());
		if (group_expr.IsVolatile() || group_expr.CanThrow()) {
			can_inline = false;
		}
	});
	return can_inline;
}

static unique_ptr<Expression> ReplaceGroupBindings(LogicalAggregate &aggr, unique_ptr<Expression> root_expr) {
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
	    root_expr, [&](BoundColumnRefExpression &colref, unique_ptr<Expression> &expr) {
		    D_ASSERT(colref.Depth() == 0);
		    // replace the binding with a copy to the expression at the referenced index
		    expr = aggr.GetExpression(colref.Binding()).Copy();
	    });
	return root_expr;
}

void FilterPushdown::ExtractFilterBindings(const Expression &expr, vector<ColumnBinding> &bindings) {
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    expr, [&](const BoundColumnRefExpression &colref) { bindings.push_back(colref.Binding()); });
}

static void PushCountFilterIntoPreservedInput(LogicalAggregate &aggr) {
	if (aggr.children[0]->type != LogicalOperatorType::LOGICAL_FILTER) {
		return;
	}
	auto &filter = aggr.children[0]->Cast<LogicalFilter>();
	if (filter.expressions.size() != 1 || filter.HasProjectionMap() ||
	    filter.children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || !aggr.IsPlainCountStar()) {
		return;
	}
	auto &join = filter.children[0]->Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::LEFT && join.join_type != JoinType::MARK && join.join_type != JoinType::SINGLE) {
		return;
	}
	auto &predicate = *filter.expressions.front();
	if (!predicate.CanThrow() || predicate.IsVolatile() || predicate.HasSubquery() ||
	    ExpressionBarrier::Contains(predicate)) {
		return;
	}
	const auto base_scan = TableScanFunction::GetFunction().function;
	for (auto &input : join.children) {
		if (input->type != LogicalOperatorType::LOGICAL_GET) {
			return;
		}
		auto &get = input->Cast<LogicalGet>();
		if (get.function.function != base_scan || get.table_filters.HasFilters() || get.dynamic_filters ||
		    get.extra_info.sample_options || get.has_pushed_projection) {
			return;
		}
	}
	unordered_set<TableIndex> bindings;
	LogicalJoin::GetExpressionBindings(predicate, bindings);
	if (bindings.size() != 1 || *bindings.begin() != join.children[0]->Cast<LogicalGet>().table_index) {
		return;
	}
	// Filtering first must not suppress an observable ON expression or a SINGLE cardinality error.
	bool observable = false;
	LogicalOperatorVisitor::EnumerateExpressions(join, [&](unique_ptr<Expression> *expr) {
		observable |= ExpressionBarrier::Required(**expr) || ExpressionBarrier::Contains(**expr);
	});
	if (observable) {
		return;
	}
	if (join.join_type == JoinType::SINGLE) {
		RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS);
		if (!properties.HasAtMostOneMatch(*join.children[1], join.conditions, 1)) {
			return;
		}
	}
	// Every left row reaches this count. Keep the predicate on that input alone.
	auto join_op = std::move(filter.children[0]);
	filter.children[0] = std::move(join.children[0]);
	join.children[0] = std::move(aggr.children[0]);
	aggr.children[0] = std::move(join_op);
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownAggregate(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
	auto &aggr = op->Cast<LogicalAggregate>();
	PushCountFilterIntoPreservedInput(aggr);

	// pushdown into AGGREGATE and GROUP BY
	// we cannot push expressions that refer to the aggregate
	auto child_pushdown = CreateChildPushdown();
	vector<idx_t> aggregate_indices;
	for (idx_t i = 0; i < aggr.expressions.size(); i++) {
		aggregate_indices.push_back(i);
	}
	AggregateFilterExtractor filter_extractor(optimizer, aggr);
	auto aggregate_filter = filter_extractor.Extract(aggregate_indices);
	if (aggregate_filter && child_pushdown.AddFilter(std::move(aggregate_filter)) == FilterResult::UNSATISFIABLE) {
		// An empty input still produces the scalar aggregate's one output row.
		op->children[0] = make_uniq<LogicalEmptyResult>(std::move(op->children[0]));
		return PushFinalFilters(std::move(op));
	}
	for (idx_t i = 0; i < filters.size(); i++) {
		auto &f = *filters[i];
		if (f.bindings.find(aggr.aggregate_index) != f.bindings.end()) {
			// filter on aggregate: cannot pushdown
			continue;
		}
		if (f.bindings.find(aggr.groupings_index) != f.bindings.end()) {
			// filter on GROUPINGS function: cannot pushdown
			continue;
		}
		// no aggregate! we are filtering on a group
		// we can only push this down if the filter is in all grouping sets
		if (aggr.groups.empty()) {
			// empty group - we cannot pushdown the filter
			continue;
		}

		vector<ColumnBinding> bindings;
		ExtractFilterBindings(*f.filter, bindings);
		if (bindings.empty()) {
			// we can never push down empty grouping sets
			continue;
		}

		bool can_pushdown_filter = true;
		for (auto &grp : aggr.grouping_sets) {
			// check for each of the grouping sets if they contain all groups
			for (auto &binding : bindings) {
				if (grp.find(binding.column_index) == grp.end()) {
					can_pushdown_filter = false;
					break;
				}
			}
			if (!can_pushdown_filter) {
				break;
			}
		}
		if (!can_pushdown_filter) {
			continue;
		}
		if (f.filter->IsVolatile() || !CanInlineGroupBindings(aggr, *f.filter)) {
			// Keep volatile evaluation counts and the rows seen by throwing group expressions unchanged.
			continue;
		}
		// no aggregate! we can push this down
		// rewrite any group bindings within the filter
		f.filter = ReplaceGroupBindings(aggr, std::move(f.filter));
		// add the filter to the child node
		if (child_pushdown.AddFilter(std::move(f.filter)) == FilterResult::UNSATISFIABLE) {
			// filter statically evaluates to false, strip tree
			return make_uniq<LogicalEmptyResult>(std::move(op));
		}
		// erase the filter from here
		filters.erase_at(i);
		i--;
	}
	child_pushdown.GenerateFilters();

	op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
	return PushFinalFilters(std::move(op));
}

} // namespace duckdb
