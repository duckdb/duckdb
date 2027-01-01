#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/in_clause_rewriter.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_parameter_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

namespace duckdb {

static unique_ptr<Expression> RenameColumnRef(const BoundColumnRefExpression &ref, Identifier alias) {
	return make_uniq<BoundColumnRefExpression>(std::move(alias), ref.GetReturnType(), ref.Binding(), ref.Depth(),
	                                           ref.GetQueryLocation());
}

/**
 * When a BoundColumnRefExpression that's part of expr (a filter) arrives here, its
 * name will be set to the projection name i.e. "other" for SELECT col as other.
 * If CTE inlining optimizer collapses the CTE in
 * WITH cte AS (SELECT col AS other FROM reader()) SELECT * WHERE other > 0 FROM cte,
 * reader() will get a complex filter with "other" which doesn't exist.
 * Rename the columns back to their original names
 */
static void NormalizeColumnRefAliases(unique_ptr<Expression> &expr, const LogicalGet &get) {
	const vector<ColumnIndex> &column_ids = get.GetColumnIds();
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(expr, [&](auto &ref, auto &slot) {
		const ColumnBinding &binding = ref.Binding();
		if (binding.table_index != get.table_index || binding.column_index >= column_ids.size()) {
			return;
		}
		const ColumnIndex &col_idx = column_ids[binding.column_index];
		slot = RenameColumnRef(ref, get.GetColumnAlias(col_idx));
	});
}

// True for NOT (x IN (...)) whose list contains a NULL constant
static bool IsNotInWithNull(const Expression &expr) {
	if (expr.GetExpressionType() != ExpressionType::OPERATOR_NOT) {
		return false;
	}
	auto &in_expr = *expr.Cast<BoundOperatorExpression>().GetChildren()[0];
	if (in_expr.GetExpressionType() != ExpressionType::COMPARE_IN) {
		return false;
	}
	for (auto &child : in_expr.Cast<BoundOperatorExpression>().GetChildren()) {
		if (child->GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
		    child->Cast<BoundConstantExpression>().GetValue().IsNull()) {
			return true;
		}
	}
	return false;
}

// True for a filter that InClauseRewriter should turn into a join
static bool IsRewritableInFilter(const Expression &expr) {
	// Scan statistics can prove a NOT IN with a NULL constant empty, so it stays in the scan
	return !IsNotInWithNull(expr) && InClauseRewriter::HasRewritableInClause(expr, LONG_IN_CLAUSE_REWRITE_THRESHOLD);
}

void FilterPushdown::PushdownBarrierFilters(LogicalGet &get, vector<unique_ptr<Filter>> &barrier_filters) {
	if (barrier_filters.empty() || !filters.empty()) {
		// nothing to push, or one of the other filters remains on top of the scan - in that case the barrier filters
		// have to stay on top as well, so that they are evaluated after it
		return;
	}
	for (const auto &filter : get.table_filters.GetMultiColumnFilters()) {
		if (!ExpressionFilter::IsPruningOnlyExpression(*filter->Cast<ExpressionFilter>().expr)) {
			// The native unary prefix runs before mapped row predicates.
			return;
		}
	}
	// only push into a table scan we control the filter order of - external scans may evaluate a pushed-down
	// expression against values (e.g. partition constants) that no surviving row ever has
	auto table = get.GetTable();
	if (!table || !table->IsDuckTable()) {
		return;
	}
	for (idx_t i = 0; i < barrier_filters.size(); i++) {
		auto &expr = *barrier_filters[i]->filter;
		if (expr.IsVolatile()) {
			continue;
		}
		// The unary prefix preserves the existing barrier order; mapped barriers stay above the scan.
		vector<ColumnBinding> bindings;
		ExtractFilterBindings(expr, bindings);
		if (bindings.empty()) {
			continue;
		}
		bool single_column = true;
		for (idx_t binding_idx = 1; binding_idx < bindings.size(); binding_idx++) {
			if (bindings[binding_idx] != bindings[0]) {
				single_column = false;
				break;
			}
		}
		if (!single_column) {
			continue;
		}
		if (combiner.TryPushdownGenericExpression(get, expr) != FilterPushdownResult::PUSHED_DOWN_FULLY) {
			continue;
		}
		barrier_filters.erase_at(i);
		i--;
	}
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownGet(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_GET);
	auto &get = op->Cast<LogicalGet>();

	for (auto &filter : filters) {
		NormalizeColumnRefAliases(filter->filter, get);
	}

	// hold back the barrier filters: they may only be pushed into the scan if every other filter ends up in the scan
	// as well, since a filter that remains on top of the scan would otherwise run after them
	vector<unique_ptr<Filter>> barrier_filters;
	for (idx_t i = 0; i < filters.size(); i++) {
		if (!filters[i]->has_barrier) {
			continue;
		}
		barrier_filters.push_back(std::move(filters[i]));
		filters.erase_at(i);
		i--;
	}
	auto restore_barrier_filters = [&]() {
		for (auto &barrier_filter : barrier_filters) {
			filters.push_back(std::move(barrier_filter));
		}
		barrier_filters.clear();
	};

	if (get.function.pushdown_complex_filter || get.function.filter_pushdown) {
		// this scan supports some form of filter push-down
		// check if there are any parameters
		// if there are, invalidate them to force a re-bind on execution
		for (auto &filter : filters) {
			if (filter->filter->HasParameter()) {
				// there is a parameter in the filters! invalidate it
				BoundParameterExpression::InvalidateRecursive(*filter->filter);
				// the plan serves only this execution, so a filter on a column filters the scan by its values
				// a filter without a column keeps its parameter, so it cannot skip a volatile predicate
				if (use_parameter_values && !filter->bindings.empty()) {
					filter->filter = ExpressionIterator::PreorderReplace<BoundParameterExpression>(
					    std::move(filter->filter), [](const BoundParameterExpression &parameter) {
						    return make_uniq<BoundConstantExpression>(parameter.ParameterData()->GetValue());
					    });
				}
			}
		}
	}
	const bool assigns_ordinality = get.ordinality_idx.IsValid();
	if (get.function.pushdown_complex_filter && !assigns_ordinality) {
		// for the remaining filters, check if we can push any of them into the scan as well
		vector<unique_ptr<Expression>> expressions;
		expressions.reserve(filters.size());
		for (auto &filter : filters) {
			expressions.push_back(std::move(filter->filter));
		}
		filters.clear();

		get.function.pushdown_complex_filter(optimizer.context, get, get.bind_data.get(), expressions);

		if (expressions.empty()) {
			restore_barrier_filters();
			return PushFinalFilters(std::move(op));
		}
		// re-generate the filters
		for (auto &expr : expressions) {
			auto f = make_uniq<Filter>();
			f->filter = std::move(expr);
			f->ExtractBindings();
			filters.push_back(std::move(f));
		}
	}
	if (!get.SupportsFilterPushdown()) {
		// these filters cannot be pushed into the scan: push a LogicalFilter on top
		restore_barrier_filters();
		return FinishPushdown(std::move(op));
	}
	const bool has_incoming_filters = !filters.empty();
	if (PushFilters() == FilterResult::UNSATISFIABLE) {
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}

	auto &column_ids = get.GetColumnIds();
	const bool has_existing_filters = get.table_filters.HasFilters();
	//! We generate the table filters that will be executed during the table scan
	vector<FilterPushdownResult> pushdown_results;
	combiner.GenerateTableScanFilters(get.table_filters, column_ids, pushdown_results);

	GenerateFilters();

	for (idx_t i = pushdown_results.size(); i < filters.size(); ++i) {
		// any generated filters have not been pushed down yet
		pushdown_results.push_back(FilterPushdownResult::NO_PUSHDOWN);
	}

	// Hold back rewritable IN filters for InClauseRewriter, unless a volatile or barrier filter depends on their order
	bool hold_back_in_filters = !optimizer.OptimizerDisabled(OptimizerType::IN_CLAUSE) && barrier_filters.empty();
	LongInClauses long_lists;
	for (auto &filter : filters) {
		hold_back_in_filters = hold_back_in_filters && !filter->filter->IsVolatile();
		InClauseRewriter::CollectLongInClauses(*filter->filter, long_lists);
	}
	hold_back_in_filters = hold_back_in_filters && long_lists.WithinLimit();
	reference_set_t<Filter> evaluate_first;
	// for any filters we did not manage to push into specialized table filters - try to push them as a generic
	// expression
	for (idx_t i = 0; i < filters.size(); ++i) {
		// get the previous pushdown result
		auto pushdown_result = pushdown_results[i];
		if (pushdown_result != FilterPushdownResult::NO_PUSHDOWN) {
			// this has already been (partially) pushed down - skip
			continue;
		}
		auto &expr = *filters[i]->filter;
		if (expr.IsVolatile()) {
			continue;
		}
		if (hold_back_in_filters && IsRewritableInFilter(expr)) {
			if (!expr.CanThrow()) {
				combiner.PushdownPruningFilter(get, expr);
				evaluate_first.insert(*filters[i]);
			}
			continue;
		}
		// Keep expressions owned by InClauseRewriter in the logical plan so they can become hash joins.
		// Also skip throwing IN expressions: scan pushdown loses short-circuit evaluation semantics.
		if (expr.GetExpressionType() == ExpressionType::COMPARE_IN &&
		    (expr.CanThrow() || InClauseRewriter::HasRewritableInClause(expr))) {
			continue;
		}
		// An existing scan filter may guard a throwing expression that arrived in this later pass.
		if (expr.CanThrow() && (filters.size() > 1 || has_existing_filters)) {
			continue;
		}
		pushdown_result = combiner.TryPushdownGenericExpression(get, expr);
		if (pushdown_result == FilterPushdownResult::PUSHED_DOWN_FULLY) {
			filters.erase_at(i);
			pushdown_results.erase_at(i);
			i--;
		}
	}

	// The scan would have run held-back filters first. Moving one that cannot throw ahead only drops rows earlier.
	std::stable_partition(filters.begin(), filters.end(),
	                      [&](const unique_ptr<Filter> &filter) { return evaluate_first.count(*filter) > 0; });

	PushdownBarrierFilters(get, barrier_filters);
	restore_barrier_filters();

	if (has_existing_filters && has_incoming_filters && get.table_filters.Finalize() == FilterResult::UNSATISFIABLE) {
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}

	//! Now we try to pushdown the remaining filters to perform zonemap checking
	return FinishPushdown(std::move(op));
}

} // namespace duckdb
