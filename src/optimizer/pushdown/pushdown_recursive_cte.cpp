#include "duckdb/optimizer/filter_pushdown.hpp"

#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/cte_filter_helpers.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"

namespace duckdb {

unique_ptr<LogicalOperator> FilterPushdown::PushdownRecursiveCTE(unique_ptr<LogicalOperator> op) {
	auto &cte = op->Cast<LogicalRecursiveCTE>();
	if (filters.empty()) {
		return FinishPushdown(std::move(op));
	}
	for (auto &filter : filters) {
		if (filter->filter->IsVolatile()) {
			return FinishPushdown(std::move(op));
		}
	}
	auto invariant = CTEFilterInfo::GetInvariantRecursiveColumns(cte);
	if (invariant.empty()) {
		return FinishPushdown(std::move(op));
	}
	// Push the seed's own filters before preserving computed outputs for the transferred filters.
	CreateChildPushdown().RewriteChild(cte, 0);
	auto seed_bindings = cte.children[0]->GetColumnBindings();
	BindingReplacementGraph invariant_columns;
	for (idx_t i = 0; i < invariant.size(); i++) {
		if (invariant[i]) {
			invariant_columns.Add(ColumnBinding(cte.table_index, ProjectionIndex(i)), seed_bindings[i]);
		}
	}
	ColumnBindingReplacer replacer(invariant_columns);
	auto seed_pushdown = CreateChildPushdown(ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS);
	vector<unique_ptr<Filter>> remaining;
	for (auto &filter : filters) {
		auto &expr = *filter->filter;
		bool can_push = !filter->bindings.empty() && !ExpressionFilter::IsOptionalExpression(expr) &&
		                DomainExpression::IsSafe(expr, DomainExpressionScope::NAMED_COLUMNS_ONLY);
		if (can_push) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    expr, [&](const BoundColumnRefExpression &ref) {
				    can_push = can_push && invariant_columns.Find(ref.Binding());
			    });
		}
		if (!can_push) {
			remaining.push_back(std::move(filter));
			continue;
		}
		replacer.VisitExpression(&filter->filter);
		filter->ExtractBindings();
		seed_pushdown.filters.push_back(std::move(filter));
	}
	filters = std::move(remaining);
	if (!seed_pushdown.filters.empty()) {
		seed_pushdown.RewriteChild(cte, 0);
	}
	CreateChildPushdown().RewriteChild(cte, 1);
	return PushFinalFilters(std::move(op));
}

} // namespace duckdb
