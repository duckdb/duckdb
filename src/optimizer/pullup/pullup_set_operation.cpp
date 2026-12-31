#include "duckdb/optimizer/filter_pullup.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

static void ReplaceFilterTableIndex(Expression &expr, LogicalSetOperation &setop) {
	if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		auto &colref = expr.Cast<BoundColumnRefExpression>();
		D_ASSERT(colref.Depth() == 0);

		colref.BindingMutable().table_index = setop.table_index;
		return;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { ReplaceFilterTableIndex(child, setop); });
}

//! INTERSECT returns rows of its left child, so a filter of the right child is pulled up only if it holds for the
//! matching left rows; the other filters stay on the right child.
unique_ptr<LogicalOperator> FilterPullup::PullupIntersect(unique_ptr<LogicalOperator> op) {
	FilterPullup left_pullup(true, can_add_column, context);
	FilterPullup right_pullup(true, can_add_column, context);
	op->children[0] = left_pullup.Rewrite(std::move(op->children[0]));
	op->children[1] = right_pullup.Rewrite(std::move(op->children[1]));

	op->children[0]->ResolveOperatorTypes();
	op->children[1]->ResolveOperatorTypes();
	auto right_bindings = op->children[1]->GetColumnBindings();
	auto right_column_index = [&](const BoundColumnRefExpression &colref) {
		for (idx_t i = 0; i < right_bindings.size(); i++) {
			if (right_bindings[i] == colref.Binding()) {
				return optional_idx(i);
			}
		}
		return optional_idx();
	};
	vector<unique_ptr<Expression>> right_filters;
	for (auto &filter : right_pullup.filters_expr_pullup) {
		if (FilterPushdown::CanCopyToOtherSetOperationInput(context, *filter, op->children[0]->types,
		                                                    op->children[1]->types, right_column_index)) {
			left_pullup.filters_expr_pullup.push_back(std::move(filter));
		} else {
			right_filters.push_back(std::move(filter));
		}
	}
	if (!right_filters.empty()) {
		op->children[1] = GeneratePullupFilter(std::move(op->children[1]), right_filters);
	}
	if (!left_pullup.filters_expr_pullup.empty()) {
		return GeneratePullupFilter(std::move(op), left_pullup.filters_expr_pullup);
	}
	return op;
}

unique_ptr<LogicalOperator> FilterPullup::PullupSetOperation(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_INTERSECT || op->type == LogicalOperatorType::LOGICAL_EXCEPT);
	can_add_column = false;
	can_pullup = true;
	if (op->type == LogicalOperatorType::LOGICAL_INTERSECT) {
		op = PullupIntersect(std::move(op));
	} else {
		op = PullupFromLeft(std::move(op));
	}
	if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
		auto &filter = op->Cast<LogicalFilter>();
		auto &setop = filter.children[0]->Cast<LogicalSetOperation>();
		for (idx_t i = 0; i < filter.expressions.size(); ++i) {
			ReplaceFilterTableIndex(*filter.expressions[i], setop);
		}
	}
	return op;
}

} // namespace duckdb
