#include "duckdb/planner/subquery/column_binding_layout.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_order.hpp"

namespace duckdb {

optional_idx ColumnBindingLayout::GetDirectColumnPosition(const Expression &expression) const {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return {};
	}
	auto &column = expression.Cast<BoundColumnRefExpression>();
	return column.Depth() == 0 ? TryGetPosition(column.Binding()) : optional_idx();
}

static bool HasLocalColumnLayout(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return true;
	default:
		return false;
	}
}

static optional_ptr<LogicalOperator> GetLayoutInput(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
		return *op.children[1];
	}
	if (op.children.size() != 1) {
		return nullptr;
	}
	if (op.type == LogicalOperatorType::LOGICAL_LIMIT ||
	    (op.type == LogicalOperatorType::LOGICAL_FILTER && op.Cast<LogicalFilter>().projection_map.empty()) ||
	    (op.type == LogicalOperatorType::LOGICAL_ORDER_BY && op.Cast<LogicalOrder>().projection_map.empty())) {
		return *op.children[0];
	}
	return nullptr;
}

shared_ptr<const ColumnBindingLayout> ColumnBindingLayoutCache::Get(LogicalOperator &op) {
	vector<reference<LogicalOperator>> path;
	reference<LogicalOperator> current = op;
	shared_ptr<const ColumnBindingLayout> layout;
	while (true) {
		auto entry = layouts.find(current);
		if (entry != layouts.end()) {
			layout = entry->second;
			break;
		}
		auto &node = current.get();
		path.push_back(node);
		auto child = GetLayoutInput(node);
		if (!child) {
			layout =
			    make_shared_ptr<ColumnBindingLayout>(node.GetColumnBindings(), "output layout", duplicate_position);
			if (!HasLocalColumnLayout(node)) {
				return layout;
			}
			break;
		}
		current = *child;
	}
	for (auto &node : path) {
		layouts.emplace(node, layout);
	}
	return layout;
}

void ColumnBindingLayoutCache::Invalidate(LogicalOperator &op) {
	layouts.erase(op);
}

} // namespace duckdb
