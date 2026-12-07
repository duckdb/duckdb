#include "duckdb/planner/subquery/column_binding_layout.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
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

ColumnBindingLayoutCache::CacheEntry::CacheEntry(idx_t column_count) : column_count(column_count) {
}

ColumnBindingLayoutCache::CacheEntry::CacheEntry(shared_ptr<const ColumnBindingLayout> layout)
    : layout(std::move(layout)) {
	D_ASSERT(this->layout);
}

idx_t ColumnBindingLayoutCache::CacheEntry::GetColumnCount() const {
	return layout ? layout->bindings.size() : column_count.GetIndex();
}

const shared_ptr<const ColumnBindingLayout> &ColumnBindingLayoutCache::CacheEntry::GetLayout() const {
	return layout;
}

shared_ptr<const ColumnBindingLayout> ColumnBindingLayoutCache::Get(LogicalOperator &op) {
	vector<reference<LogicalOperator>> path;
	reference<LogicalOperator> current = op;
	shared_ptr<const ColumnBindingLayout> layout;
	while (true) {
		auto entry = entries.find(current);
		if (entry != entries.end() && entry->second.GetLayout()) {
			layout = entry->second.GetLayout();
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
		auto entry = entries.emplace(node, CacheEntry(layout));
		if (!entry.second) {
			D_ASSERT(entry.first->second.GetColumnCount() == layout->bindings.size());
			entry.first->second = CacheEntry(layout);
		}
	}
	return layout;
}

idx_t ColumnBindingLayoutCache::GetColumnCount(LogicalOperator &op) {
	vector<reference<LogicalOperator>> pending {op};
	while (!pending.empty()) {
		auto &node = pending.back().get();
		if (entries.find(node) != entries.end()) {
			pending.pop_back();
			continue;
		}
		auto input = GetLayoutInput(node);
		auto is_join = node.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		               node.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
		if (!input && !is_join) {
			auto layout = Get(node);
			entries.emplace(node, CacheEntry(layout->bindings.size()));
			continue;
		}
		bool missing_input = false;
		for (auto &child : node.children) {
			if ((!input || input == child.get()) && entries.find(*child) == entries.end()) {
				pending.push_back(*child);
				missing_input = true;
			}
		}
		if (missing_input) {
			continue;
		}
		if (input) {
			entries.emplace(node, entries.at(*input));
			continue;
		}
		auto left = entries.at(*node.children[0]).GetColumnCount();
		auto right = entries.at(*node.children[1]).GetColumnCount();
		if (node.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			auto &join = node.Cast<LogicalComparisonJoin>();
			left = join.left_projection_map.empty() ? left : join.left_projection_map.size();
			right = join.right_projection_map.empty() ? right : join.right_projection_map.size();
			switch (join.join_type) {
			case JoinType::RIGHT_SEMI:
			case JoinType::RIGHT_ANTI:
				left = 0;
				break;
			case JoinType::SEMI:
			case JoinType::ANTI:
				right = 0;
				break;
			case JoinType::MARK:
				right = 1;
				break;
			default:
				break;
			}
		}
		entries.emplace(node, CacheEntry(left + right));
	}
	return entries.at(op).GetColumnCount();
}

void ColumnBindingLayoutCache::Invalidate(LogicalOperator &op) {
	entries.erase(op);
}

} // namespace duckdb
