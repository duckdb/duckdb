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
		auto join = node.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN
		                ? optional_ptr<LogicalJoin>(node.Cast<LogicalComparisonJoin>())
		                : nullptr;
		if (!input && !join && node.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			entries.emplace(node, CacheEntry(node.GetColumnBindings().size()));
			continue;
		}
		D_ASSERT(node.children.size() <= 2);
		idx_t child_counts[2] = {0, 0};
		bool missing_input = false;
		for (idx_t child_index = 0; child_index < node.children.size(); child_index++) {
			auto &child = node.children[child_index];
			if (input && input != child.get()) {
				continue;
			}
			if (join) {
				auto &projection = child_index == 0 ? join->left_projection_map : join->right_projection_map;
				// A projection map supplies the width without visiting the input.
				if (!join->ProjectsInput(child_index) || !projection.empty()) {
					continue;
				}
			}
			auto entry = entries.find(*child);
			if (entry == entries.end()) {
				pending.push_back(*child);
				missing_input = true;
			} else {
				child_counts[child_index] = entry->second.GetColumnCount();
			}
		}
		if (missing_input) {
			continue;
		}
		if (input) {
			entries.emplace(node, entries.at(*input));
			continue;
		}
		auto count =
		    join ? join->GetOutputColumnCount(child_counts[0], child_counts[1]) : child_counts[0] + child_counts[1];
		entries.emplace(node, CacheEntry(count));
	}
	return entries.at(op).GetColumnCount();
}

void ColumnBindingLayoutCache::Invalidate(LogicalOperator &op) {
	entries.erase(op);
}

} // namespace duckdb
