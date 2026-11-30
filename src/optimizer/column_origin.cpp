#include "duckdb/optimizer/column_origin.hpp"

#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

optional_idx ColumnOriginHelper::GetDirectReferenceIndex(const Expression &expression, LogicalOperator &input) {
	auto bindings = input.GetColumnBindings();
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto index = expression.Cast<BoundReferenceExpression>().Index();
		return index < bindings.size() ? optional_idx(index) : optional_idx();
	}
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return optional_idx();
	}
	auto binding = expression.Cast<BoundColumnRefExpression>().Binding();
	for (idx_t index = 0; index < bindings.size(); index++) {
		if (bindings[index] == binding) {
			return optional_idx(index);
		}
	}
	return optional_idx();
}

optional_idx ColumnOriginHelper::GetInvertibleReferenceIndex(const Expression &expression, LogicalOperator &input) {
	auto result = GetDirectReferenceIndex(expression, input);
	if (result.IsValid() || !BoundCastExpression::IsCast(expression)) {
		return result;
	}
	auto &cast = expression.Cast<BoundFunctionExpression>();
	if (BoundCastExpression::IsTryCast(cast) || cast.CanThrow() ||
	    !BoundCastExpression::CastIsInvertible(BoundCastExpression::SourceType(cast),
	                                           BoundCastExpression::TargetType(cast))) {
		return optional_idx();
	}
	return GetInvertibleReferenceIndex(BoundCastExpression::Child(cast), input);
}

optional<TableColumnOrigin> ColumnOriginHelper::GetTableColumnOrigin(LogicalOperator &op, idx_t output_idx,
                                                                     bool allow_filtered) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto table = get.GetTable();
		if (!table || !get.children.empty() || !get.scan_partition_indices.empty() ||
		    (!allow_filtered && (get.extra_info.sample_options || get.table_filters.HasFilters() ||
		                         (get.dynamic_filters && get.dynamic_filters->HasFilters())))) {
			return nullopt;
		}
		auto column_count = get.projection_ids.empty() ? get.GetColumnIds().size() : get.projection_ids.size();
		if (output_idx >= column_count) {
			return nullopt;
		}
		auto index = get.projection_ids.empty() ? ProjectionIndex(output_idx) : get.projection_ids[output_idx];
		return TableColumnOrigin {*table, get.GetColumnIndex(index)};
	}
	if (output_idx >= op.GetColumnBindings().size()) {
		return nullopt;
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op.Cast<LogicalProjection>();
		if (projection.children.size() != 1 || output_idx >= projection.expressions.size()) {
			return nullopt;
		}
		auto child_idx = allow_filtered
		                     ? GetInvertibleReferenceIndex(*projection.expressions[output_idx], *projection.children[0])
		                     : GetDirectReferenceIndex(*projection.expressions[output_idx], *projection.children[0]);
		return child_idx.IsValid() ? GetTableColumnOrigin(*projection.children[0], child_idx.GetIndex(), allow_filtered)
		                           : nullopt;
	}
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		if (!allow_filtered) {
			return nullopt;
		}
		auto &filter = op.Cast<LogicalFilter>();
		if (filter.children.size() != 1) {
			return nullopt;
		}
		if (!filter.projection_map.empty()) {
			if (output_idx >= filter.projection_map.size()) {
				return nullopt;
			}
			output_idx = filter.projection_map[output_idx].GetIndex();
		}
		return GetTableColumnOrigin(*filter.children[0], output_idx, allow_filtered);
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		if (!allow_filtered) {
			return nullopt;
		}
		auto binding = op.GetColumnBindings()[output_idx];
		for (auto &child : op.children) {
			auto bindings = child->GetColumnBindings();
			auto entry = std::find(bindings.begin(), bindings.end(), binding);
			if (entry != bindings.end()) {
				return GetTableColumnOrigin(*child, NumericCast<idx_t>(entry - bindings.begin()), allow_filtered);
			}
		}
		return nullopt;
	}
	return nullopt;
}

vector<optional<TableColumnOrigin>> ColumnOriginHelper::GetTableColumnOrigins(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET && op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return {};
	}
	vector<optional_idx> indices;
	auto column_count = op.GetColumnBindings().size();
	indices.reserve(column_count);
	for (idx_t index = 0; index < column_count; index++) {
		indices.emplace_back(index);
	}

	optional_ptr<LogicalOperator> input = op;
	while (input->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = input->Cast<LogicalProjection>();
		if (projection.children.size() != 1) {
			return {};
		}
		auto child_bindings = projection.children[0]->GetColumnBindings();
		column_binding_map_t<idx_t> child_indices;
		child_indices.reserve(child_bindings.size());
		for (idx_t index = 0; index < child_bindings.size(); index++) {
			child_indices.emplace(child_bindings[index], index);
		}
		for (auto &index : indices) {
			if (!index.IsValid()) {
				continue;
			}
			auto &expression = *projection.expressions[index.GetIndex()];
			if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
				auto child_index = expression.Cast<BoundReferenceExpression>().Index();
				index = child_index < child_bindings.size() ? optional_idx(child_index) : optional_idx();
			} else if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				auto entry = child_indices.find(expression.Cast<BoundColumnRefExpression>().Binding());
				index = entry != child_indices.end() ? optional_idx(entry->second) : optional_idx();
			} else {
				index = optional_idx();
			}
		}
		input = projection.children[0].get();
	}
	if (input->type != LogicalOperatorType::LOGICAL_GET) {
		return {};
	}

	vector<optional<TableColumnOrigin>> result;
	result.reserve(indices.size());
	for (auto &index : indices) {
		result.push_back(index.IsValid() ? GetTableColumnOrigin(*input, index.GetIndex()) : nullopt);
	}
	return result;
}

optional<TableColumnOrigin> ColumnOriginHelper::GetTableColumnOrigin(LogicalOperator &op, const Expression &expression,
                                                                     bool allow_filtered) {
	auto output_idx = GetDirectReferenceIndex(expression, op);
	return output_idx.IsValid() ? GetTableColumnOrigin(op, output_idx.GetIndex(), allow_filtered) : nullopt;
}

bool ColumnOriginHelper::SameOrigin(const TableColumnOrigin &left, const TableColumnOrigin &right) {
	return &left.table.get() == &right.table.get() && left.column == right.column;
}

} // namespace duckdb
