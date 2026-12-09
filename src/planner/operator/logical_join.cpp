#include "duckdb/planner/operator/logical_join.hpp"

#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

LogicalJoin::LogicalJoin(JoinType join_type, LogicalOperatorType logical_type)
    : LogicalOperator(logical_type), join_type(join_type) {
}

bool LogicalJoin::ProjectsInput(idx_t child_index) const {
	D_ASSERT(child_index < 2);
	if (child_index == 0) {
		return join_type != JoinType::RIGHT_SEMI && join_type != JoinType::RIGHT_ANTI;
	}
	return join_type != JoinType::SEMI && join_type != JoinType::ANTI && join_type != JoinType::MARK;
}

idx_t LogicalJoin::GetOutputColumnCount(idx_t left_count, idx_t right_count) const {
	idx_t result = join_type == JoinType::MARK ? 1 : 0;
	if (ProjectsInput(0)) {
		result += left_projection_map.empty() ? left_count : left_projection_map.size();
	}
	if (ProjectsInput(1)) {
		result += right_projection_map.empty() ? right_count : right_projection_map.size();
	}
	return result;
}

vector<ColumnBinding> LogicalJoin::GetColumnBindings() {
	auto left = ProjectsInput(0) ? children[0]->GetColumnBindings() : vector<ColumnBinding>();
	auto right = ProjectsInput(1) ? children[1]->GetColumnBindings() : vector<ColumnBinding>();
	return GetColumnBindings(left, right);
}

vector<ColumnBinding> LogicalJoin::GetColumnBindings(const vector<ColumnBinding> &left,
                                                     const vector<ColumnBinding> &right) {
	if (!ProjectsInput(0)) {
		return MapBindings(right, right_projection_map);
	}
	auto result = MapBindings(left, left_projection_map);
	if (ProjectsInput(1)) {
		auto right_bindings = MapBindings(right, right_projection_map);
		result.insert(result.end(), right_bindings.begin(), right_bindings.end());
	}
	if (join_type == JoinType::MARK) {
		result.emplace_back(mark_index, ProjectionIndex(0));
	}
	return result;
}

vector<TableIndex> LogicalJoin::GetTableIndex() const {
	vector<TableIndex> result;
	if (join_type == JoinType::MARK) {
		result.emplace_back(mark_index);
	}
	return result;
}

string LogicalJoin::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings && join_type == JoinType::MARK) {
		return LogicalOperator::GetName() + StringUtil::Format(" #%llu", mark_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

void LogicalJoin::ResolveTypes() {
	if (!ProjectsInput(0)) {
		types = MapTypes(children[1]->types, right_projection_map);
		return;
	}
	types = MapTypes(children[0]->types, left_projection_map);
	if (ProjectsInput(1)) {
		auto right_types = MapTypes(children[1]->types, right_projection_map);
		types.insert(types.end(), right_types.begin(), right_types.end());
	}
	if (join_type == JoinType::MARK) {
		types.emplace_back(LogicalType::BOOLEAN);
	}
}

void LogicalJoin::GetTableReferences(LogicalOperator &op, unordered_set<TableIndex> &bindings) {
	auto column_bindings = op.GetColumnBindings();
	for (auto binding : column_bindings) {
		bindings.insert(binding.table_index);
	}
}

void LogicalJoin::GetExpressionBindings(const Expression &root_expr, unordered_set<TableIndex> &bindings) {
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(root_expr,
	                                                              [&](const BoundColumnRefExpression &colref) {
		                                                              D_ASSERT(colref.Depth() == 0);
		                                                              bindings.insert(colref.Binding().table_index);
	                                                              });
}

unique_ptr<LogicalOperator> LogicalJoin::PromoteJoinSide(unique_ptr<LogicalOperator> child,
                                                         vector<ProjectionIndex> projection_map) {
	if (projection_map.empty()) {
		return child;
	}
	auto filter = make_uniq<LogicalFilter>();
	filter->projection_map = std::move(projection_map);
	filter->children.push_back(std::move(child));
	if (filter->children[0]->has_estimated_cardinality) {
		filter->SetEstimatedCardinality(filter->children[0]->estimated_cardinality);
	}
	filter->ResolveOperatorTypes();
	return std::move(filter);
}

void LogicalJoin::MoveJoinState(LogicalJoin &source, LogicalJoin &target) {
	D_ASSERT(source.join_type == target.join_type);
	target.mark_index = source.mark_index;
	target.left_projection_map = std::move(source.left_projection_map);
	target.right_projection_map = std::move(source.right_projection_map);
	if (source.has_estimated_cardinality) {
		target.SetEstimatedCardinality(source.estimated_cardinality);
	}
}

} // namespace duckdb
