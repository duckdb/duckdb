#include "duckdb/planner/operator/logical_window.hpp"

#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/window/rows_functions.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"

namespace duckdb {

unique_ptr<LogicalWindow> LogicalWindow::CreateRowNumberWindow(Binder &binder, unique_ptr<LogicalOperator> child,
                                                               TableIndex table_index,
                                                               vector<unique_ptr<Expression>> partitions,
                                                               vector<BoundOrderByNode> orders) {
	auto window = make_uniq<LogicalWindow>(table_index, optional_idx());

	auto row_number = GetBuiltinWindowFunction(binder.context, RowNumberFun::Name, {})->Bind(binder.context);
	row_number->PartitionsMutable() = std::move(partitions);
	row_number->OrderByMutable() = std::move(orders);
	row_number->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
	row_number->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;
	row_number->SetAlias("limit_rownum");

	window->expressions.push_back(std::move(row_number));
	window->AddChild(std::move(child));
	return window;
}

vector<ColumnBinding> LogicalWindow::GetColumnBindings() {
	auto child_bindings = children[0]->GetColumnBindings();
	for (auto window_col_idx : ProjectionIndex::GetIndexes(expressions.size())) {
		child_bindings.emplace_back(window_index, window_col_idx);
	}
	return child_bindings;
}

void LogicalWindow::ResolveTypes() {
	types.insert(types.end(), children[0]->types.begin(), children[0]->types.end());
	for (auto &expr : expressions) {
		types.push_back(expr->GetReturnType());
	}
}

vector<TableIndex> LogicalWindow::GetTableIndex() const {
	return vector<TableIndex> {window_index};
}

string LogicalWindow::GetName() const {
	(void)DBConfigOptions::debug_print_bindings;
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return LogicalOperator::GetName() + StringUtil::Format(" #%llu", window_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

InsertionOrderPreservingMap<string> LogicalWindow::ParamsToString() const {
	auto result = LogicalOperator::ParamsToString();

	if (partition_limit.IsValid()) {
		result["Limit"] = to_string(partition_limit.GetIndex());
	}

	return result;
}

} // namespace duckdb
