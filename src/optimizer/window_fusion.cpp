#include "duckdb/optimizer/window_fusion.hpp"

#include "duckdb/function/window_function.hpp"
#include "duckdb/optimizer/topn_window_elimination.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/optimizer/apply_functional_dependencies.hpp"

namespace duckdb {

namespace {

using bindings_t = vector<ColumnBinding>;

ColumnBinding GetColumnBinding(const Expression &expr, const bindings_t &bindings) {
	switch (expr.GetExpressionType()) {
	case ExpressionType::BOUND_COLUMN_REF:
		return expr.Cast<BoundColumnRefExpression>().Binding();
	case ExpressionType::BOUND_REF:
		return bindings.at(expr.Cast<BoundReferenceExpression>().Index());
	default:
		break;
	}

	//	Return invalid binding, which will not be in the UCCs
	return ColumnBinding();
}

bool CanRank(const BoundWindowExpression &wexpr, LogicalOperator &op) {
	//	Row Number is always rankable
	switch (wexpr.GetExpressionType()) {
	case ExpressionType::WINDOW_ROW_NUMBER:
		return true;
	case ExpressionType::WINDOW_RANK:
	case ExpressionType::WINDOW_RANK_DENSE:
		break;
	default:
		return false;
	}

	//	If there is no sorting, then the ranks are degenerate and not unique.
	auto &order_bys = wexpr.OrderBy();
	if (order_bys.empty()) {
		return false;
	}

	//	For the other rankers to apply, we must have a UCC in play
	const auto uccs = ApplyFunctionalDependencies::GetUniqueColumnCombinations(op);
	const auto bindings = op.GetColumnBindings();
	for (const auto &ucc : uccs) {
		auto fds = ucc;
		for (const auto &order : order_bys) {
			fds.erase(GetColumnBinding(*order.expression, bindings));
		}
		if (fds.empty()) {
			return true;
		}
	}

	return false;
}

}; // namespace

WindowFusion::WindowFusion(ClientContext &client, optional_ptr<column_binding_map_t<unique_ptr<BaseStatistics>>> stats)
    : client(client), stats(stats) {
	D_ASSERT(stats);
}

bool WindowFusion::IsCompatible(const BoundWindowExpression &wexpr0, const Expression &expr,
                                reference<const BoundWindowExpression> &longest) const {
	const auto &wexpr = expr.Cast<BoundWindowExpression>();
	if (wexpr0.Equals(wexpr)) {
		return true;
	}

	//	Secondary orderings can't be used in any of the functions.
	if (!wexpr.ArgOrders().empty()) {
		return false;
	}

	//	We can also handle window functions that only require values up to the partition limit.

	//	Do the have the same partitioning?
	if (!wexpr0.PartitionsAreEquivalent(wexpr)) {
		return false;
	}

	//	The functions must be mutually compatible: every ordering has to be a prefix of the longest one
	const auto order_count = wexpr.OrderBy().size();
	const auto prefix = longest.get().GetSharedOrders(wexpr);
	if (prefix != MinValue<idx_t>(longest.get().OrderBy().size(), order_count)) {
		return false;
	}
	if (prefix < order_count) {
		longest = wexpr;
	}

	//	An unordered, unpartitioned limit function can be streamed below the sort, so nothing else can be ordered
	if (wexpr0.Partitions().empty() && wexpr0.OrderBy().empty() && !wexpr.OrderBy().empty()) {
		return false;
	}

	// 	Aggregates are compatible if they are "running totals"
	//	TODO: Extend the limit forward for fixed frames
	if (wexpr.GetExpressionType() == ExpressionType::WINDOW_AGGREGATE) {
		return wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
		       wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS;
	}

	//	Other window functions need to either implement a limiting callback or report constraints that we can validate
	const auto &wfunc = wexpr.WindowFunction();

	//	We can use ranges if the limited function is ranking (UCC) and this ordering covers the unique ordering
	const auto type0 = wexpr0.GetExpressionType();
	const auto ranking = (type0 == ExpressionType::WINDOW_RANK || type0 == ExpressionType::WINDOW_RANK_DENSE) &&
	                     order_count >= wexpr0.OrderBy().size();

	//	If the function is explicitly limitable, check for lookahead (negative values!)
	//	TODO: Extend the limit forward for e.g., forward LEAD/LAG
	if (wfunc->HasCanLimitCallback()) {
		int64_t delta = 0;
		return wexpr.WindowFunction()->CanLimit(client, wexpr, ranking, delta) && delta >= 0;
	}

	//	Without bounds requirements, we don't know what the function reads
	if (!wfunc->HasBoundsCallback()) {
		return false;
	}
	WindowBoundsSet bounds;
	wfunc->GetBounds(bounds, wexpr);

	//	If the function requires the end of the partition, then we can't use it
	if (bounds.count(WindowBounds::PARTITION_END)) {
		return false;
	}

	//	If the function requires frame boundaries, then they can't go past CURRENT_ROW
	if (bounds.count(WindowBounds::FRAME_BEGIN) || bounds.count(WindowBounds::FRAME_END)) {
		//	The frame must start at or before the current row
		switch (wexpr.WindowStart()) {
		case WindowBoundary::UNBOUNDED_PRECEDING:
		case WindowBoundary::EXPR_PRECEDING_ROWS:
		case WindowBoundary::EXPR_PRECEDING_RANGE:
		case WindowBoundary::EXPR_PRECEDING_GROUPS:
		case WindowBoundary::CURRENT_ROW_ROWS:
		case WindowBoundary::CURRENT_ROW_RANGE:
		case WindowBoundary::CURRENT_ROW_GROUPS:
			break;
		default:
			return false;
		}
		//	The frame must end at or before the current row
		switch (wexpr.WindowEnd()) {
		case WindowBoundary::CURRENT_ROW_ROWS:
		case WindowBoundary::EXPR_PRECEDING_ROWS:
			return true;
		case WindowBoundary::EXPR_PRECEDING_RANGE:
		case WindowBoundary::EXPR_PRECEDING_GROUPS:
		case WindowBoundary::CURRENT_ROW_RANGE:
		case WindowBoundary::CURRENT_ROW_GROUPS:
			if (!ranking) {
				return false;
			}
			break;
		default:
			return false;
		}
	}

	return true;
}

optional_idx WindowFusion::CanOptimize(LogicalOperator &op) const {
	const optional_idx cant_optimize;
	if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
		return cant_optimize;
	}

	const auto &filter = op.Cast<LogicalFilter>();
	if (filter.expressions.size() != 1) {
		return cant_optimize;
	}

	const auto comparison = filter.expressions[0]->GetExpressionType();
	idx_t left_idx = 0;
	idx_t right_idx = 1;
	switch (comparison) {
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_EQUAL:
		break;
	case ExpressionType::COMPARE_BETWEEN:
		right_idx = 2;
		break;
	default:
		return cant_optimize;
	}

	auto &filter_comparison = filter.expressions[0]->Cast<BoundFunctionExpression>();
	auto &right = *filter_comparison.GetChildren()[right_idx];

	if (right.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
		return cant_optimize;
	}
	auto &filter_value = right.Cast<BoundConstantExpression>();
	if (filter_value.GetValue().type() != LogicalType::BIGINT) {
		return cant_optimize;
	}
	if (filter_value.GetValue().IsNull()) {
		return cant_optimize;
	}

	const auto bigint_value = filter_value.GetValue().GetValue<int64_t>();
	optional_idx can_optimize(0);
	switch (comparison) {
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_BETWEEN:
		if (bigint_value < 1) {
			break;
		}
		can_optimize = UnsafeNumericCast<idx_t>(bigint_value);
		break;
	case ExpressionType::COMPARE_LESSTHAN:
		if (bigint_value < 2) {
			break;
		}
		can_optimize = UnsafeNumericCast<idx_t>(bigint_value - 1);
		break;
	case ExpressionType::COMPARE_EQUAL:
		//	TODO: Handle other values
		if (bigint_value < 1) {
			break;
		}
		if (bigint_value != 1) {
			return cant_optimize;
		}
		can_optimize = UnsafeNumericCast<idx_t>(bigint_value);
		break;
	default:
		return cant_optimize;
	}

	auto &left = filter_comparison.GetChildrenMutable()[left_idx];
	if (left->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return cant_optimize;
	}
	auto column_references = ColumnReferenceExtractor::GetReferences(&left);

	reference<LogicalOperator> child = *filter.children[0];
	while (child.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = child.get().Cast<LogicalProjection>();
		if (column_references.size() != 1) {
			return cant_optimize;
		}

		const auto current_column_ref = column_references.begin()->first;
		D_ASSERT(current_column_ref.table_index == projection.table_index);
		// The filter has to name the window column itself. An expression that only mentions it, such as
		// row_number + 10, is a different predicate, and following the inner reference would drop that expression.
		auto &proj_expr = projection.expressions[current_column_ref.column_index];
		if (proj_expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return cant_optimize;
		}
		column_references = ColumnReferenceExtractor::GetReferences(&proj_expr);

		child = *child.get().children[0];
	}

	if (column_references.size() != 1) {
		return cant_optimize;
	}
	const auto &filter_ref = column_references.begin()->first;

	if (child.get().type != LogicalOperatorType::LOGICAL_WINDOW) {
		return cant_optimize;
	}
	const auto &window = child.get().Cast<LogicalWindow>();
	if (window.window_index != filter_ref.table_index) {
		return cant_optimize;
	}
	auto &window_expr = window.expressions[filter_ref.column_index]->Cast<BoundWindowExpression>();
	if (!CanRank(window_expr, *window.children[0])) {
		return cant_optimize;
	}

	if (!window_expr.ArgOrders().empty()) {
		return cant_optimize;
	}

	//	Track the longest ordering so that all the functions can share a single sort
	reference<const BoundWindowExpression> longest = window_expr;
	for (const auto &wexpr : window.expressions) {
		if (!IsCompatible(window_expr, *wexpr, longest)) {
			return cant_optimize;
		}
	}

	return can_optimize;
}

unique_ptr<LogicalOperator> WindowFusion::OptimizeInternal(unique_ptr<LogicalOperator> op) {
	//	We are not changing any bindings, just fusing a particular filter into an existing window.
	//	So we can just visit children and return the current operator (or its child.)
	for (auto &child : op->children) {
		child = OptimizeInternal(std::move(child));
	}

	const auto partition_limit = WindowFusion::CanOptimize(*op);
	if (!partition_limit.IsValid()) {
		return op;
	}

	if (partition_limit.GetIndex() == 0) {
		return make_uniq<LogicalEmptyResult>(std::move(op));
	}

	//	Remove the Filter
	D_ASSERT(op->children.size() == 1);
	auto &filter = op->Cast<LogicalFilter>();

	//	Find the child Window
	reference<LogicalOperator> child = *filter.children[0];
	while (child.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		child = *child.get().children[0];
	}
	D_ASSERT(child.get().type == LogicalOperatorType::LOGICAL_WINDOW);
	auto &window = child.get().Cast<LogicalWindow>();

	//	Add the limit to the child Window
	window.partition_limit = partition_limit;

	//	Return the Filter itself (to handle BETWEEN and other situations
	//	where the window operators cannot (completely) apply the filter.)
	return op;
}

unique_ptr<LogicalOperator> WindowFusion::Optimize(unique_ptr<LogicalOperator> op) {
	auto &extension_manager = client.db->GetExtensionManager();
	if (!extension_manager.ExtensionIsLoaded("core_functions")) {
		return op;
	}

	return OptimizeInternal(std::move(op));
}

} // namespace duckdb
