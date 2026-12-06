#include "duckdb/optimizer/filter_pullup.hpp"
#include "duckdb/function/scalar/operators.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

static bool FindDivisorScan(LogicalOperator &op, ColumnBinding binding, optional_ptr<LogicalGet> &scan) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		static const auto seq_scan = TableScanFunction::GetFunction().function;
		if (get.function.function != seq_scan || !get.children.empty() || get.table_filters.HasFilters() ||
		    get.extra_info.sample_options || get.has_pushed_projection || get.ordinality_idx.IsValid()) {
			return false;
		}
		for (const auto &column : get.GetColumnIds()) {
			if (column.IsRowNumberColumn()) {
				return false;
			}
		}
		if (get.table_index == binding.table_index) {
			const auto &column = get.GetColumnIndex(binding);
			if (!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren()) {
				return false;
			}
			scan = get;
		}
		return true;
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER || join.conditions.empty()) {
		return false;
	}
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    condition.GetLHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    condition.GetRHS().GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
	}
	return FindDivisorScan(*op.children[0], binding, scan) && FindDivisorScan(*op.children[1], binding, scan);
}

static void AddDivisorRange(ClientContext &context, LogicalFilter &filter) {
	auto &input = *filter.children[0];
	if (input.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || filter.expressions.size() != 1 ||
	    filter.expressions[0]->GetExpressionType() != ExpressionType::COMPARE_GREATERTHAN) {
		return;
	}
	auto &comparison = filter.expressions[0]->Cast<BoundFunctionExpression>();
	auto &lhs = BoundComparisonExpression::Left(comparison);
	auto &rhs = BoundComparisonExpression::Right(comparison);
	if (lhs.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || lhs.GetReturnType() != LogicalType::INTEGER ||
	    rhs.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT || rhs.GetReturnType() != LogicalType::INTEGER) {
		return;
	}
	auto &division = lhs.Cast<BoundFunctionExpression>();
	if (!IsIntegerDivideFunction(division.Function()) || division.GetChildren().size() != 2) {
		return;
	}
	auto &numerator = *division.GetChildren()[0];
	auto &divisor = *division.GetChildren()[1];
	if (numerator.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
	    numerator.GetReturnType() != LogicalType::INTEGER || divisor.GetReturnType() != LogicalType::INTEGER ||
	    divisor.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    divisor.Cast<BoundColumnRefExpression>().Depth() != 0) {
		return;
	}
	auto &value = numerator.Cast<BoundConstantExpression>().GetValue();
	auto &threshold = rhs.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || threshold.IsNull()) {
		return;
	}
	auto n = value.GetValue<int32_t>();
	auto t = threshold.GetValue<int32_t>();
	auto binding = divisor.Cast<BoundColumnRefExpression>().Binding();
	optional_ptr<LogicalGet> scan;
	if (n <= 0 || t < 0 || !FindDivisorScan(input, binding, scan) || !scan) {
		return;
	}
	// Positive divisors can pass only up to n / (t + 1). Zero must reach the original division if it joins.
	auto upper = NumericCast<int32_t>(n / (int64_t(t) + 1));
	auto range = BoundBetweenExpression::Create(context, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
	                                            make_uniq<BoundConstantExpression>(Value::INTEGER(0)),
	                                            make_uniq<BoundConstantExpression>(Value::INTEGER(upper)), true, true);
	// An enclosing filter must not use the derived bounds to skip an error at the owner.
	scan->table_filters.PushFilter(binding.column_index,
	                               ExpressionFilter::CreateSelectivityOptionalFilter(
	                                   std::move(range), LogicalType::INTEGER, SelectivityOptionalFilterType::MIN_MAX));
}

unique_ptr<LogicalOperator> FilterPullup::PullupFilter(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_FILTER);

	auto &filter = op->Cast<LogicalFilter>();
	if (context && !filter.HasProjectionMap()) {
		AddDivisorRange(*context, filter);
	}
	if (can_pullup && !filter.HasProjectionMap()) {
		// A filter paired with a fallible ON condition must also stay in the join's scope.
		if (filter.HasFalliblePredicate() || HasFallibleInnerAnyCondition(*op->children[0])) {
			return FinishPullup(std::move(op));
		}
		unique_ptr<LogicalOperator> child = std::move(op->children[0]);
		child = Rewrite(std::move(child));
		// moving filter's expressions
		for (idx_t i = 0; i < op->expressions.size(); ++i) {
			filters_expr_pullup.push_back(std::move(op->expressions[i]));
		}
		return child;
	}
	op->children[0] = Rewrite(std::move(op->children[0]));
	return op;
}

} // namespace duckdb
