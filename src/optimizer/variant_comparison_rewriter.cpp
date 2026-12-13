#include "duckdb/optimizer/variant_comparison_rewriter.hpp"

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/variant_stats.hpp"

namespace duckdb {

bool IsVariantWrapperFunction(const BoundFunctionExpression &expr) {
	const auto &function_name = expr.Function().GetName();
	return function_name == "variant_comparator" || function_name == "variant_normalize";
}

optional_ptr<const BoundColumnRefExpression> TryGetVariantWrapperColumnRef(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &function_expr = expr.Cast<BoundFunctionExpression>();
	if (!IsVariantWrapperFunction(function_expr) || function_expr.GetChildren().size() != 1) {
		return nullptr;
	}
	auto &child = *function_expr.GetChildren()[0];
	if (child.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    child.GetReturnType().id() != LogicalTypeId::VARIANT) {
		return nullptr;
	}
	return child.Cast<BoundColumnRefExpression>();
}

optional_ptr<const Expression> TryGetVariantWrapperChild(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &function_expr = expr.Cast<BoundFunctionExpression>();
	if (!IsVariantWrapperFunction(function_expr) || function_expr.GetChildren().size() != 1) {
		return nullptr;
	}
	return *function_expr.GetChildren()[0];
}

bool TryGetFullyShreddedIntegralType(const BaseStatistics &stats, LogicalType &result) {
	if (stats.GetType().id() != LogicalTypeId::VARIANT || !VariantStats::IsShredded(stats)) {
		return false;
	}
	auto &shredded_stats = VariantStats::GetShreddedStats(stats);
	if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
		return false;
	}
	auto shredded_type = VariantStats::GetShreddedStructuredType(stats);
	if (!shredded_type.IsIntegral()) {
		return false;
	}
	auto &typed_stats = VariantStats::GetTypedStats(shredded_stats);
	if (typed_stats.GetType() != shredded_type) { // LCOV_EXCL_START
		return false;
	} // LCOV_EXCL_STOP
	result = std::move(shredded_type);
	return true;
}

unique_ptr<Expression> CreateVariantShreddedCast(ClientContext &context, unique_ptr<Expression> input,
                                                 const LogicalType &shredded_type, const LogicalType &target_type) {
	input = BoundCastExpression::AddCastToType(context, std::move(input), shredded_type);
	if (shredded_type == target_type) {
		return input;
	}
	return BoundCastExpression::AddCastToType(context, std::move(input), target_type);
}

bool TryGetVariantIntegralComparisonType(const LogicalType &shredded_type, const LogicalType &constant_type,
                                         LogicalType &result) {
	if (!shredded_type.IsIntegral() || !constant_type.IsIntegral()) {
		return false;
	}
	if (!LogicalType::DefaultTryGetMaxLogicalTypeUnchecked(shredded_type, constant_type, result)) {
		return false;
	}
	return result.IsIntegral();
}

//! Evaluates the child of a VARIANT wrapper into a constant, returns false if it is not a constant
static bool TryGetVariantWrapperConstant(ClientContext &context, optional_ptr<const Expression> wrapper_child,
                                         Value &result) {
	if (!wrapper_child || !wrapper_child->IsFoldable()) {
		return false;
	}
	Value evaluated;
	if (!ExpressionExecutor::TryEvaluateScalar(context, *wrapper_child, evaluated)) {
		return false;
	}
	if (evaluated.type().id() == LogicalTypeId::VARIANT) {
		evaluated = VariantValue::GetValue(evaluated);
	}
	if (evaluated.IsNull()) {
		return false;
	}
	result = std::move(evaluated);
	return true;
}

VariantComparisonRewriter::VariantComparisonRewriter(ClientContext &context) : context(context) {
}

void VariantComparisonRewriter::Rewrite(unique_ptr<LogicalOperator> &op) {
	RewriteOperator(op);
}

void VariantComparisonRewriter::RewriteOperator(unique_ptr<LogicalOperator> &op) {
	if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
		RewriteFilter(*op);
	}
	for (auto &child : op->children) {
		RewriteOperator(child);
	}
}

void VariantComparisonRewriter::RewriteFilter(LogicalOperator &op) {
	auto &filter = op.Cast<LogicalFilter>();
	if (filter.children.empty()) {
		return;
	}
	source = filter.children[0].get();
	for (auto &expr : filter.expressions) {
		RewriteExpression(expr);
	}
	source = nullptr;
}

void VariantComparisonRewriter::RewriteExpression(unique_ptr<Expression> &expr) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conjunction = expr->Cast<BoundConjunctionExpression>();
		switch (conjunction.GetExpressionType()) {
		case ExpressionType::CONJUNCTION_AND:
		case ExpressionType::CONJUNCTION_OR: {
			for (auto &child : conjunction.GetChildrenMutable()) {
				RewriteExpression(child);
			}
			return;
		}
		default:
			return;
		}
	}
	case ExpressionClass::BOUND_OPERATOR: {
		if (expr->GetExpressionType() != ExpressionType::OPERATOR_NOT) {
			return;
		}
		// negation is turned into a negated comparison by the expression rewriter, which runs after this pass
		auto &children = expr->Cast<BoundOperatorExpression>().GetChildrenMutable();
		if (children.size() == 1) {
			RewriteExpression(children[0]);
		}
		return;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		if (expr->GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			RewriteBetween(expr);
			return;
		}
		if (BoundComparisonExpression::IsComparison(*expr)) {
			RewriteComparison(expr);
		}
		return;
	}
	default:
		return;
	}
}

void VariantComparisonRewriter::RewriteComparison(unique_ptr<Expression> &expr) {
	auto &comparison = expr->Cast<BoundFunctionExpression>();
	auto comparison_type = comparison.GetExpressionType();
	if (comparison_type == ExpressionType::COMPARE_DISTINCT_FROM ||
	    comparison_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return;
	}

	auto column_ref = TryGetVariantWrapperColumnRef(BoundComparisonExpression::Left(comparison));
	optional_ptr<const Expression> constant_expr;
	if (column_ref) {
		constant_expr = TryGetVariantWrapperChild(BoundComparisonExpression::Right(comparison));
	} else {
		column_ref = TryGetVariantWrapperColumnRef(BoundComparisonExpression::Right(comparison));
		if (!column_ref) {
			return;
		}
		constant_expr = TryGetVariantWrapperChild(BoundComparisonExpression::Left(comparison));
		comparison_type = FlipComparisonExpression(comparison_type);
	}

	Value constant;
	if (!TryGetVariantWrapperConstant(context, constant_expr, constant)) {
		return;
	}
	LogicalType shredded_type;
	if (!TryGetIntegralType(*column_ref, shredded_type)) {
		return;
	}
	LogicalType target_type;
	if (!TryGetVariantIntegralComparisonType(shredded_type, constant.type(), target_type)) {
		return;
	}
	// the shredded values have to survive the cast to the comparison type: an unsigned shredded type cannot be
	// compared against a narrower signed constant because the stored values would overflow
	if (!BoundCastExpression::CastIsInvertible(shredded_type, target_type)) {
		return;
	}
	auto cast_constant = constant.DefaultTryCastAs(target_type);
	if (!cast_constant) {
		return;
	}

	auto left = CreateVariantShreddedCast(context, column_ref->Copy(), shredded_type, target_type);
	auto right = make_uniq<BoundConstantExpression>(std::move(*cast_constant));
	expr = BoundComparisonExpression::Create(comparison_type, std::move(left), std::move(right));
}

void VariantComparisonRewriter::RewriteBetween(unique_ptr<Expression> &expr) {
	auto &between = expr->Cast<BoundFunctionExpression>();
	auto column_ref = TryGetVariantWrapperColumnRef(BoundBetweenExpression::Input(between));
	if (!column_ref) {
		return;
	}

	Value lower;
	Value upper;
	if (!TryGetVariantWrapperConstant(context, TryGetVariantWrapperChild(BoundBetweenExpression::LowerBound(between)),
	                                  lower) ||
	    !TryGetVariantWrapperConstant(context, TryGetVariantWrapperChild(BoundBetweenExpression::UpperBound(between)),
	                                  upper)) {
		return;
	}
	LogicalType shredded_type;
	if (!TryGetIntegralType(*column_ref, shredded_type)) {
		return;
	}
	LogicalType lower_type;
	LogicalType upper_type;
	LogicalType target_type;
	if (!TryGetVariantIntegralComparisonType(shredded_type, lower.type(), lower_type) ||
	    !TryGetVariantIntegralComparisonType(shredded_type, upper.type(), upper_type) ||
	    !TryGetVariantIntegralComparisonType(lower_type, upper_type, target_type)) {
		return;
	}
	if (!BoundCastExpression::CastIsInvertible(shredded_type, target_type)) {
		return;
	}
	auto cast_lower = lower.DefaultTryCastAs(target_type);
	auto cast_upper = upper.DefaultTryCastAs(target_type);
	if (!cast_lower || !cast_upper) {
		return;
	}

	auto input = CreateVariantShreddedCast(context, column_ref->Copy(), shredded_type, target_type);
	auto lower_expr = make_uniq<BoundConstantExpression>(std::move(*cast_lower));
	auto upper_expr = make_uniq<BoundConstantExpression>(std::move(*cast_upper));
	expr = BoundBetweenExpression::Create(context, std::move(input), std::move(lower_expr), std::move(upper_expr),
	                                      BoundBetweenExpression::LowerInclusive(between),
	                                      BoundBetweenExpression::UpperInclusive(between));
}

optional_ptr<LogicalGet> VariantComparisonRewriter::ResolveSourceColumn(LogicalOperator &op, ColumnBinding &binding) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		return binding.table_index == get.table_index ? &get : nullptr;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &proj = op.Cast<LogicalProjection>();
		if (binding.table_index != proj.table_index || binding.column_index >= proj.expressions.size()) {
			return nullptr;
		}
		auto &proj_expr = *proj.expressions[binding.column_index];
		if (proj_expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return nullptr;
		}
		binding = proj_expr.Cast<BoundColumnRefExpression>().Binding();
		break;
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		break;
	default:
		return nullptr;
	}
	if (op.children.empty()) {
		return nullptr;
	}
	return ResolveSourceColumn(*op.children[0], binding);
}

bool VariantComparisonRewriter::TryGetIntegralType(const BoundColumnRefExpression &colref, LogicalType &result) {
	if (!source) {
		return false;
	}
	auto binding = colref.Binding();
	auto get_ptr = ResolveSourceColumn(*source, binding);
	if (!get_ptr) {
		return false;
	}
	auto &get = *get_ptr;
	if (binding.column_index >= get.GetColumnIds().size()) { // LCOV_EXCL_START
		return false;
	} // LCOV_EXCL_STOP
	auto cache_key = ColumnBinding(get.table_index, binding.column_index);
	auto entry = shredded_type_cache.find(cache_key);
	if (entry == shredded_type_cache.end()) {
		LogicalType shredded_type(LogicalTypeId::INVALID);
		auto stats = StatisticsPropagator::GetColumnStatistics(context, get, get.GetColumnIndex(binding));
		if (stats) {
			TryGetFullyShreddedIntegralType(*stats, shredded_type);
		}
		entry = shredded_type_cache.emplace(cache_key, std::move(shredded_type)).first;
	}
	if (entry->second.id() == LogicalTypeId::INVALID) {
		return false;
	}
	result = entry->second;
	return true;
}

} // namespace duckdb
