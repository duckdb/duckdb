#include "duckdb/common/algorithm.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

// TRY only catches execution errors. Checked integer arithmetic can only fail with overflow.
static bool CanUseTry(const Expression &expr) {
	if (!expr.CanThrow()) {
		return true;
	}
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_TRY) {
		return CanUseTry(*expr.Cast<BoundOperatorExpression>().GetChildren()[0]);
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || !expr.GetReturnType().IsIntegral()) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	if (function.Function().GetCatalogName() != SYSTEM_CATALOG ||
	    function.Function().GetSchemaName() != DEFAULT_SCHEMA) {
		return false;
	}
	auto &name = function.Function().GetName();
	auto &children = function.GetChildren();
	return (name == "+" || name == "-" || name == "*") && children.size() == 2 &&
	       children[0]->GetReturnType() == expr.GetReturnType() &&
	       children[1]->GetReturnType() == expr.GetReturnType() && CanUseTry(*children[0]) && CanUseTry(*children[1]);
}

static unique_ptr<Expression> TryOperand(ClientContext &context, const Expression &expr) {
	if (!expr.CanThrow()) {
		return expr.Copy();
	}
	if (BoundCastExpression::IsCast(expr)) {
		auto &cast = expr.Cast<BoundFunctionExpression>();
		if (BoundCastExpression::HasValidBindData(cast) &&
		    !BoundCastExpression::CastCanThrow(BoundCastExpression::SourceType(cast), cast.GetReturnType(), true) &&
		    !BoundCastExpression::Child(cast).CanThrow() &&
		    !CastFunctionSet::Get(context).CanOverrideDefaultCast(BoundCastExpression::SourceType(cast),
		                                                          cast.GetReturnType())) {
			return BoundCastExpression::Create(BoundCastExpression::Child(cast).Copy(), cast.GetReturnType(),
			                                   BoundCastExpression::GetBoundCast(cast).Copy(), true);
		}
	}
	if (!CanUseTry(expr)) {
		return nullptr;
	}
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_TRY) {
		return expr.Copy();
	}
	return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, expr.GetReturnType(), expr.Copy());
}

static unique_ptr<Expression> InferComparison(ClientContext &context, const Expression &expr, bool cross_product) {
	if (!BoundComparisonExpression::IsComparison(expr) || !expr.CanThrow() ||
	    expr.GetExpressionType() == ExpressionType::COMPARE_DISTINCT_FROM ||
	    expr.GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return nullptr;
	}
	auto &comparison = expr.Cast<BoundFunctionExpression>();
	auto &left = BoundComparisonExpression::Left(comparison);
	auto &right = BoundComparisonExpression::Right(comparison);
	unordered_set<TableIndex> lhs, rhs;
	LogicalJoin::GetExpressionBindings(left, lhs);
	LogicalJoin::GetExpressionBindings(right, rhs);
	if (lhs.empty() && rhs.empty()) {
		return nullptr;
	}
	if (!lhs.empty() && !rhs.empty()) {
		if (!cross_product || expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			return nullptr;
		}
		for (auto binding : lhs) {
			if (rhs.count(binding)) {
				return nullptr;
			}
		}
	} else if (cross_product || lhs.size() + rhs.size() != 1) {
		return nullptr;
	}
	auto safe_left = TryOperand(context, left);
	auto safe_right = TryOperand(context, right);
	if (!safe_left || !safe_right) {
		return nullptr;
	}
	auto test =
	    BoundComparisonExpression::Create(expr.GetExpressionType(), std::move(safe_left), std::move(safe_right));
	if (cross_product) {
		return test;
	}
	// Only discard definite nonmatches. A failed evaluation still reaches the original predicate.
	return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN, std::move(test),
	                                          make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
}

static bool HasObservableInput(const LogicalOperator &op) {
	if (op.HasLocalSideEffects() || (op.type == LogicalOperatorType::LOGICAL_GET &&
	                                 op.Cast<LogicalGet>().function.stability == FunctionStability::VOLATILE)) {
		return true;
	}
	bool observable = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		observable |= ExpressionBarrier::Required(**expr) || ExpressionBarrier::Contains(**expr);
	});
	return observable || std::any_of(op.children.begin(), op.children.end(),
	                                 [](const auto &child) { return HasObservableInput(*child); });
}

void FilterPushdown::InferJoinFilters(LogicalOperator &op, const vector<unique_ptr<Expression>> &predicates) {
	const bool cross_product = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
	if (!cross_product && op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	for (auto &expr : predicates) {
		if (expr->IsVolatile() || expr->HasSubquery() || ExpressionBarrier::Contains(*expr)) {
			return;
		}
	}
	if (HasObservableInput(op)) {
		return;
	}
	if (!cross_product) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.join_type == JoinType::SINGLE) {
			RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS);
			if (!properties.HasAtMostOneMatch(*join.children[1], join.conditions, 1)) {
				return;
			}
		}
	}
	for (auto &predicate : predicates) {
		auto candidate = InferComparison(GetContext(), *predicate, cross_product);
		if (candidate) {
			auto filter = make_uniq<Filter>(std::move(candidate));
			filter->ExtractBindings();
			filters.push_back(std::move(filter));
		}
	}
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownFilter(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_FILTER);
	auto &filter = op->Cast<LogicalFilter>();
	if (!filters.empty()) {
		if (std::any_of(filter.expressions.begin(), filter.expressions.end(),
		                [](const unique_ptr<Expression> &expr) { return expr->IsVolatile(); })) {
			return FinishPushdown(std::move(op));
		}
		if (std::any_of(filter.expressions.begin(), filter.expressions.end(),
		                [](const unique_ptr<Expression> &expr) { return ExpressionBarrier::Required(*expr); })) {
			auto remaining = ExtractProtectedFilters(ExpressionBarrier::Required);
			if (!remaining.empty()) {
				return AddLogicalFilter(Rewrite(std::move(op)), std::move(remaining));
			}
		}
	}
	if (filter.HasProjectionMap()) {
		if (!filter.expressions.empty()) {
			return FinishPushdown(std::move(op));
		}
		vector<unique_ptr<Expression>> remain_expressions;
		for (idx_t i = 0; i < filters.size(); i++) {
			if (!filters[i]->filter->CanThrow() && !filters[i]->filter->IsVolatile()) {
				continue;
			}
			remain_expressions.push_back(std::move(filters[i]->filter));
			filters.erase_at(i--);
		}
		// Preserve the output layout and the evaluation boundary of unsafe predicates.
		RewriteChild(*op, 0);
		return AddLogicalFilter(std::move(op), std::move(remain_expressions));
	}
	// filter: gather the filters and remove the filter from the set of operations
	for (auto &expression : filter.expressions) {
		if (AddFilter(std::move(expression)) == FilterResult::UNSATISFIABLE) {
			// filter statically evaluates to false, strip tree
			return make_uniq<LogicalEmptyResult>(std::move(op));
		}
	}
	GenerateFilters();
	return Rewrite(std::move(filter.children[0]));
}

} // namespace duckdb
