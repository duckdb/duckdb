#include "duckdb/common/algorithm.hpp"
#include "duckdb/function/try_properties.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

// TRY only catches execution errors. Checked integer arithmetic can only fail with overflow.
static bool IsCheckedArithmetic(const Expression &expr) {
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
	       children[0]->GetReturnType() == expr.GetReturnType() && children[1]->GetReturnType() == expr.GetReturnType();
}

static unique_ptr<Expression> TryOperand(ClientContext &context, const Expression &expr, bool single_input) {
	if (!expr.CanThrow()) {
		return expr.Copy();
	}
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_TRY) {
		return TryOperand(context, *expr.Cast<BoundOperatorExpression>().GetChildren()[0], single_input);
	}
	if (BoundCastExpression::IsCast(expr)) {
		auto &cast = expr.Cast<BoundFunctionExpression>();
		if (BoundCastExpression::HasValidBindData(cast) &&
		    !CastFunctionSet::Get(context).CanOverrideDefaultCast(BoundCastExpression::SourceType(cast),
		                                                          cast.GetReturnType())) {
			auto &child = BoundCastExpression::Child(cast);
			if (!child.CanThrow() &&
			    !BoundCastExpression::CastCanThrow(child.GetReturnType(), cast.GetReturnType(), true)) {
				return BoundCastExpression::Create(child.Copy(), cast.GetReturnType(),
				                                   BoundCastExpression::GetBoundCast(cast).Copy(), true);
			}
			// Preserve the intermediate type and its range check under a widening cast.
			if ((BoundCastExpression::IsCast(child) || IsCheckedArithmetic(child)) &&
			    !BoundCastExpression::CastCanThrow(child.GetReturnType(), cast.GetReturnType(), false)) {
				if (auto inner = TryOperand(context, child, single_input)) {
					return BoundCastExpression::Create(std::move(inner), cast.GetReturnType(),
					                                   BoundCastExpression::GetBoundCast(cast).Copy());
				}
			}
		}
	}
	if (IsCheckedArithmetic(expr)) {
		auto arithmetic = expr.Copy();
		for (auto &child : arithmetic->Cast<BoundFunctionExpression>().GetChildrenMutable()) {
			if (!child->CanThrow()) {
				continue;
			}
			auto operand = TryOperand(context, *child, false);
			if (!operand) {
				return nullptr;
			}
			child = std::move(operand);
		}
		return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, expr.GetReturnType(),
		                                          std::move(arithmetic));
	}
	// Only single-input candidates retain failed evaluations for the strict residual.
	if (!single_input || expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	auto &fun = function.Function();
	// ICU also implements the built-in strptime. Plain timestamps use the naive parser in both implementations.
	const bool naive_strptime = fun.GetCatalogName() == SYSTEM_CATALOG && fun.GetSchemaName() == DEFAULT_SCHEMA &&
	                            fun.GetName() == "strptime" && expr.GetReturnType() == LogicalType::TIMESTAMP &&
	                            function.GetChildren().size() == 2 &&
	                            function.GetChildren()[1]->GetReturnType() == LogicalType::VARCHAR;
	if ((!naive_strptime && !fun.GetProperties().GetBooleanProperty(TRY_CATCHABLE_PROPERTY)) ||
	    std::any_of(function.GetChildren().begin(), function.GetChildren().end(),
	                [](const auto &child) { return child->CanThrow(); })) {
		return nullptr;
	}
	return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, expr.GetReturnType(), expr.Copy());
}

// Replace only operands of predicates for which NULL cannot turn a true result into false.
static bool MakeCandidate(ClientContext &context, Expression &expr, bool single_input) {
	if (!expr.CanThrow()) {
		return true;
	}
	auto type = expr.GetExpressionType();
	const bool conjunction = type == ExpressionType::CONJUNCTION_OR || type == ExpressionType::CONJUNCTION_AND;
	if (!conjunction && type != ExpressionType::COMPARE_IN && type != ExpressionType::COMPARE_BETWEEN &&
	    (!BoundComparisonExpression::IsComparison(expr) || type == ExpressionType::COMPARE_DISTINCT_FROM ||
	     type == ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
		return false;
	}
	bool valid = true;
	ExpressionIterator::EnumerateChildren(expr, [&](unique_ptr<Expression> &child) {
		if (!valid || !child->CanThrow()) {
			return;
		}
		if (conjunction) {
			valid = MakeCandidate(context, *child, single_input);
		} else if (auto operand = TryOperand(context, *child, single_input)) {
			child = std::move(operand);
		} else {
			valid = false;
		}
	});
	return valid;
}

static unique_ptr<Expression> InferCandidate(ClientContext &context, const Expression &expr,
                                             const LogicalOperator &op) {
	unordered_set<TableIndex> bindings;
	LogicalJoin::GetExpressionBindings(expr, bindings);
	if (bindings.empty() ||
	    (op.type == LogicalOperatorType::LOGICAL_UNNEST && bindings.count(op.Cast<LogicalUnnest>().unnest_index))) {
		return nullptr;
	}
	if (bindings.size() > 1) {
		if (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT || !BoundComparisonExpression::IsComparison(expr) ||
		    expr.GetExpressionType() == ExpressionType::COMPARE_NOTEQUAL) {
			return nullptr;
		}
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		unordered_set<TableIndex> lhs, rhs;
		LogicalJoin::GetExpressionBindings(BoundComparisonExpression::Left(comparison), lhs);
		LogicalJoin::GetExpressionBindings(BoundComparisonExpression::Right(comparison), rhs);
		if (lhs.size() + rhs.size() != bindings.size() || lhs.empty() || rhs.empty()) {
			return nullptr;
		}
	}
	auto test = expr.Copy();
	if (!MakeCandidate(context, *test, bindings.size() == 1)) {
		return nullptr;
	}
	if (bindings.size() > 1) {
		return test;
	}
	// Only discard definite nonmatches. A failed evaluation still reaches the original predicate.
	return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN, std::move(test),
	                                          make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
}

static bool HasObservableInput(const LogicalOperator &op,
                               optional_ptr<const vector<unique_ptr<Expression>>> predicates = nullptr) {
	if (op.HasLocalSideEffects() || (op.type == LogicalOperatorType::LOGICAL_GET &&
	                                 op.Cast<LogicalGet>().function.stability == FunctionStability::VOLATILE)) {
		return true;
	}
	bool observable = false;
	// A cross-product key cannot inline a filter predicate into either operand.
	const bool input_filter = predicates && op.type == LogicalOperatorType::LOGICAL_FILTER;
	const bool projection = predicates && op.type == LogicalOperatorType::LOGICAL_PROJECTION;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		observable |= (*expr)->IsVolatile() || (*expr)->HasSubquery() || ExpressionBarrier::Contains(**expr) ||
		              (!projection && !input_filter && (*expr)->CanThrow());
	});
	if (projection) {
		// TRY_CAST cannot contain errors from an inlined projection. Unrelated outputs are safe.
		auto &proj = op.Cast<LogicalProjection>();
		for (auto &predicate : *predicates) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *predicate, [&](const BoundColumnRefExpression &ref) {
				    if (ref.Binding().table_index == proj.table_index && proj.GetExpression(ref.Binding()).CanThrow()) {
					    observable = true;
				    }
			    });
		}
	}
	return observable || std::any_of(op.children.begin(), op.children.end(), [&](const auto &child) {
		       // Only the top projection has the bindings referenced by the pending predicates.
		       return HasObservableInput(*child,
		                                 child->type == LogicalOperatorType::LOGICAL_FILTER ? predicates : nullptr);
	       });
}

static bool IsCastNullTest(const Expression &expr) {
	if (expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
		return false;
	}
	auto &child = *expr.Cast<BoundOperatorExpression>().GetChildren()[0];
	return BoundCastExpression::IsCast(child) &&
	       BoundCastExpression::Child(child.Cast<BoundFunctionExpression>()).GetExpressionClass() ==
	           ExpressionClass::BOUND_COLUMN_REF;
}

void FilterPushdown::InferCandidateFilters(LogicalOperator &op, const vector<unique_ptr<Expression>> &predicates) {
	const bool cross_product = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
	if (predicates.empty() || input_mode == InputMode::PRESERVE || cte_state ||
	    optimizer.OptimizerDisabled(OptimizerType::JOIN_ORDER) ||
	    (!cross_product && op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	     op.type != LogicalOperatorType::LOGICAL_UNNEST)) {
		return;
	}
	for (auto &expr : predicates) {
		if (expr->IsVolatile() || expr->HasSubquery() || ExpressionBarrier::Contains(*expr)) {
			return;
		}
	}
	// A failed nested TRY_CAST can match a key containing NULL fields before LIMIT stops.
	const bool limited = input_mode == InputMode::LIMITED;
	if (limited &&
	    (!cross_product || predicates.size() != 1 ||
	     predicates[0]->GetExpressionType() != ExpressionType::COMPARE_EQUAL ||
	     BoundComparisonExpression::Left(predicates[0]->Cast<BoundFunctionExpression>()).GetReturnType().IsNested())) {
		return;
	}
	if (cross_product) {
		for (auto &child : op.children) {
			if (HasObservableInput(*child, limited ? nullptr : &predicates)) {
				return;
			}
		}
	} else if (HasObservableInput(op)) {
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		// Test the padded row without moving the fallible predicate below the join.
		if (join.join_type == JoinType::LEFT && predicates.size() == 1 && IsCastNullTest(*predicates[0])) {
			unordered_set<TableIndex> right_bindings;
			LogicalJoin::GetTableReferences(*join.children[1], right_bindings);
			if (FilterRemovesNull(optimizer, *predicates[0], right_bindings)) {
				join.join_type = JoinType::INNER;
			}
		}
		if (join.join_type == JoinType::SINGLE) {
			RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS);
			if (!properties.HasAtMostOneMatch(*join.children[1], join.conditions, 1)) {
				return;
			}
		}
	}
	for (auto &predicate : predicates) {
		auto candidate = InferCandidate(GetContext(), *predicate, op);
		if (candidate) {
			auto filter = make_uniq<Filter>(std::move(candidate));
			filter->ExtractBindings();
			if (limited && (filter->bindings.size() < 2 || filter->filter->CanThrow())) {
				return;
			}
			filter->error_contained = filter->bindings.size() == 1 && filter->filter->CanThrow();
			filters.push_back(std::move(filter));
		}
	}
}

//! Whether a constant stands behind a volatile predicate, whose evaluation stripping the tree would drop
static bool HasConstantBehindVolatile(const vector<unique_ptr<Expression>> &expressions) {
	bool volatile_seen = false;
	for (auto &expr : expressions) {
		if (expr->IsVolatile()) {
			volatile_seen = true;
		} else if (volatile_seen && expr->IsFoldable()) {
			return true;
		}
	}
	return false;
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
		auto remain_expressions = ExtractProtectedFilters(ExpressionBarrier::Required);
		// Preserve the output layout and the evaluation boundary of unsafe predicates.
		RewriteChild(*op, 0);
		return AddLogicalFilter(std::move(op), std::move(remain_expressions));
	}
	if (HasConstantBehindVolatile(filter.expressions)) {
		// the constant may empty the result only after the volatile predicate in front of it was evaluated
		return FinishPushdown(std::move(op));
	}
	// The combiner emits residuals before equalities. Keep the volatile suffix after its original prefix.
	if (filter.expressions.size() > 1) {
		auto first = std::find_if(filter.expressions.begin(), filter.expressions.end(),
		                          [](const auto &expr) { return expr->IsVolatile(); });
		// Barriers must follow all their siblings regardless of written order.
		if (first != filter.expressions.end() &&
		    std::none_of(filter.expressions.begin(), filter.expressions.end(),
		                 [](const auto &expr) { return ExpressionBarrier::Contains(*expr); }) &&
		    std::any_of(filter.expressions.begin(), filter.expressions.end(),
		                [](const auto &expr) { return !expr->IsVolatile() && expr->CanThrow(); })) {
			if (input_mode == InputMode::LIMITED &&
			    std::any_of(first, filter.expressions.end(), [](const auto &expr) { return expr->CanThrow(); })) {
				input_mode = InputMode::PRESERVE;
			}
			vector<unique_ptr<Expression>> prefix;
			for (auto it = filter.expressions.begin(); it != first; ++it) {
				prefix.push_back(std::move(*it));
			}
			filter.expressions.erase(filter.expressions.begin(), first);
			filter.children[0] = AddLogicalFilter(std::move(filter.children[0]), std::move(prefix));
			return FinishPushdown(std::move(op));
		}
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
