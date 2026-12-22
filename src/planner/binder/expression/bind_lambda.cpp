#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/bind_context.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_lambdaref_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

static void ExtractParameter(const ParsedExpression &expr, vector<Identifier> &column_names,
                             vector<string> &column_aliases) {
	auto &column_ref = expr.Cast<ColumnRefExpression>();
	if (column_ref.IsQualified()) {
		throw BinderException(LambdaExpression::InvalidParametersErrorMessage());
	}

	column_names.emplace_back(column_ref.GetName());
	column_aliases.push_back(column_ref.ToString());
}

static void ExtractParameters(const LambdaExpression &expr, vector<Identifier> &column_names,
                              vector<string> &column_aliases) {
	// extract the lambda parameters, which are a single column
	// reference, or a list of column references (ROW function)
	string error_message;
	auto column_refs = expr.ExtractColumnRefExpressions(error_message);
	if (!error_message.empty()) {
		throw BinderException(error_message);
	}

	column_names.reserve(column_names.size() + column_refs.size());
	column_aliases.reserve(column_aliases.size() + column_refs.size());
	for (const auto &column_ref : column_refs) {
		ExtractParameter(column_ref.get(), column_names, column_aliases);
	}
	D_ASSERT(!column_names.empty());
}

BindResult ExpressionBinder::BindExpression(const LambdaExpression &expr, idx_t depth,
                                            const vector<LogicalType> &function_child_types,
                                            optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                            optional_ptr<BindLambdaContext> bind_lambda_context) {
	if (expr.GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD && !bind_lambda_function) {
		return BindResult("invalid lambda expression");
	}

	if (!bind_lambda_function) {
		// This is not a lambda expression, but the JSON arrow operator.
		vector<const_reference<ParsedExpression>> children {expr.Left(), expr.Right()};
		return BindOperator(expr, ExpressionType::ARROW, children, depth);
	}

	// extract and verify lambda parameters to create dummy columns
	vector<Identifier> column_names;
	vector<string> column_aliases;
	ExtractParameters(expr, column_names, column_aliases);
	auto column_types = vector<LogicalType>::WithCapacity(column_names.size());
	for (idx_t i = 0; i < column_names.size(); i++) {
		column_types.push_back((*bind_lambda_function)(context, function_child_types, i, bind_lambda_context));
	}

	// base table alias
	auto table_alias = StringUtil::Join(column_aliases, ", ");
	if (column_aliases.size() > 1) {
		table_alias = "(" + table_alias + ")";
	}

	// create a lambda binding and push it to the lambda bindings vector
	vector<LambdaBinding> local_bindings;
	if (!lambda_bindings) {
		lambda_bindings = &local_bindings;
	}
	lambda_bindings->emplace_back(std::move(column_types), column_names, std::move(table_alias));

	auto result = BindExpression(expr.Right(), depth, false);
	// the body refers to the parameters of the enclosing lambdas as captures of this lambda
	auto captures = std::move(lambda_bindings->back().captures);
	lambda_bindings->pop_back();

	// successfully bound a subtree of nested lambdas, set this to nullptr in case other parts of the
	// query also contain lambdas
	if (lambda_bindings->empty()) {
		lambda_bindings = nullptr;
	}

	if (result.HasError()) {
		result.error.Throw();
	}

	auto bound_lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA,
	                                                     std::move(result.expression), column_names.size());
	bound_lambda->SetParameterNames(std::move(column_names));
	bound_lambda->CapturesMutable() = std::move(captures);
	return BindResult(std::move(bound_lambda));
}

//! Returns the index of a capture in the captures of a lambda, which is their size if they do not hold it yet
static idx_t FindLambdaCapture(const vector<unique_ptr<Expression>> &captures, const Expression &capture) {
	idx_t capture_idx = 0;
	for (; capture_idx < captures.size(); capture_idx++) {
		if (Expression::Equals(*captures[capture_idx], capture)) {
			break;
		}
	}
	return capture_idx;
}

void ExpressionBinder::CaptureLambdaColumns(BoundLambdaExpression &bound_lambda_expr,
                                            const optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                            const optional_ptr<BindLambdaContext> bind_lambda_context,
                                            const vector<LogicalType> &function_child_types) {
	// the parameters of the enclosing lambdas were captured while the body was bound. Collect them again together
	// with the columns, so that the captures are in the order in which the body first refers to them
	auto enclosing_captures = std::move(bound_lambda_expr.CapturesMutable());
	bound_lambda_expr.CapturesMutable().clear();
	CaptureLambdaColumns(bound_lambda_expr, enclosing_captures, bound_lambda_expr.LambdaExprMutable(),
	                     bind_lambda_function, bind_lambda_context, function_child_types);
}

void ExpressionBinder::CaptureLambdaColumns(BoundLambdaExpression &bound_lambda_expr,
                                            const vector<unique_ptr<Expression>> &enclosing_captures,
                                            unique_ptr<Expression> &expr,
                                            const optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                            const optional_ptr<BindLambdaContext> bind_lambda_context,
                                            const vector<LogicalType> &function_child_types) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
		throw BinderException("subqueries in lambda expressions are not supported");
	}

	// lambdas are bound depth-first, so an inner lambda has already had its own columns captured by the
	// time we get here - its body refers to its own input chunk, but its captures are evaluated in ours
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
		for (auto &capture : expr->Cast<BoundLambdaExpression>().CapturesMutable()) {
			CaptureLambdaColumns(bound_lambda_expr, enclosing_captures, capture, bind_lambda_function,
			                     bind_lambda_context, function_child_types);
		}
		return;
	}

	// we do not need to replace anything, as these will be constant in the lambda expression
	// when executed by the expression executor
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return;
	}

	auto &captures = bound_lambda_expr.CapturesMutable();
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
		auto &lambda_ref = expr->Cast<BoundLambdaRefExpression>();
		if (lambda_ref.IsParameter()) {
			// a parameter of this lambda: the type that it was bound with can have been refined since
			auto logical_type =
			    (*bind_lambda_function)(context, function_child_types, lambda_ref.Index(), bind_lambda_context);
			expr = make_uniq<BoundLambdaRefExpression>(lambda_ref.GetAlias(), std::move(logical_type),
			                                           LambdaRefKind::PARAMETER, lambda_ref.Index());
		} else {
			// the parameter of an enclosing lambda, that lambda resolves the capture in turn
			auto &capture = *enclosing_captures[lambda_ref.Index()];
			auto capture_idx = FindLambdaCapture(captures, capture);
			if (capture_idx == captures.size()) {
				captures.push_back(capture.Copy());
			}
			expr = make_uniq<BoundLambdaRefExpression>(lambda_ref.GetAlias(), lambda_ref.GetReturnType(),
			                                           LambdaRefKind::CAPTURE, capture_idx);
		}
	} else if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
	           expr->GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			// Search for UNNEST.
			auto &column_binding = expr->Cast<BoundColumnRefExpression>().Binding();
			ThrowIfUnnestInLambda(column_binding);
		}
		// columns and parameters are evaluated outside of the lambda, the body refers to them as captures
		auto alias = expr->GetAlias();
		auto return_type = expr->GetReturnType();
		auto capture_idx = FindLambdaCapture(captures, *expr);
		if (capture_idx == captures.size()) {
			captures.push_back(std::move(expr));
		}
		expr = make_uniq<BoundLambdaRefExpression>(std::move(alias), std::move(return_type), LambdaRefKind::CAPTURE,
		                                           capture_idx);
	} else {
		// recursively enumerate the children of the expression
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
			CaptureLambdaColumns(bound_lambda_expr, enclosing_captures, child, bind_lambda_function,
			                     bind_lambda_context, function_child_types);
		});
	}

	expr->Verify();
}

} // namespace duckdb
