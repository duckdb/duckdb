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
	try {
		for (idx_t i = 0; i < column_names.size(); i++) {
			column_types.push_back((*bind_lambda_function)(context, function_child_types, i, bind_lambda_context));
		}
	} catch (const BinderException &ex) {
		// An arrow can still bind as JSON when the callback rejects the input type.
		if (expr.GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD) {
			throw;
		}
		return BindResult(ErrorData(ex));
	}

	// base table alias
	auto table_alias = StringUtil::Join(column_aliases, ", ");
	if (column_aliases.size() > 1) {
		table_alias = "(" + table_alias + ")";
	}

	// create a lambda binding and push it to the lambda bindings vector
	vector<DummyBinding> local_bindings;
	if (!lambda_bindings) {
		lambda_bindings = &local_bindings;
	}
	lambda_bindings->emplace_back(std::move(column_types), column_names, std::move(table_alias));

	auto result = BindExpression(expr.Right(), depth, false);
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
	return BindResult(std::move(bound_lambda));
}

void ExpressionBinder::TransformCapturedLambdaColumn(unique_ptr<Expression> &original,
                                                     unique_ptr<Expression> &replacement,
                                                     BoundLambdaExpression &bound_lambda_expr,
                                                     const optional_ptr<bind_lambda_function_t> bind_lambda_function,
                                                     const optional_ptr<BindLambdaContext> bind_lambda_context,
                                                     const vector<LogicalType> &function_child_types) {
	if (original->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
		auto &bound_lambda_ref = original->Cast<BoundLambdaRefExpression>();
		// the parameters of the enclosing lambdas are still in the lambda bindings, those of this lambda are not
		const bool is_own_parameter = !lambda_bindings || bound_lambda_ref.LambdaIndex() == lambda_bindings->size();
		if (is_own_parameter) {
			auto logical_type = (*bind_lambda_function)(context, function_child_types,
			                                            bound_lambda_ref.Binding().column_index, bind_lambda_context);
			auto index = bound_lambda_expr.ParameterCount() - bound_lambda_ref.Binding().column_index - 1;
			replacement =
			    make_uniq<BoundReferenceExpression>(bound_lambda_ref.GetAlias(), std::move(logical_type), index);
			return;
		}
		// the parameter of an enclosing lambda is captured like a column, that lambda resolves it in turn
	}

	// the captures follow the parameters in the input chunk of the lambda expression
	auto &captures = bound_lambda_expr.CapturesMutable();
	idx_t capture_idx = 0;
	for (; capture_idx < captures.size(); capture_idx++) {
		if (Expression::Equals(*captures[capture_idx], *original)) {
			break;
		}
	}
	replacement = make_uniq<BoundReferenceExpression>(original->GetAlias(), original->GetReturnType(),
	                                                  bound_lambda_expr.ParameterCount() + capture_idx);
	if (capture_idx == captures.size()) {
		captures.push_back(std::move(original));
	}
}

void ExpressionBinder::CaptureLambdaColumns(BoundLambdaExpression &bound_lambda_expr, unique_ptr<Expression> &expr,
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
			CaptureLambdaColumns(bound_lambda_expr, capture, bind_lambda_function, bind_lambda_context,
			                     function_child_types);
		}
		return;
	}

	// we do not need to replace anything, as these will be constant in the lambda expression
	// when executed by the expression executor
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return;
	}

	// these expression classes do not have children, transform them
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
	    expr->GetExpressionClass() == ExpressionClass::BOUND_PARAMETER ||
	    expr->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA_REF) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			// Search for UNNEST.
			auto &column_binding = expr->Cast<BoundColumnRefExpression>().Binding();
			ThrowIfUnnestInLambda(column_binding);
		}

		// move the expr because we are going to replace it
		auto original = std::move(expr);
		unique_ptr<Expression> replacement;

		TransformCapturedLambdaColumn(original, replacement, bound_lambda_expr, bind_lambda_function,
		                              bind_lambda_context, function_child_types);

		// replace the expression
		expr = std::move(replacement);

	} else {
		// recursively enumerate the children of the expression
		ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
			CaptureLambdaColumns(bound_lambda_expr, child, bind_lambda_function, bind_lambda_context,
			                     function_child_types);
		});
	}

	expr->Verify();
}

} // namespace duckdb
