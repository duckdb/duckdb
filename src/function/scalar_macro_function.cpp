//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//

#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/planner/table_binding.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"

#include "duckdb/function/macro_function.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

ScalarMacroFunction::ScalarMacroFunction(unique_ptr<ParsedExpression> expression)
    : MacroFunction(MacroType::SCALAR_MACRO), expression(std::move(expression)) {
}

ScalarMacroFunction::ScalarMacroFunction(void) : MacroFunction(MacroType::SCALAR_MACRO) {
}

unique_ptr<MacroFunction> ScalarMacroFunction::Copy() const {
	auto result = make_uniq<ScalarMacroFunction>();
	result->expression = expression->Copy();
	CopyProperties(*result);

	return std::move(result);
}

static bool IsMacroParameter(const vector<unique_ptr<ParsedExpression>> &parameters, const Identifier &name) {
	for (const auto &parameter : parameters) {
		if (parameter->Cast<ColumnRefExpression>().GetColumnName() == name) {
			return true;
		}
	}
	return false;
}

void RemoveQualificationRecursive(unique_ptr<ParsedExpression> &root_expr, const Identifier &macro_name,
                                  const vector<unique_ptr<ParsedExpression>> &parameters,
                                  vector<identifier_set_t> &lambda_params) {
	const auto stored_alias = Identifier(string(DummyBinding::DUMMY_NAME) + macro_name.GetIdentifierName());
	if (root_expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &col_ref = root_expr->Cast<ColumnRefExpression>();
		auto &col_names = col_ref.ColumnNamesMutable();
		if (!LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetColumnName()) &&
		    (col_names.size() != 2 || !LambdaExpression::IsLambdaParameter(lambda_params, col_names[0])) &&
		    col_names.size() == 2 && col_names[0] == stored_alias && !IsMacroParameter(parameters, col_names[0]) &&
		    IsMacroParameter(parameters, col_ref.GetColumnName())) {
			col_names.erase(col_names.begin());
		}
		return;
	}
	if (root_expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &function = root_expr->Cast<FunctionExpression>();
		if (function.IsLambdaFunction()) {
			if (function.FilterMutable()) {
				RemoveQualificationRecursive(function.FilterMutable(), macro_name, parameters, lambda_params);
			}
			if (function.OrderByMutable()) {
				for (auto &order : function.OrderByMutable()->orders) {
					RemoveQualificationRecursive(order.expression, macro_name, parameters, lambda_params);
				}
			}
			for (auto &child : function.GetArgumentsMutable()) {
				if (child.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
					RemoveQualificationRecursive(child.GetExpressionMutable(), macro_name, parameters, lambda_params);
					continue;
				}
				auto &lambda = child.GetExpressionMutable()->Cast<LambdaExpression>();
				string error_message;
				auto refs = lambda.ExtractColumnRefExpressions(error_message);
				bool has_qualified_ref = false;
				for (const auto &ref : refs) {
					has_qualified_ref |= ref.get().Cast<ColumnRefExpression>().IsQualified();
				}
				if (!error_message.empty()) {
					RemoveQualificationRecursive(lambda.LeftMutable(), macro_name, parameters, lambda_params);
					RemoveQualificationRecursive(lambda.RightMutable(), macro_name, parameters, lambda_params);
					continue;
				}
				if (has_qualified_ref) {
					RemoveQualificationRecursive(lambda.LeftMutable(), macro_name, parameters, lambda_params);
					RemoveQualificationRecursive(lambda.RightMutable(), macro_name, parameters, lambda_params);
					continue;
				}
				lambda_params.emplace_back();
				for (const auto &ref : refs) {
					lambda_params.back().emplace(ref.get().Cast<ColumnRefExpression>().GetName());
				}
				RemoveQualificationRecursive(lambda.RightMutable(), macro_name, parameters, lambda_params);
				lambda_params.pop_back();
			}
			return;
		}
	}
	// Continue through subquery expressions so qualified operands in IN/ANY/ALL are rewritten.
	ParsedExpressionIterator::EnumerateChildren(*root_expr, [&](unique_ptr<ParsedExpression> &child) {
		RemoveQualificationRecursive(child, macro_name, parameters, lambda_params);
	});
}

string ScalarMacroFunction::ToSQL() const {
	auto expression_copy = expression->Copy();
	return MacroFunction::ToSQL() + StringUtil::Format("(%s)", expression_copy->ToString());
}

string ScalarMacroFunction::ToSQL(const Identifier &macro_name) const {
	// In case of nested macro's we need to fix it a bit
	auto expression_copy = expression->Copy();
	vector<identifier_set_t> lambda_params;
	RemoveQualificationRecursive(expression_copy, macro_name, parameters, lambda_params);
	return MacroFunction::ToSQL() + StringUtil::Format("(%s)", expression_copy->ToString());
}

} // namespace duckdb
