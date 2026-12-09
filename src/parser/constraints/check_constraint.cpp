#include "duckdb/parser/constraints/check_constraint.hpp"

#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

CheckConstraint::CheckConstraint(unique_ptr<ParsedExpression> expression)
    : Constraint(ConstraintType::CHECK), expression(std::move(expression)) {
}

string CheckConstraint::ToString() const {
	return "CHECK(" + expression->ToString() + ")";
}

unique_ptr<Constraint> CheckConstraint::Copy() const {
	return make_uniq<CheckConstraint>(expression->Copy());
}

static bool IsKeywordLambda(const ParsedExpression &expr) {
	// The arrow form is also the JSON operator, whose operands are read
	return expr.GetExpressionClass() == ExpressionClass::LAMBDA &&
	       expr.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD;
}

//! The first name of a column reference, or the second when the first is the table, while the rest are struct fields
static void ExtractReferencedColumns(const Identifier &table_name, const ParsedExpression &expr,
                                     vector<Identifier> &result) {
	if (IsKeywordLambda(expr)) {
		// The CHECK binder refuses columns in lambdas, so a lambda only names its own parameters
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
		result.push_back(names[names.size() > 1 && names[0] == table_name ? 1 : 0]);
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { ExtractReferencedColumns(table_name, child, result); });
}

vector<Identifier> CheckConstraint::GetReferencedColumns(const Identifier &table_name) const {
	vector<Identifier> result;
	ExtractReferencedColumns(table_name, *expression, result);
	return result;
}

static bool ContainsLambda(const ParsedExpression &expr) {
	if (IsKeywordLambda(expr)) {
		return true;
	}
	bool result = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { result = result || ContainsLambda(child); });
	return result;
}

bool CheckConstraint::HasLambda() const {
	return ContainsLambda(*expression);
}

} // namespace duckdb
