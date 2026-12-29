#include "duckdb/optimizer/rule/not_comparison_simplification.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/common/enums/expression_type.hpp"

namespace duckdb {

NotComparisonSimplificationRule::NotComparisonSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	root = make_uniq<NotExpressionMatcher>();
}

unique_ptr<Expression> NotComparisonSimplificationRule::Apply(LogicalOperator &op,
                                                              vector<reference<Expression>> &bindings,
                                                              bool &changes_made, bool is_root) {
	auto &not_expr = bindings[0].get().Cast<BoundOperatorExpression>();
	D_ASSERT(not_expr.GetExpressionType() == ExpressionType::OPERATOR_NOT);
	D_ASSERT(not_expr.GetChildren().size() == 1);

	auto &child = not_expr.GetChildrenMutable()[0];

	const auto type = child->GetExpressionType();
	if (type == ExpressionType::OPERATOR_IS_NULL || type == ExpressionType::OPERATOR_IS_NOT_NULL) {
		const auto negated_type = type == ExpressionType::OPERATOR_IS_NULL ? ExpressionType::OPERATOR_IS_NOT_NULL
		                                                                   : ExpressionType::OPERATOR_IS_NULL;
		auto &null_check = child->Cast<BoundOperatorExpression>();
		auto &operand = null_check.GetChildrenMutable()[0];
		return make_uniq<BoundOperatorExpression>(negated_type, LogicalType::BOOLEAN, std::move(operand));
	}

	if (op.type == LogicalOperatorType::LOGICAL_FILTER && child->GetExpressionType() == ExpressionType::OPERATOR_NOT) {
		auto &column = child->Cast<BoundOperatorExpression>().GetChildrenMutable()[0];
		if (column->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		    column->GetReturnType() == LogicalType::BOOLEAN) {
			// A Boolean equality lets scans check the column bounds.
			return BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(column),
			                                         make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		}
	}
	if (!BoundComparisonExpression::IsComparison(*child)) {
		return nullptr;
	}

	auto &comparison = child->Cast<BoundFunctionExpression>();
	auto negated_type = NegateComparisonExpression(comparison.GetExpressionType());

	BoundComparisonExpression::SetType(comparison, negated_type);
	changes_made = true;

	return std::move(child);
}

} // namespace duckdb
