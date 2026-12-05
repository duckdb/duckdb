#include "duckdb/parser/expression/subquery_expression.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"

namespace duckdb {

SubqueryExpression::SubqueryExpression()
    : ParsedExpression(ExpressionType::SUBQUERY, ExpressionClass::SUBQUERY), subquery_type(SubqueryType::INVALID),
      comparison_type(ExpressionType::INVALID) {
}

unique_ptr<SubqueryExpression> SubqueryExpression::FromQuantifiedList(ComparisonExpression &comparison,
                                                                      bool preserve_null) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(std::move(comparison.RightMutable()));
	auto unnest = make_uniq<FunctionExpression>("unnest", std::move(args));
	if (preserve_null) {
		unnest->SetExpressionTypeUnsafe(ExpressionType::QUANTIFIED_LIST_UNNEST);
	}
	auto select = make_uniq<SelectNode>();
	select->select_list.push_back(std::move(unnest));
	select->from_table = make_uniq<EmptyTableRef>();
	auto result = make_uniq<SubqueryExpression>();
	result->subquery = make_uniq<SelectStatement>();
	result->subquery->node = std::move(select);
	result->subquery_type = SubqueryType::ANY;
	result->comparison_type = comparison.GetExpressionType();
	result->child = std::move(comparison.LeftMutable());
	return result;
}

string SubqueryExpression::ToString() const {
	switch (subquery_type) {
	case SubqueryType::ANY:
		return "(" + child->ToString() + " " + ExpressionTypeToOperator(comparison_type) + " ANY(" +
		       subquery->ToString() + "))";
	case SubqueryType::EXISTS:
		return "EXISTS(" + subquery->ToString() + ")";
	case SubqueryType::NOT_EXISTS:
		return "NOT EXISTS(" + subquery->ToString() + ")";
	case SubqueryType::SCALAR:
		return "(" + subquery->ToString() + ")";
	default:
		throw InternalException("Unrecognized type for subquery");
	}
}

} // namespace duckdb
