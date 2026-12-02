#include "duckdb/parser/expression/subquery_expression.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"

namespace duckdb {

SubqueryExpression::SubqueryExpression()
    : ParsedExpression(ExpressionType::SUBQUERY, ExpressionClass::SUBQUERY), subquery_type(SubqueryType::INVALID),
      comparison_type(ExpressionType::INVALID) {
}

static string QuantifiedRhsToString(const SelectStatement &subquery) {
	if (subquery.node->type == QueryNodeType::SELECT_NODE) {
		auto &select = subquery.node->Cast<SelectNode>();
		if (select.from_table && EmptyTableRef::IsQuantifiedComparison(*select.from_table) &&
		    select.select_list.size() == 1 &&
		    select.select_list[0]->GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &function = select.select_list[0]->Cast<FunctionExpression>();
			if (function.FunctionName() == "unnest" && function.GetArguments().size() == 1) {
				auto &rhs = function.GetArguments()[0].GetExpression();
				if (rhs.GetExpressionClass() == ExpressionClass::SUBQUERY) {
					// Keep a scalar subquery in expression position when reparsing.
					return "COALESCE(" + rhs.ToString() + ")";
				}
				return rhs.ToString();
			}
		}
	}
	return subquery.ToString();
}

string SubqueryExpression::ToString() const {
	switch (subquery_type) {
	case SubqueryType::ANY:
		return "(" + child->ToString() + " " + ExpressionTypeToOperator(comparison_type) + " ANY(" +
		       QuantifiedRhsToString(*subquery) + "))";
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
