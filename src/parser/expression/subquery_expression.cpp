#include "duckdb/parser/expression/subquery_expression.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/quantified_list_json.hpp"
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

static unique_ptr<ParsedExpression> RestoreQuantifiedList(SubqueryExpression &subquery) {
	if (subquery.GetSubqueryType() != SubqueryType::ANY || !subquery.GetChild() || !subquery.Subquery()) {
		return nullptr;
	}
	auto &statement = *subquery.Subquery();
	if (!statement.named_param_map.empty() || !statement.node || statement.node->type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	// Only the unmodified SELECT unnest(rhs) created by FromQuantifiedList represents list syntax.
	auto &select = statement.node->Cast<SelectNode>();
	if (select.select_list.size() != 1 || select.select_list[0]->GetExpressionClass() != ExpressionClass::FUNCTION ||
	    !select.modifiers.empty() || !select.cte_map.map.empty() || select.where_clause || select.having ||
	    select.qualify || select.sample || !select.groups.group_expressions.empty() ||
	    !select.groups.grouping_sets.empty() || select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return nullptr;
	}
	auto &from = select.from_table;
	if (!from || from->type != TableReferenceType::EMPTY_FROM || !from->alias.empty() || from->sample ||
	    from->query_location != QueryLocation::Invalid()) {
		return nullptr;
	}
	auto &fn = select.select_list[0]->Cast<FunctionExpression>();
	auto &args = fn.GetArgumentsMutable();
	if (fn.GetQualifiedName().Path().size() != 1 || fn.FunctionName().GetIdentifierName() != "unnest" ||
	    !fn.GetAlias().empty() || fn.GetQueryLocation() != QueryLocation::Invalid() || fn.IsOperator() ||
	    fn.Distinct() || fn.ExportState() || fn.IsLegacyFunctionCall() || fn.Filter() || !fn.OrderBy() ||
	    !fn.OrderBy()->orders.empty() || args.size() != 1 || args[0].HasName()) {
		return nullptr;
	}
	auto comparison = make_uniq<ComparisonExpression>(
	    subquery.GetComparisonType(), std::move(subquery.GetChildMutable()), std::move(args[0].GetExpressionMutable()));
	comparison->VerifyDeserialized();
	return make_uniq<OperatorExpression>(ExpressionType::LIST_QUANTIFIER, std::move(comparison));
}

void SubqueryExpression::Serialize(Serializer &serializer) const {
	ParsedExpression::Serialize(serializer);
	serializer.WriteProperty<SubqueryType>(200, "subquery_type", subquery_type);
	serializer.WritePropertyWithDefault<unique_ptr<SelectStatement>>(201, "subquery", subquery);
	serializer.WritePropertyWithDefault<unique_ptr<ParsedExpression>>(202, "child", child);
	serializer.WriteProperty<ExpressionType>(203, "comparison_type", comparison_type);
	if (serialize_list_syntax && QuantifiedListJson::Enabled(serializer.GetSerializationData())) {
		serializer.WriteProperty<bool>(204, "list_syntax_v1", true);
	}
}

unique_ptr<ParsedExpression> SubqueryExpression::Deserialize(Deserializer &deserializer) {
	auto result = make_uniq<SubqueryExpression>();
	deserializer.ReadProperty<SubqueryType>(200, "subquery_type", result->subquery_type);
	deserializer.ReadPropertyWithDefault<unique_ptr<SelectStatement>>(201, "subquery", result->subquery);
	deserializer.ReadPropertyWithDefault<unique_ptr<ParsedExpression>>(202, "child", result->child);
	deserializer.ReadProperty<ExpressionType>(203, "comparison_type", result->comparison_type);
	if (QuantifiedListJson::Enabled(deserializer.GetSerializationData()) &&
	    deserializer.Get<ExpressionType>() == ExpressionType::SUBQUERY &&
	    deserializer.ReadPropertyWithDefault<bool>(204, "list_syntax_v1")) {
		if (auto list = RestoreQuantifiedList(*result)) {
			return list;
		}
	}
	return std::move(result);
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
