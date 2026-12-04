#include "duckdb/parser/expression/subquery_expression.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/positional_reference_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/sql_render_scope.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

namespace duckdb {

SubqueryExpression::SubqueryExpression()
    : ParsedExpression(ExpressionType::SUBQUERY, ExpressionClass::SUBQUERY), subquery_type(SubqueryType::INVALID),
      comparison_type(ExpressionType::INVALID) {
}

static void RemoveOrderQualificationRecursive(unique_ptr<ParsedExpression> &root_expr) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
	    *root_expr, [&](ColumnRefExpression &col_ref) {
		    auto &col_names = col_ref.ColumnNamesMutable();
		    if (col_names.size() > 1) {
			    col_names = vector<Identifier> {col_names.back()};
		    }
	    });
}

unique_ptr<SubqueryExpression> SubqueryExpression::FromArraySubquery(unique_ptr<SelectStatement> query) {
	auto subquery_expr = make_uniq<SubqueryExpression>();
	subquery_expr->SubqueryMutable() = std::move(query);
	// ARRAY expression
	// wrap subquery into
	// "SELECT CASE WHEN ARRAY_AGG(col) IS NULL THEN [] ELSE ARRAY_AGG(col) END FROM (...) tbl"
	auto select_node = make_uniq<SelectNode>();
	unique_ptr<ParsedExpression> array_agg_child;
	optional_ptr<SelectNode> sub_select;
	if (subquery_expr->Subquery()->node->type == QueryNodeType::SELECT_NODE) {
		// easy case - subquery is a SELECT
		sub_select = subquery_expr->Subquery()->node->Cast<SelectNode>();
		if (sub_select->select_list.size() != 1) {
			throw BinderException(*subquery_expr, "Subquery returns %zu columns - expected 1",
			                      sub_select->select_list.size());
		}
		array_agg_child = make_uniq<PositionalReferenceExpression>(1ULL);
	} else {
		// subquery is not a SELECT but a UNION or CTE
		// we can still support this but it is more challenging since we can't push columns for the ORDER BY
		auto columns_star = make_uniq<StarExpression>();
		columns_star->IsColumnsMutable() = true;
		array_agg_child = std::move(columns_star);
	}

	// ARRAY_AGG(COLUMNS(*))
	vector<unique_ptr<ParsedExpression>> children;
	children.push_back(std::move(array_agg_child));
	auto aggr = make_uniq<FunctionExpression>("array_agg", std::move(children));
	// push ORDER BY modifiers into the array_agg
	for (auto &modifier : subquery_expr->SubqueryMutable()->node->modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			aggr->OrderByMutable() = unique_ptr_cast<ResultModifier, OrderModifier>(modifier->Copy());
			break;
		}
	}
	// transform constants (e.g. ORDER BY 1) into positional references (ORDER BY #1)
	idx_t array_idx = 0;
	if (aggr->OrderBy()) {
		for (auto &order : aggr->OrderByMutable()->orders) {
			if (order.expression->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
				auto &constant_expr = order.expression->Cast<ConstantExpression>();
				int64_t order_index;
				if (constant_expr.GetLiteral().TryGetInt64(order_index)) {
					idx_t positional_index = order_index < 0 ? NumericLimits<idx_t>::Maximum() : idx_t(order_index);
					order.expression = make_uniq<PositionalReferenceExpression>(positional_index);
				}
			} else if (sub_select) {
				// if we have a SELECT we can push the ORDER BY clause into the SELECT list and reference it
				auto alias = Identifier("__array_internal_idx_" + std::to_string(++array_idx));
				order.expression->SetAlias(alias);
				sub_select->select_list.push_back(std::move(order.expression));
				order.expression = make_uniq<ColumnRefExpression>(std::move(alias));
			} else {
				// otherwise we remove order qualifications
				RemoveOrderQualificationRecursive(order.expression);
			}
		}
	}
	// ARRAY_AGG(COLUMNS(*)) IS NULL
	auto agg_is_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, aggr->Copy());
	// empty list
	vector<unique_ptr<ParsedExpression>> list_children;
	auto empty_list = make_uniq<FunctionExpression>("list_value", std::move(list_children));
	// CASE
	auto case_expr = make_uniq<CaseExpression>();
	CaseCheck check;
	check.when_expr = std::move(agg_is_null);
	check.then_expr = std::move(empty_list);
	case_expr->CaseChecksMutable().push_back(std::move(check));
	case_expr->ElseMutable() = std::move(aggr);

	select_node->select_list.push_back(std::move(case_expr));

	// FROM (...) tbl
	auto child_subquery = make_uniq<SubqueryRef>(std::move(subquery_expr->SubqueryMutable()));
	select_node->from_table = std::move(child_subquery);

	auto new_subquery = make_uniq<SelectStatement>();
	new_subquery->node = std::move(select_node);
	subquery_expr->SubqueryMutable() = std::move(new_subquery);

	subquery_expr->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
	return subquery_expr;
}

static optional_ptr<const SelectNode> GetGeneratedSelect(const SelectStatement &statement) {
	if (statement.node->type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &select = statement.node->Cast<SelectNode>();
	if (!select.from_table || select.select_list.size() != 1 || !select.select_list[0]->GetAlias().empty() ||
	    select.where_clause || select.having || select.qualify || select.sample ||
	    !select.groups.group_expressions.empty() || !select.groups.grouping_sets.empty() || !select.modifiers.empty() ||
	    !select.cte_map.map.empty() || select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return nullptr;
	}
	return select;
}

static optional_ptr<const ParsedExpression> GetQuantifiedList(const SelectStatement &statement) {
	auto select = GetGeneratedSelect(statement);
	if (!select || !EmptyTableRef::IsQuantifiedComparison(*select->from_table) ||
	    select->select_list[0]->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &function = select->select_list[0]->Cast<FunctionExpression>();
	auto &arguments = function.GetArguments();
	if (function.GetQualifiedName().Path().size() != 1 || function.FunctionName() != "unnest" ||
	    arguments.size() != 1 || arguments[0].HasName() || function.Distinct() || function.Filter() ||
	    function.IsOperator() || function.ExportState() || !function.OrderBy()->orders.empty()) {
		return nullptr;
	}
	return arguments[0].GetExpression();
}

static string TryRenderArraySubquery(const SelectStatement &statement) {
	auto select = GetGeneratedSelect(statement);
	if (!select || select->from_table->type != TableReferenceType::SUBQUERY ||
	    select->select_list[0]->GetExpressionClass() != ExpressionClass::CASE) {
		return {};
	}
	auto &ref = select->from_table->Cast<SubqueryRef>();
	if (!ref.alias.empty() || !ref.column_name_alias.empty() || ref.sample) {
		return {};
	}
	auto original = unique_ptr_cast<SQLStatement, SelectStatement>(ref.subquery->Copy());
	if (original->node->type == QueryNodeType::SELECT_NODE) {
		auto &inner = original->node->Cast<SelectNode>();
		if (inner.select_list.empty()) {
			return {};
		}
		// ARRAY lowering appends ORDER BY expressions to the inner projection.
		inner.select_list.resize(1);
	}
	// Only undo the lowering when it would recreate the complete query, including ordering.
	auto lowered =
	    SubqueryExpression::FromArraySubquery(unique_ptr_cast<SQLStatement, SelectStatement>(original->Copy()));
	if (ref.lateral == SubqueryLateralType::UNRECORDED) {
		// Older storage versions omit LATERAL metadata on the generated FROM item.
		auto &lowered_ref = lowered->Subquery()->node->Cast<SelectNode>().from_table->Cast<SubqueryRef>();
		lowered_ref.lateral = SubqueryLateralType::UNRECORDED;
	}
	if (!statement.Equals(*lowered->Subquery())) {
		return {};
	}
	{
		// Structural equality can ignore projection aliases and NULL sort order.
		SQLRenderScope scope(false);
		if (statement.ToString() != lowered->Subquery()->ToString()) {
			return {};
		}
	}
	return "ARRAY(" + original->ToString() + ")";
}

static string RenderQuantifiedList(const ParsedExpression &expression) {
	if (expression.GetExpressionClass() != ExpressionClass::SUBQUERY) {
		return expression.ToString();
	}
	auto &subquery = expression.Cast<SubqueryExpression>();
	if (subquery.GetSubqueryType() != SubqueryType::SCALAR) {
		return expression.ToString();
	}
	auto array = TryRenderArraySubquery(*subquery.Subquery());
	if (!array.empty()) {
		return array;
	}
	// A bare scalar subquery here would be parsed as the rowset form of ANY.
	return "COALESCE(" + expression.ToString() + ")";
}

string SubqueryExpression::ToString() const {
	switch (subquery_type) {
	case SubqueryType::ANY: {
		auto list = SelectStatement::IsRenderingSQL() ? GetQuantifiedList(*subquery) : nullptr;
		auto rhs = list ? RenderQuantifiedList(*list) : subquery->ToString();
		return "(" + child->ToString() + " " + ExpressionTypeToOperator(comparison_type) + " ANY(" + rhs + "))";
	}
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
