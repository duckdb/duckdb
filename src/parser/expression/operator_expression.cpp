#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"

#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"

namespace duckdb {

OperatorExpression::OperatorExpression() : ParsedExpression(ExpressionType::INVALID, ExpressionClass::OPERATOR) {
}

OperatorExpression::OperatorExpression(ExpressionType type, unique_ptr<ParsedExpression> left,
                                       unique_ptr<ParsedExpression> right)
    : ParsedExpression(type, ExpressionClass::OPERATOR) {
	if (left) {
		children.push_back(std::move(left));
	}
	if (right) {
		children.push_back(std::move(right));
	}
}

OperatorExpression::OperatorExpression(ExpressionType type, vector<unique_ptr<ParsedExpression>> children)
    : ParsedExpression(type, ExpressionClass::OPERATOR), children(std::move(children)) {
}

const ComparisonExpression &OperatorExpression::GetQuantifiedComparison() const {
	D_ASSERT(type == ExpressionType::LIST_QUANTIFIER && children.size() == 1);
	return children[0]->Cast<ComparisonExpression>();
}

ComparisonExpression &OperatorExpression::GetQuantifiedComparisonMutable() {
	D_ASSERT(type == ExpressionType::LIST_QUANTIFIER && children.size() == 1);
	return children[0]->Cast<ComparisonExpression>();
}

string OperatorExpression::ToString() const {
	if (type == ExpressionType::LIST_QUANTIFIER) {
		auto &comparison = GetQuantifiedComparison();
		auto &rhs = comparison.Right();
		auto sql = rhs.ToString();
		if (rhs.GetExpressionClass() == ExpressionClass::SUBQUERY &&
		    rhs.Cast<SubqueryExpression>().GetSubqueryType() == SubqueryType::SCALAR) {
			// A bare SELECT here would reparse as a quantified subquery.
			sql = "COALESCE(" + sql + ")";
		}
		return StringUtil::Format("(%s %s ANY(%s))", comparison.Left().ToString(),
		                          ExpressionTypeToOperator(comparison.GetExpressionType()), sql);
	}
	return ToString<OperatorExpression, ParsedExpression>(*this);
}

unique_ptr<ParsedExpression> OperatorExpression::EmptySliceBound() {
	return make_uniq<FunctionExpression>("list_value", vector<unique_ptr<ParsedExpression>>());
}

namespace {

//! Storage before v2.0 encodes an omitted slice bound as the constant INTEGER[] []
Value LegacyEmptySliceBoundValue() {
	return Value::LIST(LogicalType::INTEGER, vector<Value>());
}

//! Serializes as the pre-v2.0 ConstantExpression holding the legacy empty slice bound
struct LegacyEmptySliceBound {
	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<ExpressionClass>(100, "class", ExpressionClass::CONSTANT);
		serializer.WriteProperty<ExpressionType>(101, "type", ExpressionType::VALUE_CONSTANT);
		serializer.WriteProperty<Value>(200, "value", LegacyEmptySliceBoundValue());
	}
};

bool IsSliceBound(const OperatorExpression &expr, idx_t child_idx) {
	return expr.GetExpressionType() == ExpressionType::ARRAY_SLICE && (child_idx == 1 || child_idx == 2);
}

bool IsEmptySliceBoundExpression(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<FunctionExpression>();
	return function.FunctionName() == "list_value" && function.GetArguments().empty();
}

unique_ptr<SelectStatement> SelectStatementFromNode(unique_ptr<SelectNode> node) {
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(node);
	return statement;
}

// Save a query older binders can execute: a whole NULL contributes one row, an empty list contributes none.
unique_ptr<SelectStatement> QuantifiedListForOlderStorage(const ParsedExpression &rhs) {
	const Identifier input("quantifier_input"), rows("quantifier_rows"), value("v"), present("__seen");

	// UNNEST a singleton to bind the operand in its original UNNEST scope and produce exactly one value.
	vector<unique_ptr<ParsedExpression>> list_elements;
	list_elements.push_back(rhs.Copy());
	vector<unique_ptr<ParsedExpression>> unnest_arguments;
	unnest_arguments.push_back(
	    make_uniq<FunctionExpression>(QualifiedName("system", "main", "list_value"), std::move(list_elements)));
	auto input_node = make_uniq<SelectNode>();
	input_node->select_list.push_back(make_uniq<FunctionExpression>("unnest", std::move(unnest_arguments)));
	input_node->from_table = make_uniq<EmptyTableRef>();
	auto input_table = make_uniq<SubqueryRef>(SelectStatementFromNode(std::move(input_node)), input);
	input_table->column_name_alias.push_back(value);

	// The marker also distinguishes a real NULL element from the padding row of the outer join.
	auto rows_node = make_uniq<SelectNode>();
	auto marker = ConstantExpression::Boolean(true);
	marker->SetAlias(present);
	rows_node->select_list.push_back(std::move(marker));
	vector<unique_ptr<ParsedExpression>> arguments;
	arguments.push_back(make_uniq<ColumnRefExpression>(value, input));
	rows_node->select_list.push_back(make_uniq<FunctionExpression>("unnest", std::move(arguments)));
	rows_node->from_table = make_uniq<EmptyTableRef>();
	auto rows_table = make_uniq<SubqueryRef>(SelectStatementFromNode(std::move(rows_node)), rows);
	rows_table->lateral = SubqueryLateralType::EXPLICIT;

	auto join = make_uniq<JoinRef>();
	join->type = JoinType::LEFT;
	join->left = std::move(input_table);
	join->right = std::move(rows_table);
	join->condition = ConstantExpression::Boolean(true);

	auto result = make_uniq<SelectNode>();
	result->from_table = std::move(join);
	auto star = make_uniq<StarExpression>(rows);
	star->ExcludeListMutable().insert(QualifiedColumnName(present));
	result->select_list.push_back(std::move(star));
	auto is_null =
	    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, make_uniq<ColumnRefExpression>(value, input));
	result->where_clause = make_uniq<ConjunctionExpression>(
	    ExpressionType::CONJUNCTION_OR, make_uniq<ColumnRefExpression>(present, rows), std::move(is_null));
	return SelectStatementFromNode(std::move(result));
}

} // namespace

void OperatorExpression::Serialize(Serializer &serializer) const {
	if (GetExpressionType() == ExpressionType::LIST_QUANTIFIER &&
	    !serializer.GetOptions().storage_compatibility.CanPersistListQuantifier()) {
		auto &comparison = GetQuantifiedComparison();
		SubqueryExpression legacy;
		legacy.GetSubqueryTypeMutable() = SubqueryType::ANY;
		legacy.GetComparisonTypeMutable() = comparison.GetExpressionType();
		legacy.GetChildMutable() = comparison.Left().Copy();
		legacy.SubqueryMutable() = QuantifiedListForOlderStorage(comparison.Right());
		legacy.SetAlias(GetAlias());
		legacy.SetQueryLocation(GetQueryLocation());
		legacy.Serialize(serializer);
		return;
	}
	ParsedExpression::Serialize(serializer);
	if (serializer.ShouldSerialize(StorageVersion::V2_0_0) || GetExpressionType() != ExpressionType::ARRAY_SLICE) {
		serializer.WritePropertyWithDefault<vector<unique_ptr<ParsedExpression>>>(200, "children", children);
		return;
	}
	LegacyEmptySliceBound legacy_bound;
	serializer.WriteList(200, "children", children.size(), [&](Serializer::List &list, idx_t i) {
		if (IsSliceBound(*this, i) && IsEmptySliceBoundExpression(*children[i])) {
			list.WriteElement(optional_ptr<const LegacyEmptySliceBound>(legacy_bound));
		} else {
			list.WriteElement(children[i]);
		}
	});
}

unique_ptr<ParsedExpression> OperatorExpression::Deserialize(Deserializer &deserializer) {
	auto result = duckdb::unique_ptr<OperatorExpression>(new OperatorExpression(deserializer.Get<ExpressionType>()));
	deserializer.ReadPropertyWithDefault<vector<unique_ptr<ParsedExpression>>>(200, "children", result->children);
	if (result->GetExpressionType() == ExpressionType::ARRAY_SLICE) {
		auto legacy_bound = ConstantExpression::FromValue(LegacyEmptySliceBoundValue());
		for (idx_t i = 0; i < result->children.size(); i++) {
			if (IsSliceBound(*result, i) && result->children[i]->Equals(*legacy_bound)) {
				result->children[i] = EmptySliceBound();
			}
		}
	}
	return std::move(result);
}

} // namespace duckdb
