#include "duckdb/planner/binder.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {

using expression_list_t = vector<unique_ptr<ParsedExpression>>;

struct UnpackedStarDependency {
	idx_t position;
	unique_ptr<ParsedExpression> &replacement;
	bool used = false;
};

struct UnpackedStarExpansion {
	expression_list_t &columns;
	StarExpression &star;
	optional_ptr<duckdb_re2::RE2> regex;
	optional_ptr<UnpackedStarDependency> dependency;
	bool has_unknown_column_count;
};

static void AddChild(unique_ptr<ParsedExpression> &child, expression_list_t &new_children,
                     const UnpackedStarExpansion &expansion) {
	if (!StarExpression::IsColumnsUnpacked(*child)) {
		// Just add the child directly
		new_children.push_back(std::move(child));
		return;
	}
	auto &unpack = child->Cast<OperatorExpression>();
	D_ASSERT(unpack.GetExpressionType() == ExpressionType::OPERATOR_UNPACK);
	D_ASSERT(unpack.GetChildren().size() == 1);
	auto &unpack_child = unpack.GetChildrenMutable()[0];

	// Replace the child with the replacement expression(s)
	auto dependency = expansion.dependency;
	for (idx_t i = 0; i < expansion.columns.size(); i++) {
		auto use_dependency = dependency && i == dependency->position;
		auto &replacement = use_dependency ? dependency->replacement : expansion.columns[i];
		if (use_dependency) {
			dependency->used = true;
		}
		auto new_expr = unpack_child->Copy();
		Binder::ReplaceStarExpression(new_expr, replacement);
		if (StarExpression::IsColumns(expansion.star)) {
			auto expr = Binder::GetResolvedColumnExpression(*replacement);
			if (expr) {
				auto &colref = expr->Cast<ColumnRefExpression>();
				if (!new_expr->HasAlias()) {
					new_expr->SetAlias(colref.GetColumnName());
				} else {
					new_expr->SetAlias(Identifier(
					    Binder::ReplaceColumnsAlias(new_expr->GetAlias().GetIdentifierName(),
					                                colref.GetColumnName().GetIdentifierName(), expansion.regex)));
				}
			}
		}
		new_children.push_back(std::move(new_expr));
	}
}

static bool CanAssignUnpackedArgument(Binder &binder, const FunctionExpression &function, idx_t column_count) {
	idx_t argument_count = 0;
	bool has_unpack = false;
	for (auto &argument : function.GetArguments()) {
		if (StarExpression::IsColumnsUnpacked(argument.GetExpression())) {
			argument_count += column_count;
			has_unpack = true;
		} else {
			argument_count++;
		}
	}
	if (!has_unpack) {
		return true;
	}
	EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName(),
	                       QueryErrorContext(function.GetQueryLocation()));
	auto entry = binder.GetCatalogEntry(lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry || entry->type != CatalogType::MACRO_ENTRY) {
		return true;
	}
	// More input columns could change the receiving parameter or select a different overload.
	auto &macros = entry->Cast<ScalarMacroCatalogEntry>().macros;
	return std::none_of(macros.begin(), macros.end(), [&](const unique_ptr<MacroFunction> &macro) {
		return macro->parameters.size() > argument_count;
	});
}

static void ReplaceInFunction(Binder &binder, unique_ptr<ParsedExpression> &expr,
                              const UnpackedStarExpansion &expansion) {
	auto &function_expr = expr->Cast<FunctionExpression>();
	auto arguments = expansion;
	if (arguments.dependency && arguments.has_unknown_column_count &&
	    !CanAssignUnpackedArgument(binder, function_expr, expansion.columns.size())) {
		arguments.dependency = nullptr;
	}

	// Replace children
	expression_list_t new_children;
	const auto may_have_unknown_argument_count =
	    expansion.has_unknown_column_count && function_expr.FunctionName() == "row";
	for (auto &child : function_expr.GetArgumentsMutable()) {
		auto &argument = child.GetExpressionMutable();
		if (may_have_unknown_argument_count && StarExpression::IsColumnsUnpacked(*argument)) {
			function_expr.SetUnknownArgumentCount();
		}
		AddChild(argument, new_children, arguments);
	}

	function_expr.GetArgumentsMutable().clear();
	function_expr.GetArgumentsMutable().reserve(new_children.size());
	for (auto &child : new_children) {
		function_expr.GetArgumentsMutable().emplace_back(std::move(child));
	}

	// Replace ORDER_BY
	if (function_expr.OrderBy()) {
		expression_list_t new_orders;
		for (auto &order : function_expr.OrderByMutable()->orders) {
			AddChild(order.expression, new_orders, expansion);
		}
		if (new_orders.size() != function_expr.OrderBy()->orders.size()) {
			throw NotImplementedException("*COLUMNS(...) is not supported in the order expression");
		}
		for (idx_t i = 0; i < new_orders.size(); i++) {
			auto &new_order = new_orders[i];
			function_expr.OrderByMutable()->orders[i].expression = std::move(new_order);
		}
	}
}

static void ReplaceInOperator(unique_ptr<ParsedExpression> &expr, const UnpackedStarExpansion &expansion) {
	auto &operator_expr = expr->Cast<OperatorExpression>();

	vector<ExpressionType> allowed_types({
	    ExpressionType::OPERATOR_COALESCE,
	    ExpressionType::COMPARE_IN,
	    ExpressionType::COMPARE_NOT_IN,
	});
	bool allowed = false;
	for (idx_t i = 0; i < allowed_types.size() && !allowed; i++) {
		auto &type = allowed_types[i];
		if (operator_expr.GetExpressionType() == type) {
			allowed = true;
		}
	}
	if (!allowed) {
		throw BinderException("*COLUMNS() can not be used together with the '%s' operator",
		                      EnumUtil::ToString(operator_expr.GetExpressionType()));
	}

	// Replace children
	expression_list_t new_children;
	for (auto &child : operator_expr.GetChildrenMutable()) {
		if (expansion.columns.empty() && StarExpression::IsColumnsUnpacked(*child)) {
			throw BinderException("*COLUMNS() expanded to zero columns, which is not supported in this place");
		}
		AddChild(child, new_children, expansion);
	}
	operator_expr.GetChildrenMutable() = std::move(new_children);
}

static void ExpandUnpackedStar(Binder &binder, unique_ptr<ParsedExpression> &expr,
                               const UnpackedStarExpansion &expansion) {
	D_ASSERT(expr);
	auto expression_class = expr->GetExpressionClass();
	// Replace *COLUMNS(...) in the supported places
	switch (expression_class) {
	case ExpressionClass::FUNCTION: {
		ReplaceInFunction(binder, expr, expansion);
		break;
	}
	case ExpressionClass::OPERATOR: {
		if (StarExpression::IsColumnsUnpacked(*expr)) {
			throw BinderException("*COLUMNS() can not be used in this place");
		}
		ReplaceInOperator(expr, expansion);
		break;
	}
	default: {
		break;
	}
	}

	// Visit the children of this expression, collecting the unpacked expressions
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<ParsedExpression> &child_expr) { ExpandUnpackedStar(binder, child_expr, expansion); });
}

void Binder::ReplaceUnpackedStarExpression(unique_ptr<ParsedExpression> &expr, expression_list_t &star_list,
                                           StarExpression &star, optional_ptr<duckdb_re2::RE2> regex,
                                           bool has_unknown_column_count) {
	ExpandUnpackedStar(*this, expr, {star_list, star, regex, nullptr, has_unknown_column_count});
}

unique_ptr<ParsedExpression> Binder::CreateUnpackedStarDependency(const ParsedExpression &expr,
                                                                  expression_list_t &columns, StarExpression &star,
                                                                  idx_t position,
                                                                  unique_ptr<ParsedExpression> &replacement,
                                                                  bool has_unknown_column_count) {
	auto copy = expr.Copy();
	UnpackedStarDependency dependency {position, replacement};
	ExpandUnpackedStar(*this, copy, {columns, star, nullptr, &dependency, has_unknown_column_count});
	return dependency.used ? std::move(copy) : nullptr;
}

} // namespace duckdb
