#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"

namespace duckdb {

static void QualifyStoredMacroParameters(ParsedExpression &expr, DummyBinding &binding,
                                         vector<identifier_set_t> &lambda_params) {
	const auto stored_alias = Identifier(string(DummyBinding::DUMMY_NAME) + binding.dummy_name.GetIdentifierName());
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &col_ref = expr.Cast<ColumnRefExpression>();
		if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetColumnName())) {
			return;
		}
		auto &names = col_ref.ColumnNamesMutable();
		// A legacy alias can itself be a macro parameter name; preserve that struct qualifier.
		if (names.size() == 2 && names[0] == stored_alias && !binding.HasMatchingBinding(names[0]) &&
		    binding.HasMatchingBinding(names[1]) && !LambdaExpression::IsLambdaParameter(lambda_params, names[0])) {
			names[0] = binding.GetAlias();
		}
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &function = expr.Cast<FunctionExpression>();
		if (function.IsLambdaFunction()) {
			if (function.FilterMutable()) {
				QualifyStoredMacroParameters(*function.FilterMutable(), binding, lambda_params);
			}
			if (function.OrderByMutable()) {
				for (auto &order : function.OrderByMutable()->orders) {
					QualifyStoredMacroParameters(*order.expression, binding, lambda_params);
				}
			}
			for (auto &child : function.GetArgumentsMutable()) {
				if (child.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
					QualifyStoredMacroParameters(*child.GetExpressionMutable(), binding, lambda_params);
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
					QualifyStoredMacroParameters(*lambda.LeftMutable(), binding, lambda_params);
					QualifyStoredMacroParameters(*lambda.RightMutable(), binding, lambda_params);
					continue;
				}
				if (has_qualified_ref) {
					QualifyStoredMacroParameters(*lambda.LeftMutable(), binding, lambda_params);
					QualifyStoredMacroParameters(*lambda.RightMutable(), binding, lambda_params);
					continue;
				}
				lambda_params.emplace_back();
				for (const auto &ref : refs) {
					lambda_params.back().emplace(ref.get().Cast<ColumnRefExpression>().GetName());
				}
				QualifyStoredMacroParameters(*lambda.RightMutable(), binding, lambda_params);
				lambda_params.pop_back();
			}
			return;
		}
	}
	// Continue through subquery expressions so qualified operands in IN/ANY/ALL are rewritten.
	ParsedExpressionIterator::EnumerateChildren(expr, [&](unique_ptr<ParsedExpression> &child) {
		QualifyStoredMacroParameters(*child, binding, lambda_params);
	});
}

void ExpressionBinder::ReplaceMacroParametersInLambda(FunctionExpression &function,
                                                      vector<identifier_set_t> &lambda_params) {
	for (auto &child : function.GetArgumentsMutable()) {
		if (child.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
			ReplaceMacroParameters(child.GetExpressionMutable(), lambda_params);
			continue;
		}

		// Special-handling for LHS lambda parameters.
		// We do not replace them, and we add them to the lambda_params vector.
		auto &lambda_expr = child.GetExpressionMutable()->Cast<LambdaExpression>();
		string error_message;
		auto column_ref_expressions = lambda_expr.ExtractColumnRefExpressions(error_message);

		if (!error_message.empty()) {
			// Possibly a JSON function, replace both LHS and RHS.
			ReplaceMacroParameters(lambda_expr.LeftMutable(), lambda_params);
			ReplaceMacroParameters(lambda_expr.RightMutable(), lambda_params);
			continue;
		}

		// Push the lambda parameter names of this level.
		lambda_params.emplace_back();
		for (const auto &column_ref_expr : column_ref_expressions) {
			const auto &column_ref = column_ref_expr.get().Cast<ColumnRefExpression>();
			lambda_params.back().emplace(column_ref.GetName());
		}

		// Only replace in the RHS of the expression.
		ReplaceMacroParameters(lambda_expr.RightMutable(), lambda_params);

		lambda_params.pop_back();
	}
}

void ExpressionBinder::ReplaceMacroParameters(unique_ptr<ParsedExpression> &expr,
                                              vector<identifier_set_t> &lambda_params) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		// If the expression is a column reference, we replace it with its argument.
		auto &col_ref = expr->Cast<ColumnRefExpression>();
		if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetColumnName())) {
			return;
		}

		bool bind_macro_parameter = false;
		if (col_ref.IsQualified()) {
			bind_macro_parameter = macro_binding->IsMacroParameter(col_ref);
		} else {
			bind_macro_parameter = macro_binding->HasMatchingBinding(col_ref.GetColumnName());
		}

		if (bind_macro_parameter) {
			D_ASSERT(macro_binding->HasMatchingBinding(col_ref.GetColumnName()));
			expr = macro_binding->ParamToArg(col_ref);
		}
		return;
	}
	case ExpressionClass::FUNCTION: {
		// Special-handling for lambdas, which are inside function expressions.
		auto &function = expr->Cast<FunctionExpression>();
		if (function.IsLambdaFunction()) {
			EntryLookupInfo function_lookup(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName());
			auto entry = GetCatalogEntry(function_lookup, OnEntryNotFound::RETURN_NULL);
			if (!entry || entry->type != CatalogType::AGGREGATE_FUNCTION_ENTRY) {
				return ReplaceMacroParametersInLambda(function, lambda_params);
			}
		}
		break;
	}
	case ExpressionClass::SUBQUERY: {
		auto &sq = (expr->Cast<SubqueryExpression>()).Subquery();
		ReplaceMacroParameters(*sq->node, lambda_params);
		break;
	}
	default:
		break;
	}

	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<ParsedExpression> &child) { ReplaceMacroParameters(child, lambda_params); });
}

void ExpressionBinder::ReplaceMacroParameters(QueryNode &node, vector<identifier_set_t> &lambda_params) {
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](unique_ptr<ParsedExpression> &child) { ReplaceMacroParameters(child, lambda_params); },
	    [](TableRef &) {},
	    [&](QueryNode &child) {
		    for (auto &macro : child.cte_map.macros) {
			    for (auto &function : macro.functions) {
				    // the parameters of the macro shadow the parameters being replaced, like lambda parameters
				    lambda_params.emplace_back();
				    for (auto &param : function->parameters) {
					    lambda_params.back().insert(param->Cast<ColumnRefExpression>().GetColumnName());
				    }
				    for (auto &default_param : function->default_parameters) {
					    lambda_params.back().insert(default_param.first);
				    }
				    if (function->type == MacroType::SCALAR_MACRO) {
					    ReplaceMacroParameters(function->Cast<ScalarMacroFunction>().expression, lambda_params);
				    } else {
					    ReplaceMacroParameters(*function->Cast<TableMacroFunction>().query_node, lambda_params);
				    }
				    lambda_params.pop_back();
			    }
		    }
	    });
}

// Find aggregate expression children
void ExpressionBinder::FindAggregateExprs(ParsedExpression &expr, vector<reference<FunctionExpression>> &exprs) {
	if (expr.GetExpressionType() == ExpressionType::FUNCTION) {
		auto &fn_expr = expr.Cast<FunctionExpression>();

		// Look up the function in the catalog, check to see if it is actually an aggregate function
		EntryLookupInfo fn_entry(CatalogType::AGGREGATE_FUNCTION_ENTRY, fn_expr.GetQualifiedName());
		auto entry = GetCatalogEntry(fn_entry, OnEntryNotFound::RETURN_NULL);

		if (entry && entry->type == CatalogType::AGGREGATE_FUNCTION_ENTRY) {
			exprs.push_back(fn_expr);
			return;
		}
	}

	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](ParsedExpression &child) { FindAggregateExprs(child, exprs); });
}

static bool ApplyWindowToMacroAggregate(unique_ptr<ParsedExpression> &expr, FunctionExpression &agg_fn_expr,
                                        unique_ptr<ParsedExpression> &window) {
	if (expr.get() != &agg_fn_expr) {
		for (auto &child : expr->ChildrenMutable()) {
			if (ApplyWindowToMacroAggregate(child, agg_fn_expr, window)) {
				return true;
			}
		}
		return false;
	}

	// Transfer the macro function attributes
	auto &window_expr = window->Cast<WindowExpression>();
	window_expr.SetQualifiedName(agg_fn_expr.GetQualifiedName());
	window_expr.GetArgumentsMutable() = std::move(agg_fn_expr.GetArgumentsMutable());
	if (!window_expr.Distinct()) {
		window_expr.DistinctMutable() = agg_fn_expr.Distinct();
	}
	if (window_expr.Filter() && agg_fn_expr.Filter()) {
		// Two FILTER clauses: combine
		window_expr.FilterMutable() =
		    make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(window_expr.FilterMutable()),
		                                     std::move(agg_fn_expr.FilterMutable()));
	} else if (agg_fn_expr.Filter()) {
		//	One FILTER from the MACRO
		window_expr.FilterMutable() = std::move(agg_fn_expr.FilterMutable());
	}
	// An explicit ORDER BY in the macro body takes precedence over the caller's.
	if (agg_fn_expr.OrderBy() && !agg_fn_expr.OrderBy()->orders.empty()) {
		window_expr.ArgOrdersMutable() = std::move(agg_fn_expr.OrderByMutable()->orders);
	}

	// Replace the aggregate expression with the new window expression
	expr = std::move(window);
	return true;
}

MacroFunction &ExpressionBinder::UnfoldMacroExpression(const FunctionExpression &function,
                                                       ScalarMacroCatalogEntry &macro_func,
                                                       optional_ptr<const WindowExpression> window, idx_t depth,
                                                       unique_ptr<ParsedExpression> &result) {
	// validate the arguments and separate positional and default arguments
	vector<unique_ptr<ParsedExpression>> positional_arguments;
	InsertionOrderPreservingMap<unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> named_arguments;
	binder.lambda_bindings = lambda_bindings;
	auto bind_result = MacroFunction::BindMacroFunction(binder, macro_func.macros, macro_func.name, function,
	                                                    positional_arguments, named_arguments, depth, this);
	if (!bind_result.error.empty()) {
		if (window) {
			throw BinderException(*window, bind_result.error);
		}
		throw BinderException(function, bind_result.error);
	}
	auto &macro_def = macro_func.macros[bind_result.function_idx.GetIndex()]->Cast<ScalarMacroFunction>();

	auto new_macro_binding =
	    MacroFunction::CreateDummyBinding(macro_def, macro_func.name, positional_arguments, named_arguments);

	auto macro_body = macro_def.expression->Copy();
	vector<identifier_set_t> lambda_params;
	QualifyStoredMacroParameters(*macro_body, *new_macro_binding, lambda_params);
	// Select the aggregate from the original body. Qualification can move its owning slot.
	vector<reference<FunctionExpression>> aggregate_exprs;
	if (window) {
		FindAggregateExprs(*macro_body, aggregate_exprs);
		if (aggregate_exprs.size() != 1) {
			throw BinderException("Window function macro bodies must contain exactly one aggregate function");
		}
	}

	// Substitute before attaching the window so its clauses retain the caller's scope.
	{
		macro_binding = new_macro_binding.get();
		auto dummy_binder = Binder::CreateBinder(context);
		// a method call in the body may name a WITH clause macro
		dummy_binder->InheritScopedMacros(binder);
		dummy_binder->macro_binding = new_macro_binding.get();
		ExpressionBinder::QualifyColumnNames(*dummy_binder, macro_body);
		vector<identifier_set_t> lambda_params;
		ReplaceMacroParameters(macro_body, lambda_params);
	}
	if (!aggregate_exprs.empty()) {
		auto window_copy = window->Copy();
		if (!ApplyWindowToMacroAggregate(macro_body, aggregate_exprs[0], window_copy)) {
			throw InternalException("Window macro aggregate missing after parameter substitution");
		}
	}
	result = std::move(macro_body);
	return macro_def;
}

BindResult ExpressionBinder::BindMacro(const FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
                                       idx_t depth, optional_ptr<const WindowExpression> window) {
	auto stack_checker = StackCheck(function, 3);
	// expanding nested macros can take a long time, allow the query to be interrupted
	context.FastInterruptCheck();

	// unfold the macro expression
	unique_ptr<ParsedExpression> expr;
	auto &member = UnfoldMacroExpression(function, macro_func, window, depth, expr);
	if (function.IsCatalogOwned()) {
		// the body of a macro called from catalog-owned SQL is catalog-owned too
		Binder::MarkCatalogOwned(*expr);
	}

	// bind the unfolded macro
	auto result = BindExpression(*expr, depth);
	if (result.HasError()) {
		return result;
	}
	// enforce a declared RETURNS type by casting the member's result to it
	if (member.return_type.id() != LogicalTypeId::UNKNOWN) {
		result.expression =
		    BoundCastExpression::AddCastToType(context, std::move(result.expression), member.return_type);
	}
	return result;
}

} // namespace duckdb
