#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/function_language.hpp"
#include "duckdb/function/language_macro_function.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/tableref.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/table_binding.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"

namespace duckdb {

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
			// the table qualifier is the component directly before the column name
			auto &names = col_ref.ColumnNames();
			if (names[names.size() - 2].StartsWith(DummyBinding::DUMMY_NAME)) {
				bind_macro_parameter = true;
			}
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
	// Select the aggregate from the original body. Qualification can move its owning slot.
	vector<reference<FunctionExpression>> aggregate_exprs;
	if (window) {
		FindAggregateExprs(*macro_body, aggregate_exprs);
		if (aggregate_exprs.size() != 1) {
			throw BinderException("Window function macro bodies must contain exactly one aggregate function");
		}
	}

	// Substitute before attaching the window so its clauses retain the caller's scope.
	SubstituteMacroParameters(macro_body, *new_macro_binding);
	if (!aggregate_exprs.empty()) {
		auto window_copy = window->Copy();
		if (!ApplyWindowToMacroAggregate(macro_body, aggregate_exprs[0], window_copy)) {
			throw InternalException("Window macro aggregate missing after parameter substitution");
		}
	}
	result = std::move(macro_body);
	return macro_def;
}

void ExpressionBinder::SubstituteMacroParameters(unique_ptr<ParsedExpression> &expr, DummyBinding &binding) {
	macro_binding = &binding;
	// qualify only the macro parameters with a new empty binder that only knows the macro binding
	auto dummy_binder = Binder::CreateBinder(context);
	// a method call in the body may name a WITH clause macro
	dummy_binder->InheritScopedMacros(binder);
	dummy_binder->macro_binding = &binding;
	ExpressionBinder::QualifyColumnNames(*dummy_binder, expr);

	// now replace the parameters
	vector<identifier_set_t> lambda_params;
	ReplaceMacroParameters(expr, lambda_params);
}

//! Whether a bound argument reads a column of the calling query
static bool ReferencesColumns(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY &&
	    expr.Cast<BoundSubqueryExpression>().IsCorrelated()) {
		return true;
	}
	bool result = false;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { result = result || ReferencesColumns(child); });
	return result;
}

static bool SetCallLocation(unique_ptr<ParsedExpression> &expr, const QueryLocation &location);

//! Point every node of a query node of a generated replacement at the call, the bodies and defaults of the node's WITH
//! clause macros included. Returns whether the node contains a prepared statement parameter
static bool SetCallLocation(QueryNode &node, const QueryLocation &location) {
	bool has_parameter = false;
	auto visit = [&](unique_ptr<ParsedExpression> &child) {
		has_parameter = SetCallLocation(child, location) || has_parameter;
	};
	// the walk covers every expression of the node, its modifiers, its CTEs and their USING KEY targets
	ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
	    node, visit, [&](TableRef &ref) { ref.query_location = location; },
	    [&](QueryNode &child) {
		    for (auto &macro : child.cte_map.macros) {
			    for (auto &function : macro.functions) {
				    for (auto &default_parameter : function->default_parameters) {
					    visit(default_parameter.second);
				    }
				    if (function->type == MacroType::SCALAR_MACRO) {
					    visit(function->Cast<ScalarMacroFunction>().expression);
				    } else if (function->type == MacroType::TABLE_MACRO) {
					    has_parameter = SetCallLocation(*function->Cast<TableMacroFunction>().query_node, location) ||
					                    has_parameter;
				    }
			    }
		    }
	    });
	return has_parameter;
}

//! Point every node of a generated replacement at the call, generated offsets are not offsets into the query. Returns
//! whether the replacement contains a prepared statement parameter
static bool SetCallLocation(unique_ptr<ParsedExpression> &expr, const QueryLocation &location) {
	expr->SetQueryLocation(location);
	bool has_parameter = expr->GetExpressionClass() == ExpressionClass::PARAMETER;
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		has_parameter = SetCallLocation(*expr->Cast<SubqueryExpression>().Subquery()->node, location) || has_parameter;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) {
		has_parameter = SetCallLocation(child, location) || has_parameter;
	});
	return has_parameter;
}

//! Append the language's note to an error raised while binding its replacement
static ErrorData AppendErrorNote(const ErrorData &error, const string &note) {
	switch (error.Type()) {
	case ExceptionType::BINDER:
	case ExceptionType::CONVERSION:
	case ExceptionType::CATALOG:
		break;
	default:
		return error;
	}
	ErrorData result(error.Type(), error.RawMessage() + "\n" + note);
	for (auto &entry : error.ExtraInfo()) {
		result.SetExtraInfo(entry.first, entry.second);
	}
	return result;
}

//! The probe state of one argument of a language member call
struct LanguageArgumentState {
	bool probed = false;
	bool folded = false;
	LanguageCallArgument argument;
	unique_ptr<Expression> bound;
};

void ExpressionBinder::ProbeLanguageArgument(ParsedExpression &parsed, const LogicalType &parameter_type, idx_t depth,
                                             LanguageArgumentState &state) {
	D_ASSERT(!state.probed);
	state.probed = true;
	auto &argument = state.argument;
	// the caller's expression, without the parameter cast selection added
	const bool is_typed = parameter_type.id() != LogicalTypeId::UNKNOWN;
	auto &original = is_typed && parsed.GetExpressionClass() == ExpressionClass::CAST
	                     ? parsed.Cast<CastExpression>().Child()
	                     : parsed;
	argument.sql = original.ToString();
	argument.has_subquery = parsed.HasSubquery();
	argument.has_window = parsed.IsWindow();
	vector<reference<FunctionExpression>> aggregates;
	FindAggregateExprs(parsed, aggregates);
	argument.has_aggregate = !aggregates.empty();
	argument.type = parameter_type;
	if (argument.has_aggregate || argument.has_window) {
		// binding them in the caller's binder would register them even when the replacement drops the argument
		return;
	}
	// bind a copy on its own, like macro overload selection, continuing this binder's expression depth
	ExpressionBinder probe_binder(binder, context);
	probe_binder.ContinueStackDepth(*this);
	probe_binder.lambda_bindings = binder.lambda_bindings;
	auto saved_correlated_columns = binder.correlated_columns;
	try {
		auto bind_result = probe_binder.BindExpression(parsed, depth);
		if (bind_result.HasError()) {
			argument.bind_error = bind_result.error.RawMessage();
		} else {
			state.bound = std::move(bind_result.expression);
		}
	} catch (...) {
		// a thrown error has no rollback contract: the bind may have changed binder state this probe cannot undo,
		// for example by binding a CTE the argument references. Only a soft BindResult error is recoverable
		binder.correlated_columns = std::move(saved_correlated_columns);
		throw;
	}
	binder.correlated_columns = std::move(saved_correlated_columns);
	if (!state.bound) {
		return;
	}
	if (state.bound->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		// an unresolved prepared statement parameter: re-bind once its type is known
		throw ParameterNotResolvedException();
	}
	argument.type = state.bound->GetReturnType();
	argument.references_columns = ReferencesColumns(*state.bound);
	argument.is_volatile = state.bound->IsVolatile();
}

//! Fold a probed argument, once it is read
static void FoldLanguageArgument(ClientContext &context, LanguageArgumentState &state) {
	if (state.folded) {
		return;
	}
	state.folded = true;
	if (!state.bound || !state.bound->IsFoldable()) {
		return;
	}
	Value value;
	if (ExpressionExecutor::TryEvaluateScalar(context, *state.bound, value)) {
		state.argument.is_constant = true;
		state.argument.value = std::move(value);
	}
}

//! The selected overload, when it takes every argument whose type is still unknown as ANY
static bool AcceptsUnknownArguments(const FunctionBindResult &selection, const vector<LogicalType> &call_types) {
	if (!selection) {
		return false;
	}
	auto &binding = selection.GetBinding();
	for (idx_t i = 0; i < call_types.size(); i++) {
		if (call_types[i].id() != LogicalTypeId::UNKNOWN) {
			continue;
		}
		auto &parameter_type = binding.parameter_types[binding.argument_to_parameters[i]];
		if (parameter_type.id() != LogicalTypeId::ANY) {
			return false;
		}
	}
	return true;
}

MacroFunction &ExpressionBinder::UnfoldLanguageMacro(const FunctionExpression &function,
                                                     ScalarMacroCatalogEntry &macro_func,
                                                     optional_ptr<const WindowExpression> window, idx_t depth,
                                                     unique_ptr<ParsedExpression> &result, string &error_note) {
	// validate the arguments, separate positional and named arguments, and select the member to call
	identifier_set_t named_by_call;
	for (auto &argument : function.GetArguments()) {
		if (argument.HasName()) {
			named_by_call.insert(argument.GetName());
		}
	}
	vector<unique_ptr<ParsedExpression>> positional_arguments;
	InsertionOrderPreservingMap<unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> named_arguments;
	binder.lambda_bindings = lambda_bindings;
	auto macro_result = MacroFunction::BindMacroFunction(binder, macro_func.macros, macro_func.name, function,
	                                                     positional_arguments, named_arguments, depth, this);
	if (!macro_result.error.empty()) {
		if (window) {
			throw BinderException(*window, macro_result.error);
		}
		throw BinderException(function, macro_result.error);
	}
	const auto member_index = macro_result.function_idx.GetIndex();
	auto &member = *macro_func.macros[member_index];
	auto &language_member = member.Cast<LanguageMacroFunction>();
	if (window) {
		throw BinderException(*window, "Function %s is a %s function and cannot be used as a window function",
		                      macro_func.name, language_member.language);
	}

	// flatten the arguments into parameter declaration order, defaults were already filled in
	const auto parameter_count = language_member.parameters.size();
	auto arguments = std::move(positional_arguments);
	vector<Identifier> parameter_names;
	vector<bool> is_default(parameter_count, false);
	for (idx_t i = 0; i < parameter_count; i++) {
		auto &param_name = language_member.parameters[i]->Cast<ColumnRefExpression>().GetColumnName();
		parameter_names.push_back(param_name);
		if (i < arguments.size()) {
			continue;
		}
		auto named_it = named_arguments.find(param_name);
		D_ASSERT(named_it != named_arguments.end());
		arguments.push_back(std::move(named_it->second));
		is_default[i] = named_by_call.find(param_name) == named_by_call.end();
	}
	auto parameter_types = language_member.types;
	parameter_types.resize(parameter_count, LogicalType::UNKNOWN);

	auto language_entry = TryGetLanguageFunction(context, language_member.language);
	if (!language_entry) {
		throw MissingExtensionException(
		    "Function %s is written in language \"%s\", but no function implementing language \"%s\" is loaded. "
		    "Load the extension that registers the scalar function \"%s\"",
		    macro_func.name, language_member.language, language_member.language, language_member.language);
	}

	// select the overload of the language function as if the call were L('<source>', arguments...). An untyped argument
	// is bound for its type only when an overload's parameter for it is not ANY
	vector<LanguageArgumentState> argument_states(parameter_count);
	for (idx_t i = 0; i < parameter_count; i++) {
		argument_states[i].argument.is_default = is_default[i];
	}
	vector<LogicalType> call_types {LogicalType::VARCHAR};
	for (idx_t i = 0; i < parameter_count; i++) {
		auto is_parameter = arguments[i]->GetExpressionClass() == ExpressionClass::PARAMETER;
		if (parameter_types[i].id() == LogicalTypeId::UNKNOWN && is_parameter) {
			// a bare prepared parameter: an unresolved one defers the call to EXECUTE before the callback runs
			ProbeLanguageArgument(*arguments[i], parameter_types[i], depth, argument_states[i]);
		}
		call_types.push_back(argument_states[i].probed ? argument_states[i].argument.type : parameter_types[i]);
	}
	optional<FunctionBindResult> selection;
	try {
		selection = FunctionBinder::SelectFunction(context, language_entry->functions, call_types);
	} catch (ParameterNotResolvedException &) {
		// tied on the unknown arguments: bind them for their types below
	}
	if (!selection.has_value() || !AcceptsUnknownArguments(*selection, call_types)) {
		for (idx_t i = 0; i < parameter_count; i++) {
			if (call_types[i + 1].id() == LogicalTypeId::UNKNOWN && !argument_states[i].probed) {
				ProbeLanguageArgument(*arguments[i], parameter_types[i], depth, argument_states[i]);
				call_types[i + 1] = argument_states[i].argument.type;
			}
		}
		try {
			selection = FunctionBinder::SelectFunction(context, language_entry->functions, call_types);
		} catch (ParameterNotResolvedException &) {
			// prepared parameters were bound above: what stays unknown has no type before the replacement binds it
			idx_t unknown_idx = 0;
			while (unknown_idx + 2 < call_types.size() && call_types[unknown_idx + 1].id() != LogicalTypeId::UNKNOWN) {
				unknown_idx++;
			}
			throw BinderException(function,
			                      "Function %s: cannot select an overload of language \"%s\": argument %llu has no "
			                      "type before it is bound (an aggregate, a window, a lambda, or an argument that does "
			                      "not bind on its own). Declare the parameter's type to select an overload",
			                      macro_func.name, language_member.language, unknown_idx + 1);
		}
	}
	if (!*selection) {
		ErrorData error = selection->GetError();
		error.Throw(StringUtil::Format("Function %s: ", macro_func.name));
	}
	auto language_function = selection->GetBinding().GetFunction<ScalarFunction>();
	auto read_argument = [&](idx_t argument_idx) -> const LanguageCallArgument & {
		auto &state = argument_states[argument_idx];
		if (!state.probed) {
			ProbeLanguageArgument(*arguments[argument_idx], parameter_types[argument_idx], depth, state);
		}
		FoldLanguageArgument(context, state);
		return state.argument;
	};

	// ask the language for the replacement
	auto function_name = macro_func.ParentSchema().GetQualifiedName(macro_func.name);
	auto search_path = binder.EntryRetriever().GetSearchPath().Get();
	auto function_info = language_function->GetFunctionInfo();
	ScalarFunctionCallReplaceInput input(
	    context, function_info.get(), function_name, member_index, language_member.language, language_member.source,
	    parameter_names, parameter_types, member.return_type, parameter_count, read_argument, search_path);
	if (language_function->HasCallReplaceCallback()) {
		language_function->GetCallReplaceCallback()(input);
	}
	unique_ptr<ParsedExpression> replacement;
	if (input.HasReplacement()) {
		replacement = input.TakeReplacement();
	} else {
		// the direct form: a call of the language function never invokes its callback, so this cannot recurse
		vector<unique_ptr<ParsedExpression>> children;
		children.push_back(ConstantExpression::String(language_member.source));
		// the names the substitution binds the arguments to, also when the callback renamed the parameters
		for (auto &name : input.GetReplacementParameterNames()) {
			children.push_back(make_uniq<ColumnRefExpression>(name));
		}
		replacement = make_uniq<FunctionExpression>(
		    QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(), language_entry->name),
		    std::move(children));
	}
	if (SetCallLocation(replacement, function.GetQueryLocation())) {
		// like a macro body: only the caller's own arguments may carry its parameters
		throw BinderException(
		    function, "The replacement for %s returned by language \"%s\" contains a prepared statement parameter",
		    macro_func.name, language_member.language);
	}

	// substitute the arguments like a macro body, and bind the result in the caller's scope
	DummyBinding binding(parameter_types, input.GetReplacementParameterNames(), macro_func.name.GetIdentifierName());
	binding.arguments = &arguments;
	SubstituteMacroParameters(replacement, binding);
	result = std::move(replacement);
	error_note = input.GetErrorNote();
	return member;
}

// language members bind in their own frame: macro expansion recurses through BindMacro, so its frame stays main's
#if defined(_MSC_VER)
#define DUCKDB_LANGUAGE_MACRO_NOINLINE __declspec(noinline)
#elif defined(__GNUC__)
#define DUCKDB_LANGUAGE_MACRO_NOINLINE __attribute__((noinline))
#else
#define DUCKDB_LANGUAGE_MACRO_NOINLINE
#endif

DUCKDB_LANGUAGE_MACRO_NOINLINE BindResult
ExpressionBinder::BindLanguageMacro(const FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
                                    idx_t depth, optional_ptr<const WindowExpression> window) {
	string error_note;
	unique_ptr<ParsedExpression> expr;
	auto &member = UnfoldLanguageMacro(function, macro_func, window, depth, expr, error_note);
	if (function.IsCatalogOwned()) {
		// the replacement of a call from catalog-owned SQL is catalog-owned too
		Binder::MarkCatalogOwned(*expr);
	}
	auto result = error_note.empty() ? BindExpression(*expr, depth) : BindLanguageReplacement(*expr, depth, error_note);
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

#undef DUCKDB_LANGUAGE_MACRO_NOINLINE

BindResult ExpressionBinder::BindLanguageReplacement(const ParsedExpression &expr, idx_t depth,
                                                     const string &error_note) {
	BindResult result;
	try {
		result = BindExpression(expr, depth);
	} catch (std::exception &ex) {
		AppendErrorNote(ErrorData(ex), error_note).Throw();
	}
	if (result.HasError()) {
		result.error = AppendErrorNote(result.error, error_note);
	}
	return result;
}

BindResult ExpressionBinder::BindMacro(const FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
                                       idx_t depth, optional_ptr<const WindowExpression> window) {
	auto stack_checker = StackCheck(function, 3);
	// expanding nested macros can take a long time, allow the query to be interrupted
	context.FastInterruptCheck();

	// a function entry holds either language members or plain macro members, never both
	const bool is_language_entry =
	    !macro_func.macros.empty() && macro_func.macros[0]->type == MacroType::LANGUAGE_MACRO;
	unique_ptr<ParsedExpression> expr;
	optional_ptr<MacroFunction> member;
	if (!is_language_entry) {
		// unfold the macro expression
		member = UnfoldMacroExpression(function, macro_func, window, depth, expr);
		if (function.IsCatalogOwned()) {
			// the body of a macro called from catalog-owned SQL is catalog-owned too
			Binder::MarkCatalogOwned(*expr);
		}
	}
	// bind the unfolded macro, or bind a language member in its own frame, which applies its RETURNS cast. One result
	// object serves both, so macro recursion keeps the frame it has without language members
	auto result =
	    is_language_entry ? BindLanguageMacro(function, macro_func, depth, window) : BindExpression(*expr, depth);
	if (result.HasError() || !member) {
		return result;
	}
	// enforce a declared RETURNS type by casting the member's result to it
	if (member->return_type.id() != LogicalTypeId::UNKNOWN) {
		result.expression =
		    BoundCastExpression::AddCastToType(context, std::move(result.expression), member->return_type);
	}
	return result;
}

} // namespace duckdb
