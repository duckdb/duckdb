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
#include "duckdb/planner/table_binding.hpp"
#include "duckdb/planner/column_qualifier.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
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

//! The binder a self-contained argument is probed in. It has no parent: it sees the catalog through the caller's
//! search path and takes the statement-level bind state of the caller, none of its query scopes
struct LanguageArgumentIsolation {
	explicit LanguageArgumentIsolation(Binder &caller)
	    : caller(caller), binder(Binder::CreateBinder(caller.context)),
	      caller_callback(caller.EntryRetriever().GetCallback()) {
		auto &retriever = binder->EntryRetriever();
		retriever.Inherit(caller.EntryRetriever());
		retriever.SetCallback([this](CatalogEntry &entry) { RetrievedEntry(entry); });
		binder->InheritStatementBindState(caller);
	}

	//! Hand what the probe did to the statement, whether it bound or not: the catalogs it read, so a prepared statement
	//! binds again when one of them changes, and whether it must be bound again on every execution
	void RegisterReads() {
		auto &caller_reads = caller.GetStatementProperties().read_databases;
		for (auto &entry : binder->GetStatementProperties().read_databases) {
			caller_reads.emplace(entry.first, entry.second);
		}
		if (binder->GetStatementProperties().always_require_rebind) {
			caller.SetAlwaysRequireRebind();
		}
	}
	//! Hand the catalog entries a successful probe used to the caller's dependency rules
	void RegisterDependencies() {
		if (!caller_callback) {
			return;
		}
		for (auto &entry : used_entries) {
			caller_callback(entry.get());
		}
	}
	//! Whether a failed bind looked up a name that the calling query defines and the catalog does not have: a table
	//! named like a call-site CTE, or a function named like a call-site WITH clause macro. A missing type, or a missing
	//! entry of another kind under that name, is missing
	bool MissedCallSiteName(const ErrorData &error) {
		auto &info = error.ExtraInfo();
		auto subtype = info.find("error_subtype");
		auto type = info.find("type");
		auto name = info.find("name");
		if (subtype == info.end() || subtype->second != "MISSING_ENTRY" || type == info.end() || name == info.end()) {
			return false;
		}
		Identifier missing(name->second);
		if (type->second == CatalogTypeToString(CatalogType::TABLE_ENTRY)) {
			return caller.GetCTEBinding(BindingAlias(missing)) != nullptr;
		}
		for (auto function_type : {CatalogType::SCALAR_FUNCTION_ENTRY, CatalogType::AGGREGATE_FUNCTION_ENTRY,
		                           CatalogType::TABLE_FUNCTION_ENTRY}) {
			if (type->second == CatalogTypeToString(function_type)) {
				return CallSiteMacro(function_type, missing);
			}
		}
		return false;
	}
	//! Whether the call site sees a WITH clause macro that a lookup of that kind and name resolves to
	bool CallSiteMacro(CatalogType lookup_type, const Identifier &name) {
		return caller.FindScopedMacro(EntryLookupInfo(lookup_type, QualifiedName(name))) != nullptr;
	}

	Binder &caller;
	shared_ptr<Binder> binder;
	bool references_calling_query = false;
	//! Why the probe failed: kept here rather than in the probe's frame
	ErrorData error;

private:
	void RetrievedEntry(CatalogEntry &entry) {
		// a built-in macro body can hold a subquery, which an index key does not probe
		bool calls_macro = (entry.type == CatalogType::MACRO_ENTRY || entry.type == CatalogType::TABLE_MACRO_ENTRY) &&
		                   (!entry.internal || caller.IsBindingIndexKey());
		// a relation bound from a generated table reference, e.g. a table function's replacement, can be named like a
		// call-site CTE, which the calling query would bind instead
		bool shadows_cte = (entry.type == CatalogType::TABLE_ENTRY || entry.type == CatalogType::VIEW_ENTRY) &&
		                   caller.GetCTEBinding(BindingAlias(entry.name));
		// a function the call site would resolve to a WITH clause macro of that name, which the probe does not see
		bool shadows_scoped_macro = false;
		switch (entry.type) {
		case CatalogType::SCALAR_FUNCTION_ENTRY:
		case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		case CatalogType::WINDOW_FUNCTION_ENTRY:
		case CatalogType::MACRO_ENTRY:
			shadows_scoped_macro = CallSiteMacro(CatalogType::SCALAR_FUNCTION_ENTRY, entry.name);
			break;
		case CatalogType::TABLE_FUNCTION_ENTRY:
		case CatalogType::TABLE_MACRO_ENTRY:
			shadows_scoped_macro = CallSiteMacro(CatalogType::TABLE_FUNCTION_ENTRY, entry.name);
			break;
		default:
			break;
		}
		if (calls_macro || shadows_cte || shadows_scoped_macro) {
			// a macro or language member body can reference the calling query by name
			references_calling_query = true;
			throw BinderException("%s only binds in the calling query", entry.name);
		}
		used_entries.push_back(entry);
	}

	catalog_entry_callback_t caller_callback;
	vector<reference<CatalogEntry>> used_entries;
};

//! The per-call state of one argument of a language member call: each read is answered once
struct LanguageArgumentState {
	bool has_syntax = false;
	bool probed = false;
	bool evaluated = false;
	LanguageArgumentSyntax syntax;
	LanguageArgumentProbe probe;
	//! The probed type for member selection, with integer and string literals kept as such
	LogicalType type = LogicalType::UNKNOWN;
	//! Owns the binder the bound argument was bound in
	unique_ptr<LanguageArgumentIsolation> isolation;
	unique_ptr<Expression> bound;
	unique_ptr<LanguageValueView> value;
};

//! The caller's expression as SQL text, without the parameter cast selection added
static string OriginalArgumentSQL(const ParsedExpression &parsed, const LogicalType &parameter_type) {
	const bool is_typed = parameter_type.id() != LogicalTypeId::UNKNOWN;
	if (is_typed && parsed.GetExpressionClass() == ExpressionClass::CAST) {
		return parsed.Cast<CastExpression>().Child().ToString();
	}
	return parsed.ToString();
}

void ExpressionBinder::ReadLanguageArgumentSyntax(ParsedExpression &parsed, const LogicalType &parameter_type,
                                                  LanguageArgumentState &state) {
	if (state.has_syntax) {
		return;
	}
	state.has_syntax = true;
	auto &syntax = state.syntax;
	syntax.sql = OriginalArgumentSQL(parsed, parameter_type);
	syntax.has_subquery = parsed.HasSubquery();
	syntax.has_window = parsed.IsWindow();
	vector<reference<FunctionExpression>> aggregates;
	FindAggregateExprs(parsed, aggregates);
	syntax.has_aggregate = !aggregates.empty();
}

//! Whether a language call argument references nothing of the calling query: no column, star or positional reference
//! outside its own subqueries (a lambda's own parameters aside), and no table reference in them naming a CTE visible
//! at the call. Its subqueries can still reference the calling query, binding them on their own then fails
class LanguageArgumentScan {
public:
	explicit LanguageArgumentScan(Binder &caller) : caller(caller) {
	}

	bool self_contained = true;
	bool references_columns = false;

	void Scan(ParsedExpression &expr, bool in_subquery) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::COLUMN_REF: {
			auto &col_ref = expr.Cast<ColumnRefExpression>();
			if (in_subquery || (!col_ref.IsQualified() &&
			                    LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetColumnName()))) {
				return;
			}
			references_columns = true;
			self_contained = false;
			return;
		}
		case ExpressionClass::STAR:
		case ExpressionClass::POSITIONAL_REFERENCE:
			self_contained = self_contained && in_subquery;
			break;
		case ExpressionClass::LAMBDA: {
			auto &lambda = expr.Cast<LambdaExpression>();
			string error_message;
			auto parameters = lambda.ExtractColumnRefExpressions(error_message);
			if (in_subquery || !error_message.empty() ||
			    lambda.GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD) {
				// inside a subquery a column cannot reach the call, and an arrow binds no parameters: it is the JSON
				// operator, or a deprecated lambda whose parameters the scan counts as columns, which is conservative
				break;
			}
			lambda_params.emplace_back();
			for (auto &parameter : parameters) {
				lambda_params.back().emplace(parameter.get().Cast<ColumnRefExpression>().GetName());
			}
			Scan(*lambda.RightMutable(), in_subquery);
			lambda_params.pop_back();
			return;
		}
		case ExpressionClass::SUBQUERY:
			if (caller.IsBindingIndexKey()) {
				// an index key binds within a fixed DECIMAL width and as an index key, which the probe's own binder
				// takes from the caller, but a subquery binds in a child binder that would not
				self_contained = false;
			}
			ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
			    *expr.Cast<SubqueryExpression>().Subquery()->node,
			    [&](unique_ptr<ParsedExpression> &child) { Scan(*child, true); },
			    [&](TableRef &ref) {
				    if (ref.type != TableReferenceType::BASE_TABLE) {
					    return;
				    }
				    auto &table = ref.Cast<BaseTableRef>();
				    if (caller.GetCTEBinding(BindingAlias(table.GetQualifiedName().Schema(), table.Table()))) {
					    self_contained = false;
				    }
			    },
			    [](QueryNode &) {});
			break;
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { Scan(child, in_subquery); });
	}

private:
	Binder &caller;
	vector<identifier_set_t> lambda_params;
};

// language members bind in their own frames: macro expansion recurses through BindMacro, so its frame stays main's, and
// the probe keeps the column lookup's locals off its own
#if defined(_MSC_VER)
#define DUCKDB_LANGUAGE_MACRO_NOINLINE __declspec(noinline)
#elif defined(__GNUC__)
#define DUCKDB_LANGUAGE_MACRO_NOINLINE __attribute__((noinline))
#else
#define DUCKDB_LANGUAGE_MACRO_NOINLINE
#endif

//! The type of a bare column reference that names a column of the call's own query level, UNKNOWN otherwise. It only
//! looks the column up: a bind would register the column and mark the query's scan, a probe changes nothing
DUCKDB_LANGUAGE_MACRO_NOINLINE static LogicalType
CallLevelColumnType(Binder &binder, optional_ptr<vector<DummyBinding>> lambda_bindings,
                    const ColumnRefExpression &col_ref) {
	auto &names = col_ref.ColumnNames();
	auto &column_name = names.back();
	if (names.size() == 1 && lambda_bindings) {
		for (auto &lambda_binding : *lambda_bindings) {
			if (lambda_binding.HasMatchingBinding(column_name)) {
				return LogicalType::UNKNOWN;
			}
		}
	}
	auto &bind_context = binder.bind_context;
	optional_ptr<Binding> binding;
	auto macro_binding = binder.macro_binding;
	if (macro_binding && (names.size() == 1 || (names.size() == 2 && names[0] == macro_binding->GetAlias())) &&
	    macro_binding->HasMatchingBinding(column_name)) {
		// a parameter of the macro whose body is bound, e.g. when it is created: its declared type, if any
		binding = macro_binding.get();
	} else if (names.size() == 1) {
		if (bind_context.GetUsingBinding(column_name)) {
			// a USING column merges the columns of both sides
			return LogicalType::UNKNOWN;
		}
		// an ambiguous name raises the error a direct call raises
		binding = bind_context.GetMatchingBinding(column_name, col_ref);
	} else {
		// "[catalog.][schema path.]table.column", with the candidate tables a column qualification considers
		const idx_t table_index = names.size() - 2;
		const idx_t candidate_count = table_index >= 1 ? 2 : 1;
		for (idx_t candidate_idx = 0; !names[table_index].empty() && candidate_idx < candidate_count; candidate_idx++) {
			auto alias =
			    ColumnQualifier::MakeTableQualification(names, table_index, table_index >= 1 && candidate_idx == 0);
			ErrorData error;
			binding = bind_context.GetBinding(alias, column_name, error);
			if (binding) {
				break;
			}
		}
	}
	column_t column_index;
	if (!binding || !binding->TryGetBindingIndex(column_name, column_index) ||
	    column_index >= binding->GetColumnTypes().size()) {
		// not a column of this level, a struct field path or a virtual column
		return LogicalType::UNKNOWN;
	}
	return binding->GetColumnTypes()[column_index];
}

//! Whether an error of a probe's bind ends the statement rather than leaving the argument unbound
static bool PropagatesFromProbe(const ErrorData &error) {
	switch (error.Type()) {
	case ExceptionType::INTERRUPT:
	case ExceptionType::FATAL:
	case ExceptionType::INTERNAL:
	case ExceptionType::OUT_OF_MEMORY:
	case ExceptionType::PARAMETER_NOT_RESOLVED:
		return true;
	default:
		return false;
	}
}

void ExpressionBinder::ProbeLanguageArgument(ParsedExpression &parsed, const LogicalType &parameter_type,
                                             LanguageArgumentState &state) {
	D_ASSERT(!state.probed);
	state.probed = true;
	ReadLanguageArgumentSyntax(parsed, parameter_type, state);
	auto &probe = state.probe;
	state.type = parameter_type;
	probe.type = LanguageTypeView(parameter_type);
	// only a self-contained argument is bound, in a binder of its own, so a probe never changes the calling query
	LanguageArgumentScan scan(binder);
	scan.Scan(parsed, false);
	probe.references_columns = scan.references_columns;
	if (state.syntax.has_aggregate || state.syntax.has_window) {
		// they aggregate the calling query's rows or window over them
		return;
	}
	if (!scan.self_contained) {
		// like an aggregate: not bound on its own, which is no error of the argument. A bare column of the call's own
		// level still gets its type
		if (parameter_type.id() == LogicalTypeId::UNKNOWN &&
		    parsed.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			state.type = CallLevelColumnType(binder, lambda_bindings, parsed.Cast<ColumnRefExpression>());
			probe.type = LanguageTypeView(state.type);
		}
		return;
	}
	state.isolation = make_uniq<LanguageArgumentIsolation>(binder);
	auto &isolation = *state.isolation;
	ExpressionBinder probe_binder(*isolation.binder, context);
	probe_binder.ContinueStackDepth(*this);
	auto &error = isolation.error;
	try {
		auto bind_result = probe_binder.BindExpression(parsed, 0);
		if (bind_result.HasError()) {
			error = std::move(bind_result.error);
		} else {
			state.bound = std::move(bind_result.expression);
		}
	} catch (std::exception &ex) {
		error = ErrorData(ex);
		if (!isolation.references_calling_query && PropagatesFromProbe(error)) {
			isolation.RegisterReads();
			throw;
		}
	}
	// what the probe read counts also when it failed: the callback can turn a failure into a constant
	isolation.RegisterReads();
	if (!state.bound) {
		if (isolation.references_calling_query || isolation.MissedCallSiteName(error)) {
			// the argument is not self-contained after all
			return;
		}
		// a failed probe depends on what it did not find, e.g. a missing table, which registers no read: the
		// statement binds again on every execution, and an index key, whose binding must not change, fails like the
		// identical macro
		if (binder.IsBindingIndexKey()) {
			error.Throw();
		}
		binder.SetAlwaysRequireRebind();
		probe.bind_error = error.RawMessage();
		return;
	}
	isolation.RegisterDependencies();
	if (state.bound->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		// an unresolved prepared statement parameter: re-bind once its type is known
		throw ParameterNotResolvedException();
	}
	// member selection keeps the literal types, so an untyped member takes the literals a direct call takes
	state.type = ExpressionBinder::GetExpressionReturnType(*state.bound);
	probe.type = LanguageTypeView(state.bound->GetReturnType());
	probe.is_volatile = state.bound->IsVolatile();
	probe.is_foldable = state.bound->IsFoldable();
}

//! Evaluate a probed argument, once it is asked for
static void EvaluateLanguageArgument(ClientContext &context, Binder &binder, LanguageArgumentState &state) {
	if (state.evaluated) {
		return;
	}
	state.evaluated = true;
	if (!state.bound || !state.probe.is_foldable) {
		return;
	}
	if (state.bound->RequiresRebind()) {
		// the value can change between executions, e.g. now(), also from failing to succeeding: the callback may emit
		// what it got as a constant
		binder.SetAlwaysRequireRebind();
	}
	Value value;
	if (ExpressionExecutor::TryEvaluateScalar(context, *state.bound, value)) {
		state.value = make_uniq<LanguageValueView>(std::move(value));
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
		argument_states[i].syntax.is_default = is_default[i];
	}
	vector<LogicalType> call_types {LogicalType::VARCHAR};
	for (idx_t i = 0; i < parameter_count; i++) {
		auto is_parameter = arguments[i]->GetExpressionClass() == ExpressionClass::PARAMETER;
		if (parameter_types[i].id() == LogicalTypeId::UNKNOWN && is_parameter) {
			// a bare prepared parameter: an unresolved one defers the call to EXECUTE before the callback runs
			ProbeLanguageArgument(*arguments[i], parameter_types[i], argument_states[i]);
		}
		call_types.push_back(argument_states[i].probed ? argument_states[i].type : parameter_types[i]);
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
				ProbeLanguageArgument(*arguments[i], parameter_types[i], argument_states[i]);
				call_types[i + 1] = argument_states[i].type;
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
	LanguageCallArgumentReader reader;
	reader.syntax = [&](idx_t argument_idx) -> const LanguageArgumentSyntax & {
		auto &state = argument_states[argument_idx];
		ReadLanguageArgumentSyntax(*arguments[argument_idx], parameter_types[argument_idx], state);
		return state.syntax;
	};
	reader.probe = [&](idx_t argument_idx) -> const LanguageArgumentProbe & {
		auto &state = argument_states[argument_idx];
		if (!state.probed) {
			ProbeLanguageArgument(*arguments[argument_idx], parameter_types[argument_idx], state);
		}
		return state.probe;
	};
	reader.evaluate = [&](idx_t argument_idx) -> optional_ptr<const LanguageValueView> {
		auto &state = argument_states[argument_idx];
		if (!state.probed) {
			ProbeLanguageArgument(*arguments[argument_idx], parameter_types[argument_idx], state);
		}
		EvaluateLanguageArgument(context, binder, state);
		return state.value.get();
	};

	// ask the language for the replacement
	auto function_name = macro_func.ParentSchema().GetQualifiedName(macro_func.name);
	auto search_path = binder.EntryRetriever().GetSearchPath().Get();
	auto function_info = language_function->GetFunctionInfo();
	vector<LanguageTypeView> parameter_type_views;
	for (auto &type : parameter_types) {
		parameter_type_views.emplace_back(type);
	}
	ScalarFunctionCallReplaceInput input(context, function_info.get(), function_name, member_index,
	                                     language_member.language, language_member.source, parameter_names,
	                                     std::move(parameter_type_views), LanguageTypeView(member.return_type),
	                                     parameter_count, std::move(reader), search_path);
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
