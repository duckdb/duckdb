#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/default/default_types.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/macro_function.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/column_qualifier.hpp"
#include "duckdb/planner/legacy_named_lambda.hpp"
#include "duckdb/main/settings.hpp"

#include <functional>

namespace duckdb {

namespace {

static bool TypeContainsDecimal(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		return true;
	case LogicalTypeId::LIST:
		return TypeContainsDecimal(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return TypeContainsDecimal(ArrayType::GetChildType(type));
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		for (const auto &child : StructType::GetChildTypes(type)) {
			if (TypeContainsDecimal(child.second)) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::MAP:
		return TypeContainsDecimal(MapType::KeyType(type)) || TypeContainsDecimal(MapType::ValueType(type));
	case LogicalTypeId::UNION: {
		for (const auto &child : UnionType::CopyMemberTypes(type)) {
			if (TypeContainsDecimal(child.second)) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

class ListReduceBindLambdaContext final : public BindLambdaContext {
public:
	explicit ListReduceBindLambdaContext(LogicalType accumulator_type) : accumulator_type(std::move(accumulator_type)) {
	}

	const LogicalType accumulator_type;
};

LogicalType ListReduceBindLambdaOverride(ClientContext &context, const vector<LogicalType> &function_child_types,
                                         const idx_t parameter_idx,
                                         optional_ptr<BindLambdaContext> bind_lambda_context) {
	D_ASSERT(bind_lambda_context);
	auto bind_context = bind_lambda_context->Cast<ListReduceBindLambdaContext>();

	auto list_child_type = function_child_types[0];
	if (list_child_type.id() != LogicalTypeId::SQLNULL && list_child_type.id() != LogicalTypeId::UNKNOWN) {
		if (list_child_type.id() == LogicalTypeId::ARRAY) {
			list_child_type = ArrayType::GetChildType(list_child_type);
		} else if (list_child_type.id() == LogicalTypeId::LIST) {
			list_child_type = ListType::GetChildType(list_child_type);
		} else {
			throw InternalException("The first argument must be a list or array type");
		}
	}
	switch (parameter_idx) {
	case 0:
		return bind_context.accumulator_type;
	case 1:
		return list_child_type;
	case 2:
		return LogicalType::BIGINT;
	default:
		throw BinderException("This lambda function only supports up to three lambda parameters!");
	}
}

using bind_lambda_expression_t =
    std::function<BindResult(const LambdaExpression &, idx_t, const vector<LogicalType> &,
                             optional_ptr<bind_lambda_function_t>, optional_ptr<BindLambdaContext>)>;

struct ListReduceRebindResult {
	bool did_rebind = false;
	vector<LogicalType> capture_child_types;
	bind_lambda_function_t override_bind_lambda = nullptr;
	unique_ptr<BindLambdaContext> override_bind_lambda_context;
};

//! Avoid repeated rebinds for DECIMAL type widening by forcing the lambda return type to the chosen accumulator type
//! when decimals are involved
static void CastDecimalLambdaToAccumulatorType(ClientContext &context, BindResult &bind_lambda_result,
                                               const LogicalType &accumulator_type) {
	auto &rebound_lambda_expr = bind_lambda_result.expression->Cast<BoundLambdaExpression>();
	const auto return_type = rebound_lambda_expr.LambdaExpr()->GetReturnType();
	if (return_type == accumulator_type ||
	    (!TypeContainsDecimal(accumulator_type) && !TypeContainsDecimal(return_type))) {
		return;
	}
	auto cast_expr = BoundCastExpression::AddCastToType(context, std::move(rebound_lambda_expr.LambdaExprMutable()),
	                                                    accumulator_type);
	if (!cast_expr) {
		throw BinderException("Could not cast lambda return type %s to accumulator type %s", return_type.ToString(),
		                      accumulator_type.ToString());
	}
	rebound_lambda_expr.LambdaExprMutable() = std::move(cast_expr);
}

ListReduceRebindResult MaybeRebindListReduceLambda(ClientContext &context, const DecimalWidthLimit &decimal_width_limit,
                                                   idx_t depth, const vector<LogicalType> &function_child_types,
                                                   bind_lambda_function_t bind_lambda_function,
                                                   BindResult &bind_lambda_result,
                                                   const bind_lambda_expression_t &bind_lambda_expression,
                                                   optional_ptr<BindLambdaContext> bind_lambda_context,
                                                   const LambdaExpression &lambda_expr) {
	ListReduceRebindResult result;
	result.capture_child_types = function_child_types;

	const bool has_initial = function_child_types.size() == 3;
	auto &bound_lambda_expr = bind_lambda_result.expression->Cast<BoundLambdaExpression>();
	const auto &lambda_return_type = bound_lambda_expr.LambdaExpr()->GetReturnType();

	auto list_child_type = function_child_types[0];
	if (list_child_type.id() != LogicalTypeId::SQLNULL && list_child_type.id() != LogicalTypeId::UNKNOWN) {
		if (list_child_type.id() == LogicalTypeId::ARRAY) {
			list_child_type = ArrayType::GetChildType(list_child_type);
		} else if (list_child_type.id() == LogicalTypeId::LIST) {
			list_child_type = ListType::GetChildType(list_child_type);
		} else {
			throw BinderException("The first argument must be a list or array type");
		}
	}

	LogicalType accumulator_type;
	if (has_initial) {
		const auto &initial_type = function_child_types[2];
		if (!LogicalType::TryGetMaxLogicalType(context, initial_type, lambda_return_type, accumulator_type,
		                                       decimal_width_limit)) {
			throw BinderException("No common super type between initial value type %s and lambda return type %s",
			                      initial_type.ToString(), lambda_return_type.ToString());
		}
	} else {
		if (!LogicalType::TryGetMaxLogicalType(context, list_child_type, lambda_return_type, accumulator_type,
		                                       decimal_width_limit)) {
			throw BinderException("No common super type between list element type %s and lambda return type %s",
			                      list_child_type.ToString(), lambda_return_type.ToString());
		}
	}

	if (has_initial) {
		auto rebind_child_types = function_child_types;
		rebind_child_types[2] = accumulator_type;

		bind_lambda_result =
		    bind_lambda_expression(lambda_expr, depth, rebind_child_types, &bind_lambda_function, bind_lambda_context);
		if (bind_lambda_result.HasError()) {
			bind_lambda_result.error.Throw();
		}

		CastDecimalLambdaToAccumulatorType(context, bind_lambda_result, accumulator_type);
		result.did_rebind = true;
		result.capture_child_types = std::move(rebind_child_types);
	} else if (accumulator_type != list_child_type) {
		result.override_bind_lambda = &ListReduceBindLambdaOverride;
		result.override_bind_lambda_context = make_uniq<ListReduceBindLambdaContext>(accumulator_type);
		bind_lambda_result = bind_lambda_expression(lambda_expr, depth, function_child_types,
		                                            &result.override_bind_lambda, *result.override_bind_lambda_context);
		if (bind_lambda_result.HasError()) {
			bind_lambda_result.error.Throw();
		}
		CastDecimalLambdaToAccumulatorType(context, bind_lambda_result, accumulator_type);
		result.did_rebind = true;
	}

	return result;
}

} // namespace

BindResult ExpressionBinder::TryBindLambdaOrJson(const FunctionExpression &function, idx_t depth, CatalogEntry &func,
                                                 const ParsedExpression &first_lambda) {
	// When a call also has JSON arrows, only the mapped lambda controls the syntax.
	auto syntax_type = first_lambda.Cast<LambdaExpression>().GetLambdaSyntaxType();
	for (auto &arg : function.GetArguments()) {
		if (&arg.GetExpression() == &first_lambda ||
		    arg.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
			continue;
		}
		auto index = GetLambdaArgumentIndex(func.Cast<ScalarFunctionCatalogEntry>().functions, function);
		if (index.IsValid()) {
			auto &lambda = function.GetArguments()[index.GetIndex()].GetExpression();
			if (lambda.GetExpressionClass() == ExpressionClass::LAMBDA) {
				syntax_type = lambda.Cast<LambdaExpression>().GetLambdaSyntaxType();
			}
		}
		break;
	}
	if (syntax_type == LambdaSyntaxType::LAMBDA_KEYWORD) {
		// lambda x: x + 1 syntax.
		return BindLambdaFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	}

	auto setting = Settings::Get<LambdaSyntaxSetting>(context);
	bool invalid_syntax = setting != LambdaSyntax::ENABLE_SINGLE_ARROW && syntax_type == LambdaSyntaxType::SINGLE_ARROW;
	// only arrow lambdas reach this point
	bool warn_deprecated_syntax = setting == LambdaSyntax::DEFAULT;
	const string msg = "Deprecated lambda arrow (->) detected. Please transition to the new lambda syntax, "
	                   "i.e.., lambda x, i: x + i, before DuckDB's next release.\n"
	                   "Use SET lambda_syntax='ENABLE_SINGLE_ARROW' to revert to the deprecated behavior.\n"
	                   "For more information, see https://duckdb.org/docs/current/sql/functions/lambda.html.";

	BindResult lambda_bind_result;
	ErrorData error;
	try {
		lambda_bind_result = BindLambdaFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	} catch (const std::exception &ex) {
		error = ErrorData(ex);
	}

	if (error.HasError() && error.Type() == ExceptionType::PARAMETER_NOT_RESOLVED && invalid_syntax) {
		ErrorData deprecation_error(ExceptionType::BINDER, msg);
		deprecation_error.Throw();
	} else if (error.HasError()) {
		error.Throw();
	}

	if (!lambda_bind_result.HasError()) {
		if (!invalid_syntax) {
			if (warn_deprecated_syntax) {
				DUCKDB_LOG_WARNING(context, msg);
			}
			return lambda_bind_result;
		}
		throw BinderException(msg);
	}

	// The lambda reading failed - the JSON reading binds the same nodes from scratch. Any child the
	// lambda attempt already bound is therefore bound twice, which repeats that bind's side effects
	// (correlated-column registration, subquery planning). Only the deprecated arrow syntax is
	// ambiguous enough to reach here, so this goes away with it rather than being worked around.
	auto json_bind_result = BindFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	if (!json_bind_result.HasError()) {
		for (auto &arg : function.GetArguments()) {
			if (arg.stored_lambda) {
				*arg.stored_lambda = false;
			}
		}
		return json_bind_result;
	}

	return BindResult("failed to bind function, either: " + lambda_bind_result.error.RawMessage() +
	                  "\n"
	                  " or: " +
	                  json_bind_result.error.RawMessage());
}

CatalogEntry &ExpressionBinder::BindFunction(const FunctionExpression &function_p,
                                             unique_ptr<FunctionExpression> &qualified) {
	QueryErrorContext error_context(function_p.GetQueryLocation());

	ColumnQualifier qualifier(binder, lambda_bindings);
	auto func = qualifier.QualifyFunction(function_p, qualified);
	auto &function = qualified ? *qualified : function_p;
	if (!func) {
		auto bound_name = Binder::BindTableName(binder.EntryRetriever(), function.GetQualifiedName());
		// function was not found - check if we this is a table function (to throw a more helpful error message)
		EntryLookupInfo table_function_lookup(CatalogType::TABLE_FUNCTION_ENTRY, bound_name, error_context);
		auto table_func = GetCatalogEntry(table_function_lookup, OnEntryNotFound::RETURN_NULL);
		if (table_func) {
			throw BinderException(function,
			                      "Function %s is a table function but it was used as a scalar function. This "
			                      "function has to be called in a FROM clause (similar to a table).",
			                      function.FunctionName());
		}
		// not a table function - rebind to throw an error
		EntryLookupInfo function_lookup(CatalogType::SCALAR_FUNCTION_ENTRY, bound_name, error_context);
		func = GetCatalogEntry(function_lookup, OnEntryNotFound::THROW_EXCEPTION);
	}
	return *func;
}

//! Bind a call that resolved to the built-in has_error as the HAS_ERROR operator over its argument.
//! The operator binds its argument itself (per-row error capture, TRY transport for nested subqueries),
//! so this must happen before the children are bound.
BindResult ExpressionBinder::BindHasErrorFunction(const FunctionExpression &function, idx_t depth) {
	if (function.GetArguments().size() != 1) {
		throw BinderException(function, "Wrong number of arguments provided to HAS_ERROR expression");
	}
	auto &argument = function.GetArguments()[0];
	if (argument.HasName()) {
		throw BinderException(function, "Named arguments are not supported in HAS_ERROR expression");
	}
	vector<const_reference<ParsedExpression>> children {argument.GetExpression()};
	return BindOperator(function, ExpressionType::OPERATOR_HAS_ERROR, children, depth);
}

namespace {

//! Hides the WITH clause macros from a binder while it binds a call that is owned by the catalog
struct CatalogOwnedBindingGuard {
	explicit CatalogOwnedBindingGuard(Binder &binder_p, bool active_p) : binder(binder_p), active(active_p) {
		if (active) {
			binder.BeginCatalogOwnedBinding();
		}
	}
	~CatalogOwnedBindingGuard() {
		if (active) {
			binder.EndCatalogOwnedBinding();
		}
	}
	CatalogOwnedBindingGuard(const CatalogOwnedBindingGuard &) = delete;
	CatalogOwnedBindingGuard &operator=(const CatalogOwnedBindingGuard &) = delete;

	Binder &binder;
	bool active;
};

} // namespace

BindResult ExpressionBinder::BindExpression(const FunctionExpression &function_p, idx_t depth) {
	// the call, its arguments and the macro it may expand to are bound without the WITH clause macros
	CatalogOwnedBindingGuard catalog_owned_guard(binder, function_p.IsCatalogOwned());
	// the call is bound in the form it resolves to, e.g. the dot-call "x.lower()" as "lower(x)"
	unique_ptr<FunctionExpression> qualified;
	auto &func = BindFunction(function_p, qualified);
	auto &function = qualified ? *qualified : function_p;

	switch (func.type) {
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		break;
	default:
		if (function.Distinct() || function.Filter() || !function.OrderBy()->orders.empty()) {
			throw InvalidInputException("Function %s is a %s. \"DISTINCT\", \"FILTER\", and \"ORDER BY\" are only "
			                            "applicable to window and aggregate functions.",
			                            function.FunctionName(), CatalogTypeToString(func.type));
		}
		break;
	}

	switch (func.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY: {
		if (func.internal && func.name == "has_error" && func.ParentCatalog().IsSystemCatalog()) {
			// the built-in has_error binds as the HAS_ERROR operator, whose executor captures errors
			// raised while evaluating the argument; a user function of the same name resolves normally
			return BindHasErrorFunction(function, depth);
		}
		auto child = function.IsLambdaFunction();
		if (child) {
			return TryBindLambdaOrJson(function, depth, func, *child);
		}
		return BindFunction(function, func.Cast<ScalarFunctionCatalogEntry>(), depth);
	}
	case CatalogType::MACRO_ENTRY:
		// macro function - a prepared statement must be re-bound when the macro changes
		if (!func.ParentCatalog().IsSystemCatalog()) {
			binder.GetStatementProperties().RegisterDBRead(func.ParentCatalog(), context);
		}
		return BindMacro(function, func.Cast<ScalarMacroCatalogEntry>(), depth);
	case CatalogType::AGGREGATE_FUNCTION_ENTRY: {
		// an aggregate belongs to the innermost query level in which one of its arguments resolves a
		// column of that level, so that the level collecting it is the one the arguments refer to
		if (!binder.GetEnclosingScopes().empty()) {
			auto owner = ResolveAggregateOwner(function, 0);
			if (owner.IsValid() && owner.GetIndex() != 0) {
				return BindAggregateInEnclosingScope(function, owner.GetIndex(), depth);
			}
		}
		return BindAggregate(function, func.Cast<AggregateFunctionCatalogEntry>(), depth);
	}
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		// window function
		return BindWindow(function, func.Cast<WindowFunctionCatalogEntry>(), depth);
	default:
		throw InvalidInputException("Unsupported catalog type when binding function");
	}
}

BindResult ExpressionBinder::BindAggregateInEnclosingScope(const FunctionExpression &aggregate, idx_t owner,
                                                           idx_t depth) {
	// a scope that owns the aggregate but fails to bind it is passed over, and the next owner out is tried
	ErrorData bind_error;
	for (optional_idx scope = owner; scope.IsValid(); scope = ResolveAggregateOwner(aggregate, scope.GetIndex() + 1)) {
		auto result = DispatchToScope(scope.GetIndex(), aggregate, depth);
		if (!result.HasError()) {
			return result;
		}
		if (!bind_error.HasError()) {
			// report the innermost owner's error: that is the level the arguments actually name
			bind_error = std::move(result.error);
		}
	}
	return BindResult(std::move(bind_error));
}

BindResult ExpressionBinder::BindFunction(const FunctionExpression &function, ScalarFunctionCatalogEntry &func,
                                          idx_t depth) {
	// a legacy call that does not bind positionally is bound again with its names
	bool named_fallback = false;
	if (function.IsLegacyFunctionCall()) {
		for (auto &arg : function.GetArguments()) {
			if (arg.HasName()) {
				named_fallback = true;
				break;
			}
		}
	}
	// bind the children of the function expression
	ErrorData error;

	// bind each child
	auto bound_children = vector<unique_ptr<Expression>>::WithCapacity(function.GetArguments().size());
	for (idx_t i = 0; i < function.GetArguments().size(); i++) {
		// legacy function calls cannot have named arguments, so we ignore the names of the arguments during binding
		// and pass them all positionally. We do alias them by their name though, so that alias-capturing functions
		// (e.g. struct_pack) still work and so that re-serializing to the old format can match arguments by name.
		auto &arg = function.GetArguments()[i];
		bound_children.push_back(BindChild(arg.GetExpression(), depth, error, arg.GetName()));
	}

	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES ||
	    binder.GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
		return BindResult(make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}

	// all children bound successfully - collect them (with their explicit names, if any) into the full argument list.
	// The positional/named split (and, for capturing functions, the alias capture) is resolved later per candidate
	// overload.
	vector<pair<Identifier, unique_ptr<Expression>>> arguments;
	arguments.reserve(function.GetArguments().size());
	for (idx_t i = 0; i < function.GetArguments().size(); i++) {
		auto &arg = function.GetArguments()[i];
		auto bound_arg = std::move(bound_children[i]);
		if (function.IsLegacyFunctionCall()) {
			arguments.emplace_back(Identifier(), std::move(bound_arg));
		} else {
			arguments.emplace_back(arg.GetName(), std::move(bound_arg));
		}
	}

	FunctionBinder function_binder(binder);
	auto result = function_binder.BindScalarFunction(func, std::move(arguments), error, function.IsOperator(), &binder);
	if (!result && named_fallback) {
		// a legacy call that does not bind positionally may use names the function declares (e.g. **kwargs)
		ErrorData named_error;
		auto named_arguments =
		    vector<pair<Identifier, unique_ptr<Expression>>>::WithCapacity(function.GetArguments().size());
		for (auto &arg : function.GetArguments()) {
			auto bound_arg = BindChild(arg.GetExpression(), depth, named_error, arg.GetName());
			if (named_error.HasError()) {
				break;
			}
			named_arguments.emplace_back(arg.GetName(), std::move(bound_arg));
		}
		if (!named_error.HasError()) {
			result = function_binder.BindScalarFunction(func, std::move(named_arguments), named_error,
			                                            function.IsOperator(), &binder);
		}
	}
	if (!result) {
		error.AddQueryLocation(function);
		error.Throw();
	}
	if (result->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &bound_function = result->Cast<BoundFunctionExpression>();
		if (bound_function.Function().GetStability() == FunctionStability::CONSISTENT_WITHIN_QUERY) {
			binder.SetAlwaysRequireRebind();
		}
	}
	return BindResult(std::move(result));
}

namespace {

struct LambdaCallbackArgument {
	optional_idx call_index;
	LogicalType default_type;

	bool operator==(const LambdaCallbackArgument &other) const {
		return call_index == other.call_index && default_type == other.default_type;
	}
};

struct LambdaCallBinding {
	idx_t call_index;
	idx_t child_index;
	bind_lambda_function_t callback;
	bool use_argument_names;
	//! In signature order. An invalid call index represents an omitted argument with a default.
	vector<LambdaCallbackArgument> callback_arguments;
	vector<idx_t> overload_indices;
};

ScalarFunctionSet LambdaOverloads(const ScalarFunctionSet &functions, const LambdaCallBinding &binding) {
	ScalarFunctionSet result(functions.GetName());
	for (auto index : binding.overload_indices) {
		result.AddFunction(functions.GetFunctionByOffset(index));
	}
	return result;
}

bool HasValidLambdaParameters(const LambdaExpression &lambda) {
	string error;
	auto parameters = lambda.ExtractColumnRefExpressions(error);
	return error.empty() &&
	       std::none_of(parameters.begin(), parameters.end(), [](const reference<const ParsedExpression> &param) {
		       return param.get().Cast<ColumnRefExpression>().IsQualified();
	       });
}

// Inspect fixed scalar signatures without executing bind callbacks or binding subqueries during scope discovery.
optional<LogicalType> ArrowArgumentType(const ParsedExpression &expr, optional_ptr<ColumnQualifier> qualifier) {
	if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		BoundConstantExpression constant(expr.Cast<ConstantExpression>().GetLiteral().ToValue());
		return ExpressionBinder::GetExpressionReturnType(constant);
	}
	if (expr.GetExpressionClass() == ExpressionClass::CAST) {
		auto &target = expr.Cast<CastExpression>().TargetType();
		if (target.GetSchema().empty() && target.GetChildren().empty()) {
			LogicalType type(DefaultTypeGenerator::GetDefaultType(target.GetTypeName()));
			if (type.IsComplete()) {
				return type;
			}
		}
		return nullopt;
	}
	if (!qualifier || expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullopt;
	}
	auto &function = expr.Cast<FunctionExpression>();
	if (ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
		return nullopt;
	}
	auto resolved = qualifier->ResolveFunction(function, ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS,
	                                           OnAmbiguousQualifier::RETURN_UNRESOLVED);
	if (!resolved.entry || resolved.receiver || resolved.entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
		return nullopt;
	}
	// A list constructor has a known container type even when its elements reference unbound columns.
	if (resolved.entry->internal && resolved.entry->name == "list_value" &&
	    resolved.entry->ParentCatalog().IsSystemCatalog()) {
		return LogicalType::LIST(LogicalType::ANY);
	}
	vector<FunctionCallArgument> arguments;
	for (auto &arg : function.GetArguments()) {
		auto type = ArrowArgumentType(arg.GetExpression(), qualifier);
		if (!type) {
			return nullopt;
		}
		arguments.emplace_back(*type, arg.GetName());
	}
	auto &overloads = resolved.entry->Cast<ScalarFunctionCatalogEntry>().functions;
	auto result = FunctionBinder::SelectFunction(nullptr, overloads, FunctionCallArguments(std::move(arguments)));
	if (!result) {
		return nullopt;
	}
	auto &binding = result.GetBinding();
	auto scalar = binding.GetFunction<ScalarFunction>();
	if (scalar->HasBindCallback() || scalar->HasResolveTypesCallback() || scalar->HasBindExpressionCallback() ||
	    !binding.return_type.IsComplete()) {
		return nullopt;
	}
	return binding.return_type;
}

optional<bool> CanBindArrow(const ScalarFunctionSet &functions, const FunctionExpression &function,
                            const LambdaCallBinding &binding, optional_ptr<ColumnQualifier> qualifier,
                            optional<LambdaSyntax> syntax) {
	auto &args = function.GetArguments();
	auto &arrow = args[binding.call_index].GetExpression();
	if (arrow.GetExpressionClass() != ExpressionClass::LAMBDA ||
	    !HasValidLambdaParameters(arrow.Cast<LambdaExpression>())) {
		return false;
	}
	vector<FunctionCallArgument> call;
	for (auto &arg : args) {
		auto &expr = arg.GetExpression();
		LogicalType type = LogicalType::LAMBDA;
		if (&expr != &arrow) {
			auto argument_type = ArrowArgumentType(expr, qualifier);
			if (!argument_type) {
				// Only scope discovery may assume a lambda, and only if the syntax permits one.
				if (!syntax) {
					return nullopt;
				}
				return *syntax == LambdaSyntax::ENABLE_SINGLE_ARROW ||
				       arrow.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::SINGLE_ARROW_STORAGE;
			}
			type = std::move(*argument_type);
		}
		call.emplace_back(std::move(type), binding.use_argument_names ? arg.GetName() : Identifier());
	}
	return FunctionBinder::SelectFunction(nullptr, LambdaOverloads(functions, binding),
	                                      FunctionCallArguments(std::move(call)))
	    .IsSuccess();
}

optional<LambdaCallBinding> MatchLambdaCall(const ScalarFunctionSet &functions, const FunctionExpression &function,
                                            bool use_argument_names, ErrorData &error,
                                            optional_ptr<bool> ordinary_shape_match = nullptr) {
	vector<FunctionCallArgument> arguments;
	bool has_keyword_lambda = false;
	bool seen_named = false;
	for (auto &arg : function.GetArguments()) {
		auto name = use_argument_names ? arg.GetName() : Identifier();
		if (name.IsSet()) {
			seen_named = true;
		} else if (seen_named) {
			error = BinderException(arg.GetExpression(),
			                        "Positional argument '%s' cannot follow named arguments in function call.",
			                        arg.GetExpression().ToString());
			return nullopt;
		}
		auto &expression = arg.GetExpression();
		auto type = LogicalType::UNKNOWN;
		if (expression.GetExpressionClass() == ExpressionClass::LAMBDA) {
			type = LogicalType::LAMBDA;
			if (expression.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD) {
				has_keyword_lambda = true;
			}
		}
		arguments.emplace_back(type, std::move(name), arg.GetExpression().GetQueryLocation());
	}
	FunctionCallArguments call(std::move(arguments));
	auto duplicate = FunctionBinder::FindDuplicateArgument(call);
	if (duplicate.IsValid()) {
		error = FunctionBindError::CreateDuplicateArgument(functions.GetName(), std::move(call), duplicate.GetIndex(),
		                                                   FunctionKind::SCALAR);
		return nullopt;
	}

	optional<LambdaCallBinding> result;
	bool matched_without_lambda = false;
	for (idx_t i = 0; i < functions.GetOverloadCount(); i++) {
		auto match = FunctionBinder::MatchOverloadShape(i, functions.GetSharedOverload(i), call);
		auto mapping = std::get_if<vector<idx_t>>(&match);
		if (!mapping) {
			continue;
		}
		auto &overload = *functions.functions[i];
		auto callback = overload.GetBindLambdaCallback();
		if (!callback) {
			if (ordinary_shape_match && !has_keyword_lambda) {
				// Binding and macro forwarding can consider the ordinary interpretation separately.
				*ordinary_shape_match = true;
				continue;
			}
			// Arrow syntax can also be a JSON operator. Keyword lambdas require a lambda callback.
			matched_without_lambda = matched_without_lambda || !has_keyword_lambda;
			continue;
		}
		auto &signature = overload.GetSignature();
		vector<vector<idx_t>> parameter_arguments(signature.GetParameterCount());
		for (idx_t arg_idx = 0; arg_idx < mapping->size(); arg_idx++) {
			parameter_arguments[(*mapping)[arg_idx]].push_back(arg_idx);
		}
		LambdaCallBinding candidate {
		    DConstants::INVALID_INDEX, DConstants::INVALID_INDEX, callback, use_argument_names, {}, {}};
		for (idx_t param_idx = 0; param_idx < signature.GetParameterCount(); param_idx++) {
			auto &parameter = signature.GetParameter(param_idx);
			auto &supplied = parameter_arguments[param_idx];
			if (parameter.GetType() == LogicalType::LAMBDA) {
				if (candidate.call_index != DConstants::INVALID_INDEX || parameter.IsVariadic() ||
				    parameter.HasDefaultValue()) {
					error =
					    BinderException(function, "A scalar lambda function must have one required lambda parameter");
					return nullopt;
				}
				D_ASSERT(supplied.size() == 1);
				candidate.call_index = supplied[0];
				candidate.child_index = candidate.callback_arguments.size();
			}
			for (auto arg_idx : supplied) {
				candidate.callback_arguments.push_back({arg_idx, LogicalType::INVALID});
			}
			if (supplied.empty() && parameter.HasDefaultValue()) {
				candidate.callback_arguments.push_back({optional_idx(), parameter.GetDefaultValue()->type()});
			}
		}
		if (candidate.call_index == DConstants::INVALID_INDEX) {
			error = BinderException(function, "A scalar lambda function must have one required lambda parameter");
			return nullopt;
		}
		if (result &&
		    (result->call_index != candidate.call_index || result->child_index != candidate.child_index ||
		     result->callback != candidate.callback || result->callback_arguments != candidate.callback_arguments)) {
			error = BinderException(function, "Matching scalar overloads disagree on the lambda binding");
			return nullopt;
		}
		if (!result) {
			result = std::move(candidate);
		}
		result->overload_indices.push_back(i);
	}
	if (matched_without_lambda) {
		error = BinderException(function, result ? "Matching scalar overloads disagree on the lambda binding"
		                                         : "This scalar function does not support lambdas!");
		return nullopt;
	}
	return result;
}

optional<LambdaCallBinding> ResolveLambdaCall(const ScalarFunctionSet &functions, const FunctionExpression &function,
                                              ErrorData &error, bool &ordinary_shape_match) {
	for (auto &overload : functions.functions) {
		if (!overload->GetBindLambdaCallback()) {
			continue;
		}
		if (!function.IsLegacyFunctionCall()) {
			return MatchLambdaCall(functions, function, !function.UsesPositionalLambdaArguments(), error,
			                       &ordinary_shape_match);
		}
		// Old storage represented argument names as aliases. Legacy calls prefer the positional interpretation.
		auto positional = MatchLambdaCall(functions, function, false, error, &ordinary_shape_match);
		auto &args = function.GetArguments();
		if (positional) {
			auto &lambda = args[positional->call_index].GetExpression();
			if (lambda.GetExpressionClass() == ExpressionClass::LAMBDA &&
			    std::none_of(args.begin(), args.end(), [&](const FunctionArgument &arg) {
				    auto &expression = arg.GetExpression();
				    return &expression != &lambda && expression.GetExpressionClass() == ExpressionClass::LAMBDA &&
				           expression.Cast<LambdaExpression>().GetLambdaSyntaxType() ==
				               LambdaSyntaxType::LAMBDA_KEYWORD;
			    })) {
				return positional;
			}
		}
		for (auto &arg : args) {
			if (arg.HasName()) {
				ErrorData named_error;
				auto named = MatchLambdaCall(functions, function, true, named_error, &ordinary_shape_match);
				if (named) {
					error = ErrorData();
					return named;
				}
				break;
			}
		}
		return positional;
	}
	error = BinderException(function, "This scalar function does not support lambdas!");
	return nullopt;
}

} // namespace

ForwardedLambdaBinding LegacyNamedLambda::GetForwardedBinding(const ScalarFunctionSet &functions,
                                                              const FunctionExpression &function,
                                                              const vector<bool> &forwarded_arguments) {
	D_ASSERT(forwarded_arguments.size() == function.GetArguments().size());
	D_ASSERT(function.IsLegacyFunctionCall() || function.UsesPositionalLambdaArguments());
	auto &args = function.GetArguments();
	ForwardedLambdaBinding result;
	if (std::any_of(args.begin(), args.end(), [](const FunctionArgument &arg) {
		    auto &expression = arg.GetExpression();
		    return expression.GetExpressionClass() == ExpressionClass::LAMBDA &&
		           expression.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD;
	    })) {
		// A literal keyword lambda already fixes the slot before substitution.
		return result;
	}
	ErrorData error;
	bool positional_ordinary = false;
	auto positional = MatchLambdaCall(functions, function, false, error, &positional_ordinary);
	if (!positional) {
		return result;
	}
	const auto positional_index = positional->call_index;
	const bool positional_forwarded = forwarded_arguments[positional_index];
	bool named_ordinary = false;
	error = ErrorData();
	auto named = MatchLambdaCall(functions, function, true, error, &named_ordinary);
	if (named && named->call_index == positional_index && named->callback_arguments == positional->callback_arguments &&
	    named->overload_indices == positional->overload_indices) {
		// The original spelling already selects the same lambda binding.
		return result;
	}
	if (positional_forwarded && (positional_ordinary || named_ordinary)) {
		// No single plain SQL call is guaranteed to preserve both lambda and value substitutions.
		result.ambiguous = true;
		return result;
	}
	if (function.UsesPositionalLambdaArguments()) {
		result.positional_argument = positional_forwarded ? optional_idx(positional_index) : optional_idx();
		return result;
	}
	const auto could_be_lambda = [&](idx_t index) {
		return forwarded_arguments[index] ||
		       args[index].GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA;
	};
	if (named && named->call_index != positional_index && could_be_lambda(positional_index) &&
	    could_be_lambda(named->call_index) && (positional_forwarded || forwarded_arguments[named->call_index])) {
		// Pre-v2 calls can select either slot after macro substitution.
		result.ambiguous = true;
		return result;
	}
	if (positional_forwarded) {
		result.positional_argument = positional_index;
	}
	return result;
}

bool LegacyNamedLambda::PreservesBinding(const ScalarFunctionSet &functions, const FunctionExpression &function,
                                         StorageVersion storage_version, bool can_forward_lambda,
                                         optional_ptr<const MacroFunction> macro) {
	const bool positional_only = storage_version >= StorageVersion::V2_0_0;
	auto &args = function.GetArguments();
	auto could_be_lambda = [&](idx_t index) {
		auto &expression = args[index].GetExpression();
		if (!can_forward_lambda || expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return expression.GetExpressionClass() == ExpressionClass::LAMBDA;
		}
		// Pre-v2 storage also binds ordinary calls positionally.
		auto &column = expression.Cast<ColumnRefExpression>();
		if (positional_only && macro && !column.IsQualified()) {
			for (idx_t i = 0; i < macro->types.size(); i++) {
				if (macro->parameters[i]->Cast<ColumnRefExpression>().GetColumnName() == column.GetColumnName()) {
					// A typed parameter wraps its argument in a cast before overload selection.
					return macro->types[i].id() == LogicalTypeId::UNKNOWN;
				}
			}
		}
		return true;
	};
	ErrorData error;
	bool ordinary_shape_match = false;
	auto positional = MatchLambdaCall(functions, function, false, error, &ordinary_shape_match);
	const bool positional_lambda = positional && could_be_lambda(positional->call_index);
	if (!positional_only && !positional_lambda) {
		return true;
	}
	error = ErrorData();
	auto named = MatchLambdaCall(functions, function, true, error, &ordinary_shape_match);
	if (positional_only && !positional_lambda && !(named && could_be_lambda(named->call_index))) {
		return true;
	}
	if (!named || !positional) {
		return false;
	}
	if (named->call_index != positional->call_index) {
		auto &named_lambda = args[named->call_index].GetExpression();
		// A stored keyword in a different slot forces the legacy reader to take the named path.
		return !positional_only && storage_version >= StorageVersion::V1_3_0 &&
		       named_lambda.GetExpressionClass() == ExpressionClass::LAMBDA &&
		       named_lambda.Cast<LambdaExpression>().GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD;
	}
	if (named->callback_arguments != positional->callback_arguments) {
		return false;
	}

	// Names can exclude an overload even when both layouts agree on the lambda callback.
	vector<FunctionCallArgument> named_arguments;
	vector<FunctionCallArgument> positional_arguments;
	for (auto &arg : args) {
		named_arguments.emplace_back(LogicalType::UNKNOWN, arg.GetName());
		positional_arguments.emplace_back(LogicalType::UNKNOWN);
	}
	FunctionCallArguments named_call(std::move(named_arguments));
	FunctionCallArguments positional_call(std::move(positional_arguments));
	for (idx_t i = 0; i < functions.GetOverloadCount(); i++) {
		auto overload = functions.GetSharedOverload(i);
		auto named_shape = FunctionBinder::MatchOverloadShape(i, overload, named_call);
		auto positional_shape = FunctionBinder::MatchOverloadShape(i, overload, positional_call);
		auto named_mapping = std::get_if<vector<idx_t>>(&named_shape);
		auto positional_mapping = std::get_if<vector<idx_t>>(&positional_shape);
		if (bool(named_mapping) != bool(positional_mapping) ||
		    (named_mapping && *named_mapping != *positional_mapping)) {
			return false;
		}
	}
	return true;
}

optional_idx ExpressionBinder::GetLambdaArgumentIndex(const ScalarFunctionSet &functions,
                                                      const FunctionExpression &function) {
	bool use_argument_names;
	return GetLambdaArgumentIndex(functions, function, use_argument_names, nullptr, LambdaSyntax::ENABLE_SINGLE_ARROW);
}

optional_idx ExpressionBinder::GetLambdaArgumentIndex(const ScalarFunctionSet &functions,
                                                      const FunctionExpression &function, bool &use_argument_names,
                                                      optional_ptr<ColumnQualifier> qualifier,
                                                      optional<LambdaSyntax> syntax,
                                                      optional_ptr<optional_idx> unresolved_arrow) {
	ErrorData error;
	bool ordinary_shape_match = false;
	auto binding = ResolveLambdaCall(functions, function, error, ordinary_shape_match);
	if (!binding) {
		return optional_idx();
	}
	use_argument_names = binding->use_argument_names;
	if (ordinary_shape_match) {
		auto matches = CanBindArrow(functions, function, *binding, qualifier, syntax);
		if (!matches && unresolved_arrow) {
			*unresolved_arrow = binding->call_index;
		}
		if (!matches.value_or(false)) {
			return optional_idx();
		}
	}
	return binding->call_index;
}

BindResult ExpressionBinder::BindLambdaFunction(const FunctionExpression &function, ScalarFunctionCatalogEntry &func,
                                                idx_t depth) {
	ErrorData error;
	bool ordinary_shape_match = false;
	auto binding = ResolveLambdaCall(func.functions, function, error, ordinary_shape_match);
	auto &args = function.GetArguments();
	if (!binding) {
		if (error.HasError()) {
			return BindResult(std::move(error));
		}
		if (ordinary_shape_match) {
			return BindResult("This scalar function does not support lambdas!");
		}
		// Report arity errors with bound argument types when a keyword lambda rules out the JSON fallback.
		// Named shape errors do not depend on the types.
		const bool use_argument_names = !function.IsLegacyFunctionCall() && !function.UsesPositionalLambdaArguments();
		const bool keyword_lambda = function.IsLambdaFunction()->Cast<LambdaExpression>().GetLambdaSyntaxType() ==
		                            LambdaSyntaxType::LAMBDA_KEYWORD;
		const bool bind_types =
		    keyword_lambda &&
		    (!use_argument_names ||
		     std::none_of(args.begin(), args.end(), [](const FunctionArgument &arg) { return arg.HasName(); }));
		vector<FunctionCallArgument> arguments;
		arguments.reserve(args.size());
		for (auto &arg : args) {
			auto &expression = arg.GetExpression();
			const bool is_lambda = expression.GetExpressionClass() == ExpressionClass::LAMBDA &&
			                       (!bind_types || expression.Cast<LambdaExpression>().GetLambdaSyntaxType() ==
			                                           LambdaSyntaxType::LAMBDA_KEYWORD);
			LogicalType type = is_lambda ? LogicalType::LAMBDA : LogicalType::UNKNOWN;
			if (!is_lambda && bind_types) {
				auto bound = BindChild(expression, depth, error, arg.GetName());
				if (error.HasError()) {
					return BindResult(std::move(error));
				}
				type = GetExpressionReturnType(*bound);
			}
			arguments.emplace_back(std::move(type), use_argument_names ? arg.GetName() : Identifier(),
			                       expression.GetQueryLocation());
		}
		// An ordinary ANY overload can accept LAMBDA, but cannot bind a keyword lambda.
		ScalarFunctionSet lambda_functions(func.functions.GetName());
		for (auto &overload : func.functions.functions) {
			if (overload->GetBindLambdaCallback()) {
				lambda_functions.AddFunction(overload);
			}
		}
		auto selection =
		    FunctionBinder::SelectFunction(nullptr, lambda_functions, FunctionCallArguments(std::move(arguments)));
		return BindResult(selection.GetError());
	}
	const auto lambda_expr_idx = binding->call_index;
	if (args[lambda_expr_idx].GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
		return BindResult("This scalar function requires a lambda expression!");
	}
	auto &lambda_arg = args[lambda_expr_idx];
	auto &lambda_expr = lambda_arg.GetExpression().Cast<LambdaExpression>();

	if (ordinary_shape_match && !HasValidLambdaParameters(lambda_expr)) {
		return BindResult(LambdaExpression::InvalidParametersErrorMessage());
	}

	bool preserve_lambda = false;
	if (lambda_arg.stored_lambda && binding->use_argument_names) {
		ErrorData positional_error;
		auto positional = MatchLambdaCall(func.functions, function, false, positional_error);
		preserve_lambda = positional && positional->call_index != lambda_expr_idx &&
		                  args[positional->call_index].GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA;
	}

	vector<unique_ptr<Expression>> bound_children(args.size());

	for (idx_t i = 0; i < args.size(); i++) {
		if (i == lambda_expr_idx) {
			continue;
		}

		auto &arg = args[i];
		if (arg.GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA) {
			auto &other = arg.GetExpression().Cast<LambdaExpression>();
			const bool json_arrow = other.GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD;
			if (json_arrow) {
				bound_children[i] = BindChild(other, depth, error, arg.GetName());
			}
			// Only a keyword lambda disambiguates the call from JSON before the children bind.
			if (!json_arrow ||
			    (error.HasError() && lambda_expr.GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD)) {
				return BindResult("No function matches the given name and argument types. "
				                  "You might need to add explicit type casts.");
			}
		} else {
			bound_children[i] = BindChild(arg.GetExpression(), depth, error, arg.GetName());
		}
		if (error.HasError()) {
			return BindResult(std::move(error));
		}
	}

	auto lambda_functions = LambdaOverloads(func.functions, *binding);
	if (ordinary_shape_match) {
		// A lambda callback can throw on incompatible input types before the JSON fallback runs.
		vector<FunctionCallArgument> call;
		for (idx_t i = 0; i < args.size(); i++) {
			auto type = i == lambda_expr_idx ? LogicalType::LAMBDA : GetExpressionReturnType(*bound_children[i]);
			call.emplace_back(std::move(type), binding->use_argument_names ? args[i].GetName() : Identifier());
		}
		auto selection =
		    FunctionBinder::SelectFunction(context, lambda_functions, FunctionCallArguments(std::move(call)));
		if (!selection) {
			return BindResult(selection.GetError());
		}
	}

	auto bind_lambda_function = binding->callback;

	auto function_child_types = vector<LogicalType>::WithCapacity(binding->callback_arguments.size());
	for (auto &argument : binding->callback_arguments) {
		if (!argument.call_index.IsValid()) {
			function_child_types.push_back(argument.default_type);
		} else if (argument.call_index.GetIndex() == lambda_expr_idx) {
			function_child_types.emplace_back(LogicalType::LAMBDA);
		} else {
			function_child_types.push_back(bound_children[argument.call_index.GetIndex()]->GetReturnType());
		}
	}

	// the aliases of list_reduce (e.g. reduce) are separate catalog entries
	const bool is_list_reduce = func.name == "list_reduce" || func.alias_of == "list_reduce";

	BindResult bind_lambda_result =
	    BindExpression(lambda_expr, depth, function_child_types, &bind_lambda_function, nullptr);
	bind_lambda_function_t override_bind_lambda_storage = nullptr;
	optional_ptr<bind_lambda_function_t> capture_bind_lambda = &bind_lambda_function;
	unique_ptr<BindLambdaContext> override_bind_lambda_context;
	auto capture_child_types = function_child_types;

	if (bind_lambda_result.HasError()) {
		return BindResult(bind_lambda_result.error);
	}
	auto bind_lambda_expression =
	    [&](const LambdaExpression &expr, idx_t lambda_depth, const vector<LogicalType> &types,
	        optional_ptr<bind_lambda_function_t> bind_lambda_fn, optional_ptr<BindLambdaContext> bind_lambda_context) {
		    return BindExpression(expr, lambda_depth, types, bind_lambda_fn, bind_lambda_context);
	    };

	if (is_list_reduce) {
		// list_reduce requires binding the lambda function a second time as there is a cyclical dependency between its
		// acc parameter type and its return type. This is resolved by initially binding it with acc = initial, and then
		// rebinding it with acc = return type
		auto rebind_result = MaybeRebindListReduceLambda(context, binder.GetDecimalWidthLimit(), depth,
		                                                 function_child_types, bind_lambda_function, bind_lambda_result,
		                                                 bind_lambda_expression, nullptr, lambda_expr);
		if (rebind_result.did_rebind) {
			capture_child_types = std::move(rebind_result.capture_child_types);
			override_bind_lambda_context = std::move(rebind_result.override_bind_lambda_context);
			if (rebind_result.override_bind_lambda) {
				override_bind_lambda_storage = rebind_result.override_bind_lambda;
				capture_bind_lambda = &override_bind_lambda_storage;
			} else {
				capture_bind_lambda = &bind_lambda_function;
			}
		}
	}

	// successfully bound: keep the bound lambda alongside the other bound children
	auto alias = args[lambda_expr_idx].GetExpression().GetAlias();
	bind_lambda_result.expression->SetAlias(std::move(alias));

	bound_children[lambda_expr_idx] = std::move(bind_lambda_result.expression);

	if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES) {
		return BindResult(make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}

	// capture the (lambda) columns
	auto &bound_lambda_expr = bound_children[lambda_expr_idx]->Cast<BoundLambdaExpression>();
	CaptureLambdaColumns(bound_lambda_expr, bound_lambda_expr.LambdaExprMutable(), capture_bind_lambda,
	                     override_bind_lambda_context, capture_child_types);

	vector<pair<Identifier, unique_ptr<Expression>>> arguments;
	arguments.reserve(args.size());
	for (idx_t i = 0; i < args.size(); i++) {
		arguments.emplace_back(binding->use_argument_names ? args[i].GetName() : Identifier(),
		                       std::move(bound_children[i]));
	}
	FunctionBinder function_binder(binder);
	auto result = function_binder.BindScalarFunction(lambda_functions, std::move(arguments), error,
	                                                 function.IsOperator(), &binder);
	if (!result) {
		error.AddQueryLocation(function);
		error.Throw();
	}

	if (preserve_lambda ||
	    (lambda_arg.stored_lambda && lambda_expr.GetLambdaSyntaxType() == LambdaSyntaxType::SINGLE_ARROW_STORAGE)) {
		*lambda_arg.stored_lambda = true;
	}
	if (result->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return BindResult(std::move(result));
	}
	auto &bound_function_expr = result->Cast<BoundFunctionExpression>();

	// the lambda expression stays in the children, so that the argument positions do not shift.
	// it has no runtime value - the expression executor fills its slot with a constant placeholder
	auto &bound_lambda = bound_function_expr.GetChildrenMutable()[binding->child_index]->Cast<BoundLambdaExpression>();

	// push back (in reverse order) any nested lambda parameters so that we can later use them in the lambda
	// expression (rhs). This happens after we bound the lambda expression of this depth. So it is relevant for
	// correctly binding lambdas one level 'out'. Therefore, the current parameter count does not matter here.
	if (lambda_bindings) {
		idx_t offset = 0;

		for (idx_t i = lambda_bindings->size(); i > 0; i--) {
			auto &binding = (*lambda_bindings)[i - 1];
			auto &column_names = binding.GetColumnNames();
			auto &column_types = binding.GetColumnTypes();
			D_ASSERT(column_names.size() == column_types.size());

			for (idx_t column_idx = column_names.size(); column_idx > 0; column_idx--) {
				auto bound_lambda_param = make_uniq<BoundReferenceExpression>(column_names[column_idx - 1],
				                                                              column_types[column_idx - 1], offset);
				offset++;
				bound_function_expr.GetChildrenMutable().push_back(std::move(bound_lambda_param));
			}
		}
	}

	// push back the captures into the children vector
	for (auto &capture : bound_lambda.CapturesMutable()) {
		bound_function_expr.GetChildrenMutable().push_back(std::move(capture));
	}
	// the lambda stays in the children, so it must not hold on to the moved-from capture slots
	bound_lambda.CapturesMutable().clear();

	return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindAggregate(const FunctionExpression &expr, AggregateFunctionCatalogEntry &function,
                                           idx_t depth) {
	return BindUnsupportedExpression(expr, depth, UnsupportedAggregateMessage());
}

BindResult ExpressionBinder::BindWindow(const FunctionExpression &expr, WindowFunctionCatalogEntry &function,
                                        idx_t depth) {
	return BindUnsupportedExpression(expr, depth, UnsupportedWindowMessage());
}

BindResult ExpressionBinder::BindUnnest(const FunctionExpression &expr, idx_t depth, bool root_expression) {
	return BindUnsupportedExpression(expr, depth, UnsupportedUnnestMessage());
}

void ExpressionBinder::ThrowIfUnnestInLambda(const ColumnBinding &column_binding) {
}

string ExpressionBinder::UnsupportedAggregateMessage() {
	return "Aggregate functions are not supported here";
}

string ExpressionBinder::UnsupportedWindowMessage() {
	return "Window functions are not supported here";
}

string ExpressionBinder::UnsupportedUnnestMessage() {
	return "UNNEST not supported here";
}

optional_ptr<CatalogEntry> ExpressionBinder::GetCatalogEntry(const Identifier &catalog, const Identifier &schema,
                                                             const EntryLookupInfo &lookup_info,
                                                             OnEntryNotFound on_entry_not_found) {
	return binder.GetCatalogEntry(catalog, schema, lookup_info, on_entry_not_found);
}

optional_ptr<CatalogEntry> ExpressionBinder::GetCatalogEntry(const EntryLookupInfo &lookup_info,
                                                             OnEntryNotFound on_entry_not_found) {
	return binder.GetCatalogEntry(lookup_info, on_entry_not_found);
}

} // namespace duckdb
