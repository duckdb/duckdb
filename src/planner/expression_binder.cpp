#include "duckdb/planner/expression_binder.hpp"

#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/function/match_recognize.hpp"

#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/list.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

void ExpressionBinder::SetCatalogLookupCallback(catalog_entry_callback_t callback) {
	binder.SetCatalogLookupCallback(std::move(callback));
}

ExpressionBinder::ExpressionBinder(Binder &binder, ClientContext &context) : binder(binder), context(context) {
	InitializeStackCheck();
}

ExpressionBinder::~ExpressionBinder() {
}

void ExpressionBinder::BindForTableNames(Binder &binder, unique_ptr<ParsedExpression> expr) {
	ExpressionBinder expression_binder(binder, binder.context);
	expression_binder.binding_for_table_names = true;
	expression_binder.Bind(*expr);
}

InaccessibleLambdaBindings::InaccessibleLambdaBindings(ExpressionBinder &binder_p, bool in_window)
    : binder(binder_p), previous_count(binder.inaccessible_lambda_binding_count),
      previous_in_window(binder.lambda_bindings_inaccessible_in_window) {
	binder.inaccessible_lambda_binding_count = binder.lambda_bindings ? binder.lambda_bindings->size() : 0;
	binder.lambda_bindings_inaccessible_in_window = in_window;
}

InaccessibleLambdaBindings::~InaccessibleLambdaBindings() {
	binder.inaccessible_lambda_binding_count = previous_count;
	binder.lambda_bindings_inaccessible_in_window = previous_in_window;
}

void ExpressionBinder::InitializeStackCheck() {
	static constexpr idx_t INITIAL_DEPTH = 5;
	if (binder.HasEnclosingScope()) {
		stack_depth = binder.GetInnermostScope().stack_depth + INITIAL_DEPTH;
	} else {
		stack_depth = INITIAL_DEPTH;
	}
}

void ExpressionBinder::ContinueStackDepth(const ExpressionBinder &parent) {
	stack_depth = parent.stack_depth;
}

StackChecker<ExpressionBinder> ExpressionBinder::StackCheck(const ParsedExpression &expr, idx_t extra_stack) {
	D_ASSERT(stack_depth != DConstants::INVALID_INDEX);
	auto max_expression_depth = Settings::Get<MaxExpressionDepthSetting>(context);
	if (stack_depth + extra_stack >= max_expression_depth) {
		throw BinderException("Max expression depth limit of %lld exceeded. Use \"SET max_expression_depth TO x\" to "
		                      "increase the maximum expression depth.",
		                      max_expression_depth);
	}
	return StackChecker<ExpressionBinder>(*this, extra_stack);
}

BindResult ExpressionBinder::BindExpression(const ParsedExpression &expr, idx_t depth, bool root_expression) {
	auto stack_checker = StackCheck(expr);

	if (binder.HasEnclosingScope()) {
		// an expression an enclosing query groups by is a reference to that group, e.g. `(SELECT x::DATE)`
		// inside a query that groups by `x::DATE`
		auto owner = ResolveOuterGroupOwner(expr);
		if (owner.IsValid()) {
			return BindGroupInEnclosingScope(expr, owner.GetIndex(), depth);
		}
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BETWEEN:
		return BindExpression(expr.Cast<BetweenExpression>(), depth);
	case ExpressionClass::CASE:
		return BindExpression(expr.Cast<CaseExpression>(), depth);
	case ExpressionClass::CAST:
		return BindExpression(expr.Cast<CastExpression>(), depth);
	case ExpressionClass::COLLATE:
		return BindExpression(expr.Cast<CollateExpression>(), depth);
	case ExpressionClass::COLUMN_REF:
		return BindExpression(expr.Cast<ColumnRefExpression>(), depth, root_expression);
	case ExpressionClass::LAMBDA_REF:
		return BindExpression(expr.Cast<LambdaRefExpression>(), depth);
	case ExpressionClass::COMPARISON:
		return BindExpression(expr.Cast<ComparisonExpression>(), depth);
	case ExpressionClass::CONJUNCTION:
		return BindExpression(expr.Cast<ConjunctionExpression>(), depth);
	case ExpressionClass::CONSTANT:
		return BindExpression(expr.Cast<ConstantExpression>(), depth);
	case ExpressionClass::TYPE:
		return BindExpression(expr.Cast<TypeExpression>(), depth);
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		if (IsUnnestFunction(function.FunctionName())) {
			// special case, not in catalog
			return BindUnnest(function, depth, root_expression);
		}
		if (function.FunctionName() == MATCH_RECOGNIZE_RUNNING_MARKER ||
		    function.FunctionName() == MATCH_RECOGNIZE_FINAL_MARKER) {
			// RUNNING and FINAL say how much of a match the call below them reads, and only the
			// MEASURES binder knows what a match is
			return BindResult(BinderException::Unsupported(
			    function, "RUNNING and FINAL are only meaningful in the MEASURES of a MATCH_RECOGNIZE"));
		}
		return BindExpression(function, depth);
	}
	case ExpressionClass::LAMBDA: {
		const vector<LogicalType> function_child_types;
		return BindExpression(expr.Cast<LambdaExpression>(), depth, function_child_types, nullptr, nullptr);
	}
	case ExpressionClass::PATTERN:
		// a row pattern is matched by MATCH_RECOGNIZE rather than evaluated, so it is not an expression
		// anywhere an expression is expected
		return BindResult(BinderException::Unsupported(expr, "A row pattern is only meaningful in the PATTERN "
		                                                     "clause of MATCH_RECOGNIZE"));
	case ExpressionClass::OPERATOR:
		return BindExpression(expr.Cast<OperatorExpression>(), depth);
	case ExpressionClass::SUBQUERY:
		return BindExpression(expr.Cast<SubqueryExpression>(), depth);
	case ExpressionClass::PARAMETER:
		return BindExpression(expr.Cast<ParameterExpression>(), depth);
	case ExpressionClass::POSITIONAL_REFERENCE:
		return BindPositionalReference(expr.Cast<PositionalReferenceExpression>(), depth, root_expression);
	case ExpressionClass::STAR:
		return BindResult(BinderException::Unsupported(expr, "STAR expression is not supported here"));
	case ExpressionClass::WINDOW:
		// a binder that does not handle windows itself reports that they are unsupported here
		return BindUnsupportedExpression(expr, depth, UnsupportedWindowMessage());
	default:
		return BindResult(
		    NotImplementedException("Unimplemented expression class in ExpressionBinder::BindExpression: %s",
		                            EnumUtil::ToString(expr.GetExpressionClass())));
	}
}

BindResult ExpressionBinder::DispatchToScope(idx_t scope, const ParsedExpression &expr, idx_t base_depth) {
	auto result = ScopeAt(scope).BindExpression(expr, base_depth + scope, false);
	if (!result.HasError()) {
		// the reference reaches out of this scope: record it as a correlated column of this binder
		ExtractCorrelatedExpressions(binder, *result.expression);
	}
	return result;
}

BindResult ExpressionBinder::BindInEnclosingScope(const ColumnRefExpression &col_ref, idx_t depth,
                                                  ErrorData local_error) {
	auto bind_error = std::move(local_error);
	// the index of a scope is a depth, so a scope pushed or popped while the search is running would
	// shift every index underneath it
	const auto initial_scope_count = ScopeCount();
	idx_t scope = 1;
	while (scope < initial_scope_count) {
		D_ASSERT(ScopeCount() == initial_scope_count);
		auto resolution = ResolveColumn(col_ref, scope);
		if (!resolution.found) {
			// no scope reaches the name: report it against every scope that was searched
			CombineErrors(bind_error, std::move(resolution.error));
			break;
		}
		// bind the qualified form the scope produced, so that it is recognised by that scope, e.g. a reference to one
		// of its groups
		auto result = resolution.qualified ? DispatchToScope(resolution.depth, *resolution.qualified, depth)
		                                   : DispatchToScope(resolution.depth, col_ref, depth);
		if (!result.HasError()) {
			return result;
		}
		// the scope reaches the name but cannot bind it, e.g. a column shadowing a table alias, so the scopes outside
		// it still get their turn
		CombineErrors(bind_error, std::move(result.error));
		scope = resolution.depth + 1;
	}
	bind_error.AddQueryLocation(col_ref);
	return BindResult(std::move(bind_error));
}

unique_ptr<Expression> ExpressionBinder::BindChild(optional_ptr<const ParsedExpression> expr, idx_t depth,
                                                   ErrorData &error) {
	if (!expr) {
		return nullptr;
	}
	return BindChild(*expr, depth, error);
}

unique_ptr<Expression> ExpressionBinder::BindChild(const ParsedExpression &expr, idx_t depth, ErrorData &error,
                                                   const Identifier &alias) {
	auto result = Bind(expr, depth, false, alias);
	if (result.HasError()) {
		if (!error.HasError()) {
			error = std::move(result.error);
		}
		return nullptr;
	}
	return std::move(result.expression);
}

void ExpressionBinder::ExtractCorrelatedExpressions(Binder &binder, Expression &expr) {
	if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		auto &bound_colref = expr.Cast<BoundColumnRefExpression>();
		if (bound_colref.Depth() > 0) {
			binder.AddCorrelatedColumn(CorrelatedColumnInfo(bound_colref));
		}
	}
	ExpressionIterator::EnumerateChildren(expr,
	                                      [&](Expression &child) { ExtractCorrelatedExpressions(binder, child); });
}

bool ExpressionBinder::ContainsType(const LogicalType &type, LogicalTypeId target) {
	if (type.id() == target) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		auto child_count = StructType::GetChildCount(type);
		for (idx_t i = 0; i < child_count; i++) {
			if (ContainsType(StructType::GetChildType(type, i), target)) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::UNION: {
		auto member_count = UnionType::GetMemberCount(type);
		for (idx_t i = 0; i < member_count; i++) {
			if (ContainsType(UnionType::GetMemberType(type, i), target)) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		return ContainsType(ListType::GetChildType(type), target);
	case LogicalTypeId::ARRAY:
		return ContainsType(ArrayType::GetChildType(type), target);
	default:
		return false;
	}
}

LogicalType ExpressionBinder::ExchangeType(const LogicalType &type, LogicalTypeId target, LogicalType new_type) {
	if (type.id() == target) {
		return new_type;
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		// we make a copy of the child types of the struct here
		auto child_types = StructType::GetChildTypes(type);
		for (auto &child_type : child_types) {
			child_type.second = ExchangeType(child_type.second, target, new_type);
		}
		return type.id() == LogicalTypeId::TUPLE ? LogicalType::TUPLE(std::move(child_types))
		                                         : LogicalType::STRUCT(std::move(child_types));
	}
	case LogicalTypeId::UNION: {
		auto member_types = UnionType::CopyMemberTypes(type);
		for (auto &member_type : member_types) {
			member_type.second = ExchangeType(member_type.second, target, new_type);
		}
		return LogicalType::UNION(std::move(member_types));
	}
	case LogicalTypeId::LIST:
		return LogicalType::LIST(ExchangeType(ListType::GetChildType(type), target, new_type));
	case LogicalTypeId::MAP:
		return LogicalType::MAP(ExchangeType(ListType::GetChildType(type), target, new_type));
	case LogicalTypeId::ARRAY:
		return LogicalType::ARRAY(ExchangeType(ArrayType::GetChildType(type), target, new_type),
		                          ArrayType::GetSize(type));
	default:
		return type;
	}
}

bool ExpressionBinder::ContainsNullType(const LogicalType &type) {
	return ContainsType(type, LogicalTypeId::SQLNULL);
}

LogicalType ExpressionBinder::ExchangeNullType(const LogicalType &type) {
	return ExchangeType(type, LogicalTypeId::SQLNULL, LogicalType::INTEGER);
}

unique_ptr<Expression> ExpressionBinder::Bind(const ParsedExpression &expr, optional_ptr<LogicalType> result_type,
                                              bool root_expression) {
	// bind the main expression - a name that reaches out of this scope is resolved where it occurs
	auto bind_result = Bind(expr, 0, root_expression);
	if (bind_result.HasError()) {
		bind_result.error.Throw();
	}
	unique_ptr<Expression> result = std::move(bind_result.expression);
	if (target_type.id() != LogicalTypeId::INVALID) {
		// the binder has a specific target type: add a cast to that type
		result = BoundCastExpression::AddCastToType(context, std::move(result), target_type);
	} else {
		if (!binder.CanContainNulls()) {
			// SQL NULL type is only used internally in the binder
			// cast to INTEGER if we encounter it outside of the binder
			if (ContainsNullType(result->GetReturnType())) {
				auto exchanged_type = ExchangeNullType(result->GetReturnType());
				result = BoundCastExpression::AddCastToType(context, std::move(result), exchanged_type);
			}
		}
		if (ContainsType(result->GetReturnType(), LogicalTypeId::UNKNOWN)) {
			throw ParameterNotResolvedException();
		}
	}
	if (result_type) {
		*result_type = result->GetReturnType();
	}
	return result;
}

BindResult ExpressionBinder::Bind(const ParsedExpression &expr, idx_t depth, bool root_expression,
                                  const Identifier &alias_p) {
	auto query_location = expr.GetQueryLocation();
	auto &alias = alias_p.IsSet() ? alias_p : expr.GetAlias();
	BindResult result = BindExpression(expr, depth, root_expression);
	if (result.HasError()) {
		return result;
	}
	// carry the location and alias of the parsed node over to the bound expression
	result.expression->SetQueryLocation(query_location);
	if (alias.IsSet()) {
		result.expression->SetAlias(alias);
	}
	return result;
}

BindResult ExpressionBinder::BindUnsupportedExpression(const ParsedExpression &expr, idx_t depth,
                                                       const string &message) {
	if (binding_for_table_names && expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		auto &window = expr.Cast<WindowExpression>();
		EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, window.GetQualifiedName(),
		                       QueryErrorContext(window.GetQueryLocation()));
		auto entry = GetCatalogEntry(lookup, OnEntryNotFound::RETURN_NULL);
		if (entry && entry->type == CatalogType::MACRO_ENTRY) {
			return BindWindowMacro(window, entry->Cast<ScalarMacroCatalogEntry>(), depth);
		}
		VerifyWindowFunction(window, entry);
	}
	// Bind the children for their dependencies and errors. COUNT(tbl.*) uses a star as syntax.
	const bool qualified_count = binding_for_table_names && Binder::IsQualifiedCountStar(expr);
	ErrorData result;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		if (!qualified_count || child.GetExpressionClass() != ExpressionClass::STAR) {
			(void)BindChild(child, depth, result);
		}
	});
	if (result.HasError()) {
		return BindResult(std::move(result));
	}
	if (binding_for_table_names) {
		return BindResult(make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}
	return BindResult(BinderException::Unsupported(expr, message));
}

bool ExpressionBinder::IsUnnestFunction(const Identifier &function_name) {
	return function_name == "unnest" || function_name == "unlist";
}

bool ExpressionBinder::IsPotentialAlias(const ColumnRefExpression &colref) {
	// traditional alias (unqualified), or qualified with table name "alias"
	if (!colref.IsQualified()) {
		return true;
	}
	if (colref.ColumnNames().size() == 2) {
		return colref.ColumnNames()[0] == "alias";
	}
	return false;
}

} // namespace duckdb
