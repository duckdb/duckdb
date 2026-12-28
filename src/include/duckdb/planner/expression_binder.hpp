//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/stack_checker.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/parser/expression/lambdaref_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/tokens.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/function/scalar_function_decl.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/common/enums/collation_type.hpp"

namespace duckdb {

enum class LambdaSyntaxType : uint8_t;

class Binder;
class ClientContext;
class ColumnQualifier;
class QueryNode;

class ScalarFunctionCatalogEntry;
class AggregateFunctionCatalogEntry;
class WindowFunctionCatalogEntry;
class ScalarMacroCatalogEntry;
class MacroFunction;
class CatalogEntry;
class SimpleFunction;
class HavingBinder;
class ColumnAliasBinder;
struct QualifiedName;
class LogicalOperator;
class LogicalProjection;
class LogicalAggregate;

struct TrySubqueryPlanIndexes;
struct DummyBinding;
struct LanguageArgumentState;
struct SelectBindState;

struct BoundColumnReferenceInfo {
	Identifier name;
	QueryLocation query_location;
};

//! The outcome of resolving a name against the chain of enclosing query scopes
struct ColumnResolution {
	//! Whether some scope in the chain resolves the name
	bool found = false;
	//! The index of the resolving scope, i.e. the depth a reference to it binds at
	idx_t depth = 0;
	//! The qualified replacement produced by the resolving scope
	unique_ptr<ParsedExpression> qualified;
	//! The errors of every probed scope, combined - only set when the name is not found
	ErrorData error;
};

struct BindResult {
	BindResult() {
	}
	explicit BindResult(const Exception &ex) : error(ex) {
	}
	explicit BindResult(const string &error_msg) : error(ExceptionType::BINDER, error_msg) {
	}
	explicit BindResult(ErrorData error) : error(std::move(error)) {
	}
	explicit BindResult(unique_ptr<Expression> expr) : expression(std::move(expr)) {
	}

	bool HasError() const {
		return error.HasError();
	}
	void SetError(const string &error_message) {
		error = ErrorData(ExceptionType::BINDER, error_message);
	}

	unique_ptr<Expression> expression;
	ErrorData error;
};

class ExpressionBinder {
	friend class StackChecker<ExpressionBinder>;

public:
	ExpressionBinder(Binder &binder, ClientContext &context);
	virtual ~ExpressionBinder();

	virtual bool TryResolveAliasReference(const ColumnRefExpression &colref, idx_t depth, bool root_expression,
	                                      BindResult &result) {
		return false;
	}

	virtual bool IsLateralBinder() const {
		return false;
	}

	Binder &GetBinder() const {
		return binder;
	}

	// Returns true if the ColumnRef could be an alias reference (unqualified or qualified with table name "alias")
	static bool IsPotentialAlias(const ColumnRefExpression &colref);

	//! The target type that should result from the binder. If the result is not of this type, a cast to this type will
	//! be added. Defaults to INVALID.
	LogicalType target_type;

	optional_ptr<DummyBinding> macro_binding;
	optional_ptr<vector<DummyBinding>> lambda_bindings;
	//! The number of (outer) lambda bindings whose parameters can not be referenced, e.g. inside an aggregate
	idx_t inaccessible_lambda_binding_count = 0;
	//! Whether it is a window function that makes them inaccessible
	bool lambda_bindings_inaccessible_in_window = false;

public:
	unique_ptr<Expression> Bind(const ParsedExpression &expr, optional_ptr<LogicalType> result_type = nullptr,
	                            bool root_expression = true);

	//! Returns whether or not any columns have been bound by the expression binder
	bool HasBoundColumns() {
		return !bound_columns.empty();
	}
	const vector<BoundColumnReferenceInfo> &GetBoundColumns() {
		return bound_columns;
	}
	void TruncateBoundColumns(idx_t count) {
		if (bound_columns.size() > count) {
			bound_columns.resize(count);
		}
	}

	void SetCatalogLookupCallback(catalog_entry_callback_t callback);
	//! Bind the expression at the given depth, returning the bound expression or the error
	//! Binds the expression - the bound expression gets the given alias, or that of the parsed expression if empty
	[[nodiscard]] BindResult Bind(const ParsedExpression &expr, idx_t depth, bool root_expression = false,
	                              const Identifier &alias = Identifier());

	//! Returns the STRUCT_EXTRACT operator expression
	unique_ptr<ParsedExpression> CreateStructExtract(unique_ptr<ParsedExpression> base, const Identifier &field_name);

	BindResult BindQualifiedColumnName(const ColumnRefExpression &colref, const Identifier &table_name);

	//! Entry point for qualifying the column references of the expression
	static void QualifyColumnNames(Binder &binder, unique_ptr<ParsedExpression> &expr,
	                               optional_ptr<ColumnAliasBinder> alias_binder = nullptr);
	static void QualifyColumnNames(ExpressionBinder &binder, unique_ptr<ParsedExpression> &expr);
	static void QualifyColumnNames(HavingBinder &having_binder, unique_ptr<ParsedExpression> &expr);

	//! Create the qualifier that resolves names against this binder's scope, with this binder's hooks
	virtual unique_ptr<ColumnQualifier> CreateColumnQualifier();

	//! Whether this scope groups by the given expression, i.e. whether a reference to it resolves to a group
	virtual bool MatchesGroup(const ParsedExpression &expr);
	//! Whether this scope groups by the given expression and the bound group contains no subquery - the scopes
	//! a subquery resolves in are only known once bound, e.g. when it is hidden in a macro
	virtual bool MatchesGroupWithoutSubquery(const ParsedExpression &expr);
	//! Whether this scope groups by an expression other than a plain column reference
	virtual bool HasCompoundGroups();
	//! Resolve a simple CASE predicate supplied by a repeatable grouping key in this scope.
	virtual unique_ptr<Expression> TryBindCasePredicate(const ParsedExpression &predicate, idx_t depth) {
		return nullptr;
	}

	//! Whether the name matches a select-list alias of this scope. Such a scope owns the name even
	//! though qualification cannot resolve it, and it is the one that reports any error.
	virtual bool ClaimsAlias(const ColumnRefExpression &colref);

	//! Unify the types of two bound operands and build the bound comparison over them
	unique_ptr<Expression> CreateBoundComparison(ExpressionType comparison_type, unique_ptr<Expression> left,
	                                             unique_ptr<Expression> right, ErrorData &error);

	static bool PushCollation(ClientContext &context, unique_ptr<Expression> &source, const LogicalType &sql_type,
	                          CollationType type = CollationType::ALL_COLLATIONS);
	static void TestCollation(ClientContext &context, const string &collation);

	//! The query scopes an expression can be resolved against, innermost first: this binder followed by
	//! its enclosing scopes. The index of a scope is the depth a reference bound against it receives.
	idx_t ScopeCount() const;
	ExpressionBinder &ScopeAt(idx_t depth);

	//! Resolve a column reference against the scopes at or beyond the given depth, without binding it.
	//! Resolution consults exactly what a real bind against a scope would, by reusing the qualifier
	//! that scope builds for itself.
	ColumnResolution ResolveColumn(const ColumnRefExpression &colref, idx_t start);
	//! The scope that owns an aggregate: the innermost one at or beyond `start` in which any of its
	//! arguments resolves a column. Invalid when no argument resolves a column at or beyond `start` -
	//! at `start == 0` that pins a constant-only aggregate to the scope it appears in.
	optional_idx ResolveAggregateOwner(const FunctionExpression &aggregate, idx_t start);
	//! The innermost scope at or beyond `start` in which any column of the expression resolves
	optional_idx ResolveExpressionOwner(const ParsedExpression &expr, idx_t start);
	//! The innermost scope at or beyond `start` in which any of the columns resolves
	optional_idx ResolveOwner(vector<const_reference<ColumnRefExpression>> &columns, idx_t start);
	//! The enclosing scope that owns all of the expression's columns and groups by the expression, if any
	optional_idx ResolveOuterGroupOwner(const ParsedExpression &expr);
	//! Bind an expression as a reference to the group of the enclosing scope `owner`
	BindResult BindGroupInEnclosingScope(const ParsedExpression &expr, idx_t owner, idx_t depth);
	//! The innermost scope at or beyond `start` whose groups all of the expressions match
	optional_idx ResolveOuterGroup(const vector<const_reference<ParsedExpression>> &expressions, idx_t start);
	//! Merge the error of a newly probed scope into the error accumulated over the previous ones,
	//! preferring a missing column over any other error and merging the candidate bindings
	static void CombineErrors(ErrorData &current, ErrorData new_error);

	//! Bind the expression in the scope at the given depth, so that the semantics of that scope apply,
	//! and register the correlated columns of the result on this binder
	BindResult DispatchToScope(idx_t scope, const ParsedExpression &expr, idx_t base_depth);

	//! Bind a column that does not resolve in this scope against the innermost enclosing scope that does.
	//! A scope that resolves the name but cannot bind it is passed over, and the search continues outward.
	BindResult BindInEnclosingScope(const ColumnRefExpression &col_ref, idx_t depth, ErrorData local_error);

	//! Bind an aggregate owned by an enclosing scope, starting at the given scope. Ownership follows from
	//! column resolutions, which are only a lower bound, so a scope that owns the aggregate but cannot
	//! bind it is passed over and the search continues outward.
	BindResult BindAggregateInEnclosingScope(const FunctionExpression &aggregate, idx_t owner, idx_t depth);

	//! Bind a GROUPING owned by an enclosing scope, starting at the given scope. A scope that groups by
	//! all of the arguments can still fail to bind them, so it is passed over like any other.
	BindResult BindGroupingInEnclosingScope(const OperatorExpression &op,
	                                        const vector<const_reference<ParsedExpression>> &children, idx_t owner,
	                                        idx_t depth);

	//! Bind a child expression, returning it. A child that fails to bind returns null;
	//! the first error encountered is recorded in the accumulator.
	[[nodiscard]] unique_ptr<Expression> BindChild(const ParsedExpression &expr, idx_t depth, ErrorData &error,
	                                               const Identifier &alias = Identifier());
	//! Bind an optional child expression, returning null for a null child
	[[nodiscard]] unique_ptr<Expression> BindChild(optional_ptr<const ParsedExpression> expr, idx_t depth,
	                                               ErrorData &error);
	static void ExtractCorrelatedExpressions(Binder &binder, Expression &expr);

	static bool ContainsNullType(const LogicalType &type);
	static LogicalType ExchangeNullType(const LogicalType &type);
	static bool ContainsType(const LogicalType &type, LogicalTypeId target);
	static LogicalType ExchangeType(const LogicalType &type, LogicalTypeId target, LogicalType new_type);

	//! Bind the given expression. Unlike Bind(), this does not carry over the alias and query location.
	//! Exposed to be used from sub-binders that aren't subclasses of ExpressionBinder.
	virtual BindResult BindExpression(const ParsedExpression &expr, idx_t depth, bool root_expression = false);

	//! FIXME: Generalise this for extensibility.
	//! Recursively replaces macro parameters with the provided input parameters.
	void ReplaceMacroParameters(unique_ptr<ParsedExpression> &expr, vector<identifier_set_t> &lambda_params);
	//! Replaces macro parameters in a query node, including the bodies of the macros of its WITH clauses
	void ReplaceMacroParameters(QueryNode &node, vector<identifier_set_t> &lambda_params);
	//! Enables special-handling of lambda parameters during macro replacement by tracking them in the lambda_params
	//! vector.
	void ReplaceMacroParametersInLambda(FunctionExpression &function, vector<identifier_set_t> &lambda_params);
	//! Replace the parameters of a macro body with the arguments the binding carries
	void SubstituteMacroParameters(unique_ptr<ParsedExpression> &expr, DummyBinding &binding);

	static LogicalType GetExpressionReturnType(const Expression &expr);

	virtual unique_ptr<ParsedExpression> QualifyColumnName(const ColumnRefExpression &col_ref, ErrorData &error);

	//! Returns true if the function name is an alias for the UNNEST function
	static bool IsUnnestFunction(const Identifier &function_name);

	//! Continues the expression depth of the binder this one binds a nested expression for
	void ContinueStackDepth(const ExpressionBinder &parent);

	//! While set, scalar subqueries bound by this binder are lowered with an exposed error flag, which
	//! the TRY subquery lowering of the enclosing select node consumes
	void SetTransportTryErrors(bool transport) {
		transport_try_errors = transport;
	}

private:
	//! Current stack depth
	idx_t stack_depth = DConstants::INVALID_INDEX;

	void InitializeStackCheck();
	StackChecker<ExpressionBinder> StackCheck(const ParsedExpression &expr, idx_t extra_stack = 1);

protected:
	BindResult BindExpression(const BetweenExpression &expr, idx_t depth);
	BindResult BindExpression(const CaseExpression &expr, idx_t depth);
	BindResult BindExpression(const CollateExpression &expr, idx_t depth);
	BindResult BindExpression(const CastExpression &expr, idx_t depth);
	BindResult BindExpression(const ColumnRefExpression &expr, idx_t depth, bool root_expression);
	BindResult BindExpression(const LambdaRefExpression &expr, idx_t depth);
	BindResult BindExpression(const ComparisonExpression &expr, idx_t depth);
	BindResult BindExpression(const ConjunctionExpression &expr, idx_t depth);
	BindResult BindExpression(const ConstantExpression &expr, idx_t depth);
	BindResult BindExpression(const FunctionExpression &expr, idx_t depth);
	BindResult BindExpression(const TypeExpression &expr, idx_t depth);

	BindResult BindExpression(const LambdaExpression &expr, idx_t depth,
	                          const vector<LogicalType> &function_child_types,
	                          optional_ptr<bind_lambda_function_t> bind_lambda_function,
	                          optional_ptr<BindLambdaContext> bind_lambda_context);
	BindResult BindExpression(const OperatorExpression &expr, idx_t depth);
	//! Bind an operator of the given type over the children, reporting errors at the location of op
	BindResult BindOperator(const ParsedExpression &op, ExpressionType operator_type,
	                        const vector<const_reference<ParsedExpression>> &children, idx_t depth);
	BindResult BindOperatorAsFunction(const ParsedExpression &op, const QualifiedName &function_name,
	                                  vector<unique_ptr<Expression>> children);
	BindResult BindExpression(const ParameterExpression &expr, idx_t depth);
	BindResult BindExpression(const SubqueryExpression &expr, idx_t depth);
	//! Bind a call that resolved to the built-in has_error as the HAS_ERROR operator over its argument
	BindResult BindHasErrorFunction(const FunctionExpression &function, idx_t depth);
	//! Bind TRY over a scalar subquery as an ordinary subquery, then lower the TRY onto its bound plan
	BindResult BindTrySubquery(const OperatorExpression &op, idx_t depth);
	//! Throw when the subquery is not a plain SELECT node, the only shape the TRY lowering covers
	void CheckTrySubqueryNode(const SubqueryExpression &subquery_expr, const ParsedExpression &location);
	//! Lower TRY onto the maskable positions of a bound subquery plan, before the subquery is flattened.
	//! With expose_error_flag the output column becomes a struct of the masked value and the error flag,
	//! so the use site can re-raise captured errors. Returns the resulting output type, or an empty
	//! optional when the shape is not coverable and tolerant allows falling back to the plain subquery.
	optional<LogicalType> LowerTrySubquery(const ParsedExpression &location, const TrySubqueryPlanIndexes &indexes,
	                                       LogicalOperator &root, bool expose_error_flag, bool tolerant);
	//! Wrap the inputs of the gated aggregates in TRY and aggregate HAS_ERROR probes over them.
	//! Sets gate to a column reference to the probe aggregate, or to nullptr when the aggregates have no
	//! inputs. Returns false when a shape cannot be gated and strict is unset (throws otherwise).
	bool GateTryAggregates(const ParsedExpression &location, LogicalAggregate &aggregate,
	                       const vector<idx_t> &aggregate_positions, bool strict, unique_ptr<Expression> &gate);
	BindResult BindPositionalReference(const PositionalReferenceExpression &ref, idx_t depth, bool root_expression);

	void TransformCapturedLambdaColumn(unique_ptr<Expression> &original, unique_ptr<Expression> &replacement,
	                                   BoundLambdaExpression &bound_lambda_expr,
	                                   const optional_ptr<bind_lambda_function_t> bind_lambda_function,
	                                   const optional_ptr<BindLambdaContext> bind_lambda_context,
	                                   const vector<LogicalType> &function_child_types);

	void CaptureLambdaColumns(BoundLambdaExpression &bound_lambda_expr, unique_ptr<Expression> &expr,
	                          const optional_ptr<bind_lambda_function_t> bind_lambda_function,
	                          const optional_ptr<BindLambdaContext> bind_lambda_context,
	                          const vector<LogicalType> &function_child_types);

	unique_ptr<ParsedExpression> GetSQLValueFunction(const Identifier &column_name);

	LogicalType ResolveOperatorType(ExpressionType operator_type, const ParsedExpression &op,
	                                vector<unique_ptr<Expression>> &children);
	LogicalType ResolveCoalesceType(ExpressionType operator_type, const ParsedExpression &op,
	                                vector<unique_ptr<Expression>> &children);
	LogicalType ResolveNotType(vector<unique_ptr<Expression>> &children);

	BindResult BindUnsupportedExpression(const ParsedExpression &expr, idx_t depth, const string &message);

	//! Look up the function a call refers to. A call that resolves to a different form is returned in `qualified`.
	CatalogEntry &BindFunction(const FunctionExpression &function, unique_ptr<FunctionExpression> &qualified);

protected:
	virtual BindResult BindGroupingFunction(const OperatorExpression &op, idx_t depth);
	virtual BindResult BindFunction(const FunctionExpression &expr, ScalarFunctionCatalogEntry &function, idx_t depth);
	virtual BindResult BindLambdaFunction(const FunctionExpression &expr, ScalarFunctionCatalogEntry &function,
	                                      idx_t depth);
	virtual BindResult BindAggregate(const FunctionExpression &expr, AggregateFunctionCatalogEntry &function,
	                                 idx_t depth);
	virtual BindResult BindWindow(const FunctionExpression &expr, WindowFunctionCatalogEntry &function, idx_t depth);
	virtual BindResult BindUnnest(const FunctionExpression &expr, idx_t depth, bool root_expression);
	//! Bind a macro call. A window function call of the macro is given as the window it is called over.
	virtual BindResult BindMacro(const FunctionExpression &expr, ScalarMacroCatalogEntry &macro, idx_t depth,
	                             optional_ptr<const WindowExpression> window = nullptr);
	void FindAggregateExprs(ParsedExpression &expr, vector<reference<FunctionExpression>> &exprs);
	//! Unfold a macro call into its body with the arguments substituted, returning the macro member that was used
	MacroFunction &UnfoldMacroExpression(const FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
	                                     optional_ptr<const WindowExpression> window, idx_t depth,
	                                     unique_ptr<ParsedExpression> &result);
	//! Bind a call of a language member: the language replaces the call with an expression bound like a macro body
	BindResult BindLanguageMacro(const FunctionExpression &function, ScalarMacroCatalogEntry &macro_func, idx_t depth,
	                             optional_ptr<const WindowExpression> window);
	//! Bind a language replacement whose errors get the language's note appended
	BindResult BindLanguageReplacement(const ParsedExpression &expr, idx_t depth, const string &error_note);
	//! Replace a call of a language member with the language's expression. Returns before it binds, like
	//! UnfoldMacroExpression, so its locals stay off the stack of nested expansions
	MacroFunction &UnfoldLanguageMacro(const FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
	                                   optional_ptr<const WindowExpression> window, idx_t depth,
	                                   unique_ptr<ParsedExpression> &result, string &error_note);
	//! The syntax of a language member call's argument, without binding it
	void ReadLanguageArgumentSyntax(ParsedExpression &argument, const LogicalType &parameter_type,
	                                LanguageArgumentState &state);
	//! Bind a language member call's argument on its own, for its callback inputs
	void ProbeLanguageArgument(ParsedExpression &argument, const LogicalType &parameter_type,
	                           LanguageArgumentState &state);

	virtual string UnsupportedAggregateMessage();
	virtual string UnsupportedWindowMessage();
	virtual string UnsupportedUnnestMessage();
	optional_ptr<CatalogEntry> GetCatalogEntry(const Identifier &catalog, const Identifier &schema,
	                                           const EntryLookupInfo &lookup_info, OnEntryNotFound on_entry_not_found);
	//! Look up an entry using the (possibly nested) qualification carried in the lookup itself
	optional_ptr<CatalogEntry> GetCatalogEntry(const EntryLookupInfo &lookup_info, OnEntryNotFound on_entry_not_found);

	Binder &binder;
	ClientContext &context;
	vector<BoundColumnReferenceInfo> bound_columns;
	bool inside_try = false;
	//! Set while binding the subquery of a TRY, so the subquery binder knows TRY is lowered onto its plan
	bool bind_try_subquery = false;
	//! Set while binding the select item of a TRY subquery, see SetTransportTryErrors
	bool transport_try_errors = false;

	BindResult TryBindLambdaOrJson(const FunctionExpression &function, idx_t depth, CatalogEntry &func,
	                               const LambdaSyntaxType syntax_type);

	virtual void ThrowIfUnnestInLambda(const ColumnBinding &column_binding);
};

//! Makes the parameters of the lambdas around an aggregate or a window function inaccessible while it is bound.
//! Such a function is computed over the rows of the query, not over the elements a lambda is applied to
struct InaccessibleLambdaBindings {
	InaccessibleLambdaBindings(ExpressionBinder &binder, bool in_window);
	~InaccessibleLambdaBindings();

	ExpressionBinder &binder;
	idx_t previous_count;
	bool previous_in_window;
};

} // namespace duckdb
