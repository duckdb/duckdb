//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_qualifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {
class ColumnAliasBinder;
class HavingBinder;

class LambdaExpression;

struct LambdaArgumentScope {
	optional_idx index;
	bool unresolved;
};

struct FunctionResolution {
	optional_ptr<CatalogEntry> entry;
	QualifiedName name;
	unique_ptr<ParsedExpression> receiver;

	void Apply(FunctionExpression &function);
};

class ColumnQualifier {
public:
	explicit ColumnQualifier(Binder &binder, optional_ptr<vector<DummyBinding>> lambda_bindings = nullptr,
	                         optional_ptr<ColumnAliasBinder> alias_binder = nullptr,
	                         optional_ptr<HavingBinder> having_binder = nullptr);
	virtual ~ColumnQualifier() = default;

	//! The function a bare SQL value function name (e.g. current_timestamp) converts to, or empty
	static Identifier SQLValueFunctionName(const Identifier &column_name);

	//! Returns the STRUCT_EXTRACT operator expression
	unique_ptr<ParsedExpression> CreateStructExtract(unique_ptr<ParsedExpression> base, const Identifier &field_name);
	//! Returns a STRUCT_PACK function expression
	unique_ptr<ParsedExpression> CreateStructPack(const ColumnRefExpression &col_ref);

	//! Returns a qualified column reference from a column name
	unique_ptr<ParsedExpression> QualifyColumnName(const ParsedExpression &expr, const Identifier &column_name,
	                                               ErrorData &error, ColumnBindType bind_type);
	//! Returns a qualified column reference from a column reference with column_names.size() > 2
	unique_ptr<ParsedExpression> QualifyColumnNameWithManyDots(const ColumnRefExpression &col_ref, ErrorData &error,
	                                                           ColumnBindType bind_type);
	//! Returns a qualified column reference from a column reference
	unique_ptr<ParsedExpression> QualifyColumnName(const ColumnRefExpression &col_ref, ErrorData &error,
	                                               ColumnBindType bind_type = ColumnBindType::EXPAND_GENERATED_COLUMNS);
	//! Recursively qualifies the column references in the (children) of the expression. Passes on the
	//! within_function_expression state from outer expressions, or sets it
	void QualifyColumnNames(unique_ptr<ParsedExpression> &expr, vector<identifier_set_t> &lambda_params,
	                        const bool within_function_expression = false);

	//! Look up the function a call refers to. A call that resolves to a different form than it is written in, e.g. the
	//! dot-call "x.lower()" that is "lower(x)", is returned in that form in `qualified`
	optional_ptr<CatalogEntry> QualifyFunction(const FunctionExpression &function,
	                                           unique_ptr<FunctionExpression> &qualified);
	//! Look up the function a call refers to, rewriting the call in place into the form it resolves to
	optional_ptr<CatalogEntry> QualifyFunction(FunctionExpression &function,
	                                           const vector<identifier_set_t> &lambda_params);
	FunctionResolution ResolveFunction(const FunctionExpression &function, ColumnBindType receiver_bind_type,
	                                   OnAmbiguousQualifier on_ambiguous = OnAmbiguousQualifier::THROW_EXCEPTION,
	                                   optional_ptr<const vector<identifier_set_t>> shadowed = nullptr);

	//! Classify lambda arguments of an already resolved call, including its receiver.
	LambdaArgumentScope GetLambdaArgumentScope(const FunctionExpression &function, optional_ptr<CatalogEntry> entry);
	//! Resolve a call for an expression walk and insert its receiver if it resolves to a scalar function.
	LambdaArgumentScope ResolveLambdaArgumentScope(FunctionExpression &function,
	                                               optional_ptr<const vector<identifier_set_t>> shadowed = nullptr);
	void VisitFunctionChildren(FunctionExpression &function, LambdaArgumentScope scope,
	                           vector<identifier_set_t> &lambda_params,
	                           const std::function<void(unique_ptr<ParsedExpression> &)> &visit);
	void VisitLambdaChildren(const LambdaExpression &lambda, bool lambda_argument, bool unresolved,
	                         vector<identifier_set_t> &lambda_params, const std::function<void()> &visit_left,
	                         const std::function<void()> &visit_right);

private:
	Binder &binder;
	optional_ptr<vector<DummyBinding>> lambda_bindings;
	optional_ptr<ColumnAliasBinder> alias_binder;
	optional_ptr<HavingBinder> having_binder;
	//! The parameters of enclosing unambiguous lambdas, pushed while qualifying their bodies
	vector<identifier_set_t> definite_lambda_params;

private:
	unique_ptr<ParsedExpression> QualifyColumnNameWithManyDotsInternal(const ColumnRefExpression &col_ref,
	                                                                   ErrorData &error, idx_t &struct_extract_start,
	                                                                   ColumnBindType bind_type);
	//! Whether the given (possibly nested) table qualification matches a binding in the current bind context
	bool TableBindingExists(const BindingAlias &alias);
	//! Whether any binding in the current bind context has the given table name (ignoring catalog/schema)
	bool TableNameExists(const Identifier &table_name);
	//! Whether the name is a lambda parameter of an enclosing lambda (while qualifying or binding its body)
	bool IsActiveLambdaParameter(const Identifier &name);

	unique_ptr<ParsedExpression> QualifyColumnNameInternal(const ColumnRefExpression &col_ref, ErrorData &error,
	                                                       ColumnBindType bind_type);
};

} // namespace duckdb
