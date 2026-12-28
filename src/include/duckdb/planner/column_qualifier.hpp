//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/column_qualifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/binder.hpp"

namespace duckdb {
class ColumnAliasBinder;
class HavingBinder;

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
	                                               ErrorData &error);
	//! Can a table in this scope supply the dotted name without falling back to an unqualified column?
	bool HasTableColumn(const ColumnRefExpression &col_ref);
	//! Resolve a dotted name, optionally treating its first component as a lambda parameter after table lookup.
	unique_ptr<ParsedExpression> QualifyColumnNameWithManyDots(const ColumnRefExpression &col_ref, ErrorData &error,
	                                                           unique_ptr<ParsedExpression> lambda_parameter = nullptr);
	//! Returns a qualified column reference from a column reference
	unique_ptr<ParsedExpression> QualifyColumnName(const ColumnRefExpression &col_ref, ErrorData &error);
	//! Enables special-handling of lambda parameters by tracking them in the lambda_params vector
	void QualifyColumnNamesInLambda(FunctionExpression &function, vector<identifier_set_t> &lambda_params);
	//! Recursively qualifies the column references in the (children) of the expression. Passes on the
	//! within_function_expression state from outer expressions, or sets it
	void QualifyColumnNames(unique_ptr<ParsedExpression> &expr, vector<identifier_set_t> &lambda_params,
	                        const bool within_function_expression = false);

	//! Look up the function a call refers to. A call that resolves to a different form than it is written in, e.g. the
	//! dot-call "x.lower()" that is "lower(x)", is returned in that form in `qualified`
	optional_ptr<CatalogEntry> QualifyFunction(const FunctionExpression &function,
	                                           unique_ptr<FunctionExpression> &qualified);
	//! Look up the function a call refers to, rewriting the call in place into the form it resolves to
	optional_ptr<CatalogEntry> QualifyFunction(FunctionExpression &function);

	//! How a call is rewritten into the form it resolves to
	struct FunctionQualification {
		bool rewritten = false;
		QualifiedName name;
		//! The receiver of a dot-call, prepended to the arguments
		unique_ptr<ParsedExpression> receiver;
	};

	//! Resolve a call without copying its arguments, accounting for parameters in the enclosing expression.
	optional_ptr<CatalogEntry> ResolveFunction(const FunctionExpression &function, FunctionQualification &result,
	                                           optional_ptr<const vector<identifier_set_t>> lambda_params = nullptr);

private:
	Binder &binder;
	optional_ptr<vector<DummyBinding>> lambda_bindings;
	optional_ptr<ColumnAliasBinder> alias_binder;
	optional_ptr<HavingBinder> having_binder;
	//! The parameters of enclosing keyword-syntax lambdas, pushed while qualifying their bodies
	vector<identifier_set_t> definite_lambda_params;

private:
	optional_ptr<Binding> FindTableColumn(const ColumnRefExpression &col_ref, idx_t &struct_extract_start,
	                                      optional_ptr<ErrorData> best_error);
	unique_ptr<ParsedExpression> QualifyColumnNameWithManyDotsInternal(const ColumnRefExpression &col_ref,
	                                                                   ErrorData &error, idx_t &struct_extract_start,
	                                                                   unique_ptr<ParsedExpression> lambda_parameter);
	//! Whether the given (possibly nested) table qualification matches a binding in the current bind context
	bool TableBindingExists(const BindingAlias &alias);
	//! Whether any binding in the current bind context has the given table name (ignoring catalog/schema)
	bool TableNameExists(const Identifier &table_name);
	//! Whether the name is a lambda parameter of an enclosing lambda (while qualifying or binding its body)
	bool IsActiveLambdaParameter(const Identifier &name);

	unique_ptr<ParsedExpression> QualifyColumnNameInternal(const ColumnRefExpression &col_ref, ErrorData &error);
};

} // namespace duckdb
