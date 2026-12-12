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
	unique_ptr<ParsedExpression> CreateStructPack(ColumnRefExpression &col_ref);

	//! Returns a qualified column reference from a column name
	unique_ptr<ParsedExpression> QualifyColumnName(const ParsedExpression &expr, const Identifier &column_name,
	                                               ErrorData &error, ColumnBindType bind_type);
	//! Returns a qualified column reference from a column reference with column_names.size() > 2
	unique_ptr<ParsedExpression> QualifyColumnNameWithManyDots(ColumnRefExpression &col_ref, ErrorData &error,
	                                                           ColumnBindType bind_type);
	//! Returns a qualified column reference from a column reference
	unique_ptr<ParsedExpression> QualifyColumnName(ColumnRefExpression &col_ref, ErrorData &error,
	                                               ColumnBindType bind_type = ColumnBindType::EXPAND_GENERATED_COLUMNS);
	//! Recursively qualifies the column references in the (children) of the expression. Passes on the
	//! within_function_expression state from outer expressions, or sets it
	void QualifyColumnNames(unique_ptr<ParsedExpression> &expr, vector<identifier_set_t> &lambda_params,
	                        const bool within_function_expression = false);

	optional_ptr<CatalogEntry> QualifyFunction(FunctionExpression &function);
	FunctionResolution ResolveFunction(const FunctionExpression &function, ColumnBindType receiver_bind_type,
	                                   OnAmbiguousQualifier on_ambiguous = OnAmbiguousQualifier::THROW_EXCEPTION);

	//! Classify lambda arguments of an already resolved call, including its receiver.
	static LambdaArgumentScope GetLambdaArgumentScope(FunctionExpression &function, optional_ptr<CatalogEntry> entry);
	//! Resolve a call for an expression walk and insert its receiver if it resolves to a scalar function.
	LambdaArgumentScope
	ResolveLambdaArgumentScope(FunctionExpression &function,
	                           ColumnBindType receiver_bind_type = ColumnBindType::EXPAND_GENERATED_COLUMNS);
	void VisitFunctionChildren(FunctionExpression &function, LambdaArgumentScope scope,
	                           vector<identifier_set_t> &lambda_params,
	                           const std::function<void(unique_ptr<ParsedExpression> &)> &visit);
	void VisitLambdaChildren(LambdaExpression &lambda, bool lambda_argument, bool unresolved,
	                         vector<identifier_set_t> &lambda_params,
	                         const std::function<void(unique_ptr<ParsedExpression> &)> &visit);

private:
	Binder &binder;
	optional_ptr<vector<DummyBinding>> lambda_bindings;
	optional_ptr<ColumnAliasBinder> alias_binder;
	optional_ptr<HavingBinder> having_binder;
	//! The parameters of enclosing unambiguous lambdas, pushed while qualifying their bodies
	vector<identifier_set_t> definite_lambda_params;

private:
	unique_ptr<ParsedExpression> QualifyColumnNameWithManyDotsInternal(ColumnRefExpression &col_ref, ErrorData &error,
	                                                                   idx_t &struct_extract_start,
	                                                                   ColumnBindType bind_type);
	//! Whether the given (possibly nested) table qualification matches a binding in the current bind context
	bool TableBindingExists(const BindingAlias &alias);
	//! Whether any binding in the current bind context has the given table name (ignoring catalog/schema)
	bool TableNameExists(const Identifier &table_name);
	//! Whether the name is a lambda parameter of an enclosing lambda (while qualifying or binding its body)
	bool IsActiveLambdaParameter(const Identifier &name);

	unique_ptr<ParsedExpression> QualifyColumnNameInternal(ColumnRefExpression &col_ref, ErrorData &error,
	                                                       ColumnBindType bind_type);
};

} // namespace duckdb
