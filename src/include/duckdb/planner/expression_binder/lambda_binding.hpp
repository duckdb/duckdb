//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/lambda_binding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/table_binding.hpp"

namespace duckdb {

class LambdaExpression;
class FunctionExpression;
class ScalarFunctionCatalogEntry;
class ExpressionBinder;

DummyBinding CreateLambdaBinding(ClientContext &context, LambdaExpression &lambda, const vector<LogicalType> &inputs,
                                 bind_lambda_function_t bind_parameter, optional_ptr<BindLambdaContext> bind_context);
DummyBinding BindOwnershipLambdaParameters(ExpressionBinder &scope, FunctionExpression &call,
                                           ScalarFunctionCatalogEntry &scalar, idx_t slot,
                                           optional_ptr<vector<DummyBinding>> outer_bindings);

} // namespace duckdb
