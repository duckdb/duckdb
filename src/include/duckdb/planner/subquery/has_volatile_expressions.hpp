//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/subquery/has_volatile_expressions.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {
class Expression;
class LogicalOperator;

//! Check volatility, excluding the built-in error() but including its arguments.
bool HasVolatileExpressionsIgnoringError(const Expression &expr);
bool HasVolatileExpressionsIgnoringError(const LogicalOperator &op);

} // namespace duckdb
