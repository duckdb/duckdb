//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/legacy_named_lambda.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {
class Catalog;
class CatalogEntry;
class ClientContext;
struct CreateInfo;
class FunctionExpression;
class ParsedExpression;
class ScalarFunctionSet;

struct LegacyNamedLambda {
	static void Check(ClientContext &context, Catalog &catalog, CreateInfo &info);
	static void Check(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression);

	//! Whether a parsed call has the same lambda binding when read as a legacy call.
	static bool PreservesBinding(const ScalarFunctionSet &functions, const FunctionExpression &function,
	                             bool stores_lambda_keyword, bool can_forward_lambda);
};
} // namespace duckdb
