//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/legacy_named_lambda.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/storage_info.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;
class ClientContext;
struct CreateInfo;
struct CreateViewInfo;
class FunctionExpression;
class ParsedExpression;
class ScalarFunctionSet;

struct LegacyNamedLambda {
	static void Check(ClientContext &context, Catalog &catalog, CreateInfo &info);
	static void Check(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression);
	static void RewriteViewForExport(ClientContext &context, Catalog &catalog, CreateViewInfo &info);

	//! Whether a parsed call has the same lambda binding when read as a legacy call.
	static bool PreservesBinding(const ScalarFunctionSet &functions, const FunctionExpression &function,
	                             StorageVersion storage_version, bool can_forward_lambda);
};
} // namespace duckdb
