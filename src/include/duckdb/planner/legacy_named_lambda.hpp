//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/legacy_named_lambda.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string.hpp"
#include <functional>
#include "duckdb/storage/storage_info.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;
class ClientContext;
class CheckConstraint;
class ColumnDefinition;
class TableCatalogEntry;
struct CreateInfo;
class FunctionExpression;
class MacroFunction;
class ParsedExpression;
class ScalarFunctionSet;

struct ForwardedLambdaBinding {
	optional_idx positional_argument;
	bool ambiguous = false;
};

struct LegacyNamedLambda {
	//! Keep derived column and PIVOT names stable when rewriting a stored expression.
	static void VisitSelectItem(ParsedExpression &expr, const std::function<bool()> &rewrite);
	static string ExpressionToSQL(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression);
	static string CheckToSQL(ClientContext &context, TableCatalogEntry &table, const CheckConstraint &check);
	static string DefaultToSQL(ClientContext &context, TableCatalogEntry &table, const ColumnDefinition &column);
	static void Check(ClientContext &context, Catalog &catalog, CreateInfo &info);
	static void Check(ClientContext &context, CatalogEntry &entry, const ParsedExpression &expression);
	static void RewriteForSQL(ClientContext &context, CatalogEntry &entry, CreateInfo &info, bool for_export = false);
	static void RewriteMacroForSQL(ClientContext &context, CatalogEntry &entry, MacroFunction &macro);

	//! Find a positional lambda slot selected after substituting a macro argument.
	static ForwardedLambdaBinding GetForwardedBinding(const ScalarFunctionSet &functions,
	                                                  const FunctionExpression &function,
	                                                  const vector<bool> &forwarded_arguments);

	//! Whether a parsed call has the same lambda binding when read as a legacy call.
	static bool PreservesBinding(const ScalarFunctionSet &functions, const FunctionExpression &function,
	                             StorageVersion storage_version, bool can_forward_lambda,
	                             optional_ptr<const MacroFunction> macro = nullptr);
};
} // namespace duckdb
