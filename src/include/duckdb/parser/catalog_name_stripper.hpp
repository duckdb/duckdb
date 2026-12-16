//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/catalog_name_stripper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/parser/tokens.hpp"

namespace duckdb {
struct AlterInfo;
struct CreateInfo;
struct QualifiedName;
class MacroFunction;

//! Drops the qualifier of a catalog from every name in a parse tree, so that the tree can be shipped to that catalog.
//! A two-part name (e.g. "db1.t") parses as schema.name, so the catalog can sit in either slot
class CatalogNameStripper {
public:
	static void Strip(SQLStatement &statement, const Identifier &catalog_name);
	static void Strip(QueryNode &node, const Identifier &catalog_name);
	static void Strip(TableRef &ref, const Identifier &catalog_name);
	static void Strip(CreateInfo &info, const Identifier &catalog_name);
	static void Strip(AlterInfo &info, const Identifier &catalog_name);
	//! Strip the catalog prefix from the column references, functions, types and subqueries in an expression tree
	static void Strip(ParsedExpression &expr, const Identifier &catalog_name);
	//! Strip the catalog from a single (table) name
	static void Strip(QualifiedName &name, const Identifier &catalog_name);
	//! Strip the catalog prefix from the body, default values and unbound types of a macro
	static void StripMacroFunction(MacroFunction &macro, const Identifier &catalog_name);
};

} // namespace duckdb
