//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/legacy_case.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {
class Catalog;
class CatalogEntry;
struct CreateInfo;
class ParsedExpression;

struct LegacyCase {
	//! Normalize persisted definitions before binding so execution agrees with the on-disk format.
	static void Normalize(Catalog &catalog, CreateInfo &info);
	//! Use the destination format for expressions that the WAL will replay.
	static void Normalize(CatalogEntry &entry, ParsedExpression &expression);
};
} // namespace duckdb
