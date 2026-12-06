//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/legacy_case.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/winapi.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;
struct CreateInfo;
class ParsedExpression;
class QueryNode;

struct LegacyCase {
	//! Expand simple CASE into searched CASE throughout a query for a legacy reader.
	DUCKDB_API static void Normalize(QueryNode &query);
	//! Normalize persisted definitions before binding so execution agrees with the on-disk format.
	static void Normalize(Catalog &catalog, CreateInfo &info);
	//! Use the destination format for expressions that the WAL will replay.
	static void Normalize(CatalogEntry &entry, ParsedExpression &expression);
};
} // namespace duckdb
