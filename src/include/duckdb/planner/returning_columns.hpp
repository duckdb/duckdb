//===----------------------------------------------------------------------===//
//
//                         DuckDB
//
// duckdb/planner/returning_columns.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {
class Serializer;
class TableCatalogEntry;

//! The common part of a RETURNING row, before any virtual columns or OLD values.
struct ReturningColumns {
	//! Logical IDs appended in request order after the stored columns.
	vector<column_t> generated;

	idx_t ColumnCount(const TableCatalogEntry &table) const;
	vector<LogicalType> GetTypes(const TableCatalogEntry &table) const;
	const vector<column_t> &GetGeneratedForSerialization(Serializer &serializer, bool generated_old = false) const;
};

} // namespace duckdb
