#pragma once

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/column_index.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class Expression;

struct TableColumnOrigin {
	reference<TableCatalogEntry> table;
	ColumnIndex column;
};

struct ColumnOriginHelper {
	static optional_idx GetDirectReferenceIndex(const Expression &expression, LogicalOperator &input);
	static optional_idx GetInvertibleReferenceIndex(const Expression &expression, LogicalOperator &input);

	static optional<TableColumnOrigin> GetTableColumnOrigin(LogicalOperator &op, idx_t output_idx,
	                                                        bool allow_filtered = false);
	static optional<TableColumnOrigin> GetTableColumnOrigin(LogicalOperator &op, const Expression &expression,
	                                                        bool allow_filtered = false);
	//! Resolve complete-population origins together, sharing binding lookup across columns.
	static vector<optional<TableColumnOrigin>> GetTableColumnOrigins(LogicalOperator &op);
	static bool SameOrigin(const TableColumnOrigin &left, const TableColumnOrigin &right);
};

} // namespace duckdb
