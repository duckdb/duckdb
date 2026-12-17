//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/generated_column_executor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/expression_executor.hpp"

namespace duckdb {
class TableCatalogEntry;

//! Evaluate a batch of generated expressions in dependency order.
class GeneratedColumnExecutor {
public:
	//! Append validation evaluates every definition. Other consumers request a subset.
	GeneratedColumnExecutor(ClientContext &context, const TableCatalogEntry &table);
	GeneratedColumnExecutor(ClientContext &context, const TableCatalogEntry &table, const vector<column_t> &requested);

	void Execute(DataChunk &stored);
	void Validate(DataChunk &stored);
	//! Append references to the computed values after the stored columns of the current row.
	void ReferenceGeneratedColumns(DataChunk &result, const vector<column_t> &columns) const;

private:
	void Execute(DataChunk &stored, bool validate);

private:
	const TableCatalogEntry &table;
	vector<column_t> order;
	vector<idx_t> slots;
	vector<unique_ptr<Expression>> expressions;
	ExpressionExecutor executor;
	DataChunk values;
};

} // namespace duckdb
