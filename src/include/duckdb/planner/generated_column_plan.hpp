//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/generated_column_plan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {
class Binder;
class ColumnDefinition;
class ExpressionBinder;
struct TableBinding;
class TableCatalogEntry;

//! References in each definition address declared column positions in the same row.
class GeneratedColumnPlan {
public:
	static bool AppliesTo(const TableCatalogEntry &table);

	GeneratedColumnPlan(ClientContext &context, const TableCatalogEntry &table, const vector<column_t> &requested,
	                    optional_ptr<Binder> parent = nullptr);

	//! Bind and validate a definition both at CREATE TABLE and when resolving its dependencies later.
	static unique_ptr<Expression> BindDefinition(ExpressionBinder &binder, const ColumnDefinition &column);

	//! Return existing scan bindings. Other columns retain their private binding.
	vector<ColumnBinding> GetSourceBindings(TableBinding &source) const;
	//! Transfer a definition to a consumer, mapping its references to that consumer's inputs.
	unique_ptr<Expression> TakeDefinition(column_t id, const std::function<ColumnBinding(column_t)> &request);

	//! Generated columns in dependency order. Stored inputs have level zero.
	vector<column_t> order;
	vector<idx_t> levels;
	vector<unique_ptr<Expression>> definitions;

private:
	TableIndex table_index;
};

} // namespace duckdb
