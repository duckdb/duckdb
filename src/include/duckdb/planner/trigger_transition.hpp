//===----------------------------------------------------------------------===//
//
//                         DuckDB
//
// duckdb/planner/trigger_transition.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {
class Binder;
class QueryNode;
struct GlobalBinderState;
class LogicalOperator;
class TableCatalogEntry;

//! The transition schema is known before the DML is bound. Each action can read a different subset of it.
struct TriggerTransition {
	explicit TriggerTransition(const TableCatalogEntry &table);
	static optional_ptr<TriggerTransition> Find(GlobalBinderState &state, QueryNode &node);
	//! Register the alias index or return the base DML whose binding must be deferred.
	static optional_ptr<TriggerTransition> PrepareCTE(GlobalBinderState &state, QueryNode &node, TableIndex index);
	void BindColumns(Binder &binder, unique_ptr<LogicalOperator> &consumers);

	const TableCatalogEntry &table;
	optional_ptr<QueryNode> base;
	vector<Identifier> names;
	vector<LogicalType> types;
	vector<Identifier> old_names;
	vector<bool> requested;
	vector<bool> old_requested;
	reference_map_t<QueryNode, reference<vector<bool>>> aliases;

private:
	unordered_map<TableIndex, reference<vector<bool>>> readers;
};

} // namespace duckdb
