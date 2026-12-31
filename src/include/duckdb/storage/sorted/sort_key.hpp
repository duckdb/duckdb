//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/sorted/sort_key.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"

namespace duckdb {
class ClientContext;

enum class SortKeyBindMode { DECLARE, REBIND };

struct BoundSortKeys {
	vector<BoundOrderByNode> orders;
	//! Definitions for CreateTableInfo::sort_keys. Only produced when declaring keys.
	vector<unique_ptr<ParsedExpression>> expressions;
	vector<column_t> dependencies;
};

BoundSortKeys BindSortKeys(ClientContext &context, const ColumnList &columns,
                           const vector<unique_ptr<ParsedExpression>> &expressions, SortKeyBindMode mode);

} // namespace duckdb
