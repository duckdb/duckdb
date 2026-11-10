//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/sorted/sort_key.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"

namespace duckdb {
class ClientContext;

struct BoundSortKeys {
	vector<BoundOrderByNode> orders;
	vector<string> sql;
	vector<column_t> dependencies;
};

bool HasUnsupportedSortKeyType(const LogicalType &type);
BoundSortKeys BindSortKeys(ClientContext &context, const ColumnList &columns, const vector<OrderByNode> &orders);
BoundSortKeys BindSortKeys(ClientContext &context, const ColumnList &columns,
                           const vector<unique_ptr<ParsedExpression>> &expressions);
BoundSortKeys BindSortKeySQL(ClientContext &context, const ColumnList &columns, const vector<string> &expressions);

} // namespace duckdb
