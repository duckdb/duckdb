//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/query_node/bind_cte_aliases.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class Binder;
struct BoundStatement;

//! Apply CTE aliases and return the table index if discovery needs a padded projection.
TableIndex ApplyCTEColumnAliases(Binder &binder, BoundStatement &query, const vector<Identifier> &aliases);

} // namespace duckdb
