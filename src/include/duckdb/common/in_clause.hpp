//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/in_clause.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/typedefs.hpp"

namespace duckdb {

//! Minimum IN child count (including the probe) for rewriting a scalar list to a hash join.
//! Scan-filter evaluation uses the same cutoff for small literal lists.
static constexpr idx_t IN_CLAUSE_REWRITE_THRESHOLD = 6;
//! Minimum IN child count for rewriting a NOT IN or an IN in a later arm, as shorter lists are often slower as a join.
static constexpr idx_t LONG_IN_CLAUSE_REWRITE_THRESHOLD = 22;
//! Maximum number of distinct long lists per filter or projection to rewrite, as planning many joins is slow.
static constexpr idx_t MAX_LONG_IN_CLAUSE_REWRITES = 50;

} // namespace duckdb
