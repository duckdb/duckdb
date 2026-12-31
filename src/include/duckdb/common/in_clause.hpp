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

} // namespace duckdb
