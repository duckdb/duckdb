//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/implicit_lateral_subqueries.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"

namespace duckdb {

//! How to handle a FROM-clause subquery that references an earlier FROM item without the LATERAL keyword.
//! DEFAULT resolves to the behavior of the current release (WARN, later ERROR).
enum class ImplicitLateralSubqueries : uint8_t { DEFAULT = 0, ALLOW = 1, WARN = 2, ERROR = 3 };

} // namespace duckdb
