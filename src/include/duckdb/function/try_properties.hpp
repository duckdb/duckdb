//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/try_properties.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

//! All data errors raised by the function itself are caught by TRY. Arguments are checked separately.
static constexpr const char *TRY_CATCHABLE_PROPERTY = "duckdb.try_catchable";

} // namespace duckdb
