//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/scan_resource_hint.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/typedefs.hpp"

namespace duckdb {

//! Reader-side resources for one scan competing with its siblings.
struct ScanResourceHint {
	idx_t max_workers;
	idx_t buffer_bytes;
};

} // namespace duckdb
