//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/append_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {
class DuckTableEntry;
class RowVersionManager;

struct AppendInfo {
	DuckTableEntry *table;
	idx_t start_row;
	idx_t count;
	//! Cached row group version info and offset when the append lands in a single row group (nullptr otherwise)
	optional_ptr<RowVersionManager> version_info;
	idx_t start_in_row_group;
};

} // namespace duckdb
