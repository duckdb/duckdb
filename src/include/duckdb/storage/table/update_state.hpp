//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/update_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/statistics/distinct_statistics.hpp"

namespace duckdb {
class TableCatalogEntry;

struct TableUpdateState {
	unique_ptr<ConstraintState> constraint_state;
	optional_ptr<unordered_map<idx_t, DistinctUpdate>> local_updates;
};

} // namespace duckdb
