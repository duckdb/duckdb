//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/update_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/once_flag.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/statistics/distinct_statistics.hpp"

namespace duckdb {
class RowGroupCollection;
class TableCatalogEntry;

struct LocalDistinctUpdates {
	OnceFlag initialize;
	shared_ptr<RowGroupCollection> collection;
	unordered_map<idx_t, DistinctUpdate> columns;
};

struct TableUpdateState {
	unique_ptr<ConstraintState> constraint_state;
	optional_ptr<LocalDistinctUpdates> local_updates;
};

} // namespace duckdb
