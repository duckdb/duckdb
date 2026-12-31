//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/checkpoint/checkpointed_table_size.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/storage/block.hpp"

namespace duckdb {
class ClientContext;
struct DataTableInfo;

//! The column layout and row group directory of one checkpoint.
class CheckpointedTableSize {
public:
	CheckpointedTableSize(MetaBlockPointer directory, idx_t row_group_count, vector<LogicalType> column_types);
	optional_idx Estimate(ClientContext &context, DataTableInfo &table, idx_t sample_row_groups);

private:
	optional_idx Sample(ClientContext &context, DataTableInfo &table, idx_t sample_count) const;

	MetaBlockPointer directory;
	idx_t row_group_count;
	vector<LogicalType> column_types;
	mutex cache_lock;
	idx_t cached_sample_count = 0;
	optional_idx cached_bytes;
};

} // namespace duckdb
