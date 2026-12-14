//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_raw_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

namespace duckdb {

class GroupedAggregateHashTable;

//! Group columns, their hash and evaluated aggregate arguments awaiting replay.
struct RadixHTRawInput {
	void Replay(ClientContext &context, GroupedAggregateHashTable &ht,
	            optional_ptr<atomic<idx_t>> combined_chunks = nullptr);

	unsafe_vector<idx_t> filter;
	unique_ptr<ColumnDataCollection> data;
};

} // namespace duckdb
