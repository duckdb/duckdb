//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_raw_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <functional>
#include "duckdb/common/types/column/column_data_collection.hpp"

namespace duckdb {

//! Group columns, their hash and evaluated aggregate arguments awaiting replay.
struct RadixHTRawInput {
	void Scan(ClientContext &context, idx_t hash_column,
	          const std::function<void(DataChunk &, Vector &, DataChunk &)> &callback);

	unsafe_vector<idx_t> filter;
	unique_ptr<ColumnDataCollection> data;
};

} // namespace duckdb
