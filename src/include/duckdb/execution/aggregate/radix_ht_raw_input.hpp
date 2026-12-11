//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_raw_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/column/column_data_collection.hpp"

namespace duckdb {

//! Group columns, their hash and evaluated aggregate arguments awaiting replay.
struct RadixHTRawInput {
	unsafe_vector<idx_t> filter;
	unique_ptr<ColumnDataCollection> data;
};

} // namespace duckdb
