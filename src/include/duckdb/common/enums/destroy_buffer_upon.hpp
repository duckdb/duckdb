//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/destroy_buffer_upon.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"

namespace duckdb {

enum class DestroyBufferUpon : uint8_t {
	BLOCK = 0,    //! Destroy the data buffer upon destroying the associated BlockHandle (block can be evicted)
	EVICTION = 1, //! Destroy the data buffer upon eviction to storage (destroy instead of evict)
	UNPIN = 2,    //! Destroy the data buffer upon unpin (destroyed immediately, not added to eviction queue)
	//! Write the data buffer to a temporary file upon eviction, and destroy it when there is no room for it there.
	//! For data that can be obtained again: it also gives up its temporary file when other data needs the room.
	SPILL_FAILURE = 3
};

} // namespace duckdb
