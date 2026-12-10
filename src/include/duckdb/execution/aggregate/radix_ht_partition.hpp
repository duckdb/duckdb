//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_partition.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace duckdb {

enum class AggregatePartitionState : uint8_t {
	//! Can be finalized
	READY_TO_FINALIZE = 0,
	//! Finalize is in progress
	FINALIZE_IN_PROGRESS = 1,
	//! Finalized, ready to scan
	READY_TO_SCAN = 2
};

struct AggregatePartition : StateWithBlockableTasks {
	explicit AggregatePartition(unique_ptr<TupleDataCollection> data_p)
	    : state(AggregatePartitionState::READY_TO_FINALIZE), data(std::move(data_p)) {
	}

	AggregatePartitionState state;

	unique_ptr<TupleDataCollection> data;
	//! Data of this partition whose aggregate states were exported to spillable storage
	unique_ptr<ColumnDataCollection> exported_data;
	//! When states spill, each partition holds its own arenas, released once the partition is scanned
	shared_ptr<ArenaAllocator> allocator;
	//! Arena holding the imported states (combining may steal from them, so it must live as long)
	shared_ptr<ArenaAllocator> import_allocator;
	//! Combine progress of this partition
	atomic<idx_t> combine_chunk_count {0};
	atomic<idx_t> combined_chunks {0};
	atomic<bool> finalized {false};

	double GetCombineProgress() const {
		if (finalized.load(std::memory_order_relaxed)) {
			return 1;
		}
		auto chunk_count = combine_chunk_count.load(std::memory_order_relaxed);
		if (chunk_count == 0) {
			return 0;
		}
		auto combined = MinValue<idx_t>(combined_chunks.load(std::memory_order_relaxed), chunk_count);
		return static_cast<double>(combined) / static_cast<double>(chunk_count);
	}
};

} // namespace duckdb
