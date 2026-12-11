//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_partition.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/aggregate/aggregate_data.hpp"
#include "duckdb/execution/aggregate/radix_ht_raw_input.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace duckdb {

enum class AggregatePartitionState {
	//! Can be finalized
	READY_TO_FINALIZE = 0,
	//! Finalize is in progress
	FINALIZE_IN_PROGRESS = 1,
	//! Finalized, ready to scan
	READY_TO_SCAN = 2
};

struct AggregatePartition : StateWithBlockableTasks {
public:
	AggregatePartition() : state(AggregatePartitionState::READY_TO_FINALIZE) {
	}

public:
	//! Native row count and storage size before or after finalization.
	idx_t Count() const {
		idx_t count = output ? output->Rows().Count() : 0;
		for (auto &input : data) {
			count += input ? input->Rows().Count() : 0;
		}
		return count;
	}

	idx_t SizeInBytes() const {
		idx_t size = output ? output->Rows().SizeInBytes() : 0;
		for (auto &input : data) {
			size += input ? input->Rows().SizeInBytes() : 0;
		}
		return size;
	}

	//! Progress of combining this partition.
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

public:
	//! Publication state and contributions waiting to be combined.
	AggregatePartitionState state;
	vector<unique_ptr<AggregateData>> data;
	vector<unique_ptr<ColumnDataCollection>> exported_data;
	vector<RadixHTRawInput> raw_data;

	//! Finalized native states ready to scan.
	unique_ptr<AggregateData> output;

	//! Combine progress of this partition
	atomic<idx_t> combine_chunk_count {0};
	atomic<idx_t> combined_chunks {0};
	atomic<bool> finalized {false};
};

} // namespace duckdb
