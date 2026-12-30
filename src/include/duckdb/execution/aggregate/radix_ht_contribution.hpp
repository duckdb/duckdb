//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_contribution.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/array.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/aggregate/aggregate_data.hpp"

namespace duckdb {

class GroupedAggregateHashTable;
struct AggregateStateSpillPlan;

//! Owned contributions indexed by their actual radix width, then partition index.
struct RadixHTContribution {
public:
	using NativePartitions = vector<vector<unique_ptr<AggregateData>>>;
	using ExportedPartitions = vector<vector<unique_ptr<ColumnDataCollection>>>;

public:
	//! Take the table's materialized rows, or export them to spillable storage.
	void Append(GroupedAggregateHashTable &ht, optional_idx next_radix_bits = optional_idx());
	//! Export the native rows, partitioned to target_bits.
	void Export(ClientContext &context, const AggregateStateSpillPlan &plan, idx_t batch_size, idx_t target_bits);
	void Clear();

	//! Native row count, native row bytes and the widest physical partitioning represented here.
	idx_t NativeCount() const;
	idx_t NativeSizeInBytes() const;
	idx_t MaximumRadixBits() const;
	//! All native rows were indexed together and can be scanned without combining.
	bool CanScanDirectly() const;

public:
	//! Contributions indexed by physical radix width, then partition index.
	array<NativePartitions, RadixPartitioning::MAX_RADIX_BITS + 1> native;
	array<ExportedPartitions, RadixPartitioning::MAX_RADIX_BITS + 1> exported;

	//! Bytes exported by this local contribution.
	idx_t exported_bytes = 0;
	//! The bytes of the largest partition this contribution exported, summed over the widths
	idx_t largest_exported_partition = 0;

private:
	//! The bytes of the largest partition this contribution exported at each width
	array<idx_t, RadixPartitioning::MAX_RADIX_BITS + 1> largest_partition_by_width {};
	//! Groups indexed by the last table appended to this contribution.
	idx_t indexed_groups = 0;
};

} // namespace duckdb
