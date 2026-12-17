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
#include "duckdb/execution/aggregate/radix_ht_raw_input.hpp"

namespace duckdb {

class GroupedAggregateHashTable;
struct AggregateStateSpillPlan;

//! Owned contributions indexed by their actual radix width, then partition index.
struct RadixHTContribution {
public:
	using NativePartitions = vector<vector<unique_ptr<AggregateData>>>;
	using ExportedPartitions = vector<vector<unique_ptr<ColumnDataCollection>>>;
	using RawPartitions = vector<vector<RadixHTRawInput>>;

public:
	//! Take the table's materialized rows, or export them to spillable storage.
	void Append(GroupedAggregateHashTable &ht, optional_idx next_radix_bits = optional_idx());
	void Export(ClientContext &context, const AggregateStateSpillPlan &plan, idx_t batch_size);
	void Clear();

	//! Native row count and the widest physical partitioning represented here.
	idx_t NativeCount() const;
	idx_t MaximumRadixBits() const;
	//! All native rows were indexed together and can be scanned without combining.
	bool CanScanDirectly() const;

public:
	//! Contributions indexed by physical radix width, then partition index.
	array<NativePartitions, RadixPartitioning::MAX_RADIX_BITS + 1> native;
	array<ExportedPartitions, RadixPartitioning::MAX_RADIX_BITS + 1> exported;
	array<RawPartitions, RadixPartitioning::MAX_RADIX_BITS + 1> raw;

	//! Whether the global distinct sketch includes these rows.
	bool in_combined_hll = false;
	//! Bytes exported by this local contribution.
	idx_t exported_bytes = 0;

private:
	//! Groups indexed by the last table appended to this contribution.
	idx_t indexed_groups = 0;
};

} // namespace duckdb
