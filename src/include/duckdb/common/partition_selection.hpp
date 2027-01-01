//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/partition_selection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/fixed_size_map.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/vector.hpp"

namespace duckdb {

//! Reusable bookkeeping for grouping input rows by partition.
struct PartitionSelectionState {
public:
	PartitionSelectionState() : partition_indices(LogicalType::UBIGINT, nullptr) {
	}

public:
	bool compute_reverse_partition_sel = false;

	//! Lazily allocated partition IDs and selection vectors (see EnsurePartitionIndices / Build).
	Vector partition_indices;
	SelectionVector partition_sel;
	SelectionVector reverse_partition_sel;

	static constexpr idx_t MAP_THRESHOLD = 256;
	//! Stable ranges in partition_sel after Build; a single partition uses the input selection directly.
	perfect_map_t<list_entry_t> partition_entries;
	fixed_size_map_t<list_entry_t> fixed_partition_entries;
	unsafe_vector<idx_t> partition_offsets;

public:
	//! INVALID_INDEX allows dynamically discovered partition IDs.
	void Initialize(idx_t max_partition_idx);
	Vector &EnsurePartitionIndices() {
		if (!partition_indices.GetBufferRef()) {
			partition_indices.Initialize();
		}
		return partition_indices;
	}
	//! append_sel maps positions in partition_indices back to input rows.
	void Build(const SelectionVector &append_sel, idx_t append_count, idx_t max_partition_idx) {
		D_ASSERT(append_count <= STANDARD_VECTOR_SIZE);
		if (max_partition_idx < MAP_THRESHOLD) {
			BuildInternal<true>(append_sel, append_count, max_partition_idx);
		} else {
			BuildInternal<false>(append_sel, append_count, max_partition_idx);
		}
	}

	template <bool FIXED>
	typename std::conditional<FIXED, fixed_size_map_t<list_entry_t>, perfect_map_t<list_entry_t>>::type &GetMap();

	optional_idx GetPartitionIndexIfSinglePartition(bool use_fixed_size_map) const {
		if (use_fixed_size_map) {
			if (fixed_partition_entries.size() == 1) {
				return fixed_partition_entries.begin().GetKey();
			}
		} else if (partition_entries.size() == 1) {
			return partition_entries.begin()->first;
		}
		return optional_idx();
	}

private:
	template <bool FIXED>
	void BuildInternal(const SelectionVector &append_sel, idx_t append_count, idx_t max_partition_idx);
};

template <>
inline perfect_map_t<list_entry_t> &PartitionSelectionState::GetMap<false>() {
	return partition_entries;
}

template <>
inline fixed_size_map_t<list_entry_t> &PartitionSelectionState::GetMap<true>() {
	return fixed_partition_entries;
}

} // namespace duckdb
