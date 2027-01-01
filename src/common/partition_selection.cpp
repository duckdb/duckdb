#include "duckdb/common/partition_selection.hpp"

#include "duckdb/common/array_ptr.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

namespace duckdb {

void PartitionSelectionState::Initialize(idx_t max_partition_idx) {
	if (max_partition_idx < MAP_THRESHOLD && fixed_partition_entries.GetCapacity() != max_partition_idx + 1) {
		fixed_partition_entries.resize(max_partition_idx + 1);
	}
}

template <bool FIXED>
static void AddPartitionEntry(PartitionSelectionState &state, idx_t partition_index) {
	using GETTER = TemplatedMapGetter<list_entry_t, FIXED>;
	auto &partition_entries = state.GetMap<FIXED>();
	auto partition_entry = partition_entries.find(partition_index);
	if (partition_entry == partition_entries.end()) {
		partition_entries[partition_index] = list_entry_t(0, 1);
	} else {
		GETTER::GetValue(partition_entry).length++;
	}
}

template <>
void AddPartitionEntry<true>(PartitionSelectionState &state, idx_t partition_index) {
	bool inserted;
	auto &partition_entry = state.fixed_partition_entries.GetOrInsert(partition_index, inserted);
	if (inserted) {
		partition_entry = list_entry_t(0, 1);
	} else {
		partition_entry.length++;
	}
}

template <bool HAS_SEL, bool COMPUTE_REVERSE_PARTITION_SEL, class GET_OFFSET>
static void FillPartitionSelection(PartitionSelectionState &state, const SelectionVector &append_sel,
                                   idx_t append_count, GET_OFFSET get_offset) {
	const unsafe_array_ptr<const idx_t> partition_indices(FlatVector::GetData<idx_t>(state.partition_indices),
	                                                      append_count);
	for (idx_t i = 0; i < append_count; i++) {
		const auto index = HAS_SEL ? append_sel[i] : i;
		auto &partition_offset = get_offset(partition_indices[i]);
		if (COMPUTE_REVERSE_PARTITION_SEL) {
			state.reverse_partition_sel.set_index(index, partition_offset);
		}
		state.partition_sel[partition_offset++] = UnsafeNumericCast<sel_t>(index);
	}
}

template <class GET_OFFSET>
static void FillPartitionSelection(PartitionSelectionState &state, const SelectionVector &append_sel,
                                   idx_t append_count, GET_OFFSET get_offset) {
	if (append_sel.IsSet()) {
		if (state.compute_reverse_partition_sel) {
			FillPartitionSelection<true, true>(state, append_sel, append_count, get_offset);
		} else {
			FillPartitionSelection<true, false>(state, append_sel, append_count, get_offset);
		}
	} else {
		if (state.compute_reverse_partition_sel) {
			FillPartitionSelection<false, true>(state, append_sel, append_count, get_offset);
		} else {
			FillPartitionSelection<false, false>(state, append_sel, append_count, get_offset);
		}
	}
}

template <bool FIXED>
void PartitionSelectionState::BuildInternal(const SelectionVector &append_sel, idx_t append_count,
                                            idx_t max_partition_idx) {
	auto &state = *this;
	using GETTER = TemplatedMapGetter<list_entry_t, FIXED>;
	auto &partition_entries = state.GetMap<FIXED>();
	partition_entries.clear();
	if (append_count == 0) {
		return;
	}
	if (state.compute_reverse_partition_sel && !state.reverse_partition_sel.data()) {
		state.reverse_partition_sel.Initialize();
	}
	if (max_partition_idx == 0) {
		partition_entries[0] = list_entry_t(0, append_count);
	} else {
		D_ASSERT(state.partition_indices.GetBufferRef());
		D_ASSERT(state.partition_indices.GetVectorType() == VectorType::FLAT_VECTOR ||
		         state.partition_indices.GetVectorType() == VectorType::CONSTANT_VECTOR);
		const bool is_constant = state.partition_indices.GetVectorType() == VectorType::CONSTANT_VECTOR;
		const unsafe_array_ptr<const idx_t> partition_indices(FlatVector::GetData<idx_t>(state.partition_indices),
		                                                      is_constant ? 1 : append_count);
		if (is_constant) {
			partition_entries[partition_indices[0]] = list_entry_t(0, append_count);
		} else {
			for (idx_t i = 0; i < append_count; i++) {
				AddPartitionEntry<FIXED>(state, partition_indices[i]);
			}
		}
	}

	if (partition_entries.size() == 1) {
		if (state.compute_reverse_partition_sel) {
			for (idx_t i = 0; i < append_count; i++) {
				state.reverse_partition_sel.set_index(append_sel.get_index(i), i);
			}
		}
		return;
	}

	if (!state.partition_sel.data()) {
		state.partition_sel.Initialize();
	}

	const bool bounded = FIXED || max_partition_idx != DConstants::INVALID_INDEX;
	if (bounded && state.partition_offsets.size() <= max_partition_idx) {
		state.partition_offsets.resize(max_partition_idx + 1);
	}
	idx_t offset = 0;
	for (auto it = partition_entries.begin(); it != partition_entries.end(); ++it) {
		auto &partition_entry = GETTER::GetValue(it);
		partition_entry.offset = offset;
		if (bounded) {
			state.partition_offsets[GETTER::GetKey(it)] = offset;
		}
		offset += partition_entry.length;
	}

	if (bounded) {
		FillPartitionSelection(state, append_sel, append_count, [&](idx_t partition_index) -> idx_t & {
			return state.partition_offsets[partition_index];
		});
	} else {
		// Unbounded partition IDs use the map itself as scratch, avoiding a dense array of all discovered IDs.
		FillPartitionSelection(state, append_sel, append_count, [&](idx_t partition_index) -> idx_t & {
			return partition_entries[partition_index].offset;
		});
		for (auto it = partition_entries.begin(); it != partition_entries.end(); ++it) {
			auto &entry = GETTER::GetValue(it);
			entry.offset -= entry.length;
		}
	}
}

template void PartitionSelectionState::BuildInternal<true>(const SelectionVector &, idx_t, idx_t);
template void PartitionSelectionState::BuildInternal<false>(const SelectionVector &, idx_t, idx_t);

} // namespace duckdb
