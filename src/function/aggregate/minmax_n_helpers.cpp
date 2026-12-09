#include "duckdb/function/aggregate/minmax_n_helpers.hpp"

namespace duckdb {

void MinMaxNFinalizeShared(Vector &state_vector, AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
                           idx_t offset, const MinMaxNSharedOps &ops) {
	// We only expect bind data from arg_max, otherwise nulls last is the default
	const bool nulls_last =
	    input_data.bind_data ? input_data.bind_data->Cast<ArgMinMaxFunctionData>().nulls_last : true;

	UnifiedVectorFormat state_format;
	state_vector.ToUnifiedFormat(state_format);

	const auto states = UnifiedVectorFormat::GetData<data_ptr_t>(state_format);

	const auto old_len = ListVector::GetListSize(result);

	// Count the number of new entries
	idx_t new_entries = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto state_idx = state_format.sel->get_index(i);
		new_entries += ops.heap_size(states[state_idx]);
	}

	// Resize the list vector to fit the new entries
	ListVector::Reserve(result, old_len + new_entries);

	auto result_data = FlatVector::Writer<list_entry_t>(result, count, offset);
	auto &child_data = ListVector::GetChildMutable(result);

	idx_t current_offset = old_len;
	vector<idx_t> sorted_slots;
	for (idx_t i = 0; i < count; i++) {
		const auto state_idx = state_format.sel->get_index(i);
		const auto state = states[state_idx];

		const auto heap_size = ops.heap_size(state);
		if (heap_size == 0) {
			result_data.WriteNull();
			continue;
		}

		// Add the entries to the list vector
		list_entry_t list_entry;
		list_entry.offset = current_offset;
		list_entry.length = heap_size;
		result_data.WriteValue(list_entry);

		ops.write_sorted_slots(state, child_data, current_offset, sorted_slots, nulls_last);
	}

	D_ASSERT(current_offset == old_len + new_entries);
	ListVector::SetListSize(result, current_offset);
	result.Verify();
}

void MinMaxNExportStateShared(Vector &state_vector, AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
                              idx_t offset, const MinMaxNSharedOps &ops) {
	const bool nulls_last =
	    input_data.bind_data ? input_data.bind_data->Cast<ArgMinMaxFunctionData>().nulls_last : true;
	auto states = state_vector.Values<data_ptr_t>();
	auto &fields = StructVector::GetEntries(result);
	auto &entry_lists = fields[1];

	idx_t entry_count = ListVector::GetListSize(entry_lists);
	for (idx_t i = 0; i < count; i++) {
		entry_count += ops.heap_size(states[i].GetValue());
	}
	ListVector::Reserve(entry_lists, entry_count);
	auto &entries = ListVector::GetChildMutable(entry_lists);

	auto n_writer = FlatVector::Writer<int64_t>(fields[0], count, offset);
	auto list_writer = FlatVector::Writer<list_entry_t>(entry_lists, count, offset);
	idx_t entry_idx = ListVector::GetListSize(entry_lists);
	for (idx_t i = 0; i < count; i++) {
		const auto state = states[i].GetValue();
		const auto heap_size = ops.heap_size(state);
		if (heap_size == 0) {
			// children of a NULL struct must also be NULL
			n_writer.WriteNull();
			list_writer.WriteNull();
			FlatVector::SetNull(result, offset + i, true);
			continue;
		}
		n_writer.WriteValue(UnsafeNumericCast<int64_t>(ops.heap_capacity(state)));
		list_writer.WriteValue(list_entry_t(entry_idx, heap_size));
		ops.export_slots(state, entries, entry_idx, nulls_last);
	}
	ListVector::SetListSize(entry_lists, entry_idx);
	FlatVector::SetSize(result, offset + count);
}

MinMaxNImportInput::MinMaxNImportInput(AggregateImportInputData &input)
    : count(input.input_vec.size()), input_vec(input.input_vec, 0, count) {
	if (input.bind_data) {
		auto &bind_data = input.bind_data->Cast<ArgMinMaxFunctionData>();
		nulls_last = bind_data.nulls_last;
		reject_nulls = bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL;
	}
	input_vec.Flatten();
	input_validity = FlatVector::Validity(input_vec);
	auto &fields = StructVector::GetEntries(input_vec);
	fields[0].ToUnifiedFormat(n_format);
	fields[1].ToUnifiedFormat(list_format);
	entries = ListVector::GetChild(fields[1]);
	entry_count = ListVector::GetListSize(fields[1]);
}

void MinMaxNImportInput::ThrowInvalidRow(MinMaxNImportError error) {
	switch (error) {
	case MinMaxNImportError::NULL_N_OR_ENTRIES:
		throw InvalidInputException("Invalid min/max/arg_min/arg_max state - n and entries cannot be NULL");
	case MinMaxNImportError::INVALID_N:
		throw InvalidInputException("Invalid min/max/arg_min/arg_max state - n must be > 0 and < %d",
		                            MIN_MAX_N_MAX_VALUE);
	case MinMaxNImportError::MORE_ENTRIES_THAN_N:
		throw InvalidInputException("Invalid min/max/arg_min/arg_max state - more entries than n");
	}
	throw InternalException("Unknown min/max/arg_min/arg_max state import error");
}

} // namespace duckdb
