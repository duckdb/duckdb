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

void MinMaxNImportStateShared(AggregateImportInputData &input, minmaxn_import_rows_t import_rows) {
	bool nulls_last = true;
	bool reject_nulls = true;
	if (input.bind_data) {
		auto &bind_data = input.bind_data->Cast<ArgMinMaxFunctionData>();
		nulls_last = bind_data.nulls_last;
		reject_nulls = bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL;
	}
	const auto count = input.input_vec.size();
	// flatten the input, so the struct and list children can be read by position
	Vector input_vec(input.input_vec, 0, count);
	input_vec.Flatten();
	auto &fields = StructVector::GetEntries(input_vec);
	auto n_values = fields[0].Values<int64_t>();
	auto entry_lists = fields[1].Values<list_entry_t>();
	const auto child_count = ListVector::GetListSize(fields[1]);

	auto input_validity = input_vec.Validity();
	vector<MinMaxNImportRow> rows;
	for (idx_t i = 0; i < count; i++) {
		const auto state = input.dest_buffer + i * input.layout.total_state_size;
		if (!input_validity.IsValid(i)) {
			continue;
		}
		const auto n = n_values[i];
		const auto entry_list = entry_lists[i];
		if (!n.IsValid() || !entry_list.IsValid()) {
			throw InvalidInputException("Invalid min/max/arg_min/arg_max state - n and entries cannot be NULL");
		}
		if (n.GetValue() <= 0 || n.GetValue() >= MIN_MAX_N_MAX_VALUE) {
			throw InvalidInputException("Invalid min/max/arg_min/arg_max state - n must be > 0 and < %d",
			                            MIN_MAX_N_MAX_VALUE);
		}
		const auto &list = entry_list.GetValue();
		if (list.length > UnsafeNumericCast<idx_t>(n.GetValue())) {
			throw InvalidInputException("Invalid min/max/arg_min/arg_max state - more entries than n");
		}
		if (list.length == 0) {
			// an empty heap exports as NULL, so it imports as an empty state too
			continue;
		}
		rows.push_back({state, UnsafeNumericCast<idx_t>(n.GetValue()), list});
	}
	import_rows(input, ListVector::GetChild(fields[1]), child_count, nulls_last, reject_nulls, rows);
}

idx_t MinMaxNGetInitialN(const UnifiedVectorFormat &n_format, idx_t i, const char *function_name) {
	const auto nidx = n_format.sel->get_index(i);
	if (!n_format.validity.RowIsValid(nidx)) {
		throw InvalidInputException("Invalid input for %s: n value cannot be NULL", function_name);
	}
	const auto nval = UnifiedVectorFormat::GetData<int64_t>(n_format)[nidx];
	if (nval <= 0) {
		throw InvalidInputException("Invalid input for %s: n value must be > 0", function_name);
	}
	if (nval >= MIN_MAX_N_MAX_VALUE) {
		throw InvalidInputException("Invalid input for %s: n value must be < %d", function_name, MIN_MAX_N_MAX_VALUE);
	}
	return UnsafeNumericCast<idx_t>(nval);
}

} // namespace duckdb
