#include "duckdb/function/aggregate/minmax_n_helpers.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"

namespace duckdb {

static idx_t MinMaxNReserveEntries(Vector &result, idx_t new_entries) {
	const auto old_len = ListVector::GetListSize(result);
	ListVector::Reserve(result, old_len + new_entries);
	return old_len;
}

MinMaxNFinalizeOutput::MinMaxNFinalizeOutput(AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
                                             idx_t offset, idx_t new_entries_p)
    // We only expect bind data from arg_max, otherwise nulls last is the default
    : nulls_last(input_data.bind_data ? input_data.bind_data->Cast<ArgMinMaxFunctionData>().nulls_last : true),
      child_data(ListVector::GetChildMutable(result)), current_offset(0), new_entries(new_entries_p),
      old_len(MinMaxNReserveEntries(result, new_entries)),
      result_data(FlatVector::Writer<list_entry_t>(result, count, offset)) {
	current_offset = old_len;
}

void MinMaxNFinalizeOutput::Finish(Vector &result) {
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

static Vector &MinMaxNFlattenInput(Vector &input_vec) {
	input_vec.Flatten();
	return input_vec;
}

MinMaxNImportInput::MinMaxNImportInput(AggregateImportInputData &input)
    : count(input.input_vec.size()), input_vec(input.input_vec, 0, count), rows(MinMaxNFlattenInput(input_vec)) {
	if (input.bind_data) {
		auto &bind_data = input.bind_data->Cast<ArgMinMaxFunctionData>();
		nulls_last = bind_data.nulls_last;
		reject_nulls = bind_data.null_handling == ArgMinMaxNullHandling::IGNORE_ANY_NULL;
	}
	auto &fields = StructVector::GetEntries(input_vec);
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
