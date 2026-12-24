#include "duckdb/execution/aggregate/aggregate_state_spilling.hpp"
#include "duckdb/function/aggregate_state.hpp"

#include "duckdb/function/aggregate_state_serialization.hpp"
#include "duckdb/function/scalar/generic_common.hpp"

#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/operator/aggregate/aggregate_object.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

// Whether this field can hold a reference into the aggregate arena. Pointer-free states
// (counts, sums, inline values) never need exporting, their rows spill on their own.
static bool FieldHasArenaReferences(const LogicalType &type, const AggregateStateField &field) {
	switch (field.kind) {
	case AggregateFieldKind::OPTIONAL_VALUE:
		D_ASSERT(field.children.size() == 1);
		return FieldHasArenaReferences(type, field.children[0]);
	case AggregateFieldKind::STRUCT: {
		const auto &child_types = StructType::GetChildTypes(type);
		for (idx_t child_idx = 0; child_idx < field.children.size(); child_idx++) {
			if (FieldHasArenaReferences(child_types[child_idx].second, field.children[child_idx])) {
				return true;
			}
		}
		return false;
	}
	case AggregateFieldKind::PRIMITIVE:
		return type.InternalType() == PhysicalType::VARCHAR;
	case AggregateFieldKind::SORT_KEY:
	case AggregateFieldKind::LIST:
		return true;
	default:
		return true;
	}
}

unique_ptr<AggregateStateSpillPlan> AggregateStateSpilling::TryCreateSpillPlan(const TupleDataLayout &layout) {
	auto &aggregates = layout.GetAggregates();
	if (aggregates.empty()) {
		return nullptr;
	}
	auto plan = make_uniq<AggregateStateSpillPlan>();
	plan->serializers.reserve(aggregates.size());
	for (auto &aggr : aggregates) {
		if (aggr.function.HasStateDestructorCallback()) {
			// the state owns resources beyond the arena
			return nullptr;
		}
		if (aggr.function.HasGetStateTypeCallback()) {
			plan->serializers.emplace_back(aggr.function.GetStateType(aggr.GetFunctionData()), aggr.function,
			                               aggr.GetFunctionData());
			continue;
		}
		// the states combine_aggr accumulates have the layout of the aggregate that exported them
		auto combined = ExportAggregateFunction::TryGetCombinedStateSerializer(aggr.function, aggr.GetFunctionData());
		if (!combined) {
			// the aggregate cannot describe its state, and it is not a combine_aggr over states that can
			return nullptr;
		}
		plan->serializers.push_back(std::move(*combined));
	}
	// only layouts whose states can reference the arena benefit from spilling
	bool arena_backed = false;
	for (auto &serializer : plan->serializers) {
		auto &state_layout = serializer.layout;
		if (state_layout.spill_opaque_arena_memory || FieldHasArenaReferences(state_layout.type, state_layout.field)) {
			arena_backed = true;
			break;
		}
	}
	if (!arena_backed) {
		return nullptr;
	}
	plan->exported_types = layout.GetTypes();
	for (auto &serializer : plan->serializers) {
		plan->exported_types.push_back(serializer.layout.type);
	}
	return plan;
}

AggregateStateExporter::AggregateStateExporter(ClientContext &context_p, const AggregateStateSpillPlan &plan_p,
                                               TupleDataCollection &source, idx_t batch_size_p)
    : context(context_p), plan(plan_p), batch_size(batch_size_p), allocator(BufferAllocator::Get(context)),
      state_addresses(LogicalType::POINTER) {
	D_ASSERT(batch_size > 0 && batch_size <= STANDARD_VECTOR_SIZE);
	source.InitializeScan(scan_state, TupleDataPinProperties::DESTROY_AFTER_DONE);
	source.InitializeScanChunk(scan_state, group_chunk);
	exported_chunk.Initialize(BufferAllocator::Get(context), plan.exported_types);
	partition_chunk.Initialize(BufferAllocator::Get(context), plan.exported_types);
}

void AggregateStateExporter::Export(TupleDataCollection &source, ColumnDataCollection &exported) {
	ExportInternal(source, [&](DataChunk &chunk) { AppendChunk(exported, chunk); });
}

template <bool FIXED>
void AggregateStateExporter::AppendPartitions(DataChunk &chunk,
                                              vector<vector<unique_ptr<ColumnDataCollection>>> &bucket) {
	using GETTER = TemplatedMapGetter<list_entry_t, FIXED>;
	auto &partition_entries = partition_state.GetMap<FIXED>();
	for (auto it = partition_entries.begin(); it != partition_entries.end(); ++it) {
		const auto &entry = GETTER::GetValue(it);
		// One partition at a time, so only one block is pinned
		SelectionVector sel(partition_state.partition_sel.data() + entry.offset, entry.length);
		partition_chunk.Reset();
		partition_chunk.Slice(chunk, sel, entry.length);
		AppendChunk(*bucket[GETTER::GetKey(it)].front(), partition_chunk);
	}
}

void AggregateStateExporter::AppendChunk(ColumnDataCollection &exported, DataChunk &chunk) {
	exported.InitializeAppend(append_state);
	exported.Append(append_state, chunk);
	append_state.current_chunk_state.handles.clear();
}

void AggregateStateExporter::Export(TupleDataCollection &source,
                                    vector<vector<unique_ptr<ColumnDataCollection>>> &bucket, idx_t child_base,
                                    idx_t target_bits) {
	const auto hash_col_idx = source.GetLayout().ColumnCount() - 1;
	const auto max_partition_idx = bucket.size() - 1;
	const auto use_fixed_size_map = max_partition_idx < PartitionSelectionState::MAP_THRESHOLD;
	partition_state.Initialize(max_partition_idx);
	ExportInternal(source, [&](DataChunk &chunk) {
		UnaryExecutor::Execute<hash_t, hash_t>(
		    chunk.data[hash_col_idx], partition_state.partition_indices, chunk.size(), [&](hash_t hash) {
			    const auto partition_index = RadixPartitioning::ApplyMask(hash, target_bits);
			    D_ASSERT(partition_index >= child_base);
			    return partition_index;
		    });
		partition_state.Build(*FlatVector::IncrementalSelectionVector(), chunk.size(), max_partition_idx);
		const auto single_partition = partition_state.GetPartitionIndexIfSinglePartition(use_fixed_size_map);
		if (single_partition.IsValid()) {
			AppendChunk(*bucket[single_partition.GetIndex()].front(), chunk);
		} else if (use_fixed_size_map) {
			AppendPartitions<true>(chunk, bucket);
		} else {
			AppendPartitions<false>(chunk, bucket);
		}
	});
}

void AggregateStateExporter::ExportInternal(TupleDataCollection &source,
                                            const std::function<void(DataChunk &)> &append) {
	if (source.Count() == 0) {
		return;
	}
	auto &layout = source.GetLayout();
	D_ASSERT(group_chunk.GetTypes() == layout.GetTypes());
	auto &aggregates = layout.GetAggregates();
	const auto column_count = layout.ColumnCount();
	auto state_address_data = FlatVector::GetDataMutable<data_ptr_t>(state_addresses);
	scan_state.Restart(TupleDataPinProperties::DESTROY_AFTER_DONE);
	while (source.Scan(scan_state, group_chunk)) {
		const auto row_locations = FlatVector::GetData<data_ptr_t>(scan_state.chunk_state.row_locations);
		for (idx_t offset = 0; offset < group_chunk.size(); offset += batch_size) {
			context.FastInterruptCheck();
			const auto count = MinValue(batch_size, group_chunk.size() - offset);
			exported_chunk.Reset();
			allocator.Reset();
			for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
				if (count == group_chunk.size()) {
					exported_chunk.data[col_idx].Reference(group_chunk.data[col_idx]);
				} else {
					VectorOperations::Copy(group_chunk.data[col_idx], exported_chunk.data[col_idx],
					                       *FlatVector::IncrementalSelectionVector(), group_chunk.size(), offset, 0,
					                       count);
				}
			}

			idx_t aggr_offset = layout.GetAggrOffset();
			for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
				auto &aggr = aggregates[aggr_idx];
				for (idx_t i = 0; i < count; i++) {
					state_address_data[i] = row_locations[offset + i] + aggr_offset;
				}
				auto &result = exported_chunk.data[column_count + aggr_idx];
				auto &serializer = plan.serializers[aggr_idx];
				AggregateStateSerialization::SerializeStates(serializer.function, serializer.bind_data,
				                                             serializer.layout, state_addresses, count, result,
				                                             allocator, 0);
				aggr_offset += aggr.payload_size;
			}
			exported_chunk.SetChildCardinality(count);

			append(exported_chunk);
		}
	}
	scan_state.Restart(TupleDataPinProperties::DESTROY_AFTER_DONE);
	group_chunk.Reset();
	exported_chunk.Reset();
}

void AggregateStateSpilling::ImportStates(ClientContext &context, const shared_ptr<TupleDataLayout> &layout,
                                          const AggregateStateSpillPlan &plan, ColumnDataCollection &exported,
                                          ArenaAllocator &allocator,
                                          const std::function<void(TupleDataCollection &)> &combine) {
	if (exported.Count() == 0) {
		return;
	}
	auto &aggregates = layout->GetAggregates();
	const auto column_count = layout->ColumnCount();

	D_ASSERT(!layout->HasDestructor());
	auto &buffer_allocator = BufferAllocator::Get(context);
	DataChunk exported_chunk;
	exported_chunk.Initialize(buffer_allocator, exported.Types());
	DataChunk group_chunk;
	group_chunk.Initialize(buffer_allocator, layout->GetTypes());

	// One vector of deserialized states, packed consecutively.
	idx_t max_state_size = 0;
	for (auto &serializer : plan.serializers) {
		max_state_size = MaxValue(max_state_size, serializer.layout.total_state_size);
	}
	auto state_buffer = buffer_allocator.Allocate(max_state_size * STANDARD_VECTOR_SIZE);
	Vector state_addresses(LogicalType::POINTER);
	auto state_address_data = FlatVector::GetDataMutable<data_ptr_t>(state_addresses);

	TupleDataAppendState append_state;
	TupleDataCollection::InitializeChunkState(append_state.chunk_state, layout->GetTypes(), {}, buffer_allocator);
	ColumnDataScanState scan_state;
	exported.InitializeScan(scan_state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
	while (exported.Scan(scan_state, exported_chunk)) {
		const auto count = exported_chunk.size();
		TupleDataCollection result(BufferManager::GetBufferManager(context), layout, MemoryTag::HASH_TABLE, nullptr,
		                           context);
		result.InitializeAppend(append_state.pin_state, TupleDataPinProperties::UNPIN_AFTER_DONE);
		group_chunk.Reset();
		for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
			group_chunk.data[col_idx].Reference(exported_chunk.data[col_idx]);
		}
		group_chunk.SetChildCardinality(count);
		result.Append(append_state, group_chunk);

		const auto row_locations = FlatVector::GetData<data_ptr_t>(append_state.chunk_state.row_locations);
		idx_t aggr_offset = layout->GetAggrOffset();
		for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
			auto &aggr = aggregates[aggr_idx];
			auto &serializer = plan.serializers[aggr_idx];
			const auto state_size = serializer.layout.total_state_size;
			D_ASSERT(state_size == aggr.payload_size);

			// Initialize states, deserialize into them, then place them in the rows.
			AggregateStateInput state_input(aggr.function, aggr.GetFunctionData());
			for (idx_t i = 0; i < count; i++) {
				state_address_data[i] = state_buffer.get() + i * state_size;
				aggr.function.GetStateInitCallback()(state_input, &state_address_data[i], 1);
			}
			AggregateStateSerialization::DeserializeStates(serializer.function, serializer.bind_data, serializer.layout,
			                                               exported_chunk.data[column_count + aggr_idx], count,
			                                               state_buffer.get(), allocator, StateMemoryOwnership::OWNED);
			for (idx_t i = 0; i < count; i++) {
				memcpy(row_locations[i] + aggr_offset, state_buffer.get() + i * state_size, state_size);
			}
			aggr_offset += aggr.payload_size;
		}
		result.FinalizePinState(append_state.pin_state);
		combine(result);
	}
	exported.Reset();
}

} // namespace duckdb
