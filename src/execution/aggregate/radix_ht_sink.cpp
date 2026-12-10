#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/execution/aggregate/radix_ht_partition.hpp"
#include "duckdb/common/enums/debug_verification_mode.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/row_operations/row_operations.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/ht_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <cmath>

namespace duckdb {

RadixHTGlobalSinkState::RadixHTGlobalSinkState(ClientContext &context_p, const RadixPartitionedHashTable &radix_ht_p)
    : context(context_p),
      temporary_memory_state(TemporaryMemoryManager::Get(context.GetContext()).Register(context.GetContext())),
      finalized(false), iteration_reused(false), active_threads(0),
      number_of_threads(TaskScheduler::GetScheduler(context).NumberOfThreads()),
      memory_limit(BufferManager::GetBufferManager(context).GetOperatorMemoryLimit()),
      block_alloc_size(BufferManager::GetBufferManager(context).GetBlockAllocSize()),
      live_memory(BufferManager::GetBufferManager(context).HasTemporaryDirectory()
                      ? make_shared_ptr<RadixHTLiveMemory>()
                      : nullptr),
      any_combined(false), any_abandoned(false), radix_ht(radix_ht_p),
      spill_plan(AggregateStateSpilling::TryCreateSpillPlan(radix_ht.GetLayout())),
      force_external(Settings::Get<DebugForceExternalSetting>(context)), config(*this), stored_allocators_size(0),
      finalize_done(0), scan_pin_properties(TupleDataPinProperties::DESTROY_AFTER_DONE), count_before_combining(0),
      size_before_combining(0), max_partition_size(0) {
	spill_phase = SpillPhase::NATIVE_ALLOWED;

	SetReservationFloor(context, MaxValue(config.GetRadixBits(), config.GetMaximumSinkRadixBits()));
}

void RadixHTGlobalSinkState::SetReservationFloor(ClientContext &context_p, const idx_t radix_bits) {
	minimum_reservation = CalculateMinimumReservation(radix_bits);
	temporary_memory_state->SetMinimumReservation(minimum_reservation);
	temporary_memory_state->SetRemainingSizeAndUpdateReservation(context_p.GetContext(), minimum_reservation);
}

void RadixHTGlobalSinkState::ResetConfigForNewIteration(ClientContext &context_p, const idx_t scheduled_workers) {
	iteration_reused = true;
	config.ResetForNewIteration(scheduled_workers);
	// The restart partition count determines the reservation floor. This also undoes the scaling that
	// SetRadixBitsInternal applied if a previous iteration went external.
	SetReservationFloor(context_p, config.GetRadixBits());
}

idx_t RadixHTGlobalSinkState::CalculateMinimumReservation(const idx_t radix_bits) const {
	const auto tuples_per_block = block_alloc_size / radix_ht.GetLayout().GetRowWidth();
	const auto ht_count =
	    LossyNumericCast<idx_t>(static_cast<double>(config.sink_capacity) / GroupedAggregateHashTable::LOAD_FACTOR);
	const auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);
	const auto count_per_partition = ht_count / num_partitions;
	auto blocks_per_partition = (count_per_partition + tuples_per_block) / tuples_per_block;
	if (!radix_ht.GetLayout().AllConstant()) {
		blocks_per_partition += 1;
	}
	const auto ht_size =
	    num_partitions * blocks_per_partition * block_alloc_size + config.sink_capacity * sizeof(ht_entry_t);

	// This really is the minimum reservation that we can do
	return number_of_threads * ht_size;
}

RadixHTGlobalSinkState::~RadixHTGlobalSinkState() {
	Destroy();
}

// LCOV_EXCL_START
void RadixHTGlobalSinkState::Destroy() {
	if (scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE || count_before_combining == 0 ||
	    partitions.empty()) {
		// Already destroyed / empty
		return;
	}

	TupleDataLayout layout = partitions[0]->data->GetLayout().Copy();
	if (!layout.HasDestructor()) {
		return; // No destructors, exit
	}

	// There are aggregates with destructors: Call the destructor for each of the aggregates
	const annotated_lock_guard<annotated_mutex> guard {lock};
	RowOperationsState row_state(*stored_allocators.back());
	for (auto &partition : partitions) {
		auto &data_collection = *partition->data;
		if (data_collection.Count() == 0) {
			continue;
		}
		TupleDataChunkIterator iterator(data_collection, TupleDataPinProperties::DESTROY_AFTER_DONE, false);
		auto &row_locations = iterator.GetChunkState().row_locations;
		do {
			RowOperations::DestroyStates(row_state, layout, row_locations);
		} while (iterator.Next());
		data_collection.Reset();
	}
}
// LCOV_EXCL_STOP

RadixHTLocalSinkState::RadixHTLocalSinkState(ClientContext &, const RadixPartitionedHashTable &radix_ht)
    : registered(false), local_sink_capacity(DConstants::INVALID_INDEX) {
	// If there are no groups we create a fake group so everything has the same group
	group_chunk.InitializeEmpty(radix_ht.group_types);
	if (radix_ht.grouping_set.empty()) {
		group_chunk.data[0].Reference(Value::TINYINT(42), count_t(STANDARD_VECTOR_SIZE));
	}
}

RadixHTLocalSinkState::~RadixHTLocalSinkState() {
	ReleaseLiveMemory();
}

idx_t RadixHTGlobalSinkState::GetSinkCapacity() const {
	return UsesCompactTables() ? GroupedAggregateHashTable::InitialCapacity() : config.sink_capacity;
}

bool RadixHTGlobalSinkState::CanSpillAfterCombine() const {
	return !iteration_reused && radix_ht.GetLayout().GetAggregates().empty();
}

static bool NativeCombineEndsTracking(const RadixHTGlobalSinkState &gstate) {
	return gstate.any_combined && !gstate.CanSpillAfterCombine();
}

bool RadixHTLocalSinkState::TrackLiveMemory(RadixHTGlobalSinkState &gstate) {
	const auto mode = gstate.sink_mode.load();
	if (!gstate.live_memory || gstate.iteration_reused || mode == RadixHTSinkMode::COMPACT_EXTERNAL ||
	    mode == RadixHTSinkMode::LATE_EXTERNAL ||
	    (mode == RadixHTSinkMode::NATIVE && NativeCombineEndsTracking(gstate))) {
		ReleaseLiveMemory();
		return false;
	}
	if (!live_memory) {
		live_memory = gstate.live_memory;
		live_memory->tables++;
	}
	if (!gstate.IsExternal()) {
		return true;
	}
	PublishLiveMemory(0);
	// The external capacity can shrink without changing the radix width used by Combine.
	if (live_memory->tables > gstate.number_of_threads) {
		auto expected = RadixHTSinkMode::EXTERNAL;
		gstate.sink_mode.compare_exchange_strong(expected, RadixHTSinkMode::COMPACT_EXTERNAL);
		ReleaseLiveMemory();
	}
	return false;
}

idx_t RadixHTLocalSinkState::UpdateLiveMemory(idx_t size) {
	const auto previous = live_memory_bytes;
	live_memory_bytes = size;
	if (size >= previous) {
		const auto growth = size - previous;
		return live_memory->bytes.fetch_add(growth) + growth;
	}
	const auto released = previous - size;
	return live_memory->bytes.fetch_sub(released) - released;
}

void RadixHTLocalSinkState::PublishLiveMemory(idx_t size) {
	if (live_memory && size != live_memory_bytes) {
		UpdateLiveMemory(size);
	}
}

bool RadixHTLocalSinkState::ReserveLiveGrowth(const RadixHTGlobalSinkState &gstate, idx_t additional_bytes) {
	if (!live_memory || gstate.IsExternal() || NativeCombineEndsTracking(gstate)) {
		return false;
	}
	auto &memory = *gstate.temporary_memory_state;
	const auto under_pressure = [&](idx_t demand) {
		return live_memory->tables > gstate.number_of_threads && demand > memory.GetReservation() / 10 * 8;
	};
	if (!under_pressure(UpdateLiveMemory(live_memory_bytes + additional_bytes))) {
		return false;
	}

	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	const auto demand = live_memory->bytes.load();
	if (gstate.IsExternal() || NativeCombineEndsTracking(gstate) || !under_pressure(demand)) {
		return false;
	}
	if (demand > gstate.memory_limit / 10 * 8) {
		return true;
	}
	// Include the reservation headroom and grow from current demand to amortize updates.
	const auto required = ((demand + 7) / 8) * 10;
	const auto request = required + MinValue(required, gstate.memory_limit - required);
	memory.SetRemainingSizeAndUpdateReservation(gstate.context.GetContext(),
	                                            MaxValue(request, memory.GetRemainingSize()));
	return under_pressure(live_memory->bytes.load());
}

void RadixHTLocalSinkState::ReleaseLiveMemory() {
	if (live_memory) {
		PublishLiveMemory(0);
		live_memory->tables--;
		live_memory.reset();
	}
}

bool RadixHTLocalSinkState::NeedsSpillPreparation(idx_t capacity) const {
	return !spill_capacity.IsValid() || spill_capacity.GetIndex() > capacity;
}

void RadixHTLocalSinkState::PrepareForSpill(RadixHTGlobalSinkState &gstate) {
	ht->EnableHLL(false);
	gstate.any_abandoned = true;
	ht->Abandon(gstate.UsesCompactTables());
	const auto capacity = gstate.GetSinkCapacity();
	if (NeedsSpillPreparation(capacity)) {
		// Shrink a reused table or release excess capacity when local tables overlap.
		try {
			ht->Resize(capacity);
		} catch (const OutOfMemoryException &) {
			// Keep the existing table if the temporary replacement allocation cannot fit.
		}
		spill_capacity = capacity;
	}
	local_sink_capacity = ht->Capacity();
}

void RadixHTLocalSinkState::ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate) {
	ReleaseLiveMemory();
	group_chunk.Reset();
	if (radix_ht.grouping_set.empty()) {
		group_chunk.data[0].Reference(Value::TINYINT(42), count_t(STANDARD_VECTOR_SIZE));
	}
	registered = false;
	spill_capacity = optional_idx();
	partitioning = RadixHTConfig::LocalState();
	size_after_abandon = 0;
	adaptivity.Reset();
	abandoned_data.reset();
	abandoned_exported_data.clear();
	if (!ht) {
		local_sink_capacity = DConstants::INVALID_INDEX;
		return;
	}

	ht->ResetForNewIteration(gstate.config.GetRadixBits());
	local_sink_capacity = MaxValue(gstate.config.sink_capacity, ht->Capacity());
	if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		ht->EnableHLL(true);
	}
}

unique_ptr<GlobalSinkState> RadixPartitionedHashTable::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<RadixHTGlobalSinkState>(context, *this);
}

unique_ptr<LocalSinkState> RadixPartitionedHashTable::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<RadixHTLocalSinkState>(context.client, *this);
}

void RadixPartitionedHashTable::ResetGlobalSinkState(ClientContext &context, GlobalSinkState &gstate_p,
                                                     const idx_t scheduled_workers) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	gstate.Destroy();
	gstate.ResetConfigForNewIteration(context, scheduled_workers);
	gstate.finalized = false;
	gstate.sink_mode = RadixHTSinkMode::NATIVE;
	gstate.active_threads = 0;
	gstate.any_combined = false;
	gstate.any_abandoned = false;
	gstate.uncombined_data.reset();
	gstate.uncombined_exported_data.clear();
	{
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		gstate.spill_phase = SpillPhase::NATIVE_ALLOWED;
		gstate.combined_hll = HyperLogLogP<8>();
		gstate.combined_hll_complete = true;
	}
	gstate.stored_allocators.clear();
	gstate.stored_allocators_size = 0;
	gstate.partitions.clear();
	gstate.finalize_done = 0;
	gstate.scan_pin_properties = TupleDataPinProperties::DESTROY_AFTER_DONE;
	gstate.count_before_combining = 0;
	gstate.size_before_combining = 0;
	gstate.max_partition_size = 0;
}

void RadixPartitionedHashTable::AdjustScheduledWorkers(ClientContext &context, GlobalSinkState &gstate_p,
                                                       const idx_t scheduled_workers) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (gstate.active_threads != 0 || gstate.any_combined || gstate.uncombined_data || gstate.IsExternal()) {
		// data already flowed into this sink, so the configuration can no longer be replaced
		return;
	}
	gstate.ResetConfigForNewIteration(context, scheduled_workers);
}

void RadixPartitionedHashTable::ResetLocalSinkState(ExecutionContext &context, GlobalSinkState &gstate_p,
                                                    LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	auto &lstate = lstate_p.Cast<RadixHTLocalSinkState>();
	lstate.ResetForReuse(*this, gstate);
}

void RadixPartitionedHashTable::PopulateGroupChunk(DataChunk &group_chunk, DataChunk &input_chunk) const {
	idx_t chunk_index = 0;
	// Populate the group_chunk
	for (auto &group_idx : grouping_set) {
		// Retrieve the expression containing the index in the input chunk
		auto &group = op.groups[group_idx];
		D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &bound_ref_expr = group->Cast<BoundReferenceExpression>();
		// Reference from input_chunk[group.index] -> group_chunk[chunk_index]
		group_chunk.data[chunk_index++].Reference(input_chunk.data[bound_ref_expr.Index()]);
	}
	group_chunk.SetChildCardinality(input_chunk.size());
	// the fake group for empty grouping_set was created with v_size=STANDARD_VECTOR_SIZE - resize to match
	if (grouping_set.empty()) {
		FlatVector::SetSize(group_chunk.data[0], count_t(input_chunk.size()));
	}
	group_chunk.Verify();
}

// Grow abandoned_data (frozen at the radix bits of when we first went external) up to the current radix bits, so it
// never has fewer partitions than the data merged into it - Repartition/Combine only handle new >= old.
void GrowAbandonedDataToRadixBits(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                                  const idx_t radix_bits) {
	if (!lstate.abandoned_data ||
	    lstate.abandoned_data->PartitionCount() >= RadixPartitioning::NumberOfPartitions(radix_bits)) {
		return;
	}
	auto new_abandoned_data = make_uniq<RadixPartitionedTupleData>(
	    BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE, radix_bits,
	    gstate.radix_ht.GetLayout().ColumnCount() - 1, context);
	lstate.abandoned_data->Repartition(context, *new_abandoned_data);
	lstate.abandoned_data = std::move(new_abandoned_data);
}

// Grow a set of exported collections to a larger partition count by splitting each collection
// sequentially, so that only one source and its split targets are ever appended to at a time
void GrowExportedData(ClientContext &context, RadixHTGlobalSinkState &gstate,
                      vector<unique_ptr<ColumnDataCollection>> &exported, idx_t new_partition_count) {
	const auto old_partition_count = exported.size();
	D_ASSERT(new_partition_count > old_partition_count);
	D_ASSERT(new_partition_count % old_partition_count == 0);
	const auto fan_out = new_partition_count / old_partition_count;
	const auto radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(new_partition_count);
	const auto hash_col_idx = gstate.radix_ht.GetLayout().ColumnCount() - 1;

	vector<unique_ptr<ColumnDataCollection>> grown(new_partition_count);
	DataChunk chunk;
	DataChunk target_chunk;
	for (idx_t old_idx = 0; old_idx < old_partition_count; old_idx++) {
		if (!exported[old_idx] || exported[old_idx]->Count() == 0) {
			continue;
		}
		auto &source = *exported[old_idx];
		if (chunk.data.empty()) {
			chunk.Initialize(Allocator::Get(context), source.Types());
			target_chunk.Initialize(Allocator::Get(context), source.Types());
		}
		ColumnDataScanState scan_state;
		source.InitializeScan(scan_state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
		SelectionVector sel(STANDARD_VECTOR_SIZE);
		while (source.Scan(scan_state, chunk)) {
			context.FastInterruptCheck();
			const auto count = chunk.size();
			const auto hashes = FlatVector::GetData<hash_t>(chunk.data[hash_col_idx]);
			for (idx_t target = 0; target < fan_out; target++) {
				const idx_t target_idx = old_idx * fan_out + target;
				idx_t sel_count = 0;
				for (idx_t i = 0; i < count; i++) {
					if (RadixPartitioning::ApplyMask(hashes[i], radix_bits) == target_idx) {
						sel.set_index(sel_count++, i);
					}
				}
				if (sel_count == 0) {
					continue;
				}
				if (!grown[target_idx]) {
					grown[target_idx] =
					    make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), source.Types());
				}
				target_chunk.Reset();
				target_chunk.Slice(chunk, sel, sel_count);
				grown[target_idx]->Append(target_chunk);
			}
		}
		exported[old_idx].reset();
	}
	exported = std::move(grown);
}

// Export the abandoned states to spillable storage, so that their arena can be freed.
// Every abandoned partition is exported sequentially into its own column collection, so
// only one collection is being appended to at any time.
void ExportAbandonedData(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate) {
	if (!lstate.abandoned_data || lstate.abandoned_data->Count() == 0) {
		return;
	}
	const auto partition_count = lstate.abandoned_data->PartitionCount();
	const auto radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(partition_count);
	const auto hash_col_idx = gstate.radix_ht.GetLayout().ColumnCount() - 1;
	if (!lstate.abandoned_exported_data.empty() && lstate.abandoned_exported_data.size() < partition_count) {
		// The abandoned data has grown to more radix bits since we last exported, grow to match
		GrowExportedData(context, gstate, lstate.abandoned_exported_data, partition_count);
	}
	if (lstate.abandoned_exported_data.size() < partition_count) {
		lstate.abandoned_exported_data.resize(partition_count);
	}
	auto exported_radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(lstate.abandoned_exported_data.size());
	ArenaAllocator scratch_allocator(Allocator::Get(context));
	auto &partitions = lstate.abandoned_data->GetPartitions();
	for (idx_t partition_idx = 0; partition_idx < partition_count; partition_idx++) {
		auto &partition = *partitions[partition_idx];
		if (partition.Count() == 0) {
			continue;
		}
		AggregateStateSpilling::ExportStates(context, gstate.radix_ht.GetLayout(), *gstate.spill_plan, partition,
		                                     lstate.abandoned_exported_data, exported_radix_bits, scratch_allocator);
	}
	// The finalize phase imports and combines one exported partition at a time, so their size
	// must stay well below the memory limit: grow the exported partitions when they get too big
	idx_t exported_bytes = 0;
	for (auto &exported : lstate.abandoned_exported_data) {
		exported_bytes += exported ? exported->SizeInBytes() : 0;
	}
	while (exported_bytes / lstate.abandoned_exported_data.size() >
	           gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR &&
	       exported_radix_bits + RadixHTConfig::REPARTITION_RADIX_BITS <=
	           RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS) {
		{
			// Widening beyond the native width forces every subsequent combine to export its
			// rows. Once rows were combined natively, the exported width must stay instead.
			const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
			if (gstate.spill_phase == SpillPhase::NATIVE_COMBINE_STARTED) {
				break;
			}
			gstate.spill_phase = SpillPhase::EXPORTED_ONLY;
		}
		exported_radix_bits += RadixHTConfig::REPARTITION_RADIX_BITS;
		GrowExportedData(context, gstate, lstate.abandoned_exported_data,
		                 RadixPartitioning::NumberOfPartitions(exported_radix_bits));
	}
	// The source rows were destroyed as they were exported, start over with an empty collection
	lstate.abandoned_data =
	    make_uniq<RadixPartitionedTupleData>(BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
	                                         MemoryTag::HASH_TABLE, radix_bits, hash_col_idx, context);
}

// The arena at the next check. Until this thread spills, the next chunk can start one more arena block. Once it spills,
// the arena gets a share of the thread limit, leaving the rest to the spilled data.
static idx_t ArenaDemand(const RadixHTLocalSinkState &lstate) {
	auto &ht = *lstate.ht;
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	if (lstate.spill_capacity.IsValid()) {
		return arena_size * RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR;
	}
	if (ht.GetMaterializedCount() == 0) {
		// Combine moved the rows out, no more chunks follow
		return arena_size;
	}
	return arena_size + MinValue(arena_size, ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
}

bool RadixHTGlobalSinkState::StatePressureExceeded(const RadixHTLocalSinkState &lstate) const {
	return ArenaDemand(lstate) > GetThreadLimit();
}

idx_t RadixHTGlobalSinkState::SpillableSize(GroupedAggregateHashTable &ht) const {
	const auto total_size = ht.GetSizeInBytes();
	if (spill_plan) {
		return total_size;
	}
	return total_size - MinValue(total_size, ht.GetAggregateAllocator()->AllocationSize());
}

// Whether this thread's aggregate states should be exported to spillable storage
bool ShouldExportStates(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, GroupedAggregateHashTable &ht) {
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	if (arena_size == 0) {
		// every current state is inline, and exporting would only cost
		return false;
	}
	if (gstate.force_external || gstate.StatePressureExceeded(lstate) || !lstate.abandoned_exported_data.empty()) {
		return true;
	}
	if (!gstate.IsExternal()) {
		return false;
	}
	return arena_size >= gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

idx_t SpillableLimit(RadixHTGlobalSinkState &gstate, GroupedAggregateHashTable &ht) {
	const auto thread_limit = gstate.GetThreadLimit();
	if (gstate.spill_plan || ht.GetAggregateAllocator()->AllocationSize() == 0 ||
	    !BufferManager::GetBufferManager(gstate.context).HasTemporaryDirectory()) {
		return thread_limit;
	}
	// The arena's minimum reservation can exceed the memory limit.
	return MinValue(thread_limit, gstate.memory_limit / gstate.number_of_threads / 10 * 8);
}

// Without a spill plan, arena pressure alone must not repeatedly abandon and re-create the same states.
bool MemoryPressure(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, GroupedAggregateHashTable &ht,
                    idx_t total_size) {
	const auto thread_limit = gstate.GetThreadLimit();
	if (gstate.spill_plan) {
		return total_size > thread_limit || gstate.StatePressureExceeded(lstate);
	}
	if (total_size <= thread_limit) {
		return false;
	}
	if (ht.GetAggregateAllocator()->AllocationSize() == 0) {
		// abandoning duplicates nothing that cannot spill
		return true;
	}
	const auto spillable_size = gstate.SpillableSize(ht);
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	// Preserve growth opportunities when spilling rows would reclaim little compared with the arena.
	const auto growth_limit =
	    gstate.IsExternal() || spillable_size > arena_size / 4 ? SpillableLimit(gstate, ht) : thread_limit;
	return spillable_size > lstate.size_after_abandon + growth_limit / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

void UpdateSinkReservation(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                           idx_t total_size) {
	auto &ht = *lstate.ht;
	// Include the headroom required by the arena's export threshold.
	const auto required_size = gstate.spill_plan ? MaxValue(total_size, ArenaDemand(lstate)) : total_size;
	if (required_size <= gstate.GetThreadLimit() || gstate.IsExternal()) {
		return;
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (required_size <= gstate.GetThreadLimit() || gstate.IsExternal()) {
		return;
	}
	auto &temporary_memory_state = *gstate.temporary_memory_state;
	const auto aggregate_allocator_size = ht.GetAggregateAllocator()->AllocationSize();
	// Account for tuple metadata and the headroom deducted by GetThreadLimit.
	const auto minimum_reservation =
	    (gstate.minimum_reservation + gstate.number_of_threads * gstate.block_alloc_size) / 8 * 10;
	temporary_memory_state.SetMinimumReservation(aggregate_allocator_size * gstate.number_of_threads +
	                                             minimum_reservation);
	// Grow from current demand, not the previous request, which might not have been granted.
	const auto remaining_size =
	    MaxValue<idx_t>(2 * gstate.number_of_threads * required_size, temporary_memory_state.GetRemainingSize());
	temporary_memory_state.SetRemainingSizeAndUpdateReservation(context.GetContext(), remaining_size);
}

enum class RadixHTSinkPhase { SINK, COMBINE };

static void MaybeRepartition(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                             RadixHTSinkPhase phase, optional_ptr<Pipeline> pipeline = nullptr,
                             RadixHTSpillReason reason = RadixHTSpillReason::LOCAL_PRESSURE) {
	auto &config = gstate.config;
	auto &ht = *lstate.ht;
	// The next chunk may double the pointer table, the old one stays allocated during the resize
	const auto resize_size = phase == RadixHTSinkPhase::SINK && ht.ResizeRequired(STANDARD_VECTOR_SIZE)
	                             ? ht.GetResizeCapacity() * sizeof(ht_entry_t)
	                             : 0;
	const auto total_size = ht.GetSizeInBytes() + resize_size;
	UpdateSinkReservation(context, gstate, lstate, total_size);
	config.ObserveMaterializedRows(lstate.partitioning, ht);

	if (reason == RadixHTSpillReason::SHARED_PRESSURE ||
	    gstate.SpillableSize(ht) + resize_size > SpillableLimit(gstate, ht)) {
		if (gstate.config.SetRadixBitsToExternal(reason)) {
			lstate.PrepareForSpill(gstate);
			// We're approaching the memory limit, unpin the data
			const auto external_radix_bits = config.GetRadixBits();
			if (!lstate.abandoned_data) {
				lstate.abandoned_data = make_uniq<RadixPartitionedTupleData>(
				    BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE,
				    external_radix_bits, gstate.radix_ht.GetLayout().ColumnCount() - 1, context);
			} else {
				GrowAbandonedDataToRadixBits(context, gstate, lstate, external_radix_bits);
			}
			ht.SetRadixBits(external_radix_bits);
			ht.AcquirePartitionedData()->Repartition(context, *lstate.abandoned_data);
		} else if (resize_size != 0) {
			// Clear the pointer table when the combined layout cannot spill.
			gstate.any_abandoned = true;
			ht.Abandon();
		}
	}

	// We can go external when there are few threads, but we shouldn't repartition here
	if (phase == RadixHTSinkPhase::SINK && gstate.number_of_threads <= RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		return;
	}

	const auto partition_count = ht.GetPartitionedData().PartitionCount();
	const auto current_radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(partition_count);
	D_ASSERT(current_radix_bits <= config.GetRadixBits());

	config.AdaptToData(ht, pipeline);
	const auto global_radix_bits = config.GetRadixBits();
	if (current_radix_bits == global_radix_bits) {
		return; // We're already on the right number of radix bits
	}

	// We're out-of-sync with the global radix bits, repartition
	ht.SetRadixBits(global_radix_bits);
	ht.Repartition();
}

static idx_t EstimateChunkGrowth(const RadixHTGlobalSinkState &gstate, const RadixHTLocalSinkState &lstate,
                                 idx_t count) {
	const auto &layout = gstate.radix_ht.GetLayout();
	const auto row_blocks = (count * layout.GetRowWidth() + gstate.block_alloc_size - 1) / gstate.block_alloc_size;
	// Allow for a heap block as well as row storage. This is a pressure estimate for variable-width data.
	auto bytes = (row_blocks + (layout.AllConstant() ? 0 : 1)) * gstate.block_alloc_size;
	if (!lstate.ht) {
		bytes += gstate.config.sink_capacity * sizeof(ht_entry_t);
	} else if (lstate.ht->ResizeRequired(count)) {
		// The old pointer table stays allocated while the replacement is allocated.
		bytes += lstate.ht->GetResizeCapacity() * sizeof(ht_entry_t);
	}
	return bytes;
}

void RadixPartitionedHashTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                                     DataChunk &payload_input, const unsafe_vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<RadixHTGlobalSinkState>();
	auto &lstate = input.local_state.Cast<RadixHTLocalSinkState>();
	const auto tracking = lstate.TrackLiveMemory(gstate);
	if (tracking && lstate.ReserveLiveGrowth(gstate, EstimateChunkGrowth(gstate, lstate, chunk.size()))) {
		if (lstate.ht) {
			MaybeRepartition(context.client, gstate, lstate, RadixHTSinkPhase::SINK, context.pipeline,
			                 RadixHTSpillReason::SHARED_PRESSURE);
		} else {
			gstate.config.SetRadixBitsToExternal(RadixHTSpillReason::SHARED_PRESSURE);
		}
	}
	if (!lstate.ht) {
		lstate.local_sink_capacity = gstate.GetSinkCapacity();
		lstate.ht = CreateHT(context.client, lstate.local_sink_capacity, gstate.config.GetRadixBits());
		if (!gstate.IsExternal() && gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
			lstate.ht->EnableHLL(true);
		}
	}
	if (!lstate.registered) {
		gstate.active_threads++;
		lstate.registered = true;
	}

	auto &group_chunk = lstate.group_chunk;
	PopulateGroupChunk(group_chunk, chunk);

	auto &ht = *lstate.ht;
	if (gstate.IsExternal() && lstate.NeedsSpillPreparation(gstate.GetSinkCapacity())) {
		lstate.PrepareForSpill(gstate);
	}
	ht.AddChunk(group_chunk, payload_input, filter);

	// Row width and aggregate state size can increase without filling the pointer table.
	const auto total_size = ht.GetSizeInBytes();
	const auto track_native = tracking && !gstate.IsExternal();
	if (tracking) {
		lstate.PublishLiveMemory(track_native ? total_size : 0);
	}
	UpdateSinkReservation(context.client, gstate, lstate, total_size);
	const auto memory_pressure = MemoryPressure(gstate, lstate, ht, total_size);
	if (!memory_pressure &&
	    ht.Count() + STANDARD_VECTOR_SIZE < GroupedAggregateHashTable::ResizeThreshold(lstate.local_sink_capacity)) {
		return;
	}

	const auto adaptivity_result = lstate.adaptivity.HandleSinkBoundary(gstate, lstate, memory_pressure);
	if (adaptivity_result == RadixHTAdaptivity::SinkResult::GROWN) {
		if (track_native) {
			lstate.PublishLiveMemory(gstate.IsExternal() ? 0 : ht.GetSizeInBytes());
		}
		return;
	}
	bool abandoned = adaptivity_result == RadixHTAdaptivity::SinkResult::ABANDONED;

	// Check if we need to repartition
	const auto radix_bits_before = ht.GetRadixBits();
	MaybeRepartition(context.client, gstate, lstate, RadixHTSinkPhase::SINK, context.pipeline);
	const auto repartitioned = radix_bits_before != ht.GetRadixBits();

	if (repartitioned && ht.Count() != 0) {
		// We repartitioned, but we didn't clear the pointer table / reset the count because we're on 1 or 2 threads
		gstate.any_abandoned = true;
		ht.Abandon();
		abandoned = true;
		if (gstate.IsExternal()) {
			ht.Resize(lstate.local_sink_capacity);
		}
	}

	if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
		// Move everything the HT has abandoned out of it, export the states, and free the arena,
		// so that the state payloads can spill with the rest of the data
		if (!gstate.IsExternal()) {
			// State pressure also makes the sink external: the finalize phase processes one
			// partition at a time, so the partitions must shrink to fit their states in memory
			gstate.config.SetRadixBitsToExternal();
			ht.SetRadixBits(gstate.config.GetRadixBits());
		}
		gstate.any_abandoned = true;
		ht.Abandon();
		if (!lstate.abandoned_data) {
			lstate.abandoned_data = make_uniq<RadixPartitionedTupleData>(
			    BufferManager::GetBufferManager(context.client), gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE,
			    ht.GetRadixBits(), gstate.radix_ht.GetLayout().ColumnCount() - 1, context.client);
		} else {
			GrowAbandonedDataToRadixBits(context.client, gstate, lstate, ht.GetRadixBits());
		}
		lstate.PrepareForSpill(gstate);
		ht.AcquirePartitionedData()->Repartition(context.client, *lstate.abandoned_data);
		ExportAbandonedData(context.client, gstate, lstate);
		ht.GetAggregateAllocator()->FreeAll();
		abandoned = true;
	}
	if (abandoned) {
		lstate.size_after_abandon = gstate.SpillableSize(ht);
	}
	if (track_native) {
		lstate.PublishLiveMemory(gstate.IsExternal() ? 0 : ht.GetSizeInBytes());
	}

	// TODO: combine early and often
}

void RadixPartitionedHashTable::Combine(ExecutionContext &context, GlobalSinkState &gstate_p,
                                        LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	auto &lstate = lstate_p.Cast<RadixHTLocalSinkState>();
	if (!lstate.ht) {
		return;
	}

	// Finish any in-flight partition update before freezing the target.
	if (!gstate.any_combined) {
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		gstate.any_combined = true;
	}
	MaybeRepartition(context.client, gstate, lstate, RadixHTSinkPhase::COMBINE);

	auto &ht = *lstate.ht;
	auto lstate_data = ht.AcquirePartitionedData();
	if (lstate.abandoned_data) {
		// Data is abandoned when the sink goes external, and also when aggregate state pressure
		// forces the states to be exported without the sink being external
		D_ASSERT(gstate.IsExternal() || gstate.spill_plan);
		// The global radix bits may have grown after we last sized abandoned_data - grow it to match before combining
		GrowAbandonedDataToRadixBits(context.client, gstate, lstate, gstate.config.GetRadixBits());
		D_ASSERT(lstate.abandoned_data->PartitionCount() == lstate.ht->GetPartitionedData().PartitionCount());
		D_ASSERT(lstate.abandoned_data->PartitionCount() ==
		         RadixPartitioning::NumberOfPartitions(gstate.config.GetRadixBits()));
		lstate.abandoned_data->Combine(*lstate_data);
	} else {
		lstate.abandoned_data = std::move(lstate_data);
	}

	bool must_export = false;
	if (gstate.spill_plan) {
		// The decision between combining rows natively and exporting them must be synchronized
		// with the exported width: after it grew beyond the native width, every combine must
		// export, and conversely a native combine pins the exported width for good
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		if (gstate.spill_phase == SpillPhase::EXPORTED_ONLY) {
			must_export = true;
		} else {
			gstate.spill_phase = SpillPhase::NATIVE_COMBINE_STARTED;
		}
	}
	if (gstate.spill_plan && (must_export || ShouldExportStates(gstate, lstate, ht))) {
		// Everything this thread produced is in abandoned_data now, export it and free the arena
		ExportAbandonedData(context.client, gstate, lstate);
		ht.GetAggregateAllocator()->FreeAll();
	}

	while (lstate.abandoned_data) {
		unique_ptr<PartitionedTupleData> previous;
		{
			const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
			if (!gstate.uncombined_data) {
				gstate.uncombined_data = std::move(lstate.abandoned_data);
				break;
			}
			previous = std::move(gstate.uncombined_data);
		}
		// Append the smaller input while both collections are exclusively owned.
		if (previous->Count() > lstate.abandoned_data->Count()) {
			previous.swap(lstate.abandoned_data);
		}
		lstate.abandoned_data->Combine(*previous);
	}
	auto aggregate_allocator = ht.GetAggregateAllocator();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	D_ASSERT(!gstate.finalized);
	gstate.combined_hll_complete =
	    gstate.combined_hll_complete && ht.GetAdaptivityState().MergeHLLInto(gstate.combined_hll);
	if (!lstate.abandoned_exported_data.empty()) {
		if (gstate.uncombined_exported_data.empty()) {
			gstate.uncombined_exported_data = std::move(lstate.abandoned_exported_data);
		} else {
			if (gstate.uncombined_exported_data.size() < lstate.abandoned_exported_data.size()) {
				GrowExportedData(context.client, gstate, gstate.uncombined_exported_data,
				                 lstate.abandoned_exported_data.size());
			} else if (lstate.abandoned_exported_data.size() < gstate.uncombined_exported_data.size()) {
				GrowExportedData(context.client, gstate, lstate.abandoned_exported_data,
				                 gstate.uncombined_exported_data.size());
			}
			for (idx_t i = 0; i < gstate.uncombined_exported_data.size(); i++) {
				if (!lstate.abandoned_exported_data[i]) {
					continue;
				}
				if (gstate.uncombined_exported_data[i]) {
					gstate.uncombined_exported_data[i]->Combine(*lstate.abandoned_exported_data[i]);
				} else {
					gstate.uncombined_exported_data[i] = std::move(lstate.abandoned_exported_data[i]);
				}
			}
			lstate.abandoned_exported_data.clear();
		}
	}
	if (aggregate_allocator->AllocationSize() != 0) {
		gstate.stored_allocators.emplace_back(std::move(aggregate_allocator));
		gstate.stored_allocators_size += gstate.stored_allocators.back()->AllocationSize();
	}
}

static idx_t PartitionCombineSize(const TupleDataCollection &partition) {
	return partition.SizeInBytes() +
	       GroupedAggregateHashTable::GetCapacityForCount(partition.Count()) * sizeof(ht_entry_t);
}

static void RepartitionForFinalize(RadixHTGlobalSinkState &gstate) {
	auto &data = *gstate.uncombined_data;
	const auto reservation = gstate.temporary_memory_state->GetReservation();
	const auto target = gstate.config.FinalizeRadixBits(data, reservation);
	if (RadixPartitioning::NumberOfPartitions(target) <= data.PartitionCount()) {
		return;
	}
	const auto &partitions = data.GetPartitions();
	if (std::all_of(partitions.begin(), partitions.end(), [&](const unique_ptr<TupleDataCollection> &partition) {
		    return PartitionCombineSize(*partition) <= reservation;
	    })) {
		return;
	}
	auto &context = gstate.context;
	auto result = make_uniq<RadixPartitionedTupleData>(BufferManager::GetBufferManager(context), data.GetLayoutPtr(),
	                                                   MemoryTag::HASH_TABLE, target,
	                                                   data.GetLayout().ColumnCount() - 1, context);
	data.Repartition(context, *result);
	gstate.uncombined_data = std::move(result);
}

void RadixPartitionedHashTable::Finalize(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	D_ASSERT(!gstate.finalized);

	gstate.size_before_combining = 0;
	if (!gstate.uncombined_exported_data.empty() &&
	    (!gstate.uncombined_data ||
	     gstate.uncombined_exported_data.size() != gstate.uncombined_data->PartitionCount())) {
		// The exported side grew to more partitions than the native side, which only happens when
		// state pressure made every thread drain: all rows travel in the exported form
		D_ASSERT(gstate.spill_phase == SpillPhase::EXPORTED_ONLY);
		D_ASSERT(!gstate.uncombined_data || gstate.uncombined_data->Count() == 0);
		gstate.count_before_combining = 0;
		const auto n_partitions = gstate.uncombined_exported_data.size();
		gstate.partitions.reserve(n_partitions);
		for (idx_t i = 0; i < n_partitions; i++) {
			auto empty_data =
			    make_uniq<TupleDataCollection>(BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
			                                   MemoryTag::HASH_TABLE, nullptr, context);
			gstate.partitions.emplace_back(make_uniq<AggregatePartition>(std::move(empty_data)));
			auto &partition = *gstate.partitions.back();
			partition.exported_data = std::move(gstate.uncombined_exported_data[i]);
			if (partition.exported_data) {
				gstate.count_before_combining += partition.exported_data->Count();
				gstate.size_before_combining += partition.exported_data->SizeInBytes();
				gstate.max_partition_size =
				    MaxValue(gstate.max_partition_size,
				             RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER * partition.exported_data->SizeInBytes());
			}
		}
		gstate.uncombined_exported_data.clear();
	} else if (gstate.uncombined_data) {
		gstate.count_before_combining = gstate.uncombined_data->Count();
		if (gstate.sink_mode == RadixHTSinkMode::LATE_EXTERNAL) {
			D_ASSERT(gstate.CanSpillAfterCombine() && gstate.uncombined_exported_data.empty());
			RepartitionForFinalize(gstate);
		}
		auto &uncombined_data = *gstate.uncombined_data;
		D_ASSERT(gstate.count_before_combining == uncombined_data.Count());

		// If true there is no need to combine, it was all done by a single thread in a single HT.
		// This is the case when only one thread contributed data and the HT never overflowed its
		// capacity (which would have caused Abandon() to be called, creating duplicates) or exported states.
		const auto single_ht = !gstate.IsExternal() && gstate.active_threads == 1 && !gstate.any_abandoned &&
		                       gstate.uncombined_exported_data.empty();

		auto &uncombined_partition_data = uncombined_data.GetPartitions();
		const auto n_partitions = uncombined_partition_data.size();
		gstate.partitions.reserve(n_partitions);
		for (idx_t i = 0; i < n_partitions; i++) {
			auto &partition = uncombined_partition_data[i];
			gstate.size_before_combining += partition->SizeInBytes();
			auto partition_size = PartitionCombineSize(*partition);

			gstate.partitions.emplace_back(make_uniq<AggregatePartition>(std::move(partition)));
			if (!gstate.uncombined_exported_data.empty()) {
				D_ASSERT(gstate.uncombined_exported_data.size() == n_partitions);
				gstate.partitions.back()->exported_data = std::move(gstate.uncombined_exported_data[i]);
				if (gstate.partitions.back()->exported_data) {
					gstate.count_before_combining += gstate.partitions.back()->exported_data->Count();
					gstate.size_before_combining += gstate.partitions.back()->exported_data->SizeInBytes();
					partition_size += RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER *
					                  gstate.partitions.back()->exported_data->SizeInBytes();
				}
			}
			gstate.max_partition_size = MaxValue(gstate.max_partition_size, partition_size);
			if (single_ht) {
				gstate.finalize_done++;
				gstate.partitions.back()->finalized = true;
				gstate.partitions.back()->state = AggregatePartitionState::READY_TO_SCAN;
			}
		}
	} else {
		gstate.count_before_combining = 0;
	}

	gstate.estimated_groups_per_partition = DConstants::INVALID_INDEX;
	if (gstate.combined_hll_complete && !gstate.IsExternal() && !gstate.partitions.empty()) {
		const auto estimate =
		    std::ceil(RadixHTGlobalSinkState::FINALIZE_DISTINCT_HEADROOM *
		              static_cast<double>(gstate.combined_hll.Count()) / static_cast<double>(gstate.partitions.size()));
		gstate.estimated_groups_per_partition = estimate < static_cast<double>(gstate.count_before_combining)
		                                            ? LossyNumericCast<idx_t>(estimate)
		                                            : gstate.count_before_combining;
	}

	// Minimum of combining one partition at a time
	gstate.temporary_memory_state->SetMinimumReservation(gstate.stored_allocators_size + gstate.max_partition_size);
	// Set size to 0 until the scan actually starts
	gstate.temporary_memory_state->SetZero();
	gstate.finalized = true;
}

} // namespace duckdb
