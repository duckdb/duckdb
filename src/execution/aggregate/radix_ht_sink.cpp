#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/execution/aggregate/radix_ht_partition.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/chunk_hasher.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"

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
      radix_ht(radix_ht_p), spill_plan(AggregateStateSpilling::TryCreateSpillPlan(radix_ht.GetLayout())),
      force_external(Settings::Get<DebugForceExternalSetting>(context)), config(*this), finalize_done(0),
      scan_pin_properties(TupleDataPinProperties::DESTROY_AFTER_DONE), count_before_combining(0),
      size_before_combining(0), max_partition_size(0) {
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

RadixHTGlobalSinkState::~RadixHTGlobalSinkState() = default;

void RadixHTGlobalSinkState::Destroy() {
	ErrorData error;
	for (auto &input : contributions) {
		try {
			input->Clear();
		} catch (std::exception &ex) {
			if (!error.HasError()) {
				error = ErrorData(ex);
			}
		}
	}
	contributions.clear();
	for (auto &partition : partitions) {
		AggregateData::Clear(partition->data, error);
		try {
			if (partition->output) {
				partition->output->Clear();
			}
		} catch (std::exception &ex) {
			if (!error.HasError()) {
				error = ErrorData(ex);
			}
		}
	}
	partitions.clear();
	retained_arena_size = 0;
	if (error.HasError()) {
		error.Throw();
	}
}

RadixHTLocalSinkState::RadixHTLocalSinkState(ClientContext &, const RadixPartitionedHashTable &radix_ht)
    : registered(false), local_sink_capacity(DConstants::INVALID_INDEX),
      contribution(make_uniq<RadixHTContribution>()) {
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
	return sink_mode == RadixHTSinkMode::COMPACT_EXTERNAL ? GroupedAggregateHashTable::InitialCapacity()
	                                                      : config.sink_capacity;
}

bool RadixHTLocalSinkState::TrackLiveMemory(RadixHTGlobalSinkState &gstate) {
	const auto mode = gstate.sink_mode.load();
	const auto track_arenas = gstate.HasNativeAggregates();
	if (!gstate.live_memory || gstate.iteration_reused ||
	    (mode == RadixHTSinkMode::COMPACT_EXTERNAL && !track_arenas)) {
		ReleaseLiveMemory();
		return false;
	}
	if (!live_memory) {
		live_memory = gstate.live_memory;
		live_memory->tables++;
	}
	if (mode == RadixHTSinkMode::NATIVE || (track_arenas && live_memory->arena_bytes.load())) {
		return true;
	}
	if (!track_arenas) {
		UpdateLiveMemory(0, 0);
	}
	if (mode == RadixHTSinkMode::EXTERNAL && live_memory->tables > gstate.number_of_threads) {
		auto expected = RadixHTSinkMode::EXTERNAL;
		gstate.sink_mode.compare_exchange_strong(expected, RadixHTSinkMode::COMPACT_EXTERNAL);
		if (!track_arenas) {
			ReleaseLiveMemory();
		}
	}
	return false;
}

static void UpdatePublishedBytes(atomic<idx_t> &total, idx_t &previous, idx_t current) {
	if (current > previous) {
		total.fetch_add(current - previous);
	} else if (current < previous) {
		total.fetch_sub(previous - current);
	}
	previous = current;
}

void RadixHTLocalSinkState::UpdateLiveMemory(idx_t spillable_size, idx_t arena_size) {
	UpdatePublishedBytes(live_memory->arena_bytes, live_arena_bytes, arena_size);
	UpdatePublishedBytes(live_memory->spillable_bytes, live_spillable_bytes, spillable_size);
}

void RadixHTLocalSinkState::PublishLiveMemory(const RadixHTGlobalSinkState &gstate) {
	if (live_memory) {
		const auto native_states = gstate.HasNativeAggregates();
		const auto total = native_states || !gstate.IsExternal() ? GetSizeInBytes() : 0;
		const auto arena = native_states ? ht->GetAggregateAllocator()->AllocationSize() : 0;
		UpdateLiveMemory(total - arena, arena);
	}
}

static idx_t NextArenaBlockSize(idx_t arena_size) {
	return MinValue(arena_size, ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
}

static idx_t InputWriterSize(const RadixHTGlobalSinkState &gstate, const DataChunk &groups, const DataChunk &payload) {
	const auto bytes =
	    gstate.block_alloc_size + groups.size() * sizeof(hash_t) + groups.GetDataSize() + payload.GetDataSize();
	const auto blocks = bytes / gstate.block_alloc_size + (bytes % gstate.block_alloc_size != 0);
	return blocks * gstate.block_alloc_size;
}

static bool ShouldDeferNewTable(const RadixHTGlobalSinkState &gstate) {
	if (!gstate.retained_arena_size.load() || gstate.spill_plan || gstate.live_memory->stop_deferring) {
		return false;
	}
	// A larger grant cannot reclaim arenas retained by earlier scans.
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	const auto retained = gstate.retained_arena_size.load();
	const auto budget = RadixHTConfig::UsableMemory(gstate.memory_limit);
	const auto tables = gstate.live_memory->tables.load();
	if (gstate.contributions.empty() ||
	    retained / gstate.contributions.size() <= (budget - MinValue(budget, retained)) / tables) {
		return false;
	}
	// Avoid speculative replay when temporary space is tighter than memory.
	auto &manager = BufferManager::GetBufferManager(gstate.context);
	const auto limit = manager.GetMaxSwap();
	return !limit.IsValid() || (limit.GetIndex() >= budget && manager.GetUsedSwap() <= limit.GetIndex() - budget);
}

RadixHTSharedPressure RadixHTLocalSinkState::CheckSharedPressure(const RadixHTGlobalSinkState &gstate,
                                                                 idx_t additional_bytes,
                                                                 optional_ptr<const DataChunk> payload) {
	if (!live_memory || live_memory->stop_deferring) {
		return RadixHTSharedPressure::NONE;
	}

	// Completed scans release their worker but their arenas survive until finalization.
	const auto shared_pressure = [&]() {
		return live_memory->tables > gstate.number_of_threads || gstate.retained_arena_size.load() != 0;
	};
	auto &memory = *gstate.temporary_memory_state;
	idx_t input_writer_size = 0;
	const auto protected_bytes = [&]() {
		const auto retained = gstate.retained_arena_size.load();
		auto writer = gstate.raw_writer_size.load();
		idx_t growth = 0;
		if (payload && live_memory->arena_bytes.load()) {
			// Leave room to start deferring input while other workers can still grow their arenas.
			if (!input_writer_size) {
				input_writer_size = InputWriterSize(gstate, group_chunk, *payload);
			}
			writer = MaxValue(writer, input_writer_size);
			growth = NextArenaBlockSize(live_arena_bytes);
		}
		const auto per_thread =
		    (gstate.memory_limit - MinValue(gstate.memory_limit, retained)) / gstate.number_of_threads;
		if (writer > per_thread || growth > per_thread - writer) {
			return gstate.memory_limit;
		}
		return retained + gstate.number_of_threads * (writer + growth);
	};
	const auto available_reservation = [&]() {
		const auto grant = memory.GetReservation();
		return grant - MinValue(grant, protected_bytes());
	};
	const auto usable_reservation = [&]() {
		return RadixHTConfig::UsableMemory(available_reservation());
	};
	UpdatePublishedBytes(live_memory->spillable_bytes, live_spillable_bytes, live_spillable_bytes + additional_bytes);
	if (!shared_pressure() || live_memory->GetDemand() <= usable_reservation()) {
		return RadixHTSharedPressure::NONE;
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	const auto demand = live_memory->GetDemand();
	if (!shared_pressure() || demand <= usable_reservation()) {
		return RadixHTSharedPressure::NONE;
	}

	const auto retained = protected_bytes();
	const auto available = gstate.memory_limit - MinValue(gstate.memory_limit, retained);
	if (demand <= RadixHTConfig::UsableMemory(available)) {
		const auto required = RadixHTConfig::RequiredReservation(demand);
		const auto request = retained + required + MinValue(required, available - required);
		memory.SetRemainingSizeAndUpdateReservation(gstate.context.GetContext(),
		                                            MaxValue(request, memory.GetRemainingSize()));
	}
	// Recheck the whole grant before spilling or deferring input. Optional index growth keeps its headroom.
	const auto available_for_input = payload && (gstate.spill_plan || live_memory->arena_bytes.load());
	const auto usable = available_for_input ? available_reservation() : usable_reservation();
	const auto current_demand = live_memory->GetDemand();
	if (!shared_pressure() || current_demand <= usable) {
		return RadixHTSharedPressure::NONE;
	}
	// Deferral can buffer repeated payloads even when their aggregate states fit in memory.
	if (payload && live_memory->arena_bytes.load()) {
		auto &buffer_manager = BufferManager::GetBufferManager(gstate.context);
		const auto limit = buffer_manager.GetMaxSwap();
		if (limit.IsValid()) {
			// Only discount resident states when hits can be updated without buffering the entire chunk.
			auto replay = current_demand - current_demand / RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR;
			for (const auto &aggregate : gstate.radix_ht.GetLayout().GetAggregates()) {
				if (!aggregate.function.GetUpdateWithoutAllocationCallback()) {
					replay = current_demand;
					break;
				}
			}
			const auto used = buffer_manager.GetUsedSwap();
			if (used >= limit.GetIndex() || replay > limit.GetIndex() - used) {
				return RadixHTSharedPressure::NONE;
			}
		}
	}
	if (live_memory->spillable_bytes.load() > usable) {
		return RadixHTSharedPressure::COMPACT;
	}
	return RadixHTSharedPressure::DENY_GROWTH;
}

void RadixHTLocalSinkState::ReleaseLiveMemory() {
	if (live_memory) {
		UpdateLiveMemory(0, 0);
		live_memory->tables--;
		live_memory.reset();
	}
}

bool RadixHTLocalSinkState::NeedsSpillPreparation(idx_t capacity) const {
	return !spill_capacity.IsValid() || spill_capacity.GetIndex() > capacity;
}

void RadixHTLocalSinkState::PrepareForSpill(RadixHTGlobalSinkState &gstate) {
	if (gstate.sink_mode != RadixHTSinkMode::COMPACT_EXTERNAL || gstate.spill_plan) {
		ht->EnableHLL(false);
	}
	ht->Abandon();
	const auto capacity = gstate.GetSinkCapacity();
	if (NeedsSpillPreparation(capacity)) {
		// Iteration reuse can retain a larger allocation than the logical capacity.
		try {
			ht->Resize(capacity);
			spill_capacity = capacity;
		} catch (const OutOfMemoryException &) {
			// Keep the existing table and retry when more memory is available.
		}
		spilling = true;
	}
	local_sink_capacity = ht->Capacity();
}

void RadixHTLocalSinkState::ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate) {
	ReleaseLiveMemory();
	deferred_lookup.reset();
	raw_hasher.reset();
	group_chunk.Reset();
	if (radix_ht.grouping_set.empty()) {
		group_chunk.data[0].Reference(Value::TINYINT(42), count_t(STANDARD_VECTOR_SIZE));
	}
	registered = false;
	spilling = false;
	spill_capacity = optional_idx();
	detached_count = 0;
	detached_tuple_bytes = 0;
	partitioning = RadixHTConfig::LocalState();
	size_after_abandon = 0;
	adaptivity.Reset();
	if (contribution) {
		contribution->Clear();
	} else {
		contribution = make_uniq<RadixHTContribution>();
	}
	if (!ht) {
		local_sink_capacity = DConstants::INVALID_INDEX;
		return;
	}

	ht->ResetForNewIteration(gstate.config.GetRadixBits(), combined_group_count);
	combined_group_count = 0;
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
	gstate.exported_radix_bits = 0;
	gstate.partitions.clear();
	gstate.finalize_done = 0;
	gstate.scan_pin_properties = TupleDataPinProperties::DESTROY_AFTER_DONE;
	gstate.count_before_combining = 0;
	gstate.size_before_combining = 0;
	gstate.max_partition_size = 0;
	{
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		gstate.raw_writer_size = 0;
		gstate.combined_hll = HyperLogLogP<8>();
		gstate.combined_hll_complete = true;
	}
}

void RadixPartitionedHashTable::AdjustScheduledWorkers(ClientContext &context, GlobalSinkState &gstate_p,
                                                       const idx_t scheduled_workers) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (gstate.active_threads != 0 || !gstate.contributions.empty() || gstate.IsExternal()) {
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

void RadixHTLocalSinkState::DetachData(optional_idx next_radix_bits) {
	if (next_radix_bits.IsValid() && !spilling) {
		// Earlier in-memory rows still count towards growth and memory pressure.
		D_ASSERT(ht->Count() == 0 && next_radix_bits.GetIndex() > ht->GetRadixBits());
		detached_count += ht->GetMaterializedCount();
		detached_tuple_bytes += ht->GetTupleAllocationSize();
	} else {
		detached_count = 0;
		detached_tuple_bytes = 0;
	}
	contribution->Append(*ht, next_radix_bits);
	partitioning.reported_materialized_rows = 0;
}

idx_t RadixHTLocalSinkState::GetMaterializedCount() const {
	return detached_count + ht->GetMaterializedCount();
}

idx_t RadixHTLocalSinkState::GetSizeInBytes() const {
	return ht->GetSizeInBytes() + (spilling ? 0 : detached_tuple_bytes);
}

static void ExportLocalData(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate) {
	auto &data = *lstate.contribution;
	// Leave room for the columnar copy of large aggregate states.
	const auto count = MaxValue<idx_t>(data.NativeCount(), 1);
	const auto arena_size = lstate.ht->GetAggregateAllocator()->AllocationSize();
	const auto bytes_per_row = MaxValue<idx_t>(arena_size / count + (arena_size % count != 0), 1);
	const auto budget = gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
	const auto batch_size = MaxValue<idx_t>(MinValue<idx_t>(STANDARD_VECTOR_SIZE, budget / bytes_per_row), 1);
	data.Export(context, *gstate.spill_plan, batch_size);
	// Completion refines the exported partitions to the final width.
	auto bits = gstate.exported_radix_bits.load();
	auto target = bits;
	while (target < RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS &&
	       (data.exported_bytes >> target) > gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR) {
		target = MinValue(target + RadixHTConfig::REPARTITION_RADIX_BITS, RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS);
	}
	while (bits < target && !gstate.exported_radix_bits.compare_exchange_weak(bits, target)) {
	}
}

// The arena at the next check. Until this thread spills, the next chunk can start one more arena block. Once it spills,
// the arena gets a share of the thread limit, leaving the rest to the spilled data.
static idx_t ArenaDemand(const RadixHTLocalSinkState &lstate) {
	auto &ht = *lstate.ht;
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	if (lstate.spilling) {
		return arena_size * RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR;
	}
	if (lstate.GetMaterializedCount() == 0) {
		// Combine moved the rows out, no more chunks follow
		return arena_size;
	}
	return arena_size + NextArenaBlockSize(arena_size);
}

bool RadixHTGlobalSinkState::StatePressureExceeded(const RadixHTLocalSinkState &lstate) const {
	return ArenaDemand(lstate) > GetThreadLimit();
}

idx_t RadixHTGlobalSinkState::SpillableSize(const RadixHTLocalSinkState &lstate) const {
	const auto total_size = lstate.GetSizeInBytes();
	if (spill_plan) {
		return total_size;
	}
	return total_size - MinValue(total_size, lstate.ht->GetAggregateAllocator()->AllocationSize());
}

// Whether this thread's aggregate states should be exported to spillable storage
static bool ShouldExportStates(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                               GroupedAggregateHashTable &ht) {
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	if (arena_size == 0) {
		// every current state is inline, and exporting would only cost
		return false;
	}
	if (gstate.force_external || gstate.StatePressureExceeded(lstate) || lstate.contribution->exported_bytes != 0) {
		return true;
	}
	if (!gstate.IsExternal()) {
		return false;
	}
	return arena_size >= gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

static idx_t SpillableLimit(RadixHTGlobalSinkState &gstate, GroupedAggregateHashTable &ht) {
	const auto thread_limit = gstate.GetThreadLimit();
	if (gstate.spill_plan || ht.GetAggregateAllocator()->AllocationSize() == 0 ||
	    !BufferManager::GetBufferManager(gstate.context).HasTemporaryDirectory()) {
		return thread_limit;
	}
	// The arena's minimum reservation can exceed the memory limit.
	return MinValue(thread_limit, RadixHTConfig::UsableMemory(gstate.memory_limit / gstate.number_of_threads));
}

// Without a spill plan, arena pressure alone must not repeatedly abandon and re-create the same states.
static bool MemoryPressure(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, GroupedAggregateHashTable &ht,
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
	const auto spillable_size = gstate.SpillableSize(lstate);
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	// Preserve growth opportunities when spilling rows would reclaim little compared with the arena.
	const auto growth_limit =
	    gstate.IsExternal() || spillable_size > arena_size / 4 ? SpillableLimit(gstate, ht) : thread_limit;
	return spillable_size > lstate.size_after_abandon + growth_limit / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

static void UpdateSinkReservation(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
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
	    RadixHTConfig::RequiredReservation(gstate.minimum_reservation +
	                                       gstate.number_of_threads * gstate.block_alloc_size) +
	    gstate.retained_arena_size.load();
	auto floor = aggregate_allocator_size * gstate.number_of_threads + minimum_reservation;
	if (gstate.raw_writer_size) {
		floor = MaxValue(floor, temporary_memory_state.GetMinimumReservation());
	}
	temporary_memory_state.SetMinimumReservation(floor);
	// Grow from current demand, not the previous request, which might not have been granted.
	const auto remaining_size =
	    MaxValue<idx_t>(gstate.retained_arena_size.load() + 2 * gstate.number_of_threads * required_size,
	                    temporary_memory_state.GetRemainingSize());
	temporary_memory_state.SetRemainingSizeAndUpdateReservation(context.GetContext(), remaining_size);
}

static bool AdaptPartitioning(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate) {
	auto &config = gstate.config;
	auto &ht = *lstate.ht;
	// The old pointer table stays allocated while the next chunk doubles it.
	const auto resize_size = ht.ResizeRequired(STANDARD_VECTOR_SIZE) ? ht.GetResizeCapacity() * sizeof(ht_entry_t) : 0;
	UpdateSinkReservation(context, gstate, lstate, lstate.GetSizeInBytes() + resize_size);
	config.ObserveMaterializedRows(lstate.partitioning, ht);
	bool abandoned = false;
	if (gstate.SpillableSize(lstate) + resize_size > SpillableLimit(gstate, ht)) {
		config.SetRadixBitsToExternal();
		lstate.PrepareForSpill(gstate);
		lstate.DetachData(config.GetRadixBits());
		abandoned = true;
	}
	if (gstate.number_of_threads <= RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		return abandoned;
	}
	config.AdaptToData(ht);
	const auto radix_bits = config.GetRadixBits();
	if (!gstate.IsExternal() && ht.Count() == 0 && radix_bits > ht.GetRadixBits()) {
		// Keep prior partitions at their physical width. New rows use the wider layout immediately.
		lstate.DetachData(radix_bits);
	}
	return abandoned;
}

static idx_t EstimateChunkGrowth(const RadixHTGlobalSinkState &gstate, const RadixHTLocalSinkState &lstate,
                                 idx_t count) {
	const auto &layout = gstate.radix_ht.GetLayout();
	const auto row_blocks = (count * layout.GetRowWidth() + gstate.block_alloc_size - 1) / gstate.block_alloc_size;
	auto bytes = (row_blocks + (layout.AllConstant() ? 0 : 1)) * gstate.block_alloc_size;
	if (!lstate.ht) {
		bytes += gstate.GetSinkCapacity() * sizeof(ht_entry_t);
	} else if (lstate.ht->ResizeRequired(count)) {
		// The old pointer table stays allocated during replacement.
		bytes += lstate.ht->GetResizeCapacity() * sizeof(ht_entry_t);
	}
	return bytes;
}

bool RadixHTLocalSinkState::ReserveInputWriter(RadixHTGlobalSinkState &gstate, const DataChunk &groups,
                                               const DataChunk &payload, bool release_table) const {
	const auto writer = InputWriterSize(gstate, groups, payload);
	if (writer <= gstate.raw_writer_size.load()) {
		return true;
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (writer <= gstate.raw_writer_size.load()) {
		return true;
	}
	const auto demand = gstate.live_memory->GetDemand();
	const auto released = release_table ? MinValue(demand, live_spillable_bytes) : 0;
	const auto outstanding = gstate.retained_arena_size.load() + demand - released;
	if (outstanding >= gstate.memory_limit || writer > (gstate.memory_limit - outstanding) / gstate.number_of_threads) {
		return false;
	}
	const auto required = outstanding + writer * gstate.number_of_threads;
	auto &memory = *gstate.temporary_memory_state;
	if (memory.GetReservation() < required) {
		memory.SetRemainingSizeAndUpdateReservation(gstate.context.GetContext(),
		                                            MaxValue(required, memory.GetRemainingSize()));
	}
	if (memory.GetReservation() < required) {
		return false;
	}
	const auto arena = gstate.retained_arena_size.load() + gstate.live_memory->arena_bytes.load();
	memory.SetMinimumReservation(MaxValue(memory.GetMinimumReservation(), arena + writer * gstate.number_of_threads));
	gstate.raw_writer_size = writer;
	return true;
}

void RadixHTLocalSinkState::SealForDeferredInput(RadixHTGlobalSinkState &gstate) {
	const auto arena = ht ? ht->GetAggregateAllocator()->AllocationSize() : 0;
	deferred_lookup.reset();
	if (ht) {
		DetachData();
		ht.reset();
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	gstate.retained_arena_size += arena;
	ReleaseLiveMemory();
}

void RadixHTLocalSinkState::BufferInput(RadixHTGlobalSinkState &gstate, DataChunk &groups, DataChunk &payload,
                                        const unsafe_vector<idx_t> &filter, optional_ptr<Vector> hashes) {
	if (!raw_hasher) {
		raw_hasher = make_uniq<ChunkHasher>(gstate.context, groups.GetTypes());
	}
	auto &partitions = contribution->raw[0];
	if (partitions.empty()) {
		partitions.resize(1);
	}
	auto &runs = partitions.front();
	if (runs.empty() || runs.back().filter != filter) {
		auto types = groups.GetTypes();
		types.push_back(LogicalType::HASH);
		for (auto &column : payload.data) {
			types.push_back(column.GetType());
		}
		runs.push_back(
		    {filter, make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(gstate.context), types)});
	}
	auto &collection = *runs.back().data;
	DataChunk rows;
	rows.InitializeEmpty(collection.Types());
	idx_t column = 0;
	for (auto &group : groups.data) {
		rows.data[column++].Reference(group);
	}
	Vector computed_hashes(LogicalType::HASH);
	if (!hashes) {
		raw_hasher->Hash(groups, computed_hashes);
		hashes = computed_hashes;
	}
	rows.data[column++].Reference(*hashes);
	for (auto &argument : payload.data) {
		rows.data[column++].Reference(argument);
	}
	rows.SetChildCardinality(groups.size());
	const auto before = collection.AllocationSize();
	collection.Append(rows);
	const auto growth = collection.AllocationSize() - before;
	if (growth) {
		gstate.live_memory->deferred_bytes += growth;
	}
}

static void SinkNativeChunk(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, DataChunk &group_chunk,
                            DataChunk &payload_input, const unsafe_vector<idx_t> &filter);

void RadixHTLocalSinkState::ResumeNativeSinkIfNeeded(RadixHTGlobalSinkState &gstate) {
	if (!raw_hasher) {
		return;
	}
	if (!gstate.live_memory->stop_deferring) {
		auto &manager = BufferManager::GetBufferManager(gstate.context);
		const auto limit = manager.GetMaxSwap();
		if (!limit.IsValid()) {
			return;
		}
		// When disk is tighter than usable RAM, repartitioning resident buffers can exhaust the quota before eviction.
		auto demand = manager.GetUsedSwap();
		if (limit.GetIndex() < RadixHTConfig::UsableMemory(gstate.memory_limit)) {
			demand = MaxValue(demand, gstate.live_memory->deferred_bytes.load());
		}
		if (demand < limit.GetIndex() - limit.GetIndex() / 4) {
			return;
		}
		gstate.live_memory->stop_deferring = true;
	}
	auto &partitions = contribution->raw[0];
	for (auto &run : partitions.front()) {
		run.Scan(gstate.context, group_chunk.ColumnCount(), [&](DataChunk &groups, Vector &, DataChunk &payload) {
			SinkNativeChunk(gstate, *this, groups, payload, run.filter);
		});
		run.data.reset();
	}
	partitions.clear();
	raw_hasher.reset();
	deferred_lookup.reset();
}

bool RadixHTLocalSinkState::TryDeferInput(RadixHTGlobalSinkState &gstate, DataChunk &payload,
                                          const unsafe_vector<idx_t> &filter) {
	// Replace the projected insert charge with the current table charge before reserving a writer.
	if (ht) {
		PublishLiveMemory(gstate);
	} else if (live_memory) {
		UpdateLiveMemory(0, 0);
	}
	// Once a whole chunk is buffered, later rows must follow it in replay order.
	if (ht && ht->Count() && (!raw_hasher || deferred_lookup)) {
		if (!deferred_lookup) {
			deferred_lookup = make_uniq<AggregateHTLookupState>();
		}
		auto &lookup = *deferred_lookup;
		SelectionVector hits(STANDARD_VECTOR_SIZE);
		const auto found = ht->LookupGroups(group_chunk, lookup, hits);
		const auto updatable = ht->SelectUpdatableGroups(lookup, hits, found, filter);
		if (updatable.IsValid()) {
			const auto hit_count = updatable.GetIndex();
			const auto miss_count = group_chunk.size() - hit_count;
			if (!miss_count) {
				ht->UpdateExistingGroups(lookup, hits, hit_count, payload, filter);
				return true;
			}
			// Buffer misses and hits that need new state in input order.
			SelectionVector misses(STANDARD_VECTOR_SIZE);
			idx_t hit = 0;
			idx_t miss = 0;
			for (idx_t row = 0; row < group_chunk.size(); row++) {
				if (hit < hit_count && row == hits.get_index(hit)) {
					hit++;
				} else {
					misses.set_index(miss++, row);
				}
			}
			D_ASSERT(miss == miss_count);
			DataChunk keys;
			DataChunk arguments;
			keys.InitializeEmpty(group_chunk.GetTypes());
			arguments.InitializeEmpty(payload.GetTypes());
			keys.Slice(group_chunk, misses, miss_count, 0);
			arguments.Slice(payload, misses, miss_count, 0);
			if (ReserveInputWriter(gstate, keys, arguments, false)) {
				Vector hashes(LogicalType::HASH);
				hashes.Slice(lookup.hashes, misses, miss_count);
				BufferInput(gstate, keys, arguments, filter, hashes);
				ht->UpdateExistingGroups(lookup, hits, hit_count, payload, filter);
				return true;
			}
		}
	}
	// Keep the table for local replay if the writer fits without releasing it.
	if (ht && ReserveInputWriter(gstate, group_chunk, payload, false)) {
		deferred_lookup.reset();
	} else {
		if (!ReserveInputWriter(gstate, group_chunk, payload, true)) {
			return false;
		}
		if (ht || live_memory) {
			SealForDeferredInput(gstate);
		}
	}
	BufferInput(gstate, group_chunk, payload, filter);
	return true;
}

void RadixPartitionedHashTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                                     DataChunk &payload_input, const unsafe_vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<RadixHTGlobalSinkState>();
	auto &lstate = input.local_state.Cast<RadixHTLocalSinkState>();
	auto &group_chunk = lstate.group_chunk;
	PopulateGroupChunk(group_chunk, chunk);
	if (!lstate.registered) {
		gstate.active_threads++;
		lstate.registered = true;
	}
	lstate.ResumeNativeSinkIfNeeded(gstate);
	bool buffer_input = false;
	const auto track_memory = !lstate.raw_hasher && lstate.TrackLiveMemory(gstate);
	if (track_memory && !lstate.ht && ShouldDeferNewTable(gstate)) {
		buffer_input = true;
	} else if (track_memory) {
		const auto pressure =
		    lstate.CheckSharedPressure(gstate, EstimateChunkGrowth(gstate, lstate, chunk.size()), payload_input);
		if (pressure != RadixHTSharedPressure::NONE && gstate.live_memory->arena_bytes.load()) {
			// Small lookup cycles can continue updating existing states in place.
			const auto compact = GroupedAggregateHashTable::InitialCapacity();
			buffer_input =
			    pressure == RadixHTSharedPressure::COMPACT ||
			    (lstate.ht && lstate.ht->Count() + chunk.size() >= GroupedAggregateHashTable::ResizeThreshold(compact));
		} else if (pressure == RadixHTSharedPressure::COMPACT && gstate.sink_mode < RadixHTSinkMode::COMPACT_EXTERNAL) {
			gstate.config.SetRadixBitsToExternal(RadixHTSinkMode::COMPACT_EXTERNAL);
			if (lstate.ht) {
				lstate.PrepareForSpill(gstate);
				lstate.DetachData(gstate.config.GetRadixBits());
			}
		}
	}
	if (buffer_input || lstate.raw_hasher) {
		if (lstate.TryDeferInput(gstate, payload_input, filter)) {
			return;
		}
		if (lstate.raw_hasher) {
			throw OutOfMemoryException("Insufficient reservation for deferred aggregate input");
		}
	}
	SinkNativeChunk(gstate, lstate, group_chunk, payload_input, filter);
}

static void SinkNativeChunk(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, DataChunk &group_chunk,
                            DataChunk &payload_input, const unsafe_vector<idx_t> &filter) {
	if (!lstate.ht) {
		lstate.local_sink_capacity = gstate.GetSinkCapacity();
		lstate.ht = gstate.radix_ht.CreateHT(gstate.context, lstate.local_sink_capacity, gstate.config.GetRadixBits());
		const auto parked = gstate.live_memory && gstate.live_memory->tables > gstate.number_of_threads;
		const auto compact = gstate.sink_mode == RadixHTSinkMode::COMPACT_EXTERNAL;
		if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD ||
		    (!gstate.spill_plan && (parked || compact))) {
			lstate.ht->EnableHLL(true);
		}
	}

	auto &ht = *lstate.ht;
	if (gstate.IsExternal() && lstate.NeedsSpillPreparation(gstate.GetSinkCapacity())) {
		lstate.PrepareForSpill(gstate);
	}
	ht.AddChunk(group_chunk, payload_input, filter);

	// Row width and aggregate state size can increase without filling the pointer table.
	const auto total_size = lstate.GetSizeInBytes();
	lstate.PublishLiveMemory(gstate);
	UpdateSinkReservation(gstate.context, gstate, lstate, total_size);
	const auto memory_pressure = MemoryPressure(gstate, lstate, ht, total_size);
	if (!memory_pressure &&
	    ht.Count() + STANDARD_VECTOR_SIZE < GroupedAggregateHashTable::ResizeThreshold(lstate.local_sink_capacity)) {
		return;
	}

	const auto adaptivity_result = lstate.adaptivity.HandleSinkBoundary(gstate, lstate, memory_pressure);
	if (adaptivity_result == RadixHTAdaptivity::SinkResult::GROWN) {
		lstate.PublishLiveMemory(gstate);
		return;
	}
	bool abandoned = adaptivity_result == RadixHTAdaptivity::SinkResult::ABANDONED;

	abandoned |= AdaptPartitioning(gstate.context, gstate, lstate);

	if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
		// Move everything the HT has abandoned out of it, export the states, and free the arena,
		// so that the state payloads can spill with the rest of the data
		if (!gstate.IsExternal()) {
			// State pressure also makes the sink external: the finalize phase processes one
			// partition at a time, so the partitions must shrink to fit their states in memory
			gstate.config.SetRadixBitsToExternal();
		}
		lstate.PrepareForSpill(gstate);
		lstate.DetachData(gstate.config.GetRadixBits());
		ExportLocalData(gstate.context, gstate, lstate);
		ht.ReleaseAggregateAllocator();
		abandoned = true;
	}
	if (abandoned) {
		lstate.size_after_abandon = gstate.SpillableSize(lstate);
	}
	lstate.PublishLiveMemory(gstate);
}

void RadixPartitionedHashTable::Combine(ExecutionContext &context, GlobalSinkState &gstate_p,
                                        LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	auto &lstate = lstate_p.Cast<RadixHTLocalSinkState>();
	lstate.ResumeNativeSinkIfNeeded(gstate);
	if (lstate.raw_hasher) {
		if (lstate.ht) {
			lstate.SealForDeferredInput(gstate);
		}
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		gstate.combined_hll_complete = false;
		gstate.contributions.push_back(std::move(lstate.contribution));
		return;
	}
	if (!lstate.ht) {
		return;
	}

	auto &ht = *lstate.ht;
	UpdateSinkReservation(context.client, gstate, lstate, lstate.GetSizeInBytes());
	gstate.config.ObserveMaterializedRows(lstate.partitioning, ht);
	gstate.config.AdaptToData(ht);
	lstate.combined_group_count = ht.Count();
	lstate.DetachData();
	if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
		gstate.config.SetRadixBitsToExternal();
		ExportLocalData(context.client, gstate, lstate);
		ht.ReleaseAggregateAllocator();
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	D_ASSERT(!gstate.finalized);
	lstate.contribution->in_combined_hll = ht.GetAdaptivityState().MergeHLLInto(gstate.combined_hll);
	gstate.combined_hll_complete = gstate.combined_hll_complete && lstate.contribution->in_combined_hll;
	gstate.contributions.push_back(std::move(lstate.contribution));
	gstate.retained_arena_size += ht.GetAggregateAllocator()->AllocationSize();
	lstate.ReleaseLiveMemory();
}

void RadixPartitionedHashTable::Finalize(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	D_ASSERT(!gstate.finalized);
	for (const auto &input : gstate.contributions) {
		if (!input->raw[0].empty()) {
			gstate.config.SetRadixBitsToExternal();
			break;
		}
	}
	// All producers are done. Seal the target before scheduling any physical normalization.
	auto bits = MaxValue(gstate.config.GetRadixBits(), gstate.exported_radix_bits.load());
	for (auto &input : gstate.contributions) {
		bits = MaxValue(bits, input->MaximumRadixBits());
	}
	bits = gstate.config.FinalizeRadixBits(bits);
	const auto single_ht =
	    !gstate.IsExternal() && gstate.contributions.size() == 1 && gstate.contributions.front()->CanScanDirectly();
	if (single_ht) {
		// Scan the original collections directly when every group is unique.
		for (auto &partitions : gstate.contributions.front()->native) {
			for (auto &partition : partitions) {
				for (auto &data : partition) {
					auto output = make_uniq<AggregatePartition>();
					output->output = std::move(data);
					gstate.partitions.push_back(std::move(output));
				}
			}
		}
		gstate.contributions.clear();
	} else {
		gstate.Repartition(bits);
		if (!gstate.contributions.empty()) {
			const auto count = RadixPartitioning::NumberOfPartitions(bits);
			gstate.partitions.reserve(count);
			for (idx_t i = 0; i < count; i++) {
				gstate.partitions.push_back(make_uniq<AggregatePartition>());
			}
			for (auto &input : gstate.contributions) {
				auto &native = input->native[bits];
				for (idx_t i = 0; i < native.size(); i++) {
					for (auto &data : native[i]) {
						gstate.partitions[i]->data.push_back(std::move(data));
					}
				}
				auto &raw = input->raw[bits];
				for (idx_t i = 0; i < raw.size(); i++) {
					for (auto &run : raw[i]) {
						gstate.partitions[i]->raw_data.push_back(std::move(run));
					}
				}
				auto &exported = input->exported[bits];
				for (idx_t i = 0; i < exported.size(); i++) {
					for (auto &data : exported[i]) {
						gstate.partitions[i]->exported_data.push_back(std::move(data));
					}
				}
			}
			gstate.contributions.clear();
		}
	}
	idx_t native_rows = 0;
	for (auto &partition : gstate.partitions) {
		native_rows += partition->Count();
	}
	const auto arena_per_row = native_rows ? gstate.retained_arena_size.load() / native_rows : 0;
	for (auto &partition : gstate.partitions) {
		const auto native_size = partition->SizeInBytes();
		gstate.count_before_combining += partition->Count();
		gstate.size_before_combining += native_size;
		auto size =
		    native_size + GroupedAggregateHashTable::GetCapacityForCount(partition->Count()) * sizeof(ht_entry_t);
		for (auto &exported : partition->exported_data) {
			gstate.count_before_combining += exported->Count();
			gstate.size_before_combining += exported->SizeInBytes();
			size += RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER * exported->SizeInBytes();
		}
		for (auto &run : partition->raw_data) {
			const auto count = run.data->Count();
			const auto bytes = run.data->SizeInBytes();
			gstate.count_before_combining += count;
			gstate.size_before_combining += bytes;
			size += bytes + count * (gstate.radix_ht.GetLayout().GetRowWidth() + arena_per_row) +
			        GroupedAggregateHashTable::GetCapacityForCount(count) * sizeof(ht_entry_t);
		}
		gstate.max_partition_size = MaxValue(gstate.max_partition_size, size);
		if (single_ht && partition->exported_data.empty()) {
			gstate.finalize_done++;
			partition->finalized = true;
			partition->state = AggregatePartitionState::READY_TO_SCAN;
		}
	}
	gstate.estimated_groups_per_partition = DConstants::INVALID_INDEX;
	{
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		if (gstate.combined_hll_complete && !gstate.IsExternal() && !gstate.partitions.empty()) {
			const auto estimate =
			    std::ceil(RadixHTConfig::FINALIZE_DISTINCT_HEADROOM * static_cast<double>(gstate.combined_hll.Count()) /
			              static_cast<double>(gstate.partitions.size()));
			gstate.estimated_groups_per_partition = estimate < static_cast<double>(gstate.count_before_combining)
			                                            ? LossyNumericCast<idx_t>(estimate)
			                                            : gstate.count_before_combining;
		}
	}
	gstate.temporary_memory_state->SetMinimumReservation(gstate.retained_arena_size.load() + gstate.max_partition_size);
	gstate.temporary_memory_state->SetZero();
	gstate.finalized = true;
}

} // namespace duckdb
