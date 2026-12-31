#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/execution/aggregate/radix_ht_partition.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <cmath>

namespace duckdb {

RadixHTGlobalSinkState::RadixHTGlobalSinkState(ClientContext &context_p, const RadixPartitionedHashTable &radix_ht_p)
    : context(context_p),
      temporary_memory_state(TemporaryMemoryManager::Get(context.GetContext()).Register(context.GetContext())),
      finalized(false), external(false), iteration_reused(false), active_threads(0),
      number_of_threads(TaskScheduler::GetScheduler(context).NumberOfThreads()),
      memory_limit(BufferManager::GetBufferManager(context).GetOperatorMemoryLimit()),
      block_alloc_size(BufferManager::GetBufferManager(context).GetBlockAllocSize()), radix_ht(radix_ht_p),
      spill_plan(AggregateStateSpilling::TryCreateSpillPlan(radix_ht.GetLayout())),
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

RadixHTLocalSinkState::~RadixHTLocalSinkState() = default;

void RadixHTLocalSinkState::PrepareForSpill(RadixHTGlobalSinkState &gstate) {
	ht->EnableHLL(false);
	ht->Abandon();
	if (!spilling) {
		// Iteration reuse can retain a larger allocation than the logical capacity.
		try {
			ht->Resize(gstate.config.sink_capacity);
		} catch (const OutOfMemoryException &) {
			// Keep the existing table if the temporary replacement allocation cannot fit.
		}
		spilling = true;
	}
	local_sink_capacity = ht->Capacity();
}

void RadixHTLocalSinkState::ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate) {
	group_chunk.Reset();
	if (radix_ht.grouping_set.empty()) {
		group_chunk.data[0].Reference(Value::TINYINT(42), count_t(STANDARD_VECTOR_SIZE));
	}
	registered = false;
	spilling = false;
	detached_count = 0;
	detached_tuple_bytes = 0;
	partitioning = RadixHTConfig::LocalState();
	size_after_abandon = 0;
	counted_arena_size = 0;
	counted_arena_step = 0;
	counted_row_size = 0;
	last_arena_delta = 0;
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
	gstate.external = false;
	gstate.active_threads = 0;
	gstate.exported_radix_bits = 0;
	gstate.total_arena_size = 0;
	gstate.total_arena_step = 0;
	gstate.total_row_size = 0;
	gstate.total_exported_size = 0;
	gstate.exported_partition_bound = 0;
	gstate.live_sinkers = 0;
	gstate.partitions.clear();
	gstate.finalize_done = 0;
	gstate.scan_pin_properties = TupleDataPinProperties::DESTROY_AFTER_DONE;
	gstate.count_before_combining = 0;
	gstate.size_before_combining = 0;
	gstate.max_partition_size = 0;
	{
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		gstate.combined_hll = HyperLogLogP<8>();
		gstate.combined_hll_complete = true;
	}
}

void RadixPartitionedHashTable::AdjustScheduledWorkers(ClientContext &context, GlobalSinkState &gstate_p,
                                                       const idx_t scheduled_workers) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (gstate.active_threads != 0 || !gstate.contributions.empty() || gstate.external) {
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
	const auto partition_budget = gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
	const auto batch_size = MaxValue<idx_t>(MinValue<idx_t>(STANDARD_VECTOR_SIZE, partition_budget / bytes_per_row), 1);
	// Pick the sink-wide width from the bytes this export adds
	const auto estimated = data.exported_bytes + arena_size + data.NativeSizeInBytes();
	auto bits = gstate.exported_radix_bits.load();
	auto target = MaxValue<idx_t>(bits, gstate.config.GetRadixBits());
	while (target < RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS && (estimated >> target) > partition_budget) {
		target = MinValue(target + RadixHTConfig::REPARTITION_RADIX_BITS, RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS);
	}
	while (bits < target && !gstate.exported_radix_bits.compare_exchange_weak(bits, target)) {
	}
	// Route to the sink's partition width, whose partition tails memory holds. Wider routing reloads a tail block at
	// almost every append, and pays only for one more bit that reaches the sink-wide width and spares the finalize a
	// split.
	const auto sink_bits = gstate.config.GetRadixBits();
	const auto wide_bits = gstate.exported_radix_bits.load();
	const auto exported_before = data.exported_bytes;
	const auto largest_before = data.largest_exported_partition;
	data.Export(context, *gstate.spill_plan, batch_size, wide_bits <= sink_bits + 1 ? wide_bits : sink_bits);
	gstate.total_exported_size += data.exported_bytes - exported_before;
	gstate.exported_partition_bound += data.largest_exported_partition - largest_before;
}

// The states in this thread's arena. Abandons clear the table count, so count the materialized plus the native ones.
static idx_t ArenaStates(const RadixHTLocalSinkState &lstate) {
	const auto native = lstate.contribution ? lstate.contribution->NativeCount() : 0;
	return MaxValue<idx_t>(lstate.ht->GetMaterializedCount() + native, 1);
}

// With few groups, one chunk updates every state and growing states double their allocations. A thread that spills
// already doubles its arena in its demand and after combine no chunks follow.
static idx_t ArenaDoubling(const RadixHTLocalSinkState &lstate) {
	if (lstate.spilling || lstate.GetMaterializedCount() == 0) {
		return 0;
	}
	const auto arena_size = lstate.ht->GetAggregateAllocator()->AllocationSize();
	const auto states = ArenaStates(lstate);
	return arena_size / states * MinValue<idx_t>(states, STANDARD_VECTOR_SIZE);
}

// The arena at the next check. Until this thread spills, the next chunk can start one more arena block or double the
// states it updates. Once it spills, the arena gets a share of the sink's budget, leaving the rest to the spilled data.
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
	// Wide states can grow the arena by more than one block per chunk, so also project the last chunk's growth
	const auto step = MinValue(arena_size, ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
	return arena_size + MaxValue(MaxValue(step, lstate.last_arena_delta), ArenaDoubling(lstate));
}

// Add the changes in this thread's row and arena sizes to the sink-wide totals
static void UpdateTotalArenaSize(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate) {
	const auto arena_size = lstate.ht->GetAggregateAllocator()->AllocationSize();
	const auto total_size = lstate.GetSizeInBytes();
	const auto row_size = total_size - MinValue(total_size, arena_size);
	lstate.last_arena_delta = arena_size - MinValue(arena_size, lstate.counted_arena_size);
	const auto block_step = MinValue<idx_t>(MaxValue<idx_t>(arena_size, gstate.block_alloc_size),
	                                        ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
	// The threads can double their states in the same round of chunks, so the sink-wide step holds each doubling
	const auto arena_step = MaxValue(MaxValue(block_step, lstate.last_arena_delta), ArenaDoubling(lstate));
	if (row_size == lstate.counted_row_size && arena_size == lstate.counted_arena_size &&
	    arena_step == lstate.counted_arena_step) {
		// Few-group aggregates stop growing, so skip the shared updates
		return;
	}
	gstate.total_row_size += row_size - lstate.counted_row_size;
	lstate.counted_row_size = row_size;
	gstate.total_arena_size += arena_size - lstate.counted_arena_size;
	gstate.total_arena_step += arena_step - lstate.counted_arena_step;
	lstate.counted_arena_size = arena_size;
	lstate.counted_arena_step = arena_step;
}

idx_t RadixHTGlobalSinkState::ArenaBudget(idx_t own_step, bool free_cached) const {
	// Keep headroom for the sinks' rows, the next arena blocks, the export batches and one in-flight block per thread,
	// which sibling operators keep pinning while the rows grow
	const auto row_size = total_row_size.load();
	const auto inflight = number_of_threads * block_alloc_size + row_size;
	const auto staging = number_of_threads * (GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR);
	// Leave out what other operators declared, such as a join build side or a sibling sink.
	// Declared sizes are database-wide, so they cap against the database limit.
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	const auto declared = buffer_manager.GetTemporaryMemoryManager().TotalRemainingSize();
	const auto own = temporary_memory_state->GetRemainingSize();
	const auto foreign = declared - MinValue(declared, own);
	const auto db_limit = buffer_manager.GetMaxMemory();
	const auto retained = retained_arena_size.load();
	const auto db_available = db_limit - MinValue(db_limit, foreign + retained);
	const auto own_limit = memory_limit - MinValue(memory_limit, retained);
	// The manager already weighed the other declarations when it granted this sink's share, so they shrink the
	// base only down to that share
	const auto granted = number_of_threads * GetThreadLimit();
	// No share makes room that the pool does not have, as an ungrouped aggregate holds its states undeclared.
	// This sink's exports can spill, so up to what it exported the pool's column data counts as its own,
	// less what other operators declared, such as a recursion's tables.
	const auto used = buffer_manager.GetUsedMemory();
	const auto exported = total_exported_size.load();
	const auto column_data = exported == 0 ? 0 : buffer_manager.GetUsedMemory(MemoryTag::COLUMN_DATA);
	const auto own_exports = MinValue(exported, column_data - MinValue(column_data, foreign));
	const auto arenas = total_arena_size.load();
	const auto own_used = arenas + retained + row_size + own_exports;
	// Cached database blocks drop without a write, so those beyond the arenas count as free and the rest is export room
	const auto cached = free_cached ? buffer_manager.GetUsedMemory(MemoryTag::BASE_TABLE) : 0;
	const auto free_cache = cached - MinValue(cached, arenas);
	const auto pool_available = db_limit - MinValue(db_limit, used - MinValue(used, own_used + free_cache) + retained);
	const auto base = MinValue(MinValue(own_limit, MaxValue(db_available, granted)), pool_available);
	const auto arena_step = total_arena_step.load();
	const auto headroom = inflight + arena_step - MinValue(arena_step, own_step) + staging;
	return base - MinValue(base, headroom);
}

bool RadixHTGlobalSinkState::StatePressureExceeded(const RadixHTLocalSinkState &lstate) const {
	// Without temporary storage an export cannot leave memory
	if (!BufferManager::GetBufferManager(context).HasTemporaryDirectory()) {
		return false;
	}
	// Export once all arenas plus this thread's next chunk no longer fit the budget
	auto demand = total_arena_size.load() + ArenaDemand(lstate) - lstate.counted_arena_size;
	if (!lstate.spilling && lstate.GetMaterializedCount() != 0) {
		// An export copies each state whole, so a state that outgrows one export batch after its next doubling also
		// needs room for its copy beyond that batch
		const auto state_size = lstate.ht->GetAggregateAllocator()->AllocationSize() / ArenaStates(lstate);
		const auto next_state = ArenaDoubling(lstate) != 0 ? 2 * state_size : state_size;
		const auto export_batch = GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
		demand += next_state - MinValue(next_state, export_batch);
	}
	// The budget only grows when cached blocks count as free, so only a budget that trips reads them
	return demand > ArenaBudget(lstate.counted_arena_step) && demand > ArenaBudget(lstate.counted_arena_step, true);
}

idx_t RadixHTGlobalSinkState::SpillableSize(const RadixHTLocalSinkState &lstate) const {
	const auto total_size = lstate.GetSizeInBytes();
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
	// A thread whose single states outgrow an export batch keeps exporting them, so a giant group's finalize holds
	// partials instead of a resident remainder beside its own copy.
	if (lstate.contribution && lstate.contribution->exported_bytes != 0 &&
	    arena_size / ArenaStates(lstate) >= gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR) {
		return true;
	}
	return gstate.force_external || gstate.StatePressureExceeded(lstate);
}

static idx_t SpillableLimit(RadixHTGlobalSinkState &gstate, GroupedAggregateHashTable &ht) {
	const auto thread_limit = gstate.GetThreadLimit();
	if (gstate.spill_plan || ht.GetAggregateAllocator()->AllocationSize() == 0 ||
	    !BufferManager::GetBufferManager(gstate.context).HasTemporaryDirectory()) {
		return thread_limit;
	}
	// The arena's minimum reservation can exceed the memory limit.
	return MinValue(thread_limit, gstate.memory_limit / gstate.number_of_threads / 10 * 8);
}

// Without a spill plan, arena pressure alone must not repeatedly abandon and re-create the same states.
static bool MemoryPressure(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, GroupedAggregateHashTable &ht,
                           idx_t total_size) {
	const auto thread_limit = gstate.GetThreadLimit();
	if (gstate.spill_plan) {
		// State pressure alone abandons a table only from one export batch on, not at every chunk of a full pool
		const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
		const auto export_batch = thread_limit / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
		return gstate.SpillableSize(lstate) > thread_limit ||
		       (arena_size != 0 && arena_size >= export_batch && gstate.StatePressureExceeded(lstate));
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
	    gstate.external || spillable_size > arena_size / 4 ? SpillableLimit(gstate, ht) : thread_limit;
	return spillable_size > lstate.size_after_abandon + growth_limit / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

static void UpdateSinkReservation(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                                  idx_t total_size, bool cover_retained = false) {
	auto &ht = *lstate.ht;
	// Include the headroom required by the arena's export threshold.
	const auto required_size = gstate.spill_plan ? MaxValue(total_size, ArenaDemand(lstate)) : total_size;
	// A combine that retains its arena always updates, so the grant keeps covering the retained arenas
	if (!cover_retained && (required_size <= gstate.GetThreadLimit() || gstate.external)) {
		return;
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (!cover_retained && (required_size <= gstate.GetThreadLimit() || gstate.external)) {
		return;
	}
	auto &temporary_memory_state = *gstate.temporary_memory_state;
	// Account for tuple metadata and the headroom deducted by GetThreadLimit.
	// Cover the live arenas, and at least this thread's arena for every sinking thread. Retained arenas are in
	// retained.
	const auto retained = gstate.retained_arena_size.load();
	const auto minimum_reservation =
	    (gstate.minimum_reservation + gstate.number_of_threads * gstate.block_alloc_size) / 8 * 10 + retained;
	// A retaining combine has left the sinkers, and its arena is in retained
	const auto live_sinkers = gstate.live_sinkers.load();
	const auto sinkers = cover_retained ? live_sinkers : MaxValue<idx_t>(live_sinkers, 1);
	const auto thread_arenas = ht.GetAggregateAllocator()->AllocationSize() * sinkers;
	// The total holds live arenas only, since combines move theirs into retained
	const auto total_arenas = gstate.total_arena_size.load();
	temporary_memory_state.SetMinimumReservation(MaxValue(total_arenas, thread_arenas) + minimum_reservation);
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
	if (!gstate.external && ht.Count() == 0 && radix_bits > ht.GetRadixBits()) {
		// Keep prior partitions at their physical width. New rows use the wider layout immediately.
		lstate.DetachData(radix_bits);
	}
	return abandoned;
}

void RadixPartitionedHashTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                                     DataChunk &payload_input, const unsafe_vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<RadixHTGlobalSinkState>();
	auto &lstate = input.local_state.Cast<RadixHTLocalSinkState>();
	if (!lstate.ht) {
		lstate.local_sink_capacity = gstate.config.sink_capacity;
		lstate.ht = CreateHT(context.client, lstate.local_sink_capacity, gstate.config.GetRadixBits());
		if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
			lstate.ht->EnableHLL(true);
		}
	}
	if (!lstate.registered) {
		gstate.active_threads++;
		gstate.live_sinkers++;
		lstate.registered = true;
	}

	auto &group_chunk = lstate.group_chunk;
	PopulateGroupChunk(group_chunk, chunk);

	auto &ht = *lstate.ht;
	if (gstate.external && !lstate.spilling) {
		lstate.PrepareForSpill(gstate);
	}
	ht.AddChunk(group_chunk, payload_input, filter);
	UpdateTotalArenaSize(gstate, lstate);

	// Row width and aggregate state size can increase without filling the pointer table.
	const auto total_size = lstate.GetSizeInBytes();
	UpdateSinkReservation(context.client, gstate, lstate, total_size);
	const auto memory_pressure = MemoryPressure(gstate, lstate, ht, total_size);
	if (!memory_pressure &&
	    ht.Count() + STANDARD_VECTOR_SIZE < GroupedAggregateHashTable::ResizeThreshold(lstate.local_sink_capacity)) {
		return;
	}

	const auto adaptivity_result = lstate.adaptivity.HandleSinkBoundary(gstate, lstate, memory_pressure);
	if (adaptivity_result == RadixHTAdaptivity::SinkResult::GROWN) {
		return;
	}
	bool abandoned = adaptivity_result == RadixHTAdaptivity::SinkResult::ABANDONED;

	abandoned |= AdaptPartitioning(context.client, gstate, lstate);

	if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
		// Move everything the HT has abandoned out of it, export the states, and free the arena,
		// so that the state payloads can spill with the rest of the data
		if (!gstate.external) {
			// State pressure also makes the sink external: the finalize phase processes one
			// partition at a time, so the partitions must shrink to fit their states in memory
			gstate.config.SetRadixBitsToExternal();
		}
		lstate.PrepareForSpill(gstate);
		lstate.DetachData(gstate.config.GetRadixBits());
		ExportLocalData(context.client, gstate, lstate);
		ht.ReleaseAggregateAllocator();
		UpdateTotalArenaSize(gstate, lstate);
		abandoned = true;
	}
	if (abandoned) {
		lstate.size_after_abandon = gstate.SpillableSize(lstate);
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

	auto &ht = *lstate.ht;
	UpdateSinkReservation(context.client, gstate, lstate, lstate.GetSizeInBytes());
	gstate.config.ObserveMaterializedRows(lstate.partitioning, ht);
	gstate.config.AdaptToData(ht);
	lstate.combined_group_count = ht.Count();
	lstate.DetachData();
	// The finalize copies the retained arenas while they are live, so keep this arena only if
	// the retained ones, counted twice for that copy, leave room for it and for the largest partition's imports
	const auto combine_arena = ht.GetAggregateAllocator()->AllocationSize();
	if (gstate.spill_plan && combine_arena != 0) {
		// The source copies the states of one vector of groups per thread into its results
		const auto groups = MaxValue<idx_t>(lstate.contribution->NativeCount(), 1);
		const auto result_size =
		    combine_arena / groups * MinValue<idx_t>(groups, gstate.number_of_threads * STANDARD_VECTOR_SIZE);
		// Without temporary storage an export cannot leave memory
		const auto can_export = BufferManager::GetBufferManager(context.client).HasTemporaryDirectory();
		// No chunk follows a combine, so the budget leaves out this thread's step
		const auto budget = gstate.ArenaBudget(lstate.counted_arena_step, true);
		// The finalize runs fewer partitions at once to fit even ones, so only a skewed partition needs this room
		const auto bits = MaxValue(gstate.config.GetRadixBits(), gstate.exported_radix_bits.load());
		const auto even_partition = RadixHTConfig::EXPORTED_PARTITION_SKEW_FACTOR * gstate.total_exported_size.load() /
		                            RadixPartitioning::NumberOfPartitions(bits);
		const auto bound = gstate.exported_partition_bound.load();
		const auto largest_imports =
		    RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER * (bound - MinValue(bound, even_partition));
		// A thread that exported ran short of memory, so it exports the rest of its states too
		const auto retention_fits =
		    !can_export ||
		    (lstate.contribution->exported_bytes == 0 &&
		     gstate.retained_arena_size.load() + combine_arena + result_size + largest_imports <= budget);
		if (!retention_fits || ShouldExportStates(gstate, lstate, ht)) {
			gstate.config.SetRadixBitsToExternal();
			ExportLocalData(context.client, gstate, lstate);
			ht.ReleaseAggregateAllocator();
			UpdateTotalArenaSize(gstate, lstate);
		}
	}
	// This thread is done sinking, so its sizes leave the sink-wide totals
	gstate.total_row_size -= MinValue(gstate.total_row_size.load(), lstate.counted_row_size);
	gstate.total_arena_step -= MinValue(gstate.total_arena_step.load(), lstate.counted_arena_step);
	gstate.total_arena_size -= MinValue(gstate.total_arena_size.load(), lstate.counted_arena_size);
	lstate.counted_row_size = 0;
	lstate.counted_arena_step = 0;
	lstate.counted_arena_size = 0;
	if (lstate.registered) {
		gstate.live_sinkers--;
		lstate.registered = false;
	}
	{
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		D_ASSERT(!gstate.finalized);
		gstate.combined_hll_complete =
		    gstate.combined_hll_complete && ht.GetAdaptivityState().MergeHLLInto(gstate.combined_hll);
		gstate.contributions.push_back(std::move(lstate.contribution));
		gstate.retained_arena_size += ht.GetAggregateAllocator()->AllocationSize();
	}
	if (ht.GetAggregateAllocator()->AllocationSize() != 0) {
		UpdateSinkReservation(context.client, gstate, lstate, lstate.GetSizeInBytes(), true);
	}
}

void RadixPartitionedHashTable::Finalize(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	D_ASSERT(!gstate.finalized);
	// All producers are done. Seal the target before scheduling any physical normalization.
	auto bits = MaxValue(gstate.config.GetRadixBits(), gstate.exported_radix_bits.load());
	for (auto &input : gstate.contributions) {
		bits = MaxValue(bits, input->MaximumRadixBits());
	}
	const auto single_ht =
	    !gstate.external && gstate.contributions.size() == 1 && gstate.contributions.front()->CanScanDirectly();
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
	for (auto &partition : gstate.partitions) {
		const auto native_size = partition->SizeInBytes();
		gstate.count_before_combining += partition->Count();
		gstate.size_before_combining += native_size;
		auto size =
		    native_size + GroupedAggregateHashTable::GetCapacityForCount(partition->Count()) * sizeof(ht_entry_t);
		// The combine copies this partition's share of the resident arenas, plus one more arena block
		if (!single_ht) {
			const auto share = gstate.RetainedArenaShare();
			size += share + MinValue<idx_t>(share, ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
		}
		for (auto &exported : partition->exported_data) {
			gstate.count_before_combining += exported->Count();
			gstate.size_before_combining += exported->SizeInBytes();
			size += RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER * exported->SizeInBytes();
			// Each import can start one more arena block, up to twice its states and at most the largest block
			size += MinValue<idx_t>(2 * exported->SizeInBytes(), ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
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
		if (gstate.combined_hll_complete && !gstate.external && !gstate.partitions.empty()) {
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
