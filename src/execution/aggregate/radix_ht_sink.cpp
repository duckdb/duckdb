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
      number_of_threads(TaskScheduler::GetScheduler(context).NumberOfThreads()), sink_worker_count(number_of_threads),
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
	return sink_worker_count * ht_size;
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
	if (gstate.sink_worker_count > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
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
                                                       const idx_t scheduled_workers, bool rescheduled) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (gstate.active_threads != 0 || !gstate.contributions.empty() || gstate.external) {
		return;
	}
	if (rescheduled) {
		gstate.ResetConfigForNewIteration(context, scheduled_workers);
		return;
	}
	if (scheduled_workers != 1 || gstate.sink_worker_count <= RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		return;
	}

	// Preserve the original sink policy for layouts with a spill plan
	// or aggregates without suitable state serialization metadata.
	if (gstate.spill_plan) {
		return;
	}
	for (const auto &aggregate : gstate.radix_ht.GetLayout().GetAggregates()) {
		if (aggregate.function.HasStateDestructorCallback() || !aggregate.function.HasGetStateTypeCallback()) {
			return;
		}
	}

	// Reserve one worker's share of the original minimum. ExternalRadixBits scales it back to all threads.
	const auto reservation_bits = MaxValue(gstate.config.GetRadixBits(), gstate.config.GetMaximumSinkRadixBits());
	gstate.sink_worker_count = scheduled_workers;
	gstate.SetReservationFloor(context, reservation_bits);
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
	return arena_size + MinValue(arena_size, ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY);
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
	if (!gstate.external) {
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
	return MinValue(thread_limit, gstate.memory_limit / gstate.sink_worker_count / 10 * 8);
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
	    gstate.external || spillable_size > arena_size / 4 ? SpillableLimit(gstate, ht) : thread_limit;
	return spillable_size > lstate.size_after_abandon + growth_limit / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

static void UpdateSinkReservation(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                                  idx_t total_size) {
	auto &ht = *lstate.ht;
	// Include the headroom required by the arena's export threshold.
	const auto required_size = gstate.spill_plan ? MaxValue(total_size, ArenaDemand(lstate)) : total_size;
	if (required_size <= gstate.GetThreadLimit() || gstate.external) {
		return;
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	if (required_size <= gstate.GetThreadLimit() || gstate.external) {
		return;
	}
	auto &temporary_memory_state = *gstate.temporary_memory_state;
	const auto aggregate_allocator_size = ht.GetAggregateAllocator()->AllocationSize();
	// Account for tuple metadata and the headroom deducted by GetThreadLimit.
	const auto minimum_reservation =
	    (gstate.minimum_reservation + gstate.sink_worker_count * gstate.block_alloc_size) / 8 * 10 +
	    gstate.retained_arena_size.load();
	temporary_memory_state.SetMinimumReservation(aggregate_allocator_size * gstate.sink_worker_count +
	                                             minimum_reservation);
	// Grow from current demand, not the previous request, which might not have been granted.
	const auto remaining_size =
	    MaxValue<idx_t>(gstate.retained_arena_size.load() + 2 * gstate.sink_worker_count * required_size,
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
	if (gstate.sink_worker_count <= RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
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
		if (gstate.sink_worker_count > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
			lstate.ht->EnableHLL(true);
		}
	}
	if (!lstate.registered) {
		gstate.active_threads++;
		D_ASSERT(gstate.sink_worker_count == gstate.number_of_threads ||
		         gstate.active_threads <= gstate.sink_worker_count);
		lstate.registered = true;
	}

	auto &group_chunk = lstate.group_chunk;
	PopulateGroupChunk(group_chunk, chunk);

	auto &ht = *lstate.ht;
	if (gstate.external && !lstate.spilling) {
		lstate.PrepareForSpill(gstate);
	}
	ht.AddChunk(group_chunk, payload_input, filter);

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
	if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
		gstate.config.SetRadixBitsToExternal();
		ExportLocalData(context.client, gstate, lstate);
		ht.ReleaseAggregateAllocator();
	}
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	D_ASSERT(!gstate.finalized);
	gstate.combined_hll_complete =
	    gstate.combined_hll_complete && ht.GetAdaptivityState().MergeHLLInto(gstate.combined_hll);
	gstate.contributions.push_back(std::move(lstate.contribution));
	gstate.retained_arena_size += ht.GetAggregateAllocator()->AllocationSize();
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
		// One worker does not repartition while sinking unless it spills. One thread scans each collection, so first
		// split the rows when they need more partitions, or when many of them were written without partitioning.
		// Avoid allocating additional partition blocks for results that fit in the initial hash table.
		const auto &contribution = *gstate.contributions.front();
		const auto &unpartitioned = contribution.native[0];
		const auto unpartitioned_size = unpartitioned.empty() ? 0 : unpartitioned[0].front()->Rows().SizeInBytes();
		const auto count = contribution.NativeCount();
		const auto data_size = count * GetLayout().GetRowWidth();
		if (gstate.sink_worker_count < gstate.number_of_threads &&
		    data_size >= 2 * RadixHTConfig::MINIMUM_SOURCE_BYTES_PER_THREAD &&
		    ((gstate.FillsFirstTable(count) && contribution.MaximumRadixBits() < bits) ||
		     unpartitioned_size >= RadixHTConfig::MINIMUM_SOURCE_BYTES_PER_THREAD)) {
			gstate.Repartition(bits);
		}
		// Scan the collections directly when every group is unique.
		for (auto &input : gstate.contributions) {
			for (auto &partitions : input->native) {
				for (auto &partition : partitions) {
					for (auto &data : partition) {
						auto output = make_uniq<AggregatePartition>();
						output->output = std::move(data);
						gstate.partitions.push_back(std::move(output));
					}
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
		for (auto &exported : partition->exported_data) {
			gstate.count_before_combining += exported->Count();
			gstate.size_before_combining += exported->SizeInBytes();
			size += RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER * exported->SizeInBytes();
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
