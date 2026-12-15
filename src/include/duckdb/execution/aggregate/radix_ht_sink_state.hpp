//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_sink_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/radix_partitioned_hashtable.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/execution/aggregate/aggregate_state_spilling.hpp"
#include "duckdb/execution/aggregate/radix_ht_adaptivity.hpp"
#include "duckdb/execution/aggregate/radix_ht_config.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"
#include "duckdb/execution/aggregate/radix_ht_contribution.hpp"

namespace duckdb {

class ChunkHasher;
class RadixHTGlobalSinkState;
class RadixHTLocalSinkState;
struct AggregatePartition;

enum class RadixHTSharedPressure { NONE, DENY_GROWTH, COMPACT };

//! Counts and charges local hash tables, including those retained by parked tasks.
struct RadixHTLiveMemory {
	atomic<idx_t> tables {0};
	//! Bytes in aggregate arenas that survive abandonment.
	atomic<idx_t> arena_bytes {0};
	//! All other live demand, including projected growth.
	atomic<idx_t> spillable_bytes {0};
	//! Once temporary space runs low, all owners resume native aggregation.
	atomic<bool> stop_deferring {false};
	//! Buffer allocations across owners, including completed scans.
	atomic<idx_t> deferred_bytes {0};

	idx_t GetDemand() const {
		return spillable_bytes.load() + arena_bytes.load();
	}
};

class RadixHTGlobalSinkState : public GlobalSinkState {
public:
	RadixHTGlobalSinkState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);
	~RadixHTGlobalSinkState() override;

public:
	//! Destroy retained states and restart policy for a recursive iteration.
	void Destroy();
	void ResetConfigForNewIteration(ClientContext &context, idx_t scheduled_workers);

	//! Align contributions to the final radix width before source publication.
	void Repartition(idx_t target_bits);

	//! Minimum reservation to sink into HTs partitioned by the given radix bits
	idx_t CalculateMinimumReservation(idx_t radix_bits) const;
	//! Recomputes and publishes the reservation floor for the given radix bits
	void SetReservationFloor(ClientContext &context, idx_t radix_bits);
	//! Available memory per sink worker after deducting retained arenas.
	idx_t GetThreadLimit() const {
		const auto reservation = temporary_memory_state->GetReservation();
		const auto retained = retained_arena_size.load();
		return RadixHTConfig::UsableMemory((reservation - MinValue(reservation, retained)) / number_of_threads);
	}
	bool IsExternal() const {
		return sink_mode != RadixHTSinkMode::NATIVE;
	}
	bool HasNativeAggregates() const {
		return !spill_plan && !radix_ht.GetLayout().GetAggregates().empty();
	}
	idx_t GetSinkCapacity() const;

	//! Whether the aggregate arena may exceed the thread memory limit before the next check
	bool StatePressureExceeded(const RadixHTLocalSinkState &lstate) const;
	//! HT size without the arena when there is no spill plan: the arena then stays in memory whatever the sink does
	idx_t SpillableSize(const RadixHTLocalSinkState &lstate) const;

public:
	//! Query context and memory reservation.
	ClientContext &context;
	unique_ptr<TemporaryMemoryState> temporary_memory_state;
	atomic<idx_t> minimum_reservation;

	//! Whether we've called Finalize
	bool finalized;
	//! Partition and lookup policy shared by the local sinks.
	atomic<RadixHTSinkMode> sink_mode {RadixHTSinkMode::NATIVE};
	//! Whether the recursive runtime reset this sink for reuse across iterations
	atomic<bool> iteration_reused;
	//! Threads that have called Sink
	atomic<idx_t> active_threads;

	//! Worker count and memory limits.
	const idx_t number_of_threads;
	const idx_t memory_limit;
	const idx_t block_alloc_size;
	//! Live table accounting shared with local states.
	shared_ptr<RadixHTLiveMemory> live_memory;

	//! Aggregate layout, spill support and partitioning policy.
	const RadixPartitionedHashTable &radix_ht;
	//! The spill metadata of the aggregate layout, set if the states can spill
	unique_ptr<AggregateStateSpillPlan> spill_plan;
	//! debug_force_external: also export every arena-backed state that has a spill plan
	const bool force_external;
	//! Non-spillable arenas already published by completed sinks.
	atomic<idx_t> retained_arena_size {0};
	//! Config for partitioning
	RadixHTConfig config;

	//! Contributions published by completed local sinks.
	vector<unique_ptr<RadixHTContribution>> contributions;
	//! Target radix width for importing exported states.
	atomic<idx_t> exported_radix_bits {0};

	//! Largest observed scratch space for a raw writer.
	atomic<idx_t> raw_writer_size {0};

	//! Partitions that are finalized during GetData
	vector<unique_ptr<AggregatePartition>> partitions;
	//! For keeping track of progress
	atomic<idx_t> finalize_done;

	//! Source scan policy and input size estimates.
	TupleDataPinProperties scan_pin_properties;
	//! Total count before combining
	idx_t count_before_combining;
	//! Total size in bytes of the partitions before combining
	idx_t size_before_combining;
	//! Maximum partition size if all unique
	idx_t max_partition_size;

	//! Cardinality observations merged from all local sinks.
	HyperLogLogP<8> combined_hll DUCKDB_GUARDED_BY(lock);
	bool combined_hll_complete DUCKDB_GUARDED_BY(lock) = true;
	//! Estimated groups per partition, or INVALID_INDEX to size from the input count.
	idx_t estimated_groups_per_partition = DConstants::INVALID_INDEX;
};

class RadixHTLocalSinkState : public LocalSinkState {
public:
	RadixHTLocalSinkState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);
	~RadixHTLocalSinkState() override;

public:
	//! Reset local execution state or prepare its hash table for spilling.
	void ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate);
	void PrepareForSpill(RadixHTGlobalSinkState &gstate);
	bool NeedsSpillPreparation(idx_t capacity) const;
	bool TrackLiveMemory(RadixHTGlobalSinkState &gstate);
	RadixHTSharedPressure CheckSharedPressure(const RadixHTGlobalSinkState &gstate, idx_t additional_bytes,
	                                          optional_ptr<const DataChunk> payload = nullptr);
	void PublishLiveMemory(const RadixHTGlobalSinkState &gstate);
	bool TryDeferInput(RadixHTGlobalSinkState &gstate, DataChunk &payload, const unsafe_vector<idx_t> &filter);
	void ResumeNativeSinkIfNeeded(RadixHTGlobalSinkState &gstate);
	void SealForDeferredInput(RadixHTGlobalSinkState &gstate);
	void ReleaseLiveMemory();

	//! Detach native rows or start appending new rows at a wider radix width.
	void DetachData(optional_idx next_radix_bits = optional_idx());

	//! Include earlier native rows when estimating growth and memory pressure.
	idx_t GetMaterializedCount() const;
	idx_t GetSizeInBytes() const;

public:
	//! Thread-local HT that is re-used after abandoning
	unique_ptr<GroupedAggregateHashTable> ht;
	//! Chunk with group columns
	DataChunk group_chunk;

	//! Whether this local state has already registered itself as active for the current iteration
	bool registered;
	//! Whether this local table has entered spilling or state export
	bool spilling = false;
	//! Sink capacity for this thread
	idx_t local_sink_capacity;
	//! Groups in the pointer table at Combine, used to size the next recursive iteration.
	idx_t combined_group_count = 0;
	//! Spillable size of the HT after it was last abandoned
	idx_t size_after_abandon = 0;

	//! Local partitioning and hash table adaptivity.
	RadixHTConfig::LocalState partitioning;
	RadixHTAdaptivity adaptivity;

	//! Group hash for deferred input. Replay buffered rows before inserting new native groups.
	unique_ptr<ChunkHasher> raw_hasher;

	//! Native and exported local contributions at their actual widths.
	unique_ptr<RadixHTContribution> contribution;

private:
	bool ReserveInputWriter(RadixHTGlobalSinkState &gstate, const DataChunk &groups, const DataChunk &payload,
	                        bool release_table) const;
	void BufferInput(RadixHTGlobalSinkState &gstate, DataChunk &groups, DataChunk &payload,
	                 const unsafe_vector<idx_t> &filter, optional_ptr<Vector> hashes = nullptr);
	void UpdateLiveMemory(idx_t spillable_size, idx_t arena_size);
	unique_ptr<AggregateHTLookupState> deferred_lookup;
	shared_ptr<RadixHTLiveMemory> live_memory;
	idx_t live_arena_bytes = 0;
	idx_t live_spillable_bytes = 0;
	optional_idx spill_capacity;

	//! Native rows detached during in-memory partition growth.
	idx_t detached_count = 0;
	idx_t detached_tuple_bytes = 0;
};

} // namespace duckdb
