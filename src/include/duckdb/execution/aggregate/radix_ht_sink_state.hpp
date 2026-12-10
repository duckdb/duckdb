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

namespace duckdb {

class RadixHTGlobalSinkState;
class RadixHTLocalSinkState;
class Pipeline;
struct AggregatePartition;

//! How aggregate state spilling and native row combining are allowed to interleave
enum class SpillPhase {
	//! Rows may still be combined natively, and the exported width may still grow beyond it
	NATIVE_ALLOWED,
	//! The exported width grew beyond the native width: every combine must export its rows
	EXPORTED_ONLY,
	//! Rows were combined natively: the exported width can no longer grow beyond the native width
	NATIVE_COMBINE_STARTED
};

//! Counts and charges local hash tables, including those retained by parked tasks.
struct RadixHTLiveMemory {
	atomic<idx_t> tables {0};
	atomic<idx_t> bytes {0};
};

class RadixHTGlobalSinkState : public GlobalSinkState {
public:
	RadixHTGlobalSinkState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);

	//! Destroys aggregate states (if multi-scan)
	~RadixHTGlobalSinkState() override;
	void Destroy();
	//! Minimum reservation to sink into HTs partitioned by the given radix bits
	idx_t CalculateMinimumReservation(idx_t radix_bits) const;
	//! Recomputes and publishes the reservation floor for the given radix bits
	void SetReservationFloor(ClientContext &context, idx_t radix_bits);
	//! Restarts the sink configuration for a recursive iteration and resets the floor to match
	void ResetConfigForNewIteration(ClientContext &context, idx_t scheduled_workers);

public:
	idx_t GetThreadLimit() const {
		return temporary_memory_state->GetReservation() / number_of_threads / 10 * 8;
	}
	idx_t GetSinkCapacity() const;
	bool IsExternal() const {
		return sink_mode != RadixHTSinkMode::NATIVE;
	}
	bool UsesCompactTables() const {
		const auto mode = sink_mode.load();
		return mode == RadixHTSinkMode::COMPACT_EXTERNAL || mode == RadixHTSinkMode::LATE_EXTERNAL;
	}
	//! Whether the sink can enter external mode after the producer width is frozen.
	bool CanSpillAfterCombine() const;
	//! Whether the aggregate arena may exceed the thread memory limit before the next check
	bool StatePressureExceeded(const RadixHTLocalSinkState &lstate) const;
	//! HT size without the arena when there is no spill plan: the arena then stays in memory whatever the sink does
	idx_t SpillableSize(GroupedAggregateHashTable &ht) const;

public:
	ClientContext &context;
	//! Temporary memory state for managing this hash table's memory usage
	unique_ptr<TemporaryMemoryState> temporary_memory_state;
	atomic<idx_t> minimum_reservation;

	//! Whether we've called Finalize
	bool finalized;
	//! Native, ordinary external, or compact external with optional finalize repartition.
	atomic<RadixHTSinkMode> sink_mode {RadixHTSinkMode::NATIVE};
	//! Whether the recursive runtime reset this sink for reuse across iterations
	atomic<bool> iteration_reused;
	//! Threads that have called Sink
	atomic<idx_t> active_threads;
	//! Number of threads (from TaskScheduler)
	const idx_t number_of_threads;
	//! Memory limit (from BufferManager)
	const idx_t memory_limit;
	//! Block size (from BufferManager)
	const idx_t block_alloc_size;
	//! Live table accounting for this sink and its local states.
	shared_ptr<RadixHTLiveMemory> live_memory;
	//! If any thread has called combine
	atomic<bool> any_combined;
	//! If any thread has called ht.Abandon() during Sink (meaning uncombined_data may have duplicates)
	atomic<bool> any_abandoned;

	//! The radix HT
	const RadixPartitionedHashTable &radix_ht;
	//! The spill metadata of the aggregate layout, set if the states can spill
	unique_ptr<AggregateStateSpillPlan> spill_plan;
	//! debug_force_external: also export every arena-backed state that has a spill plan
	const bool force_external;
	//! Config for partitioning
	RadixHTConfig config;

	//! Uncombined partitioned data that will be put into the AggregatePartitions
	unique_ptr<PartitionedTupleData> uncombined_data;
	//! Synchronizes the transition to exported-only aggregation with concurrent combines
	SpillPhase spill_phase DUCKDB_GUARDED_BY(lock);
	//! Uncombined exported data, aligned one-to-one with the partitions of uncombined_data
	vector<unique_ptr<ColumnDataCollection>> uncombined_exported_data;
	//! Allocators used during the Sink/Finalize
	vector<shared_ptr<ArenaAllocator>> stored_allocators;
	idx_t stored_allocators_size;

	//! Partitions that are finalized during GetData
	vector<unique_ptr<AggregatePartition>> partitions;
	//! For keeping track of progress
	atomic<idx_t> finalize_done;

	//! Pin properties when scanning
	TupleDataPinProperties scan_pin_properties;
	//! Total count before combining
	idx_t count_before_combining;
	//! Total size in bytes of the partitions before combining
	idx_t size_before_combining;
	//! Maximum partition size if all unique
	idx_t max_partition_size;

	//! Cardinality observations merged from all local sinks
	HyperLogLogP<8> combined_hll DUCKDB_GUARDED_BY(lock);
	bool combined_hll_complete DUCKDB_GUARDED_BY(lock) = true;
	//! Immutable source sizing hint; unknown preserves the input-count sizing
	idx_t estimated_groups_per_partition = DConstants::INVALID_INDEX;
	//! Allow for sketch error and uneven group counts across partitions
	static constexpr double FINALIZE_DISTINCT_HEADROOM = 2;
};

class RadixHTLocalSinkState : public LocalSinkState {
public:
	RadixHTLocalSinkState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);
	~RadixHTLocalSinkState() override;
	void ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate);
	bool NeedsSpillPreparation(idx_t capacity) const;
	void PrepareForSpill(RadixHTGlobalSinkState &gstate);
	bool TrackLiveMemory(RadixHTGlobalSinkState &gstate);
	bool ReserveLiveGrowth(const RadixHTGlobalSinkState &gstate, idx_t additional_bytes);
	void PublishLiveMemory(idx_t size);

private:
	void ReleaseLiveMemory();
	idx_t UpdateLiveMemory(idx_t size);

	//! The charge follows the local HT even when its pipeline task is parked.
	shared_ptr<RadixHTLiveMemory> live_memory;
	idx_t live_memory_bytes = 0;

public:
	//! Thread-local HT that is re-used after abandoning
	unique_ptr<GroupedAggregateHashTable> ht;
	//! Chunk with group columns
	DataChunk group_chunk;

	//! Whether this local state has already registered itself as active for the current iteration
	bool registered;
	//! Capacity requested when preparing this local table for spilling or state export.
	optional_idx spill_capacity;
	//! Sink capacity for this thread
	idx_t local_sink_capacity;
	//! Spillable size of the HT after it was last abandoned
	idx_t size_after_abandon = 0;
	//! Local observations for the shared partitioning policy
	RadixHTConfig::LocalState partitioning;
	//! Adaptivity policy for this local sink
	RadixHTAdaptivity adaptivity;
	//! Data that is abandoned ends up here (only if we're doing external aggregation)
	unique_ptr<PartitionedTupleData> abandoned_data;
	//! Exported abandoned aggregate states, aligned one-to-one with the partitions of abandoned_data
	vector<unique_ptr<ColumnDataCollection>> abandoned_exported_data;
};

} // namespace duckdb
