//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/radix_ht_sink_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/radix_partitioned_hashtable.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/execution/aggregate_state_spilling.hpp"
#include "duckdb/execution/radix_ht_adaptivity.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"

namespace duckdb {

class RadixHTGlobalSinkState;
class RadixHTLocalSinkState;
class Pipeline;

//! How aggregate state spilling and native row combining are allowed to interleave
enum class SpillPhase {
	//! Rows may still be combined natively, and the exported width may still grow beyond it
	NATIVE_ALLOWED,
	//! The exported width grew beyond the native width: every combine must export its rows
	EXPORTED_ONLY,
	//! Rows were combined natively: the exported width can no longer grow beyond the native width
	NATIVE_COMBINE_STARTED
};

//! Shared partitioning policy, memory limits and observations for a radix HT sink.
struct RadixHTConfig {
public:
	struct LocalState {
		//! Materialized rows this sink has already reported
		idx_t reported_materialized_rows = 0;
	};

	explicit RadixHTConfig(RadixHTGlobalSinkState &sink);

	void ResetForNewIteration(idx_t scheduled_workers);
	//! Record local work before memory pressure can move rows out of the HT.
	void ObserveMaterializedRows(LocalState &state, const GroupedAggregateHashTable &ht);
	//! Choose a partition count from the local data size and shared combine work.
	void AdaptToData(const GroupedAggregateHashTable &ht, optional_ptr<Pipeline> pipeline = nullptr);
	void SetRadixBits(const idx_t &radix_bits_p);
	bool SetRadixBitsToExternal(bool compact = false);
	idx_t GetRadixBits() const;
	idx_t GetMaximumSinkRadixBits() const;

private:
	void GrowForSize(idx_t data_size);
	void GrowForParallelism(idx_t local_radix_bits, optional_ptr<Pipeline> pipeline);
	idx_t RadixBitsForWork(double bytes, idx_t radix_bits, idx_t workers) const;
	idx_t PartitioningBytesPerPartition() const;
	void SetRadixBitsInternal(idx_t radix_bits_p, bool external, bool compact = false);
	idx_t InitialSinkRadixBits(idx_t num_threads) const;
	idx_t ExternalRadixBits(bool dynamic) const;
	idx_t MaximumSinkRadixBits() const;
	idx_t SinkCapacity() const;

private:
	//! The global sink state
	RadixHTGlobalSinkState &sink;

public:
	//! Width of tuples
	const idx_t row_width;
	//! Capacity of HTs during the Sink
	const idx_t sink_capacity;

private:
	//! Sink radix bits to initialize with
	static constexpr idx_t MAXIMUM_INITIAL_SINK_RADIX_BITS = 4;

public:
	//! Maximum Sink radix bits (independent of threads)
	static constexpr idx_t MAXIMUM_FINAL_SINK_RADIX_BITS = 8;

private:
	//! Initial radix bits for this sink or recursive iteration
	idx_t initial_sink_radix_bits;
	//! Current thread-global sink radix bits
	atomic<idx_t> sink_radix_bits;
	//! Maximum Sink radix bits (set based on number of threads, if not external)
	const idx_t maximum_sink_radix_bits;
	//! Cumulative materialized rows reported at local adaptation boundaries
	PaddedAtomic<idx_t> materialized_rows {0};

	//! Coarse relative cost of hash combining versus copying tuple bytes
	static constexpr double FINALIZE_TO_COPY_COST_RATIO = 4;
	//! Limit extrapolation while only a small part of the source has been consumed.
	static constexpr double MAXIMUM_WORK_ESTIMATE_MULTIPLIER = 16;

	//! Thresholds at which we reduce the sink radix bits
	//! This needed to reduce cache misses when we have very wide rows
	static constexpr idx_t ROW_WIDTH_THRESHOLD_ONE = 32;
	static constexpr idx_t ROW_WIDTH_THRESHOLD_TWO = 64;

public:
	//! If we have this many or less threads, we grow the HT, otherwise we abandon
	static constexpr idx_t GROW_STRATEGY_THREAD_THRESHOLD = 2;
	//! If we fill this many blocks per partition, we trigger a repartition
	static constexpr double BLOCK_FILL_FACTOR = 0.5;
	//! By how many bits to repartition if a repartition is triggered
	static constexpr idx_t REPARTITION_RADIX_BITS = 2;
	//! Thread-limit divisor for state export and exported partition sizing
	static constexpr idx_t AGGREGATE_STATE_SPILL_DIVISOR = 8;
	//! Arena share of the thread limit once the thread spills
	static constexpr idx_t AGGREGATE_STATE_PRESSURE_DIVISOR = 2;
	//! Estimated memory amplification when importing exported states
	static constexpr idx_t EXPORTED_STATE_MEMORY_MULTIPLIER = 2;
	//! Minimum amount of data to combine and scan per thread in the Source phase
	static constexpr idx_t MINIMUM_SOURCE_BYTES_PER_THREAD = 262144;
};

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
	//! Whether we are doing an external aggregation
	atomic<bool> external;
	//! Use smaller external hash tables when live local states outnumber workers.
	atomic<bool> compact_external {false};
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
