//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_config.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

class GroupedAggregateHashTable;
class PartitionedTupleData;
class RadixHTGlobalSinkState;
class Pipeline;

//! Aggregate sink modes determine lookup capacity and whether finalize can repartition.
enum class RadixHTSinkMode { NATIVE, EXTERNAL, COMPACT_EXTERNAL, LATE_EXTERNAL };

//! Shared pressure comes from overlapping local tables.
enum class RadixHTSpillReason { LOCAL_PRESSURE, SHARED_PRESSURE };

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
	bool SetRadixBitsToExternal(RadixHTSpillReason reason = RadixHTSpillReason::LOCAL_PRESSURE);
	idx_t GetRadixBits() const;
	idx_t GetMaximumSinkRadixBits() const;
	idx_t FinalizeRadixBits(const PartitionedTupleData &data, idx_t reservation) const;

private:
	void GrowForSize(idx_t data_size);
	void GrowForParallelism(idx_t local_radix_bits, optional_ptr<Pipeline> pipeline);
	idx_t RadixBitsForWork(double bytes, idx_t radix_bits, idx_t workers) const;
	idx_t PartitioningBytesPerPartition() const;
	void SetRadixBitsInternal(idx_t radix_bits_p, RadixHTSinkMode requested_mode);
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

} // namespace duckdb
