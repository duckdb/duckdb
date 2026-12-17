//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_config.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/atomic.hpp"

namespace duckdb {

class GroupedAggregateHashTable;
class RadixHTGlobalSinkState;

//! Sink modes can only advance in this order until the next iteration.
enum class RadixHTSinkMode { NATIVE, EXTERNAL, COMPACT_EXTERNAL };

//! Shared partitioning policy, memory limits and observations for a radix HT sink.
struct RadixHTConfig {
public:
	struct LocalState {
		//! Materialized rows this sink has already reported
		idx_t reported_materialized_rows = 0;
	};

public:
	explicit RadixHTConfig(RadixHTGlobalSinkState &sink);

public:
	//! Restart and observe the work performed by local sinks.
	void ResetForNewIteration(idx_t scheduled_workers);
	//! Record local work before memory pressure can move rows out of the HT.
	void ObserveMaterializedRows(LocalState &state, const GroupedAggregateHashTable &ht);

	//! Choose a partition count from the local data size and shared combine work.
	void AdaptToData(const GroupedAggregateHashTable &ht);
	void SetRadixBits(const idx_t &radix_bits_p);
	void SetRadixBitsToExternal(RadixHTSinkMode mode = RadixHTSinkMode::EXTERNAL);

	static idx_t UsableMemory(idx_t reservation) {
		return reservation / 10 * 8;
	}
	static idx_t RequiredReservation(idx_t demand) {
		return (demand / 8 + (demand % 8 != 0)) * 10;
	}

	//! Current and maximum sink partition widths.
	idx_t GetRadixBits() const;
	idx_t FinalizeRadixBits(idx_t bits) const;
	idx_t GetMaximumSinkRadixBits() const;

private:
	//! Grow the partitioning policy using size, parallel work and available memory.
	void GrowForSize(idx_t data_size);
	void GrowForParallelism();
	idx_t RadixBitsForWork(double bytes, idx_t radix_bits, idx_t workers) const;
	idx_t PartitioningBytesPerPartition() const;
	void SetRadixBitsInternal(idx_t radix_bits_p, RadixHTSinkMode requested_mode);

	//! Initial capacity and radix limits for this sink.
	idx_t InitialSinkRadixBits(idx_t num_threads) const;
	idx_t ExternalRadixBits(bool dynamic) const;
	idx_t MaximumSinkRadixBits() const;
	idx_t SinkCapacity() const;

private:
	//! The global sink state
	RadixHTGlobalSinkState &sink;

public:
	//! Tuple width and initial hash table capacity.
	const idx_t row_width;
	const idx_t sink_capacity;

	//! Maximum Sink radix bits (independent of threads)
	static constexpr idx_t MAXIMUM_FINAL_SINK_RADIX_BITS = 8;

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
	//! Allow for sketch error and uneven group counts across partitions.
	static constexpr double FINALIZE_DISTINCT_HEADROOM = 2;

private:
	//! Partition widths for this iteration and work reported by its local sinks.
	idx_t initial_sink_radix_bits;
	atomic<idx_t> sink_radix_bits;
	const idx_t maximum_sink_radix_bits;
	PaddedAtomic<idx_t> materialized_rows {0};

	//! Initial partition limit and row widths at which fewer partitions reduce cache misses.
	static constexpr idx_t MAXIMUM_INITIAL_SINK_RADIX_BITS = 4;
	static constexpr idx_t ROW_WIDTH_THRESHOLD_ONE = 32;
	static constexpr idx_t ROW_WIDTH_THRESHOLD_TWO = 64;

	//! Relative combine cost when selecting source parallelism.
	static constexpr double FINALIZE_TO_COPY_COST_RATIO = 4;
};

} // namespace duckdb
