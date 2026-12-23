#include "duckdb/execution/aggregate/radix_ht_config.hpp"
#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

RadixHTConfig::RadixHTConfig(RadixHTGlobalSinkState &sink_p)
    : sink(sink_p), row_width(sink.radix_ht.GetLayout().GetRowWidth()), sink_capacity(SinkCapacity()),
      initial_sink_radix_bits(InitialSinkRadixBits(sink.number_of_threads)), sink_radix_bits(initial_sink_radix_bits),
      maximum_sink_radix_bits(MaximumSinkRadixBits()) {
	static_assert(MAXIMUM_INITIAL_SINK_RADIX_BITS <= MAXIMUM_FINAL_SINK_RADIX_BITS,
	              "Initial sink radix bits exceed the final limit");
	static_assert(MAXIMUM_FINAL_SINK_RADIX_BITS <= RadixPartitioning::MAX_RADIX_BITS,
	              "Sink radix bits exceed radix partitioning support");
}

void RadixHTConfig::ResetForNewIteration(const idx_t scheduled_workers) {
	// Recursive iterations mostly run few workers over small frontiers: size the restart from the
	// workers the scheduler actually assigns instead of the thread-count-sized default, down to a
	// single partition for serial iterations. SetRadixBits grows the configuration again when an
	// iteration carries enough data.
	initial_sink_radix_bits = InitialSinkRadixBits(MaxValue<idx_t>(scheduled_workers, 1));
	sink_radix_bits = initial_sink_radix_bits;
	materialized_rows = 0;
}

// Budget row blocks and optional heap or exported-state blocks across workers, with headroom for repartitioning.
idx_t RadixHTConfig::PartitioningBytesPerPartition() const {
	const idx_t blocks_per_partition = sink.radix_ht.GetLayout().AllConstant() && !sink.spill_plan ? 2 : 4;
	return sink.number_of_threads * sink.block_alloc_size * blocks_per_partition;
}

void RadixHTConfig::SetRadixBits(const idx_t &radix_bits_p) {
	const auto requested_bits = MinValue(maximum_sink_radix_bits, radix_bits_p);
	// Reserve extra partitions only for workers that have started sinking.
	const auto workers = MaxValue<idx_t>(MinValue(sink.number_of_threads, sink.active_threads.load()), 1);
	const auto reserve_bits = MinValue(requested_bits, RadixPartitioning::RadixBits(workers) - 1);
	const auto required = RadixPartitioning::NumberOfPartitions(reserve_bits) * PartitioningBytesPerPartition();
	auto &memory = *sink.temporary_memory_state;
	const auto should_reserve = [&](const idx_t bits) {
		return reserve_bits > bits && !sink.IsExternal() && required > memory.GetRemainingSize();
	};
	auto available_bits = ExternalRadixBits(true);
	if (should_reserve(available_bits)) {
		const annotated_lock_guard<annotated_mutex> guard {sink.lock};
		available_bits = ExternalRadixBits(true);
		if (should_reserve(available_bits)) {
			// Request more space when the current reservation limits parallelism.
			memory.SetRemainingSizeAndUpdateReservation(sink.context.GetContext(), required);
			available_bits = ExternalRadixBits(true);
		}
	}
	SetRadixBitsInternal(MinValue(requested_bits, available_bits), RadixHTSinkMode::NATIVE);
}

void RadixHTConfig::ObserveMaterializedRows(LocalState &state, const GroupedAggregateHashTable &ht) {
	if (sink.IsExternal()) {
		return;
	}
	const auto rows = ht.GetMaterializedCount();
	D_ASSERT(rows >= state.reported_materialized_rows);
	materialized_rows.fetch_add(rows - state.reported_materialized_rows, std::memory_order_relaxed);
	state.reported_materialized_rows = rows;
}

void RadixHTConfig::AdaptToData(const GroupedAggregateHashTable &ht) {
	const auto &layout = ht.GetPartitionedData().GetLayout();
	auto data_size = ht.GetMaterializedCount() * layout.GetRowWidth();
	if (!layout.AllConstant() && RadixPartitioning::NumberOfPartitions(GetRadixBits()) < sink.number_of_threads) {
		// Include heap bytes when additional partitions can expose more parallelism.
		data_size = ht.GetMaterializedSize();
	}
	GrowForSize(data_size);
	if (!sink.IsExternal()) {
		GrowForParallelism();
	}
}

void RadixHTConfig::GrowForSize(const idx_t data_size) {
	// Earlier parallelism-driven growth must not lower the size-driven minimum.
	auto bits = initial_sink_radix_bits;
	const auto threshold = LossyNumericCast<idx_t>(BLOCK_FILL_FACTOR * static_cast<double>(sink.block_alloc_size));
	while (bits < maximum_sink_radix_bits && (data_size >> bits) > threshold) {
		bits += REPARTITION_RADIX_BITS;
	}
	const auto current_bits = GetRadixBits();
	if (bits > current_bits) {
		SetRadixBits(MinValue(bits, current_bits + REPARTITION_RADIX_BITS));
	}
}

void RadixHTConfig::GrowForParallelism() {
	const auto rows = materialized_rows.load(std::memory_order_relaxed);
	const auto workers = MaxValue<idx_t>(MinValue(sink.number_of_threads, sink.active_threads.load()), 1);
	const auto bytes = static_cast<double>(rows) * static_cast<double>(row_width);
	const auto target = RadixBitsForWork(bytes, GetRadixBits(), workers);
	if (target > GetRadixBits()) {
		SetRadixBits(target);
	}
}

idx_t RadixHTConfig::RadixBitsForWork(const double bytes, idx_t target, const idx_t workers) const {
	const auto limit = MinValue(GetMaximumSinkRadixBits(), RadixPartitioning::RadixBits(workers) - 1);
	const auto source_workers =
	    MinValue<double>(static_cast<double>(workers), MaxValue<double>(bytes / MINIMUM_SOURCE_BYTES_PER_THREAD, 1));
	while (target < limit) {
		const idx_t partitions = idx_t(1) << target;
		const idx_t next = 2 * partitions;
		if (static_cast<double>(next) > source_workers) {
			break;
		}
		// Compare shorter parallel combining with row copies and additional output buffers.
		const auto saved =
		    FINALIZE_TO_COPY_COST_RATIO * (bytes / static_cast<double>(partitions) - bytes / static_cast<double>(next));
		const auto copy = bytes / static_cast<double>(workers);
		const auto buffers = static_cast<double>(next - partitions) *
		                     static_cast<double>(PartitioningBytesPerPartition()) /
		                     static_cast<double>(2 * sink.number_of_threads);
		if (saved <= copy + buffers) {
			break;
		}
		target++;
	}
	return target;
}

void RadixHTConfig::SetRadixBitsToExternal(RadixHTSinkMode mode) {
	D_ASSERT(mode != RadixHTSinkMode::NATIVE);
	SetRadixBitsInternal(ExternalRadixBits(true), mode);
}

// Producers that started before contention may have no sketch. Read only their stored hashes.
static void ObserveHashes(ClientContext &context, TupleDataCollection &rows, HyperLogLogP<8> &hll) {
	TupleDataScanState state;
	rows.InitializeScan(state, {rows.GetLayout().ColumnCount() - 1}, TupleDataPinProperties::UNPIN_AFTER_DONE);
	DataChunk chunk;
	rows.InitializeScanChunk(state, chunk);
	while (rows.Scan(state, chunk)) {
		context.FastInterruptCheck();
		hll.Update(chunk.data[0]);
	}
}

idx_t RadixHTConfig::FinalizeRadixBits(idx_t bits) const {
	// Individually small scans can leave more variable-width data than one final table can hold.
	const auto variable = !sink.radix_ht.GetLayout().AllConstant();
	const auto native = !sink.IsExternal() && variable && sink.live_memory &&
	                    sink.contributions.size() > sink.number_of_threads && !sink.retained_arena_size.load();
	if (sink.spill_plan || (!native && sink.sink_mode != RadixHTSinkMode::COMPACT_EXTERNAL)) {
		return bits;
	}
	const auto limit = MaxValue(bits, ExternalRadixBits(true));
	if (bits == limit || sink.raw_writer_size || sink.retained_arena_size.load()) {
		return limit;
	}

	// Size one final hash table. The source limits concurrency to the available reservation.
	HyperLogLogP<8> hll;
	{
		const annotated_lock_guard<annotated_mutex> guard {sink.lock};
		hll.Merge(sink.combined_hll);
	}
	idx_t rows = 0;
	idx_t bytes = 0;
	for (const auto &input : sink.contributions) {
		for (const auto &partitions : input->native) {
			for (const auto &partition : partitions) {
				for (const auto &data : partition) {
					auto &source = data->Rows();
					rows += source.Count();
					bytes += source.SizeInBytes();
					if (!variable && !input->in_combined_hll) {
						ObserveHashes(sink.context, source, hll);
					}
				}
			}
		}
	}
	if (!rows) {
		return bits;
	}
	const auto budget = UsableMemory(
	    native ? sink.memory_limit : MinValue(sink.memory_limit, sink.temporary_memory_state->GetReservation()));
	// Repeated short keys can hide distinct long keys. Only discount repeats for fixed-width rows.
	const auto estimate =
	    variable
	        ? rows
	        : MinValue(rows, LossyNumericCast<idx_t>(FINALIZE_DISTINCT_HEADROOM * static_cast<double>(hll.Count())));
	const auto row_size = bytes / rows + (bytes % rows != 0);
	while (bits < limit) {
		const auto count = (estimate + RadixPartitioning::NumberOfPartitions(bits) - 1) >> bits;
		const auto pointers = GroupedAggregateHashTable::GetCapacityForCount(count) * sizeof(ht_entry_t);
		if (pointers <= budget && count <= (budget - pointers) / row_size) {
			break;
		}
		bits++;
	}
	return bits;
}

idx_t RadixHTConfig::GetRadixBits() const {
	return sink_radix_bits;
}

idx_t RadixHTConfig::GetMaximumSinkRadixBits() const {
	return maximum_sink_radix_bits;
}

void RadixHTConfig::SetRadixBitsInternal(const idx_t radix_bits_p, RadixHTSinkMode requested_mode) {
	const auto external = requested_mode != RadixHTSinkMode::NATIVE;
	if (!external && sink_radix_bits > radix_bits_p) {
		return;
	}

	const annotated_lock_guard<annotated_mutex> guard {sink.lock};
	if (!external && sink_radix_bits > radix_bits_p) {
		return;
	}

	// Defer widening until parked producers have released their append buffers.
	const auto compact =
	    requested_mode == RadixHTSinkMode::COMPACT_EXTERNAL || sink.sink_mode == RadixHTSinkMode::COMPACT_EXTERNAL;
	const auto current = sink_radix_bits.load();
	const auto radix_bits = compact && !sink.spill_plan ? current : MaxValue(radix_bits_p, current);
	if (external) {
		const auto partition_multiplier =
		    RadixPartitioning::NumberOfPartitions(radix_bits) / RadixPartitioning::NumberOfPartitions(sink_radix_bits);
		sink.minimum_reservation = sink.minimum_reservation * partition_multiplier;
	} else if (sink.iteration_reused && radix_bits > sink_radix_bits) {
		// A recursive iteration can restart below the maximum partition count: growing the partitions
		// grows the working set, so the reservation floor must cover the new configuration again.
		sink.minimum_reservation =
		    MaxValue<idx_t>(sink.minimum_reservation, sink.CalculateMinimumReservation(radix_bits));
	}
	if (sink.iteration_reused) {
		// Publish the raised floor. UpdateSinkReservation can have published a larger minimum under this
		// lock, so never lower the published value here. Ordinary (non-reused) sinks keep their floor
		// private, as before.
		auto &temporary_memory_state = *sink.temporary_memory_state;
		temporary_memory_state.SetMinimumReservation(
		    MaxValue<idx_t>(temporary_memory_state.GetMinimumReservation(), sink.minimum_reservation));
	}

	sink_radix_bits = radix_bits;
	if (requested_mode > sink.sink_mode.load()) {
		sink.sink_mode = requested_mode;
	}
}

idx_t RadixHTConfig::InitialSinkRadixBits(const idx_t num_threads) const {
	return MinValue(RadixPartitioning::RadixBitsOfPowerOfTwo(NextPowerOfTwo(num_threads)),
	                MAXIMUM_INITIAL_SINK_RADIX_BITS);
}

idx_t RadixHTConfig::ExternalRadixBits(const bool dynamic) const {
	// Going to many partitions is great for reducing memory usage during the GetData phase
	// However, we can't go to, e.g., 256 partitions when we have 8 threads and 200 MiB of memory
	// Because we'll have too many pages in memory to do the partitioning in the first place

	const auto reservation = sink.temporary_memory_state->GetReservation();
	// An unspillable arena cannot fund a larger partitioning working set.
	const auto use_reservation = dynamic && (sink.spill_plan || reservation <= sink.memory_limit);
	const auto gross_limit = use_reservation ? reservation : sink.memory_limit / 2;
	const auto retained = sink.retained_arena_size.load();
	const auto memory_limit = gross_limit - MinValue(gross_limit, retained);
	const auto max_partitions = memory_limit / PartitioningBytesPerPartition();

	// Compute number of bits, rounded down, at least as much as initial bits
	const auto bits =
	    MaxValue(RadixPartitioning::RadixBits(max_partitions) - 1, InitialSinkRadixBits(sink.number_of_threads));

	// Avoid returning 0 or underflowed bits
	if (max_partitions == 0 || bits == 0) {
		return 1;
	}

	// Capped by global maximum
	return MinValue(bits, MAXIMUM_FINAL_SINK_RADIX_BITS);
}

idx_t RadixHTConfig::MaximumSinkRadixBits() const {
	if (sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD) {
		return InitialSinkRadixBits(sink.number_of_threads); // Don't repartition unless we go external
	}
	// If rows are very wide we have to reduce the number of partitions, otherwise cache misses get out of hand
	idx_t bits = DConstants::INVALID_INDEX;
	if (row_width >= ROW_WIDTH_THRESHOLD_TWO) {
		bits = MAXIMUM_FINAL_SINK_RADIX_BITS - 2;
	} else if (row_width >= ROW_WIDTH_THRESHOLD_ONE) {
		bits = MAXIMUM_FINAL_SINK_RADIX_BITS - 1;
	} else {
		bits = MAXIMUM_FINAL_SINK_RADIX_BITS;
	}
	if (sink.radix_ht.GetLayout().AllConstant()) {
		// Allow enough fixed-width partitions to keep the available workers busy.
		bits = MaxValue(bits, RadixPartitioning::RadixBitsOfPowerOfTwo(NextPowerOfTwo(sink.number_of_threads)));
	}
	// Capped by external radix bits
	return MinValue(bits, ExternalRadixBits(false));
}

idx_t RadixHTConfig::SinkCapacity() const {
	if (sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD) {
		// Grow strategy, start off a bit bigger
		return 262144;
	}
	// Start with a small local table and grow when repeated groups justify it
	return 32768;
}

} // namespace duckdb
