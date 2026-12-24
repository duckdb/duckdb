#include "duckdb/common/once_flag.hpp"
#include "duckdb/common/types/null_value.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/function/compression/compression.hpp"
#include "duckdb/function/compression_function.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/compression/compression_segment_reader.hpp"
#include "duckdb/storage/compression/standard_compression_state.hpp"
#include "duckdb/storage/table/column_data_checkpointer.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/scan_state.hpp"

#include <algorithm>
#include <functional>

namespace duckdb {

using rle_count_t = uint16_t;

template <class T>
bool RLEValueEqual(const T &lhs, const T &rhs) {
	return lhs == rhs;
}

template <>
bool RLEValueEqual(const float &lhs, const float &rhs) {
	// IEEE == collapses +0 and -0; compare the bit pattern instead.
	return Load<uint32_t>(const_data_ptr_cast(&lhs)) == Load<uint32_t>(const_data_ptr_cast(&rhs));
}

template <>
bool RLEValueEqual(const double &lhs, const double &rhs) {
	return Load<uint64_t>(const_data_ptr_cast(&lhs)) == Load<uint64_t>(const_data_ptr_cast(&rhs));
}

//===--------------------------------------------------------------------===//
// Analyze
//===--------------------------------------------------------------------===//
struct EmptyRLEWriter {
	template <class VALUE_TYPE>
	static void Operation(VALUE_TYPE value, rle_count_t count, void *dataptr, bool is_null) {
	}
};

template <class T>
struct RLEState {
	RLEState() : seen_count(0), last_value(NullValue<T>()), last_seen_count(0), dataptr(nullptr) {
	}

	idx_t seen_count;
	T last_value;
	rle_count_t last_seen_count;
	void *dataptr;
	bool all_null = true;

public:
	template <class OP>
	void Flush() {
		OP::template Operation<T>(last_value, last_seen_count, dataptr, all_null);
	}

	template <class OP = EmptyRLEWriter>
	void Update(const T *data, ValidityMask &validity, idx_t idx) {
		if (validity.RowIsValid(idx)) {
			if (all_null) {
				// no value seen yet
				// assign the current value, and increment the seen_count
				// note that we increment last_seen_count rather than setting it to 1
				// this is intentional: this is the first VALID value we see
				// but it might not be the first value in case of nulls!
				last_value = data[idx];
				seen_count++;
				last_seen_count++;
				all_null = false;
			} else if (RLEValueEqual(last_value, data[idx])) {
				// the last value is identical to this value: increment the last_seen_count
				last_seen_count++;
			} else {
				// the values are different
				// issue the callback on the last value
				// edge case: if a value has exactly 2^16 repeated values, we can end up here with last_seen_count = 0
				if (last_seen_count > 0) {
					Flush<OP>();
					seen_count++;
				}

				// increment the seen_count and put the new value into the RLE slot
				last_value = data[idx];
				last_seen_count = 1;
			}
		} else {
			// NULL value: we merely increment the last_seen_count
			last_seen_count++;
		}
		if (last_seen_count == NumericLimits<rle_count_t>::Maximum()) {
			// we have seen the same value so many times in a row we are at the limit of what fits in our count
			// write away the value and move to the next value
			Flush<OP>();
			last_seen_count = 0;
			seen_count++;
		}
	}
};

template <class T>
struct RLEAnalyzeState : public AnalyzeState {
	explicit RLEAnalyzeState(BlockManager &block_manager) : AnalyzeState(block_manager) {
	}

	RLEState<T> state;
};

template <class T>
unique_ptr<AnalyzeState> RLEInitAnalyze(ColumnData &col_data, PhysicalType type) {
	return make_uniq<RLEAnalyzeState<T>>(col_data.GetBlockManager());
}

template <class T>
bool RLEAnalyze(AnalyzeState &state, const Vector &input) {
	auto &rle_state = state.template Cast<RLEAnalyzeState<T>>();
	UnifiedVectorFormat vdata;
	input.ToUnifiedFormat(vdata);

	auto data = UnifiedVectorFormat::GetData<T>(vdata);
	const auto count = input.size();
	for (idx_t i = 0; i < count; i++) {
		auto idx = vdata.sel->get_index(i);
		rle_state.state.Update(data, vdata.validity, idx);
	}
	return true;
}

template <class T>
idx_t RLEFinalAnalyze(AnalyzeState &state) {
	auto &rle_state = state.template Cast<RLEAnalyzeState<T>>();
	return (sizeof(rle_count_t) + sizeof(T)) * rle_state.state.seen_count;
}

//===--------------------------------------------------------------------===//
// Compress
//===--------------------------------------------------------------------===//
struct RLEConstants {
	static constexpr const idx_t RLE_HEADER_SIZE = sizeof(uint64_t);
};

template <class T, bool WRITE_STATISTICS>
struct RLECompressState : public StandardCompressionState {
	explicit RLECompressState(ColumnDataCheckpointData &checkpoint_data_p)
	    : StandardCompressionState(checkpoint_data_p, CompressionType::COMPRESSION_RLE) {
		CreateEmptySegment();

		state.dataptr = (void *)this;
		max_rle_count = MaxRLECount();
	}

	struct RLEWriter {
		template <class VALUE_TYPE>
		static void Operation(VALUE_TYPE value, rle_count_t count, void *dataptr, bool is_null) {
			auto state = reinterpret_cast<RLECompressState<T, WRITE_STATISTICS> *>(dataptr);
			state->WriteValue(value, count, is_null);
		}
	};

	idx_t MaxRLECount() {
		auto entry_size = sizeof(T) + sizeof(rle_count_t);
		return AlignValueFloor((info.GetBlockSize() - RLEConstants::RLE_HEADER_SIZE) / entry_size);
	}

	void CreateEmptySegment() {
		CreateAndPinNewSegment();
	}

	void Append(UnifiedVectorFormat &vdata, idx_t count) {
		auto data = UnifiedVectorFormat::GetData<T>(vdata);
		for (idx_t i = 0; i < count; i++) {
			auto idx = vdata.sel->get_index(i);
			if (WRITE_STATISTICS && !vdata.validity.RowIsValid(idx)) {
				stats_writer.SetHasNull();
			}
			state.template Update<RLECompressState<T, WRITE_STATISTICS>::RLEWriter>(data, vdata.validity, idx);
		}
	}

	void WriteValue(T value, rle_count_t count, bool is_null) {
		// write the RLE entry
		auto handle_ptr = handle.GetDataMutable() + RLEConstants::RLE_HEADER_SIZE;
		auto data_pointer = reinterpret_cast<T *>(handle_ptr);
		auto index_pointer = reinterpret_cast<rle_count_t *>(handle_ptr + max_rle_count * sizeof(T));
		data_pointer[entry_count] = value;
		index_pointer[entry_count] = count;
		entry_count++;

		// update meta data
		if (WRITE_STATISTICS) {
			if (!is_null) {
				stats_writer.Update(value);
			} else {
				stats_writer.SetHasNull();
			}
		}
		current_segment->count += count;

		if (entry_count == max_rle_count) {
			// we have finished writing this segment: flush it and create a new segment
			FlushSegment();
			CreateEmptySegment();
			entry_count = 0;
		}
	}

	void FlushSegment() {
		// flush the segment
		// we compact the segment by moving the counts so they are directly next to the values
		idx_t counts_size = sizeof(rle_count_t) * entry_count;
		idx_t original_rle_offset = RLEConstants::RLE_HEADER_SIZE + max_rle_count * sizeof(T);
		idx_t minimal_rle_offset = RLEConstants::RLE_HEADER_SIZE + sizeof(T) * entry_count;
		idx_t aligned_rle_offset = AlignValue(minimal_rle_offset);
		idx_t total_segment_size = aligned_rle_offset + counts_size;
		auto data_ptr = handle.GetDataMutable();
		if (aligned_rle_offset > minimal_rle_offset) {
			memset(data_ptr + minimal_rle_offset, 0, aligned_rle_offset - minimal_rle_offset);
		}
		memmove(data_ptr + aligned_rle_offset, data_ptr + original_rle_offset, counts_size);
		// store the final RLE offset within the segment
		Store<uint64_t>(aligned_rle_offset, data_ptr);

		FlushCurrentSegment(stats_writer, total_segment_size);
	}

	void Finalize() {
		state.template Flush<RLECompressState<T, WRITE_STATISTICS>::RLEWriter>();

		FlushSegment();
		current_segment.reset();
	}

	RLEState<T> state;
	StatsWriter<T> stats_writer;
	idx_t entry_count = 0;
	idx_t max_rle_count;
};

template <class T, bool WRITE_STATISTICS>
unique_ptr<CompressionState> RLEInitCompression(ColumnDataCheckpointData &checkpoint_data,
                                                unique_ptr<AnalyzeState> state) {
	return make_uniq<RLECompressState<T, WRITE_STATISTICS>>(checkpoint_data);
}

template <class T, bool WRITE_STATISTICS>
void RLECompress(CompressionState &state_p, const Vector &scan_vector) {
	auto &state = state_p.Cast<RLECompressState<T, WRITE_STATISTICS>>();
	UnifiedVectorFormat vdata;
	scan_vector.ToUnifiedFormat(vdata);

	state.Append(vdata, scan_vector.size());
}

template <class T, bool WRITE_STATISTICS>
void RLEFinalizeCompress(CompressionState &state_p) {
	auto &state = state_p.Cast<RLECompressState<T, WRITE_STATISTICS>>();
	state.Finalize();
}

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
[[noreturn]] static void ThrowRLECountOffsetInvalid() {
	throw DataCorruptionException("Corrupted RLE segment: rle_count_offset is corrupted");
}

[[noreturn]] static void ThrowRLERunCountArrayExhausted() {
	throw DataCorruptionException("Corrupted RLE segment: run counts do not cover the segment row count");
}

[[noreturn]] static void ThrowRLERunCountExceedsRemaining(rle_count_t run_count, idx_t remaining_count) {
	throw DataCorruptionException("Corrupted RLE segment: run count %d exceeds the remaining row count %d", run_count,
	                              remaining_count);
}

struct RLESegmentState : public CompressedSegmentState {
	static constexpr idx_t CHECKPOINT_STRIDE = 64;

	OnceFlag initialized;
	//! Number of runs validated to cover the segment row count.
	idx_t validated_entry_count = 0;
	//! Cumulative row offset at run (i + 1) * CHECKPOINT_STRIDE.
	vector<idx_t> checkpoint_row_offsets;

	void EnsureInitialized(unsafe_array_ptr<const rle_count_t> run_counts, idx_t entry_capacity, idx_t segment_count) {
		initialized.Call([&]() {
			vector<idx_t> offsets;
			if (entry_capacity > CHECKPOINT_STRIDE && segment_count > 0) {
				offsets.reserve((entry_capacity - 1) / CHECKPOINT_STRIDE);
			}
			idx_t entry_count = 0;
			idx_t remaining = segment_count;
			idx_t cumulative_rows = 0;
			while (remaining > 0 && entry_capacity - entry_count >= CHECKPOINT_STRIDE) {
				uint32_t batch_count = 0;
				for (idx_t i = 0; i < CHECKPOINT_STRIDE; i++) {
					batch_count += run_counts[entry_count + i];
				}
				if (batch_count >= remaining) {
					break;
				}
				remaining -= batch_count;
				cumulative_rows += batch_count;
				entry_count += CHECKPOINT_STRIDE;
				offsets.push_back(cumulative_rows);
			}
			while (remaining > 0) {
				if (entry_count >= entry_capacity) {
					ThrowRLERunCountArrayExhausted();
				}
				auto run_count = run_counts[entry_count];
				if (run_count > remaining) {
					ThrowRLERunCountExceedsRemaining(run_count, remaining);
				}
				remaining -= run_count;
				entry_count++;
			}
			validated_entry_count = entry_count;
			if (!offsets.empty()) {
				checkpoint_row_offsets = std::move(offsets);
			}
		});
	}
};

static unique_ptr<CompressedSegmentState> RLEInitSegment(ColumnSegment &, block_id_t,
                                                         optional_ptr<ColumnSegmentState>) {
	return make_uniq<RLESegmentState>();
}

template <class T>
struct RLEScanState : public SegmentScanState {
	struct ValidatedRun {
		T value;
		rle_count_t length;
	};

	struct SegmentLayout {
		SegmentLayout(unsafe_array_ptr<const T> values_p, unsafe_array_ptr<const rle_count_t> run_counts_p,
		              idx_t entry_capacity_p, idx_t segment_count)
		    : values(values_p), run_counts(run_counts_p), entry_capacity(entry_capacity_p), validated_entry_count(0),
		      unvalidated_row_count(segment_count) {
		}

		//! Validate enough runs to cover every row in the segment.
		idx_t ValidateAllRuns() {
			ValidateUntil(0);
			return validated_entry_count;
		}

		//! Read a run covered by the range validated before scanning, selecting or skipping.
		ValidatedRun GetValidatedRun(idx_t entry_index) const {
			D_ASSERT(entry_index < validated_entry_count);
			return {values[entry_index], run_counts[entry_index]};
		}

		rle_count_t GetValidatedRunLength(idx_t entry_index) const {
			D_ASSERT(entry_index < validated_entry_count);
			return run_counts[entry_index];
		}

		//! Return the first validated_run_count run values.
		unsafe_array_ptr<const T> GetRunValues(idx_t validated_run_count) const {
			D_ASSERT(validated_run_count <= validated_entry_count);
			return values.SubArray(0, validated_run_count);
		}

		unsafe_array_ptr<const rle_count_t> GetRunCounts() const {
			return run_counts;
		}

		idx_t GetEntryCapacity() const {
			return entry_capacity;
		}

		void MarkAllRunsValidated(idx_t run_count) {
			D_ASSERT(run_count <= entry_capacity);
			D_ASSERT(run_count >= validated_entry_count);
			validated_entry_count = run_count;
			unvalidated_row_count = 0;
		}

		//! Validate through the requested remaining-row count before decoding.
		void ValidateUntil(idx_t remaining) {
			static constexpr idx_t BATCH_SIZE = 32;
			while (unvalidated_row_count > remaining && entry_capacity - validated_entry_count >= BATCH_SIZE) {
				uint32_t batch_count = 0;
				for (idx_t i = 0; i < BATCH_SIZE; i++) {
					batch_count += run_counts[validated_entry_count + i];
				}
				// Counts are unsigned 16-bit values, so their sum fits in uint32_t. If the entire
				// batch ends before the requested row, every prefix fits in the remaining segment.
				// At the boundary, validate individually to stop at the same run, including zeros.
				if (batch_count >= unvalidated_row_count - remaining) {
					break;
				}
				unvalidated_row_count -= batch_count;
				validated_entry_count += BATCH_SIZE;
			}
			while (unvalidated_row_count > remaining) {
				ValidateNextRun();
			}
		}

	private:
		void ValidateNextRun() {
			if (validated_entry_count >= entry_capacity) {
				ThrowRLERunCountArrayExhausted();
			}
			auto run_count = run_counts[validated_entry_count];
			if (run_count > unvalidated_row_count) {
				ThrowRLERunCountExceedsRemaining(run_count, unvalidated_row_count);
			}
			unvalidated_row_count -= run_count;
			validated_entry_count++;
		}

		//! Values read from the segment between RLE_HEADER_SIZE and rle_count_offset.
		unsafe_array_ptr<const T> values;
		//! Run counts read from the segment between rle_count_offset and the segment end.
		unsafe_array_ptr<const rle_count_t> run_counts;
		//! Number of value/run-count pairs that fit in both segment regions.
		idx_t entry_capacity;
		//! Number of run counts already validated against the segment row count.
		idx_t validated_entry_count;
		//! Segment rows not yet covered by validated run counts.
		idx_t unvalidated_row_count;
	};

	static SegmentLayout ReadSegmentLayout(const BufferHandle &handle, ColumnSegment &segment, idx_t segment_count) {
		auto reader = CompressionSegmentReader::FromSegment(handle, segment, "RLE segment");
		auto rle_count_offset = reader.Read<uint64_t>();
		if (rle_count_offset < RLEConstants::RLE_HEADER_SIZE || rle_count_offset > reader.Size()) {
			ThrowRLECountOffsetInvalid();
		}

		auto value_capacity = (rle_count_offset - RLEConstants::RLE_HEADER_SIZE) / sizeof(T);
		auto count_capacity = (reader.Size() - rle_count_offset) / sizeof(rle_count_t);
		auto entry_capacity = MinValue<idx_t>(value_capacity, count_capacity);
		auto values = reader.template GetArray<T>(RLEConstants::RLE_HEADER_SIZE, value_capacity);
		auto run_counts = reader.template GetArray<rle_count_t>(rle_count_offset, count_capacity);
		return SegmentLayout(values, run_counts, entry_capacity, segment_count);
	}

	explicit RLEScanState(BufferHandle handle_p, ColumnSegment &segment)
	    : handle(std::move(handle_p)), segment_count(segment.count.load()),
	      can_have_null(segment.GetStats().CanHaveNull()), layout(ReadSegmentLayout(handle, segment, segment_count)),
	      entry_pos(0), position_in_entry(0) {
	}

	//! Advances past empty entries within the validated range.
	ValidatedRun GetCurrentRun() {
		while (true) {
			auto run = layout.GetValidatedRun(entry_pos);
			if (run.length != 0) {
				return run;
			}
			// Empty runs do not represent rows.
			ForwardToNextRun();
		}
	}

	inline void SkipInternal(idx_t skip_count) {
		while (skip_count > 0) {
			auto run_count = layout.GetValidatedRunLength(entry_pos);
			D_ASSERT(run_count == 0 ? position_in_entry == 0 : position_in_entry < run_count);
			idx_t remaining_in_run = run_count - position_in_entry;
			if (skip_count < remaining_in_run) {
				position_in_entry += skip_count;
				return;
			}
			skip_count -= remaining_in_run;
			ForwardToNextRun();
		}
	}

	inline void ForwardToNextRun() {
		// handled all entries in this RLE value
		// move to the next entry
		entry_pos++;
		D_ASSERT(entry_pos <= layout.GetEntryCapacity());
		position_in_entry = 0;
	}

	inline bool ExhaustedRun(rle_count_t run_length) const {
		return position_in_entry >= run_length;
	}

	template <class OP>
	void VisitSelectedRows(idx_t vector_count, const SelectionVector &sel, idx_t sel_count, OP operation) {
		auto run = GetCurrentRun();
		auto entry_index = entry_pos;
		idx_t run_end = run.length - position_in_entry;
		idx_t previous = 0;
		for (idx_t i = 0; i < sel_count; i++) {
			const auto row = sel.get_index(i);
			if (row < previous || row >= vector_count) {
				InternalException::Throw("Invalid row selection in RLE scan");
			}
			while (row >= run_end) {
				run = layout.GetValidatedRun(++entry_index);
				run_end += run.length;
			}
			operation(row, entry_index, run.value);
			previous = row;
		}
		entry_pos = entry_index;
		position_in_entry = run.length - (run_end - previous);
		SkipInternal(vector_count - previous);
	}

	SelectionVector &GetSelectionBuffer(idx_t count) {
		// A previous result may still reference the selected rows.
		if (selected_rows.Capacity() < count || selected_rows.sel_data().use_count() > 1) {
			selected_rows.Initialize(count);
		}
		return selected_rows;
	}

	void CopyRunValues(Vector &result, idx_t run_count) {
		const auto values = layout.GetRunValues(run_count);
		memcpy(FlatVector::GetDataMutable<T>(result), values.data(), run_count * sizeof(T));
		switch (result.GetType().id()) {
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::TIME:
		case LogicalTypeId::TIME_NS:
		case LogicalTypeId::TIME_TZ:
			break;
		default:
			return;
		}
		// NULL-only and unused legacy runs can contain a placeholder outside these logical domains.
		// Other types can store the same physical value as a valid value, so preserve it there.
		auto &validity = FlatVector::ValidityMutable(result);
		for (idx_t i = 0; i < run_count; i++) {
			if (values[i] == NullValue<T>()) {
				validity.SetInvalid(i);
			}
		}
	}

	bool ShouldUseDictionary(idx_t scan_count, idx_t sel_count) const {
		// Sparse selection can remove the repetition that makes a dictionary useful.
		return double(sel_count) * double(segment_count) >
		       2.0 * double(scan_count) * (double(layout.GetEntryCapacity()) + 1.0);
	}

	bool EnsureDictionary(const LogicalType &type) {
		static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = DEFAULT_STANDARD_VECTOR_SIZE;
		if (dictionary) {
			return true;
		}
		// Keep emitted dictionaries within a default-sized vector and avoid poorly compressed segments.
		const auto capacity = layout.GetEntryCapacity();
		if (capacity + 1 >= MAX_DICTIONARY_SIZE_THRESHOLD || (capacity + 1) * 2 >= segment_count) {
			return false;
		}
		const auto run_count = layout.ValidateAllRuns();
		const auto dictionary_count = run_count + (can_have_null ? 1 : 0);
		dictionary = DictionaryVector::CreateReusableDictionary(type, dictionary_count);
		CopyRunValues(dictionary->data, run_count);
		if (can_have_null) {
			FlatVector::ValidityMutable(dictionary->data).SetInvalid(run_count);
		}
		return true;
	}

	SelectionVector &GetDictionarySelection(idx_t count) {
		if (dictionary_sel.Capacity() < count || dictionary_sel.sel_data().use_count() > 1) {
			dictionary_sel.Initialize(count);
		}
		return dictionary_sel;
	}

	void EmitDictionary(Vector &result, idx_t count) {
		result.Dictionary(dictionary, dictionary_sel, count);
		if (can_have_null) {
			// Let validity map NULL rows in place when the result has no other readers.
			// Non-null segments can retain the selection for reuse by the next scan.
			dictionary_sel = SelectionVector();
		}
	}

	BufferHandle handle;
	//! Segment row count loaded from the file and used to validate runs as they are reached.
	const idx_t segment_count;
	const bool can_have_null;
	SegmentLayout layout;
	idx_t entry_pos;
	idx_t position_in_entry;
	//! If we are running a filter over the column - the runs that match the filter
	unique_ptr<TableFilterCache> filter_cache;
	SelectionVector run_indices;
	SelectionVector selected_rows;
	SelectionVector dictionary_sel;
	buffer_ptr<DictionaryEntry> dictionary;
	vector<idx_t> run_offsets;
	vector<idx_t> run_row_counts;
};

template <class T>
unique_ptr<SegmentScanState> RLEInitScan(Context &context, ColumnSegment &segment) {
	auto &buffer_manager = BufferManager::GetBufferManager(segment.GetDatabase());
	auto handle = buffer_manager.Pin(context, segment.GetBlockHandle());
	auto result = make_uniq<RLEScanState<T>>(std::move(handle), segment);
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Scan base data
//===--------------------------------------------------------------------===//
template <class T>
void RLESkip(ColumnSegment &segment, ColumnScanState &state, idx_t skip_count) {
	auto &scan_state = state.scan_state->Cast<RLEScanState<T>>();
	const auto target_pos = state.GetPositionInSegment();
	D_ASSERT(target_pos <= scan_state.segment_count);
	D_ASSERT(skip_count <= target_pos);
	if (skip_count == 0) {
		return;
	}
	auto &segment_state = segment.GetSegmentState()->Cast<RLESegmentState>();
	segment_state.EnsureInitialized(scan_state.layout.GetRunCounts(), scan_state.layout.GetEntryCapacity(),
	                                scan_state.segment_count);
	scan_state.layout.MarkAllRunsValidated(segment_state.validated_entry_count);

	const auto &checkpoints = segment_state.checkpoint_row_offsets;
	const idx_t next_checkpoint = scan_state.entry_pos / RLESegmentState::CHECKPOINT_STRIDE;
	if (next_checkpoint < checkpoints.size() && target_pos >= checkpoints[next_checkpoint]) {
		auto it = std::upper_bound(checkpoints.begin() +
		                               UnsafeNumericCast<vector<idx_t>::difference_type>(next_checkpoint + 1),
		                           checkpoints.end(), target_pos);
		const idx_t checkpoint_idx = UnsafeNumericCast<idx_t>(it - checkpoints.begin());
		scan_state.entry_pos = checkpoint_idx * RLESegmentState::CHECKPOINT_STRIDE;
		scan_state.position_in_entry = 0;
		skip_count = target_pos - *(it - 1);
	}
	scan_state.SkipInternal(skip_count);
}

template <bool ENTIRE_VECTOR>
static bool CanEmitConstantVector(idx_t position, idx_t run_length, idx_t scan_count) {
	if (!ENTIRE_VECTOR) {
		return false;
	}
	if (scan_count != STANDARD_VECTOR_SIZE) {
		// Only when we can fill an entire Vector can we emit a ConstantVector, because subsequent scans require the
		// input Vector to be flat
		return false;
	}
	D_ASSERT(position < run_length);
	auto remaining_in_run = run_length - position;
	// The amount of values left in this run are equal or greater than the amount of values we need to scan
	return remaining_in_run >= scan_count;
}

template <class T>
static void RLEScanConstant(RLEScanState<T> &scan_state, const typename RLEScanState<T>::ValidatedRun &run,
                            idx_t scan_count, Vector &result) {
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	FlatVector::SetSize(result, count_t(scan_count));
	auto result_data = ConstantVector::GetData<T>(result);
	result_data[0] = run.value;
	scan_state.position_in_entry += scan_count;
	if (scan_state.ExhaustedRun(run.length)) {
		scan_state.ForwardToNextRun();
	}
}

template <class T>
static void RLEFillRun(T *data, idx_t count, T value) {
	if (count < 4) {
		for (idx_t i = 0; i < count; i++) {
			data[i] = value;
		}
		return;
	}
	for (idx_t i = 0; i + 4 < count; i += 4) {
		data[i] = value;
		data[i + 1] = value;
		data[i + 2] = value;
		data[i + 3] = value;
	}
	// Overlap the last block to avoid a scalar tail.
	data[count - 4] = value;
	data[count - 3] = value;
	data[count - 2] = value;
	data[count - 1] = value;
}

template <class T, class OUTPUT_TYPE, class VALUE_OP>
static void RLEScanValues(RLEScanState<T> &scan_state, OUTPUT_TYPE *result_data, idx_t scan_count, idx_t result_offset,
                          VALUE_OP make_value) {
	const idx_t result_end = result_offset + scan_count;
	auto entry_pos = scan_state.entry_pos;
	auto position_in_entry = scan_state.position_in_entry;
	while (result_offset < result_end) {
		// An empty run writes nothing and advances below, so this loop need not skip it separately.
		auto run = scan_state.layout.GetValidatedRun(entry_pos);
		auto run_count = run.length - position_in_entry;
		idx_t remaining_scan_count = result_end - result_offset;
		const auto element = make_value(run.value, entry_pos);
		if (DUCKDB_UNLIKELY(run_count > remaining_scan_count)) {
			RLEFillRun(result_data + result_offset, remaining_scan_count, element);
			position_in_entry += remaining_scan_count;
			break;
		}

		RLEFillRun(result_data + result_offset, run_count, element);

		result_offset += run_count;
		entry_pos++;
		position_in_entry = 0;
	}
	scan_state.entry_pos = entry_pos;
	scan_state.position_in_entry = position_in_entry;
}

template <class T>
static bool TryRLEScanDictionary(RLEScanState<T> &scan_state, idx_t scan_count, Vector &result) {
	if (!scan_state.EnsureDictionary(result.GetType())) {
		return false;
	}
	auto &sel = scan_state.GetDictionarySelection(scan_count);
	RLEScanValues(scan_state, sel.data(), scan_count, 0, [](T, idx_t run) { return UnsafeNumericCast<sel_t>(run); });
	scan_state.EmitDictionary(result, scan_count);
	return true;
}

template <class T, bool ENTIRE_VECTOR>
void RLEScanPartialInternal(ColumnSegment &segment, ColumnScanState &state, idx_t scan_count, Vector &result,
                            idx_t result_offset) {
	auto &scan_state = state.scan_state->Cast<RLEScanState<T>>();
	D_ASSERT(state.GetPositionInSegment() <= scan_state.segment_count);
	D_ASSERT(scan_count <= scan_state.segment_count - state.GetPositionInSegment());
	scan_state.layout.ValidateUntil(scan_state.segment_count - state.GetPositionInSegment() - scan_count);

	// If we are scanning an entire Vector and it contains only a single run
	auto current_run = scan_state.GetCurrentRun();
	if (scan_state.position_in_entry < current_run.length &&
	    CanEmitConstantVector<ENTIRE_VECTOR>(scan_state.position_in_entry, current_run.length, scan_count)) {
		RLEScanConstant<T>(scan_state, current_run, scan_count, result);
		return;
	}
	if (ENTIRE_VECTOR && TryRLEScanDictionary(scan_state, scan_count, result)) {
		return;
	}

	RLEScanValues(scan_state, FlatVector::GetDataMutable<T>(result), scan_count, result_offset,
	              [](T value, idx_t) { return value; });
}

template <class T>
void RLEScanPartial(ColumnSegment &segment, ColumnScanState &state, idx_t scan_count, Vector &result,
                    idx_t result_offset) {
	return RLEScanPartialInternal<T, false>(segment, state, scan_count, result, result_offset);
}

template <class T>
void RLEScan(ColumnSegment &segment, ColumnScanState &state, idx_t scan_count, Vector &result) {
	RLEScanPartialInternal<T, true>(segment, state, scan_count, result, 0);
}

//===--------------------------------------------------------------------===//
// Select
//===--------------------------------------------------------------------===//
template <class T>
void RLESelect(ColumnSegment &segment, ColumnScanState &state, idx_t vector_count, Vector &result,
               const SelectionVector &sel, idx_t sel_count, idx_t result_offset, ScanVectorType scan_type) {
	auto &scan_state = state.scan_state->Cast<RLEScanState<T>>();
	D_ASSERT(state.GetPositionInSegment() <= scan_state.segment_count);
	D_ASSERT(vector_count <= scan_state.segment_count - state.GetPositionInSegment());
	scan_state.layout.ValidateUntil(scan_state.segment_count - state.GetPositionInSegment() - vector_count);

	// If we are scanning an entire Vector and it contains only a single run we don't need to select at all
	auto current_run = scan_state.GetCurrentRun();
	if (scan_type == ScanVectorType::SCAN_ENTIRE_VECTOR && scan_state.position_in_entry < current_run.length &&
	    CanEmitConstantVector<true>(scan_state.position_in_entry, current_run.length, vector_count)) {
		RLEScanConstant<T>(scan_state, current_run, vector_count, result);
		return;
	}
	auto result_data = FlatVector::Writer<T>(result, sel_count, result_offset);

	// Keep the current run until the selection advances past it.
	idx_t run_end = current_run.length - scan_state.position_in_entry;
	idx_t prev_idx = 0;
	for (idx_t i = 0; i < sel_count; i++) {
		auto next_idx = sel.get_index(i);
		if (next_idx < prev_idx) {
			InternalException::Throw("Error in RLESelect - selection vector indices are not ordered");
		}
		D_ASSERT(next_idx < vector_count);
		while (next_idx >= run_end) {
			scan_state.ForwardToNextRun();
			current_run = scan_state.GetCurrentRun();
			run_end += current_run.length;
		}
		result_data.WriteValue(current_run.value);
		prev_idx = next_idx;
	}
	// Restore the position at the last selected row before skipping the tail.
	scan_state.position_in_entry = current_run.length - (run_end - prev_idx);
	scan_state.SkipInternal(vector_count - prev_idx);
}

//===--------------------------------------------------------------------===//
// Filter
//===--------------------------------------------------------------------===//
template <class T>
void RLEFilter(ColumnSegment &segment, ColumnScanState &state, idx_t vector_count, Vector &result, SelectionVector &sel,
               idx_t &sel_count, const TableFilter &filter, TableFilterState &filter_state) {
	D_ASSERT(sel_count <= vector_count);
	auto &scan_state = state.scan_state->Cast<RLEScanState<T>>();
	const auto run_count = scan_state.layout.ValidateAllRuns();
	if (sel_count == 0) {
		scan_state.SkipInternal(vector_count);
		return;
	}
	const auto run_values = scan_state.layout.GetRunValues(run_count);
	const auto has_dictionary = scan_state.EnsureDictionary(result.GetType());
	if (!scan_state.filter_cache || !scan_state.filter_cache->IsValidFor(filter_state)) {
		if (has_dictionary) {
			auto &values = scan_state.dictionary->data;
			scan_state.filter_cache = filter_state.CreateCache(values, values.size());
		} else {
			Vector values(result.GetType(), run_count);
			scan_state.CopyRunValues(values, run_count);
			FlatVector::SetSize(values, count_t(run_count));
			scan_state.filter_cache = filter_state.CreateCache(values, run_count);
		}
	}
	if (scan_state.filter_cache->CanSkipAll()) {
		scan_state.SkipInternal(vector_count);
		sel_count = 0;
		return;
	}
	const bool use_dictionary = has_dictionary && scan_state.ShouldUseDictionary(vector_count, sel_count);
	if (scan_state.filter_cache->CanAcceptAll() && (!has_dictionary || use_dictionary)) {
		SelectionVector no_values;
		scan_state.filter_cache->Filter(no_values, sel, sel_count);
		RLEScan<T>(segment, state, vector_count, result);
		return;
	}
	const auto current_run = scan_state.GetCurrentRun();
	if (CanEmitConstantVector<true>(scan_state.position_in_entry, current_run.length, vector_count)) {
		scan_state.filter_cache->FilterConstant(scan_state.entry_pos, sel_count);
		RLEScanConstant<T>(scan_state, current_run, vector_count, result);
		return;
	}
	if (!sel.IsSet()) {
		if (const auto matches = scan_state.filter_cache->GetPureMask()) {
			auto &selected_rows = scan_state.GetSelectionBuffer(sel_count);
			result.SetVectorType(VectorType::FLAT_VECTOR);
			auto writer = FlatVector::ScatterWriter<T>(result);
			idx_t offset = 0;
			idx_t accepted_rows = 0;
			while (offset < vector_count) {
				const auto run = scan_state.GetCurrentRun();
				const auto count = MinValue<idx_t>(run.length - scan_state.position_in_entry, vector_count - offset);
				if (offset < sel_count && (*matches)[scan_state.entry_pos]) {
					const auto end = offset + MinValue<idx_t>(count, sel_count - offset);
					for (idx_t row = offset; row < end; row++) {
						writer[row] = run.value;
						selected_rows.set_index(accepted_rows++, row);
					}
				}
				offset += count;
				scan_state.position_in_entry += count;
				if (scan_state.ExhaustedRun(run.length)) {
					scan_state.ForwardToNextRun();
				}
			}
			if (accepted_rows != sel_count) {
				sel.Initialize(selected_rows);
			}
			sel_count = accepted_rows;
			return;
		}
		if (scan_state.run_indices.Capacity() < vector_count) {
			scan_state.run_indices.Initialize(vector_count);
		}
		scan_state.run_offsets.clear();
		scan_state.run_row_counts.clear();
		idx_t offset = 0;
		while (offset < vector_count) {
			const auto run = scan_state.GetCurrentRun();
			const auto count = MinValue<idx_t>(run.length - scan_state.position_in_entry, vector_count - offset);
			if (offset < sel_count) {
				scan_state.run_indices.set_index(scan_state.run_row_counts.size(), scan_state.entry_pos);
				scan_state.run_offsets.push_back(offset);
				scan_state.run_row_counts.push_back(MinValue<idx_t>(count, sel_count - offset));
			}
			offset += count;
			scan_state.position_in_entry += count;
			if (scan_state.ExhaustedRun(run.length)) {
				scan_state.ForwardToNextRun();
			}
		}
		SelectionVector selected_runs;
		idx_t selected_run_count = scan_state.run_row_counts.size();
		scan_state.filter_cache->FilterRuns(
		    scan_state.run_indices,
		    array_ptr<const idx_t>(scan_state.run_row_counts.data(), scan_state.run_row_counts.size()), selected_runs,
		    selected_run_count);
		auto &selected_rows = scan_state.GetSelectionBuffer(sel_count);
		result.SetVectorType(VectorType::FLAT_VECTOR);
		auto writer = FlatVector::ScatterWriter<T>(result);
		idx_t accepted_rows = 0;
		for (idx_t i = 0; i < selected_run_count; i++) {
			const auto run = selected_runs.get_index(i);
			const auto value = run_values[scan_state.run_indices.get_index(run)];
			const auto start = scan_state.run_offsets[run];
			const auto count = scan_state.run_row_counts[run];
			for (idx_t row = start; row < start + count; row++) {
				writer[row] = value;
				selected_rows.set_index(accepted_rows++, row);
			}
		}
		if (accepted_rows != sel_count) {
			sel.Initialize(selected_rows);
		}
		sel_count = accepted_rows;
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto writer = FlatVector::ScatterWriter<T>(result);
	if (const auto matches = scan_state.filter_cache->GetPureMask()) {
		auto &selected_rows = scan_state.GetSelectionBuffer(sel_count);
		idx_t accepted_rows = 0;
		scan_state.VisitSelectedRows(vector_count, sel, sel_count, [&](idx_t row, idx_t run, T value) {
			if ((*matches)[run]) {
				writer[row] = value;
				selected_rows.set_index(accepted_rows++, row);
			}
		});
		if (accepted_rows != sel_count) {
			sel.Initialize(selected_rows);
		}
		sel_count = accepted_rows;
		return;
	}
	if (scan_state.run_indices.Capacity() < vector_count) {
		scan_state.run_indices.Initialize(vector_count);
	}
	scan_state.VisitSelectedRows(vector_count, sel, sel_count,
	                             [&](idx_t row, idx_t run, T) { scan_state.run_indices.set_index(row, run); });
	scan_state.filter_cache->Filter(scan_state.run_indices, sel, sel_count);
	for (idx_t i = 0; i < sel_count; i++) {
		const auto row = sel.get_index(i);
		writer[row] = run_values[scan_state.run_indices.get_index(row)];
	}
}

//===--------------------------------------------------------------------===//
// Get Function
//===--------------------------------------------------------------------===//
template <class T, bool WRITE_STATISTICS = true>
CompressionFunction GetRLEFunction(PhysicalType data_type) {
	CompressionFunction result(CompressionType::COMPRESSION_RLE, data_type, RLEInitAnalyze<T>, RLEAnalyze<T>,
	                           RLEFinalAnalyze<T>, RLEInitCompression<T, WRITE_STATISTICS>,
	                           RLECompress<T, WRITE_STATISTICS>, RLEFinalizeCompress<T, WRITE_STATISTICS>,
	                           RLEInitScan<T>, RLEScan<T>, RLEScanPartial<T>, RLESkip<T>, RLEInitSegment, nullptr,
	                           nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, RLESelect<T>,
	                           RLEFilter<T>);
	result.zero_initialize_segments = false;
	return result;
}

CompressionFunction RLEFun::GetFunction(PhysicalType type) {
	switch (type) {
	case PhysicalType::BOOL: {
		auto function = GetRLEFunction<int8_t>(type);
		function.filter = nullptr;
		return function;
	}
	case PhysicalType::INT8:
		return GetRLEFunction<int8_t>(type);
	case PhysicalType::INT16:
		return GetRLEFunction<int16_t>(type);
	case PhysicalType::INT32:
		return GetRLEFunction<int32_t>(type);
	case PhysicalType::INT64:
		return GetRLEFunction<int64_t>(type);
	case PhysicalType::INT128:
		return GetRLEFunction<hugeint_t>(type);
	case PhysicalType::UINT128:
		return GetRLEFunction<uhugeint_t>(type);
	case PhysicalType::UINT8:
		return GetRLEFunction<uint8_t>(type);
	case PhysicalType::UINT16:
		return GetRLEFunction<uint16_t>(type);
	case PhysicalType::UINT32:
		return GetRLEFunction<uint32_t>(type);
	case PhysicalType::UINT64:
		return GetRLEFunction<uint64_t>(type);
	case PhysicalType::FLOAT:
		return GetRLEFunction<float>(type);
	case PhysicalType::DOUBLE:
		return GetRLEFunction<double>(type);
	case PhysicalType::LIST:
		return GetRLEFunction<uint64_t, false>(type);
	default:
		throw InternalException("Unsupported type for RLE");
	}
}

bool RLEFun::TypeIsSupported(const PhysicalType physical_type) {
	switch (physical_type) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
	case PhysicalType::LIST:
		return true;
	default:
		return false;
	}
}

} // namespace duckdb
