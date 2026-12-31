//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/compression/alp/alp_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/compression/alp/algorithm/alp.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/compression/compression_segment_reader.hpp"

#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/scan_state.hpp"

namespace duckdb {

[[noreturn]] void ThrowAlpMetadataBeforeHeader();
[[noreturn]] void ThrowAlpMetadataTableOutOfBounds();
[[noreturn]] void ThrowAlpVectorOffsetOutOfBounds();
[[noreturn]] void ThrowAlpVectorOffsetsInvalid();
[[noreturn]] void ThrowAlpExponentOutOfRange(AlpConstants::EXPONENT_TYPE exponent,
                                             AlpConstants::EXPONENT_TYPE max_exponent);
[[noreturn]] void ThrowAlpFactorOutOfRange(AlpConstants::FACTOR_TYPE factor, AlpConstants::EXPONENT_TYPE exponent);
[[noreturn]] void ThrowAlpExceptionCountOutOfRange(AlpConstants::EXCEPTIONS_COUNT_TYPE exception_count,
                                                   idx_t vector_size);
[[noreturn]] void ThrowAlpBitWidthOutOfRange(AlpConstants::BIT_WIDTH_TYPE bit_width);
[[noreturn]] void ThrowAlpExceptionPositionOutOfRange(AlpConstants::EXCEPTION_POSITION_TYPE position,
                                                      idx_t vector_size);

struct AlpSelectionRowAt {
	const SelectionVector &sel;
	idx_t sel_begin;
	idx_t base_pos;

	idx_t operator()(idx_t k) const {
		return sel.get_index(sel_begin + k) - base_pos;
	}
};

template <class T>
struct AlpVectorState {
public:
	void Reset() {
		index = 0;
	}

	T *GetDecodedValues() {
		if (!decoded_values) {
			decoded_values = make_unsafe_uniq_array_uninitialized<T>(AlpConstants::ALP_VECTOR_SIZE);
		}
		return decoded_values.get();
	}

	// Scan of the data itself
	template <bool SKIP = false>
	void Scan(uint8_t *dest, idx_t count) {
		if (!SKIP) {
			D_ASSERT(decoded_values);
			memcpy(dest, decoded_values.get() + index, sizeof(T) * count);
		}
		index += count;
	}

public:
	idx_t index = 0;
	unsafe_unique_array<T> decoded_values;
};

template <class T>
struct AlpScanState : public SegmentScanState {
public:
	using EXACT_TYPE = typename FloatingToExact<T>::TYPE;
	using METADATA_POINTER_TYPE = AlpConstants::METADATA_POINTER_TYPE;

	struct SegmentLayout {
		//! Vector data between the segment header and reverse offset table.
		CompressionSegmentReader data;
		//! Reverse vector offsets read from the segment after the table extent was validated.
		//! Each offset is validated when its vector is loaded.
		unsafe_array_ptr<const METADATA_POINTER_TYPE> vector_offsets;
	};

	static SegmentLayout ReadSegmentLayout(const BufferHandle &handle, ColumnSegment &segment, idx_t count) {
		auto reader = CompressionSegmentReader::FromSegment(handle, segment, "ALP segment");
		auto metadata_end = reader.template Read<METADATA_POINTER_TYPE>();
		if (metadata_end < AlpConstants::HEADER_SIZE) {
			ThrowAlpMetadataBeforeHeader();
		}
		reader = reader.GetSubReader(0, metadata_end, "ALP segment");

		auto vector_count = count / AlpConstants::ALP_VECTOR_SIZE + (count % AlpConstants::ALP_VECTOR_SIZE != 0);
		if (vector_count > (metadata_end - AlpConstants::HEADER_SIZE) / AlpConstants::METADATA_POINTER_SIZE) {
			ThrowAlpMetadataTableOutOfBounds();
		}
		auto metadata_size = vector_count * AlpConstants::METADATA_POINTER_SIZE;
		auto metadata_start = metadata_end - metadata_size;
		auto data =
		    reader.GetSubReader(AlpConstants::HEADER_SIZE, metadata_start - AlpConstants::HEADER_SIZE, "ALP data");
		auto vector_offsets = reader.template GetArray<METADATA_POINTER_TYPE>(metadata_start, vector_count);
		return {data, vector_offsets};
	}

	explicit AlpScanState(BufferHandle handle_p, ColumnSegment &segment)
	    : handle(std::move(handle_p)), count(segment.count), layout(ReadSegmentLayout(handle, segment, count)) {
	}

	BufferHandle handle;
	//! Row count read from the segment, used to derive the vector count and final vector size.
	idx_t count;
	SegmentLayout layout;
	idx_t total_value_count = 0;
	AlpVectorState<T> vector_state;

	idx_t LeftInVector() const {
		return AlpConstants::ALP_VECTOR_SIZE - (total_value_count % AlpConstants::ALP_VECTOR_SIZE);
	}

	inline bool VectorFinished() const {
		return (total_value_count % AlpConstants::ALP_VECTOR_SIZE) == 0;
	}

	//! Returns a vector offset read from the bounded reverse metadata table.
	METADATA_POINTER_TYPE GetVectorOffset(idx_t vector_index) const {
		D_ASSERT(vector_index < layout.vector_offsets.size());
		return layout.vector_offsets[layout.vector_offsets.size() - 1 - vector_index];
	}

	CompressionSegmentReader GetVectorReader(idx_t vector_index) const {
		D_ASSERT(vector_index < layout.vector_offsets.size());
		auto vector_start = GetVectorOffset(vector_index);
		if (vector_start < AlpConstants::HEADER_SIZE) {
			ThrowAlpVectorOffsetOutOfBounds();
		}
		auto data_start = vector_start - AlpConstants::HEADER_SIZE;

		auto data_end = layout.data.Size();
		if (vector_index + 1 < layout.vector_offsets.size()) {
			auto vector_end = GetVectorOffset(vector_index + 1);
			if (vector_end < AlpConstants::HEADER_SIZE) {
				ThrowAlpVectorOffsetOutOfBounds();
			}
			data_end = vector_end - AlpConstants::HEADER_SIZE;
		}
		if (data_start > data_end || data_end > layout.data.Size()) {
			ThrowAlpVectorOffsetsInvalid();
		}
		return layout.data.GetSubReader(data_start, data_end - data_start, "ALP vector");
	}

	// Scan up to a vector boundary
	template <class EXACT_TYPE, bool SKIP = false>
	void ScanVector(T *values, idx_t vector_size) {
		D_ASSERT(vector_size <= AlpConstants::ALP_VECTOR_SIZE);
		D_ASSERT(vector_size <= LeftInVector());
		if (VectorFinished() && total_value_count < count) {
			if (vector_size == AlpConstants::ALP_VECTOR_SIZE) {
				LoadVector<SKIP>(values);
				total_value_count += vector_size;
				return;
			} else {
				// Even if SKIP is given, the vector size is not big enough to be able to fully skip the entire vector
				LoadVector<false>(vector_state.GetDecodedValues());
			}
		}
		vector_state.template Scan<SKIP>((uint8_t *)values, vector_size);

		total_value_count += vector_size;
	}

	// Using the metadata, we can avoid loading any of the data if we don't care about the vector at all
	void SkipVector() {
		D_ASSERT(VectorFinished());
		D_ASSERT(total_value_count < count);
		idx_t vector_size = MinValue((idx_t)AlpConstants::ALP_VECTOR_SIZE, count - total_value_count);
		total_value_count += vector_size;
	}

	struct AlpVectorData {
		idx_t vector_size = 0;
		AlpConstants::EXPONENT_TYPE exponent = 0;
		AlpConstants::FACTOR_TYPE factor = 0;
		AlpConstants::EXCEPTIONS_COUNT_TYPE exceptions_count = 0;
		AlpConstants::FRAME_OF_REFERENCE_TYPE frame_of_reference = 0;
		AlpConstants::BIT_WIDTH_TYPE bit_width = 0;
		const_data_ptr_t data = nullptr;
		const_data_ptr_t exceptions = nullptr;
		const_data_ptr_t exceptions_positions = nullptr;

		bool IsUncompressed() const {
			return exponent == AlpConstants::UNCOMPRESSED_MODE_SENTINEL;
		}
	};

	AlpVectorData ReadVectorData() const {
		D_ASSERT(VectorFinished());
		D_ASSERT(total_value_count < count);
		auto vector_index = total_value_count / AlpConstants::ALP_VECTOR_SIZE;
		auto vector_reader = GetVectorReader(vector_index);
		idx_t vector_size = MinValue<idx_t>(AlpConstants::ALP_VECTOR_SIZE, count - total_value_count);

		AlpVectorData result;
		result.vector_size = vector_size;
		result.exponent = vector_reader.template Read<AlpConstants::EXPONENT_TYPE>();
		if (result.IsUncompressed()) {
			result.data = vector_reader.ReadBytes(sizeof(T) * vector_size).data();
			return result;
		}
		if (result.exponent > AlpTypedConstants<T>::MAX_EXPONENT) {
			ThrowAlpExponentOutOfRange(result.exponent, AlpTypedConstants<T>::MAX_EXPONENT);
		}
		result.factor = vector_reader.template Read<AlpConstants::FACTOR_TYPE>();
		result.exceptions_count = vector_reader.template Read<AlpConstants::EXCEPTIONS_COUNT_TYPE>();
		result.frame_of_reference = vector_reader.template Read<AlpConstants::FRAME_OF_REFERENCE_TYPE>();
		result.bit_width = vector_reader.template Read<AlpConstants::BIT_WIDTH_TYPE>();

		if (result.exceptions_count > vector_size) {
			ThrowAlpExceptionCountOutOfRange(result.exceptions_count, vector_size);
		}
		if (result.factor > result.exponent) {
			ThrowAlpFactorOutOfRange(result.factor, result.exponent);
		}
		if (result.bit_width > AlpConstants::MAX_BIT_WIDTH) {
			ThrowAlpBitWidthOutOfRange(result.bit_width);
		}

		auto bp_size = BitpackingPrimitives::GetRequiredSize(vector_size, result.bit_width);
		result.data = vector_reader.ReadBytes(bp_size).data();

		if (result.exceptions_count > 0) {
			result.exceptions = vector_reader.ReadBytes(result.exceptions_count * sizeof(T)).data();
			result.exceptions_positions =
			    vector_reader.ReadBytes(result.exceptions_count * sizeof(AlpConstants::EXCEPTION_POSITION_TYPE)).data();

			// Exception positions index into the decoded vector, so validate them against vector_size.
			for (idx_t i = 0; i < result.exceptions_count; i++) {
				auto pos = Load<AlpConstants::EXCEPTION_POSITION_TYPE>(
				    result.exceptions_positions + i * sizeof(AlpConstants::EXCEPTION_POSITION_TYPE));
				if (pos >= vector_size) {
					ThrowAlpExceptionPositionOutOfRange(pos, vector_size);
				}
			}
		}
		return result;
	}

	template <bool SKIP = false>
	void LoadVector(T *value_buffer) {
		vector_state.Reset();
		auto vec = ReadVectorData();
		if constexpr (SKIP) {
			return;
		}
		if (vec.IsUncompressed()) {
			memcpy(value_buffer, vec.data, sizeof(T) * vec.vector_size);
			return;
		}
		alp::AlpDecompression<T>::Decompress(vec.data, value_buffer, vec.vector_size, vec.factor, vec.exponent,
		                                     vec.exceptions_count, vec.exceptions, vec.exceptions_positions,
		                                     vec.frame_of_reference, vec.bit_width);
	}

	void SelectFullVector(T *values, AlpSelectionRowAt row_at, idx_t sel_count) {
		D_ASSERT(VectorFinished());
		D_ASSERT(total_value_count < count);
		auto vec = ReadVectorData();
		if (vec.IsUncompressed()) {
			for (idx_t i = 0; i < sel_count; i++) {
				const idx_t row = row_at(i);
				D_ASSERT(row < vec.vector_size);
				values[i] = Load<T>(vec.data + row * sizeof(T));
			}
		} else {
			alp::AlpDecompression<T>::DecompressSelect(vec.data, values, vec.vector_size, vec.factor, vec.exponent,
			                                           vec.exceptions_count, vec.exceptions, vec.exceptions_positions,
			                                           vec.frame_of_reference, vec.bit_width, row_at, sel_count);
		}
		total_value_count += vec.vector_size;
	}

	void SelectInVector(T *values, idx_t slice_count, AlpSelectionRowAt row_at, idx_t sel_count, bool select_all) {
		D_ASSERT(slice_count > 0);
		D_ASSERT(slice_count <= LeftInVector());
		D_ASSERT(slice_count <= count - total_value_count);
		const idx_t vector_size = MinValue<idx_t>(AlpConstants::ALP_VECTOR_SIZE, count - total_value_count);
		const bool full_vector = VectorFinished() && slice_count == vector_size;

		if (sel_count == 0) {
			if (full_vector) {
				SkipVector();
			} else {
				ScanVector<T, true>(nullptr, slice_count);
			}
			return;
		}
		if (select_all) {
			ScanVector<T>(values, slice_count);
			return;
		}
		if (full_vector) {
			SelectFullVector(values, row_at, sel_count);
			return;
		}
		if (VectorFinished()) {
			LoadVector<false>(vector_state.GetDecodedValues());
		}
		D_ASSERT(vector_state.decoded_values);
		D_ASSERT(vector_state.index == total_value_count % AlpConstants::ALP_VECTOR_SIZE);
		const auto *decoded = vector_state.decoded_values.get() + vector_state.index;
		for (idx_t i = 0; i < sel_count; i++) {
			const idx_t row = row_at(i);
			D_ASSERT(row < slice_count);
			values[i] = decoded[row];
		}
		vector_state.index += slice_count;
		total_value_count += slice_count;
	}

public:
	//! Skip the next 'skip_count' values, we don't store the values
	void Skip(ColumnSegment &col_segment, idx_t skip_count) {
		D_ASSERT(total_value_count <= count);
		D_ASSERT(skip_count <= count - total_value_count);
		if (total_value_count != 0 && !VectorFinished()) {
			// Finish skipping the current vector
			idx_t to_skip = MinValue<idx_t>(skip_count, LeftInVector());
			ScanVector<T, true>(nullptr, to_skip);
			skip_count -= to_skip;
		}
		// Figure out how many entire vectors we can skip
		// For these vectors, we don't even need to process the metadata or values
		idx_t vectors_to_skip = skip_count / AlpConstants::ALP_VECTOR_SIZE;
		for (idx_t i = 0; i < vectors_to_skip; i++) {
			SkipVector();
		}
		skip_count -= AlpConstants::ALP_VECTOR_SIZE * vectors_to_skip;
		if (skip_count == 0) {
			return;
		}
		// For the last vector that this skip (partially) touches, we do need to
		// load the metadata and values into the vector_state because
		// we don't know exactly how many they are
		ScanVector<T, true>(nullptr, skip_count);
	}
};

template <class T>
unique_ptr<SegmentScanState> AlpInitScan(Context &context, ColumnSegment &segment) {
	auto &buffer_manager = BufferManager::GetBufferManager(segment.GetDatabase());
	auto handle = buffer_manager.Pin(context, segment.GetBlockHandle());
	auto result = make_uniq_base<SegmentScanState, AlpScanState<T>>(std::move(handle), segment);
	return result;
}

//===--------------------------------------------------------------------===//
// Scan base data
//===--------------------------------------------------------------------===//
template <class T>
void AlpScanPartial(ColumnSegment &segment, ColumnScanState &state, idx_t scan_count, Vector &result,
                    idx_t result_offset) {
	auto &scan_state = (AlpScanState<T> &)*state.scan_state;
	D_ASSERT(scan_state.total_value_count <= scan_state.count);
	D_ASSERT(scan_count <= scan_state.count - scan_state.total_value_count);

	// Get the pointer to the result values
	auto current_result_ptr = FlatVector::GetDataMutable<T>(result);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	current_result_ptr += result_offset;

	idx_t scanned = 0;
	while (scanned < scan_count) {
		const auto remaining = scan_count - scanned;
		const idx_t to_scan = MinValue(remaining, scan_state.LeftInVector());

		scan_state.template ScanVector<T>(current_result_ptr + scanned, to_scan);
		scanned += to_scan;
	}
}

template <class T>
void AlpSkip(ColumnSegment &segment, ColumnScanState &state, idx_t skip_count) {
	auto &scan_state = (AlpScanState<T> &)*state.scan_state;
	scan_state.Skip(segment, skip_count);
}

template <class T>
void AlpScan(ColumnSegment &segment, ColumnScanState &state, idx_t scan_count, Vector &result) {
	AlpScanPartial<T>(segment, state, scan_count, result, 0);
}

template <class T>
void AlpSelect(ColumnSegment &segment, ColumnScanState &state, idx_t vector_count, Vector &result,
               const SelectionVector &sel, idx_t sel_count, idx_t result_offset, ScanVectorType scan_type) {
	auto &scan_state = state.scan_state->Cast<AlpScanState<T>>();
	D_ASSERT(scan_state.total_value_count <= scan_state.count);
	D_ASSERT(vector_count <= scan_state.count - scan_state.total_value_count);

	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto result_data = FlatVector::GetDataMutable<T>(result) + result_offset;

	idx_t pos = 0;
	idx_t picked = 0;
	idx_t prev_idx = 0;
	while (pos < vector_count) {
		const idx_t n = MinValue<idx_t>(vector_count - pos, scan_state.LeftInVector());
		const idx_t begin = picked;
		bool contiguous = true;
		while (picked < sel_count) {
			const idx_t idx = sel.get_index(picked);
			if (idx < prev_idx) {
				InternalException::Throw("Error in AlpSelect - selection vector indices are not ordered");
			}
			D_ASSERT(idx < vector_count);
			if (idx >= pos + n) {
				break;
			}
			if (idx != pos + (picked - begin)) {
				contiguous = false;
			}
			prev_idx = idx;
			picked++;
		}

		const idx_t slice_sel_count = picked - begin;
		const AlpSelectionRowAt row_at {sel, begin, pos};
		scan_state.SelectInVector(result_data + begin, n, row_at, slice_sel_count, contiguous && slice_sel_count == n);
		pos += n;
	}
	D_ASSERT(picked == sel_count);
	if (scan_type == ScanVectorType::SCAN_ENTIRE_VECTOR) {
		FlatVector::SetSize(result, sel_count);
	}
}

} // namespace duckdb
