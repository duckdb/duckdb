//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/compression/alprd/algorithm/alprd.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/compression/patas/patas.hpp"
#include "duckdb/storage/compression/alprd/alprd_constants.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"

#include <cmath>

namespace duckdb {

namespace alp {

template <class T, bool EMPTY>
class AlpRDCompressionData {
public:
	using EXACT_TYPE = typename FloatingToExact<T>::TYPE;

	AlpRDCompressionData() : right_bit_width(0), left_bit_width(0), exceptions_count(0) {
	}

	void Reset() {
		left_bit_packed_size = 0;
		right_bit_packed_size = 0;
		exceptions_count = 0;
	}

public:
	uint8_t right_bit_width; // 'right' & 'left' refer to the respective parts of the floating numbers after splitting
	uint8_t left_bit_width;
	uint16_t exceptions_count;
	uint32_t right_parts_encoded[AlpRDConstants::ALP_VECTOR_SIZE * 2];
	uint16_t left_parts_encoded[AlpRDConstants::ALP_VECTOR_SIZE * 4];
	uint16_t left_parts_dict[AlpRDConstants::MAX_DICTIONARY_SIZE];
	uint16_t exceptions[AlpRDConstants::ALP_VECTOR_SIZE];
	uint16_t exceptions_positions[AlpRDConstants::ALP_VECTOR_SIZE];
	idx_t left_bit_packed_size;
	idx_t right_bit_packed_size;
	uint8_t actual_dictionary_size;

	idx_t RequiredSpace() const {
		const idx_t required_space = left_bit_packed_size + right_bit_packed_size +
		                             static_cast<idx_t>(exceptions_count) *
		                                 (AlpRDConstants::EXCEPTION_SIZE + AlpRDConstants::EXCEPTION_POSITION_SIZE) +
		                             AlpRDConstants::EXCEPTIONS_COUNT_SIZE;
		return required_space;
	}
};

template <class T, bool EMPTY>
struct AlpRDCompression {
	using CompressionData = AlpRDCompressionData<T, EMPTY>;
	using EXACT_TYPE = typename FloatingToExact<T>::TYPE;
	static constexpr uint8_t EXACT_TYPE_BITSIZE = sizeof(EXACT_TYPE) * 8;

	/*
	 * Estimate the bits per value of ALPRD within a sample
	 */
	static double EstimateCompressionSize(uint8_t right_bit_width, uint8_t left_bit_width, uint16_t exceptions_count,
	                                      uint64_t sample_count) {
		double exceptions_size =
		    exceptions_count * ((AlpRDConstants::EXCEPTION_POSITION_SIZE + AlpRDConstants::EXCEPTION_SIZE) * 8);
		double estimated_size =
		    right_bit_width + left_bit_width + (exceptions_size / static_cast<double>(sample_count));
		return estimated_size;
	}

	struct LeftPartCount {
		uint32_t count;
		uint16_t value;
	};

	struct CandidateDictionary {
		double estimated_size = NumericLimits<double>::Maximum();
		uint16_t dict[AlpRDConstants::MAX_DICTIONARY_SIZE] = {};
		uint8_t dict_size = 0;
		uint8_t left_bit_width = 0;
		uint8_t right_bit_width = 0;
	};

	static CandidateDictionary EvaluateCut(const vector<uint16_t> &sorted_left_parts, uint8_t shift,
	                                       uint8_t right_bit_width) {
		D_ASSERT(!sorted_left_parts.empty());
		LeftPartCount top[AlpRDConstants::MAX_DICTIONARY_SIZE];
		uint8_t top_size = 0;

		auto insert_run = [&](uint16_t val, uint32_t count) {
			uint8_t pos = top_size;
			if (top_size == AlpRDConstants::MAX_DICTIONARY_SIZE) {
				if (count <= top[AlpRDConstants::MAX_DICTIONARY_SIZE - 1].count) {
					return;
				}
				pos = AlpRDConstants::MAX_DICTIONARY_SIZE - 1;
			} else {
				top_size++;
			}
			while (pos > 0 && count > top[pos - 1].count) {
				top[pos] = top[pos - 1];
				pos--;
			}
			top[pos] = {count, val};
		};

		// sorted_left_parts is non-decreasing, so right-shifting preserves sorted order
		uint16_t current_val = UnsafeNumericCast<uint16_t>(sorted_left_parts[0] >> shift);
		uint32_t current_count = 1;
		for (idx_t idx = 1; idx < sorted_left_parts.size(); idx++) {
			uint16_t val = UnsafeNumericCast<uint16_t>(sorted_left_parts[idx] >> shift);
			if (val == current_val) {
				current_count++;
			} else {
				insert_run(current_val, current_count);
				current_val = val;
				current_count = 1;
			}
		}
		insert_run(current_val, current_count);

		CandidateDictionary result;
		result.right_bit_width = right_bit_width;
		result.dict_size = top_size;
		result.left_bit_width = MaxValue<uint8_t>(1, ExactNumericCast<uint8_t>(std::ceil(std::log2(top_size))));

		uint32_t covered_count = 0;
		for (uint8_t dict_idx = 0; dict_idx < top_size; dict_idx++) {
			result.dict[dict_idx] = top[dict_idx].value;
			covered_count += top[dict_idx].count;
		}

		// Exceptions are left parts which do not fit in the fixed dictionary size
		uint32_t exceptions_count = UnsafeNumericCast<uint32_t>(sorted_left_parts.size()) - covered_count;
		result.estimated_size =
		    EstimateCompressionSize(right_bit_width, result.left_bit_width,
		                            UnsafeNumericCast<uint16_t>(exceptions_count), sorted_left_parts.size());
		return result;
	}

	static double FindBestDictionary(const vector<EXACT_TYPE> &values, CompressionData &compression_data) {
		D_ASSERT(!values.empty());
		static_assert(AlpRDConstants::CUTTING_LIMIT <= sizeof(uint16_t) * 8, "Left part must fit in uint16_t");

		constexpr uint8_t BASE_SHIFT = EXACT_TYPE_BITSIZE - AlpRDConstants::CUTTING_LIMIT;
		vector<uint16_t> sorted_left_parts;
		sorted_left_parts.reserve(values.size());
		for (const auto &value : values) {
			sorted_left_parts.push_back(UnsafeNumericCast<uint16_t>(value >> BASE_SHIFT));
		}
		std::sort(sorted_left_parts.begin(), sorted_left_parts.end());

		CandidateDictionary best;
		//! Finding the best position to CUT the values
		for (uint8_t i = 1; i <= AlpRDConstants::CUTTING_LIMIT; i++) {
			uint8_t candidate_right_bit_width = UnsafeNumericCast<uint8_t>(EXACT_TYPE_BITSIZE - i);
			uint8_t shift = UnsafeNumericCast<uint8_t>(AlpRDConstants::CUTTING_LIMIT - i);
			auto candidate = EvaluateCut(sorted_left_parts, shift, candidate_right_bit_width);
			if (candidate.estimated_size <= best.estimated_size) {
				best = candidate;
			}
		}

		compression_data.right_bit_width = best.right_bit_width;
		compression_data.left_bit_width = best.left_bit_width;
		compression_data.actual_dictionary_size = best.dict_size;
		for (uint8_t dict_idx = 0; dict_idx < best.dict_size; dict_idx++) {
			compression_data.left_parts_dict[dict_idx] = best.dict[dict_idx];
		}

		D_ASSERT(compression_data.left_bit_width > 0 && compression_data.right_bit_width > 0 &&
		         compression_data.left_bit_width <= AlpRDConstants::MAX_DICTIONARY_BIT_WIDTH &&
		         compression_data.actual_dictionary_size <= AlpRDConstants::MAX_DICTIONARY_SIZE);
		return best.estimated_size;
	}

	static void Compress(const EXACT_TYPE *input_vector, idx_t n_values, CompressionData &compression_data) {
		D_ASSERT(n_values <= AlpRDConstants::ALP_VECTOR_SIZE);
		D_ASSERT(compression_data.exceptions_count == 0);

		uint64_t right_parts[AlpRDConstants::ALP_VECTOR_SIZE];
		uint16_t left_parts[AlpRDConstants::ALP_VECTOR_SIZE];
		uint16_t left_indices[AlpRDConstants::ALP_VECTOR_SIZE];

		const uint8_t right_bit_width = compression_data.right_bit_width;
		const uint64_t right_mask = (1ULL << right_bit_width) - 1;
		const uint8_t dict_size = compression_data.actual_dictionary_size;
		D_ASSERT(dict_size > 0 && dict_size <= AlpRDConstants::MAX_DICTIONARY_SIZE);

		// Cutting the floating point values
		for (idx_t i = 0; i < n_values; i++) {
			EXACT_TYPE tmp = input_vector[i];
			right_parts[i] = tmp & right_mask;
			left_parts[i] = UnsafeNumericCast<uint16_t>(tmp >> right_bit_width);
		}

		// Pad dictionary to fixed MAX_DICTIONARY_SIZE so the lookup unrolls and vectorizes cleanly
		uint16_t dict[AlpRDConstants::MAX_DICTIONARY_SIZE];
		uint16_t dict_idx[AlpRDConstants::MAX_DICTIONARY_SIZE];
		for (uint8_t j = 0; j < AlpRDConstants::MAX_DICTIONARY_SIZE; j++) {
			const uint8_t k = j < dict_size ? j : 0;
			dict[j] = compression_data.left_parts_dict[k];
			dict_idx[j] = k;
		}

		// Dictionary encoding for left parts
		for (idx_t i = 0; i < n_values; i++) {
			const uint16_t left = left_parts[i];
			uint16_t idx = dict_size;
			for (uint8_t j = 0; j < AlpRDConstants::MAX_DICTIONARY_SIZE; j++) {
				idx = (left == dict[j]) ? dict_idx[j] : idx;
			}
			left_indices[i] = idx;
		}

		// Left parts not found in the dictionary are stored as exceptions
		idx_t exceptions_count = 0;
		for (idx_t i = 0; i < n_values; i++) {
			const bool is_exception = left_indices[i] == dict_size;
			left_indices[i] = is_exception ? static_cast<uint16_t>(0) : left_indices[i];
			compression_data.exceptions[exceptions_count] = left_parts[i];
			compression_data.exceptions_positions[exceptions_count] = UnsafeNumericCast<uint16_t>(i);
			exceptions_count += is_exception;
		}
		compression_data.exceptions_count = UnsafeNumericCast<uint16_t>(exceptions_count);

		auto right_bit_packed_size = BitpackingPrimitives::GetRequiredSize(n_values, right_bit_width);
		auto left_bit_packed_size = BitpackingPrimitives::GetRequiredSize(n_values, compression_data.left_bit_width);

		if (!EMPTY) {
			// Bitpacking Left and Right parts
			BitpackingPrimitives::PackBuffer<uint16_t, false>(data_ptr_cast(compression_data.left_parts_encoded),
			                                                  left_indices, n_values, compression_data.left_bit_width);
			BitpackingPrimitives::PackBuffer<uint64_t, false>(data_ptr_cast(compression_data.right_parts_encoded),
			                                                  right_parts, n_values, right_bit_width);
		}

		compression_data.left_bit_packed_size = left_bit_packed_size;
		compression_data.right_bit_packed_size = right_bit_packed_size;
	}
};

template <class T>
struct AlpRDDecompression {
	using EXACT_TYPE = typename FloatingToExact<T>::TYPE;

	static void Decompress(const_data_ptr_t left_encoded, const_data_ptr_t right_encoded,
	                       const AlpRDConstants::DICTIONARY_ELEMENT_TYPE *left_parts_dict, EXACT_TYPE *output,
	                       idx_t values_count, AlpRDConstants::EXCEPTIONS_COUNT_TYPE exceptions_count,
	                       const_data_ptr_t exceptions, const_data_ptr_t exceptions_positions,
	                       AlpRDConstants::BIT_WIDTH_TYPE left_bit_width,
	                       AlpRDConstants::BIT_WIDTH_TYPE right_bit_width) {
		AlpRDConstants::DICTIONARY_ELEMENT_TYPE left_decoded[AlpRDConstants::ALP_VECTOR_SIZE];

		// Bitunpacking left and right parts
		BitpackingPrimitives::UnPackBuffer<AlpRDConstants::DICTIONARY_ELEMENT_TYPE>(
		    data_ptr_cast(left_decoded), left_encoded, values_count, left_bit_width);
		BitpackingPrimitives::UnPackBufferWithFrame<EXACT_TYPE>(
		    data_ptr_cast(output), right_encoded, BitpackingPrimitives::RoundUpToAlgorithmGroupSize(values_count),
		    right_bit_width, 0);

		// Decoding
		for (idx_t i = 0; i < values_count; i++) {
			AlpRDConstants::DICTIONARY_ELEMENT_TYPE left = left_parts_dict[left_decoded[i]];
			EXACT_TYPE right = output[i];
			output[i] = (static_cast<EXACT_TYPE>(left) << right_bit_width) | right;
		}

		// Exceptions Patching (exceptions only occur in left parts)
		for (idx_t i = 0; i < exceptions_count; i++) {
			auto pos = Load<AlpRDConstants::EXCEPTION_POSITION_TYPE>(
			    exceptions_positions + i * sizeof(AlpRDConstants::EXCEPTION_POSITION_TYPE));
			EXACT_TYPE right = output[pos] & ((EXACT_TYPE(1) << right_bit_width) - 1);
			auto left = Load<AlpRDConstants::EXCEPTION_TYPE>(exceptions + i * sizeof(AlpRDConstants::EXCEPTION_TYPE));
			output[pos] = (static_cast<EXACT_TYPE>(left) << right_bit_width) | right;
		}
	}
};

} // namespace alp

} // namespace duckdb
