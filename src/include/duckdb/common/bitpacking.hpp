//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/bitpacking.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/assert.hpp"
#include "duckdb/common/autovec.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

namespace duckdb {
namespace bitpacking {
static constexpr const uint32_t BITPACKING_GROUP_SIZE = 32;
//! The on-disk format uses native 8/16-bit words for narrow values and native 32-bit words otherwise.
template <class T>
using PackedWord = std::conditional_t<(sizeof(T) < sizeof(uint32_t)), T, uint32_t>;
template <class T>
static inline T LoadWord(const T *DUCKDB_BITPACKING_RESTRICT p) {
	T v;
	std::memcpy(&v, static_cast<const void *>(p), sizeof(T)); // unaligned-safe word load
	return v;
}
template <uint32_t WIDTH>
static constexpr uint64_t Mask() {
	if constexpr (WIDTH == 64) {
		return ~uint64_t(0);
	} else if constexpr (WIDTH == 0) {
		return 0;
	} else {
		return (uint64_t(1) << WIDTH) - 1;
	}
}
template <uint32_t WIDTH, class OUT_T, std::size_t INDEX>
static inline void UnpackValue(const uint32_t *DUCKDB_BITPACKING_RESTRICT in, OUT_T *DUCKDB_BITPACKING_RESTRICT out,
                               OUT_T frame) {
	static_assert(WIDTH <= sizeof(OUT_T) * 8, "Bitpacking width exceeds output type width");
	if constexpr (sizeof(OUT_T) <= sizeof(uint32_t)) {
		constexpr idx_t bits = 8 * sizeof(OUT_T);
		constexpr idx_t bit_position = INDEX * WIDTH;
		constexpr idx_t word_index = bit_position / bits;
		constexpr uint32_t shift = bit_position % bits;
		constexpr uint32_t mask = uint32_t(Mask<WIDTH>());
		const OUT_T *DUCKDB_BITPACKING_RESTRICT r = reinterpret_cast<const OUT_T *>(in);
		if constexpr (shift + WIDTH <= bits) {
			out[INDEX] = OUT_T(OUT_T((uint32_t(LoadWord(r + word_index)) >> shift) & mask) + frame);
		} else {
			out[INDEX] = OUT_T(OUT_T(((uint32_t(LoadWord(r + word_index)) >> shift) |
			                          (uint32_t(LoadWord(r + word_index + 1)) << (bits - shift))) &
			                         mask) +
			                   frame);
		}
	} else {
		constexpr idx_t bit_position = INDEX * WIDTH;
		constexpr idx_t word_index = bit_position / 32;
		constexpr uint32_t shift = bit_position % 32;
		constexpr uint64_t mask = Mask<WIDTH>();
		uint64_t value = uint64_t(LoadWord(in + word_index)) >> shift;
		if constexpr (shift + WIDTH > 32) { // guard, or the last value of a group reads past the packed buffer
			value |= uint64_t(LoadWord(in + word_index + 1)) << (32 - shift);
		}
		if constexpr (shift + WIDTH > 64) {
			value |= uint64_t(LoadWord(in + word_index + 2)) << (64 - shift);
		}
		out[INDEX] = OUT_T(OUT_T(value & mask) + frame);
	}
}
template <uint32_t WIDTH, class OUT_T, std::size_t... I>
static inline void UnpackBlockUnrolled(const uint32_t *DUCKDB_BITPACKING_RESTRICT in,
                                       OUT_T *DUCKDB_BITPACKING_RESTRICT out, OUT_T frame, std::index_sequence<I...>) {
	// in/out stay restrict parameters: a [&] closure would lose that and reload the words per value
	(UnpackValue<WIDTH, OUT_T, I>(in, out, frame), ...);
}
template <uint32_t WIDTH, class OUT_T>
static inline void UnpackBlock(const uint32_t *DUCKDB_BITPACKING_RESTRICT in, OUT_T *DUCKDB_BITPACKING_RESTRICT out,
                               OUT_T frame = 0) {
	if constexpr (WIDTH == 0) {
		for (uint32_t i = 0; i < BITPACKING_GROUP_SIZE; i++) {
			out[i] = frame;
		}
	} else if constexpr (WIDTH == 8 * sizeof(OUT_T) &&
	                     (!DUCKDB_IS_BIG_ENDIAN || sizeof(OUT_T) == sizeof(PackedWord<OUT_T>))) {
		// void casts: the word pointers carry no alignment guarantee at narrow-type offsets
		std::memcpy(static_cast<void *>(out), static_cast<const void *>(in), BITPACKING_GROUP_SIZE * sizeof(OUT_T));
		if (frame) {
			for (uint32_t i = 0; i < BITPACKING_GROUP_SIZE; i++) {
				out[i] = OUT_T(out[i] + frame);
			}
		}
	} else {
		UnpackBlockUnrolled<WIDTH, OUT_T>(in, out, frame, std::make_index_sequence<BITPACKING_GROUP_SIZE> {});
	}
}
template <uint32_t WIDTH, class OUT_T>
static inline void UnpackBuffer(const uint32_t *DUCKDB_BITPACKING_RESTRICT in, OUT_T *DUCKDB_BITPACKING_RESTRICT out,
                                idx_t groups, OUT_T frame = 0) {
	idx_t start = 0; // groups already handled by the shuffle path
#if DUCKDB_AUTOVEC
	if constexpr (UseShuffleUnpack<OUT_T>(WIDTH)) {
		if (CpuBenefitsFromAutoVec()) {
			start = ShuffleUnpack<WIDTH, OUT_T>(in, out, groups, frame);
		}
	}
#endif
	for (idx_t group = start; group < groups; group++) {
		UnpackBlock<WIDTH, OUT_T>(in + group * WIDTH, out + group * BITPACKING_GROUP_SIZE, frame);
	}
}
//! The group decoders of one width: fast decodes a group that at least reserve groups follow, generic any group
template <class OUT_T>
struct GroupKernels {
	using Decode = void (*)(const uint32_t *DUCKDB_BITPACKING_RESTRICT in, OUT_T *DUCKDB_BITPACKING_RESTRICT out,
	                        OUT_T frame);
	Decode fast;
	Decode generic;
	idx_t reserve;
};
template <class OUT_T, uint32_t WIDTH>
static GroupKernels<OUT_T> MakeGroupKernels() {
#if DUCKDB_AUTOVEC
	if constexpr (UseShuffleUnpack<OUT_T>(WIDTH)) {
		if (CpuBenefitsFromAutoVec()) {
			return {ShuffleUnpackGroup<WIDTH, OUT_T>, UnpackBlock<WIDTH, OUT_T>, ShuffleKernel<WIDTH, OUT_T>::reserve};
		}
	}
#endif
	return {UnpackBlock<WIDTH, OUT_T>, UnpackBlock<WIDTH, OUT_T>, 0};
}
template <class OUT_T, std::size_t... W>
static GroupKernels<OUT_T> GroupKernelsImpl(uint32_t width, std::index_sequence<W...>) {
	using Make = GroupKernels<OUT_T> (*)();
	static constexpr Make table[] = {MakeGroupKernels<OUT_T, uint32_t(W)>...};
	return table[width]();
}
//! Resolve the group decoders of a runtime width once
template <class OUT_T>
static GroupKernels<OUT_T> GroupKernelsFor(uint32_t width) {
	if (width > sizeof(OUT_T) * 8) {
		InternalException::Throw("Invalid bit width for bitpacking");
	}
	return GroupKernelsImpl<OUT_T>(width, std::make_index_sequence<sizeof(OUT_T) * 8 + 1> {});
}

//! Gather rows from an input of total_groups groups, decoding a group when the next row leaves the current one.
//! row_at(k) gives ascending row offsets and DConstants::INVALID_INDEX ends them; returns the first k not gathered.
template <class OUT_T, class ROW_AT>
static inline idx_t UnpackGather(const uint32_t *DUCKDB_BITPACKING_RESTRICT in, idx_t total_groups, uint32_t width,
                                 OUT_T frame, ROW_AT row_at, idx_t first, idx_t count,
                                 OUT_T *DUCKDB_BITPACKING_RESTRICT out) {
	const auto kernels = GroupKernelsFor<OUT_T>(width);
	const idx_t fast_limit = total_groups > kernels.reserve ? total_groups - kernels.reserve : 0;
	OUT_T scratch[BITPACKING_GROUP_SIZE];
	idx_t current = DConstants::INVALID_INDEX;
	idx_t k = first;
	for (; k < count; k++) {
		const idx_t row = row_at(k);
		if (row == DConstants::INVALID_INDEX) {
			break;
		}
		const idx_t group = row / BITPACKING_GROUP_SIZE;
		if (group != current) {
			current = group;
			const auto decode = group < fast_limit ? kernels.fast : kernels.generic;
			decode(in + group * width, scratch, frame);
		}
		out[k] = scratch[row % BITPACKING_GROUP_SIZE];
	}
	return k;
}
template <uint32_t WIDTH, class T, std::size_t INDEX>
static inline void PackValue(const T *DUCKDB_BITPACKING_RESTRICT in, uint8_t *DUCKDB_BITPACKING_RESTRICT out) {
	using Word = PackedWord<T>;
	constexpr auto WORD_BITS = sizeof(Word) * 8;
	constexpr auto SHIFT = (INDEX * WIDTH) % WORD_BITS;
	auto word = out + (INDEX * WIDTH / WORD_BITS) * sizeof(Word);
	const uint64_t value = in[INDEX] & Mask<WIDTH>();
	Word first = Word(value << SHIFT);
	if constexpr (SHIFT != 0) {
		first |= duckdb::Load<Word>(word);
	}
	duckdb::Store<Word>(first, word);
	if constexpr (SHIFT + WIDTH > WORD_BITS) {
		duckdb::Store<Word>(Word(value >> (WORD_BITS - SHIFT)), word + sizeof(Word));
	}
	if constexpr (SHIFT + WIDTH > 2 * WORD_BITS) {
		duckdb::Store<Word>(Word(value >> (2 * WORD_BITS - SHIFT)), word + 2 * sizeof(Word));
	}
}

template <uint32_t WIDTH, class T, std::size_t... I>
static inline void PackBlock(const T *DUCKDB_BITPACKING_RESTRICT in, uint8_t *DUCKDB_BITPACKING_RESTRICT out,
                             std::index_sequence<I...>) {
	if constexpr (WIDTH == 8 * sizeof(T) && (!DUCKDB_IS_BIG_ENDIAN || sizeof(T) == sizeof(PackedWord<T>))) {
		std::memcpy(out, in, BITPACKING_GROUP_SIZE * sizeof(T));
	} else if constexpr (WIDTH != 0) {
		(PackValue<WIDTH, T, I>(in, out), ...);
	}
}

template <uint32_t WIDTH, class T>
static inline void PackBuffer(const T *DUCKDB_BITPACKING_RESTRICT in, uint8_t *DUCKDB_BITPACKING_RESTRICT out,
                              idx_t groups) {
	for (idx_t group = 0; group < groups; group++) {
		PackBlock<WIDTH>(in + group * BITPACKING_GROUP_SIZE, out + group * WIDTH * sizeof(uint32_t),
		                 std::make_index_sequence<BITPACKING_GROUP_SIZE> {});
	}
}

template <class FUNC, std::size_t... W>
static inline bool DispatchWidthImpl(uint32_t width, FUNC &&func, std::index_sequence<W...>) { // width -> template
	return ((width == W && (func(std::integral_constant<uint32_t, uint32_t(W)> {}), true)) || ...);
}
template <uint32_t MAX_WIDTH, class FUNC>
static inline void DispatchWidth(uint32_t width, FUNC &&func) {
	if (!DispatchWidthImpl(width, std::forward<FUNC>(func), std::make_index_sequence<MAX_WIDTH + 1> {})) {
		InternalException::Throw("Invalid bit width for bitpacking");
	}
}

//! Route a runtime width to T's compile-time kernel; false for types with no fast path (hugeint).
template <class T, class FUNC>
static inline bool DispatchIntegral(const uint32_t bit, FUNC &&func) {
	if constexpr (std::is_integral<T>::value && !std::is_same<T, bool>::value) {
		using U = typename std::make_unsigned<T>::type;
		DispatchWidth<sizeof(T) * 8>(bit, [&](auto width) { func(width, U {}); });
		return true;
	} else {
		return false;
	}
}
template <class T>
inline bool TryFastPack(const T *DUCKDB_BITPACKING_RESTRICT in, void *DUCKDB_BITPACKING_RESTRICT out,
                        const uint32_t bit, const idx_t groups) {
	return DispatchIntegral<T>(bit, [&](auto width, auto u) {
		PackBuffer<decltype(width)::value>(reinterpret_cast<const decltype(u) *>(in), static_cast<data_ptr_t>(out),
		                                   groups);
	});
}
template <class T>
inline bool TryFastUnpack(const void *DUCKDB_BITPACKING_RESTRICT in, T *DUCKDB_BITPACKING_RESTRICT out,
                          const uint32_t bit, const idx_t groups, const T frame = 0) {
	return DispatchIntegral<T>(bit, [&](auto width, auto u) {
		using U = decltype(u);
		UnpackBuffer<decltype(width)::value>(reinterpret_cast<const uint32_t *>(in), reinterpret_cast<U *>(out), groups,
		                                     static_cast<U>(frame));
	});
}

template <class T, class ROW_AT>
inline bool TryFastUnpackGather(const void *DUCKDB_BITPACKING_RESTRICT in, T *DUCKDB_BITPACKING_RESTRICT out,
                                const idx_t total_groups, const uint32_t bit, const T frame, ROW_AT row_at,
                                idx_t &first, const idx_t count) {
	if constexpr (std::is_integral<T>::value && !std::is_same<T, bool>::value) {
		using U = typename std::make_unsigned<T>::type;
		first = UnpackGather<U>(reinterpret_cast<const uint32_t *>(in), total_groups, bit, static_cast<U>(frame),
		                        row_at, first, count, reinterpret_cast<U *>(out));
		return true;
	} else {
		return false;
	}
}

} // namespace bitpacking

using bitpacking_width_t = uint8_t;

struct HugeIntPacker {
	static void Pack(const uhugeint_t *__restrict in, uint32_t *__restrict out, bitpacking_width_t width);
	static void Unpack(const uint32_t *__restrict in, uhugeint_t *__restrict out, bitpacking_width_t width);
};

class BitpackingPrimitives {
public:
	static constexpr const idx_t BITPACKING_ALGORITHM_GROUP_SIZE = 32;
	static constexpr const idx_t BITPACKING_HEADER_SIZE = sizeof(uint64_t);
	static constexpr const bool BYTE_ALIGNED = false;

	// Adds the frame of reference to count values, wrapping through the unsigned type
	template <class T, class T_U = typename MakeUnsigned<T>::type>
	inline static void ApplyFrameOfReference(T *dst, T frame_of_reference, idx_t count) {
		if (!frame_of_reference) {
			return;
		}
		for (idx_t i = 0; i < count; i++) {
			reinterpret_cast<T_U *>(dst)[i] += static_cast<T_U>(frame_of_reference);
		}
	}
	// To ensure enough data is available, use GetRequiredSize() to determine the correct size for dst buffer
	template <class T, bool ASSUME_INPUT_ALIGNED = false>
	inline static void PackBuffer(data_ptr_t dst, T *src, idx_t count, bitpacking_width_t width) {
		idx_t misaligned_count = 0;
		if (ASSUME_INPUT_ALIGNED) {
			D_ASSERT(count % BITPACKING_ALGORITHM_GROUP_SIZE == 0);
		} else {
			misaligned_count = count % BITPACKING_ALGORITHM_GROUP_SIZE;
			count -= misaligned_count;
		}
		const auto groups = count / BITPACKING_ALGORITHM_GROUP_SIZE;
		if (!bitpacking::TryFastPack<T>(src, dst, static_cast<uint32_t>(width), groups)) {
			if (!std::is_same<T, hugeint_t>::value && !std::is_same<T, uhugeint_t>::value) {
				throw InternalException("Unsupported type for bitpacking");
			}
			for (idx_t group = 0; group < groups; group++) {
				HugeIntPacker::Pack(reinterpret_cast<const uhugeint_t *>(src) + group * BITPACKING_ALGORITHM_GROUP_SIZE,
				                    reinterpret_cast<uint32_t *>(dst) + group * width, width);
			}
		}
		// If the input was not aligned, pack the leftover values via a zero-padded group.
		if (misaligned_count) {
			T tmp_buffer[BITPACKING_ALGORITHM_GROUP_SIZE] = {0};
			memcpy(tmp_buffer, src + count, misaligned_count * sizeof(T));
			PackBuffer<T, true>(dst + (count * width) / 8, tmp_buffer, BITPACKING_ALGORITHM_GROUP_SIZE, width);
		}
	}

	template <class T>
	inline static void UnPackBuffer(data_ptr_t dst, const_data_ptr_t src, idx_t count, bitpacking_width_t width,
	                                bool skip_sign_extension = false, T frame_of_reference = 0) { // adds frame inline
		const auto rounded_count = RoundUpToAlgorithmGroupSize(count); // dst must hold the rounded count
		const auto groups = rounded_count / BITPACKING_ALGORITHM_GROUP_SIZE;
		if (!bitpacking::TryFastUnpack<T>(src, reinterpret_cast<T *>(dst), static_cast<uint32_t>(width), groups,
		                                  frame_of_reference)) {
			if constexpr (std::is_same<T, hugeint_t>::value || std::is_same<T, uhugeint_t>::value) {
				for (idx_t group = 0; group < groups; group++) {
					HugeIntPacker::Unpack(reinterpret_cast<const uint32_t *>(src) + group * width,
					                      reinterpret_cast<uhugeint_t *>(dst) + group * BITPACKING_ALGORITHM_GROUP_SIZE,
					                      width);
				}
				ApplyFrameOfReference<T>(reinterpret_cast<T *>(dst), frame_of_reference, rounded_count);
			} else {
				throw InternalException("Unsupported type for bitpacking");
			}
		}

		if (NumericLimits<T>::IsSigned() && !skip_sign_extension && width > 0 && width < sizeof(T) * 8) {
			SignExtend<T>(dst, width, rounded_count);
		}
	}

	// Unpacks a block of BITPACKING_ALGORITHM_GROUP_SIZE values
	template <class T>
	inline static void UnPackBlock(data_ptr_t dst, const_data_ptr_t src, bitpacking_width_t width,
	                               bool skip_sign_extension = false) {
		return UnPackBuffer<T>(dst, src, BITPACKING_ALGORITHM_GROUP_SIZE, width, skip_sign_extension);
	}

	// Gathers rows row_at(first..count) from a payload of total_groups algorithm groups, adding the frame inline;
	// returns the first row position not gathered
	template <class T, class ROW_AT>
	inline static idx_t UnPackGather(T *dst, const_data_ptr_t src, idx_t total_groups, bitpacking_width_t width,
	                                 T frame, ROW_AT row_at, idx_t first, idx_t count) {
		if (bitpacking::TryFastUnpackGather<T>(src, dst, total_groups, static_cast<uint32_t>(width), frame, row_at,
		                                       first, count)) {
			return first;
		}
		if constexpr (std::is_same<T, hugeint_t>::value || std::is_same<T, uhugeint_t>::value) {
			T scratch[BITPACKING_ALGORITHM_GROUP_SIZE];
			idx_t current = DConstants::INVALID_INDEX;
			for (; first < count; first++) {
				const idx_t row = row_at(first);
				if (row == DConstants::INVALID_INDEX) {
					break;
				}
				const idx_t group = row / BITPACKING_ALGORITHM_GROUP_SIZE;
				if (group != current) {
					current = group;
					HugeIntPacker::Unpack(reinterpret_cast<const uint32_t *>(src) + group * width,
					                      reinterpret_cast<uhugeint_t *>(scratch), width);
					ApplyFrameOfReference<T>(scratch, frame, BITPACKING_ALGORITHM_GROUP_SIZE);
				}
				dst[first] = scratch[row % BITPACKING_ALGORITHM_GROUP_SIZE];
			}
			return first;
		} else {
			throw InternalException("Unsupported type for bitpacking");
		}
	}

	// Unpacks unsigned residuals of any integral width and adds the frame inline
	template <class T>
	inline static void UnPackBufferWithFrame(data_ptr_t dst, const_data_ptr_t src, idx_t count,
	                                         bitpacking_width_t width, T frame) {
		D_ASSERT(count % BITPACKING_ALGORITHM_GROUP_SIZE == 0);
		UnPackBuffer<T>(dst, src, count, width, true, frame);
	}

	// Calculates the minimum required number of bits per value that can store all values
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T value) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(value, value);
	}

	// Calculates the minimum required number of bits per value that can store all values
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T *values, idx_t count) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(values, count);
	}

	// Calculates the minimum required number of bits per value that can store all values,
	// given a predetermined minimum and maximum value of the buffer
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T minimum, T maximum) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(minimum, maximum);
	}

	inline static idx_t GetRequiredSize(idx_t count, bitpacking_width_t width) {
		count = RoundUpToAlgorithmGroupSize(count);
		return ((count * width) / 8);
	}

	template <class T>
	inline static T RoundUpToAlgorithmGroupSize(T num_to_round) {
		int remainder = num_to_round % BITPACKING_ALGORITHM_GROUP_SIZE;
		if (remainder == 0) {
			return num_to_round;
		}

		return num_to_round + BITPACKING_ALGORITHM_GROUP_SIZE - NumericCast<idx_t>(remainder);
	}

private:
	template <class T, bool is_signed, bool round_to_next_byte = false>
	static bitpacking_width_t FindMinimumBitWidth(T *values, idx_t count) {
		T min_value = values[0];
		T max_value = values[0];

		for (idx_t i = 1; i < count; i++) {
			if (values[i] > max_value) {
				max_value = values[i];
			}

			if (is_signed) {
				if (values[i] < min_value) {
					min_value = values[i];
				}
			}
		}

		return FindMinimumBitWidth<T, is_signed, round_to_next_byte>(min_value, max_value);
	}

	template <class T, bool is_signed, bool round_to_next_byte = false>
	static bitpacking_width_t FindMinimumBitWidth(T min_value, T max_value) {
		bitpacking_width_t bitwidth;
		T value;

		if (is_signed) {
			if (min_value == NumericLimits<T>::Minimum()) {
				// handle special case of the minimal value, as it cannot be negated like all other values.
				return sizeof(T) * 8;
			} else {
				value = MaxValue((T)-min_value, max_value);
			}
		} else {
			value = max_value;
		}

		if (value == 0) {
			return 0;
		}

		if (is_signed) {
			bitwidth = 1;
		} else {
			bitwidth = 0;
		}

		while (value) {
			bitwidth++;
			value >>= 1;
		}

		bitwidth = GetEffectiveWidth<T>(bitwidth);

		// Assert results are correct
#ifdef DEBUG
		if (bitwidth < sizeof(T) * 8 && bitwidth != 0) {
			if (is_signed) {
				D_ASSERT(max_value <= (T(1) << (bitwidth - 1)) - 1);
				// D_ASSERT(min_value >= (T(-1) * ((T(1) << (bitwidth - 1)) - 1) - 1));
			} else {
				D_ASSERT(max_value <= (T(1) << (bitwidth)) - 1);
			}
		}
#endif
		if (round_to_next_byte) {
			return (bitwidth / 8 + (bitwidth % 8 != 0)) * 8;
		}
		return bitwidth;
	}

	// Sign bit extension
	template <class T, class T_U = typename MakeUnsigned<T>::type>
	static void SignExtend(data_ptr_t dst, bitpacking_width_t width, idx_t count) {
		T const mask = UnsafeNumericCast<T>(T_U(1) << (width - 1));
		for (idx_t i = 0; i < count; ++i) {
			T value = Load<T>(dst + i * sizeof(T));
			value = UnsafeNumericCast<T>(T_U(value) & ((T_U(1) << width) - T_U(1)));
			T result = (value ^ mask) - mask;
			Store(result, dst + i * sizeof(T));
		}
	}

	// Prevent compression at widths that are ineffective
	template <class T>
	static bitpacking_width_t GetEffectiveWidth(bitpacking_width_t width) {
		bitpacking_width_t bits_of_type = sizeof(T) * 8;
		bitpacking_width_t type_size = sizeof(T);
		if (width + type_size > bits_of_type) {
			return bits_of_type;
		}
		return width;
	}
};

} // namespace duckdb
