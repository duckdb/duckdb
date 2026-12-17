//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/autovec.hpp
//
// Auto-vectorization helpers for bit-unpacking and bitmap materialization.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/bswap.hpp"
#include "duckdb/common/smaller_binary.hpp"
#include "duckdb/common/typedefs.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <numeric>
#include <type_traits>
#include <utility>

#if (defined(__clang__) || (defined(__GNUC__) && __GNUC__ >= 12)) && (defined(__x86_64__) || defined(__aarch64__)) &&  \
    __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__ && !DUCKDB_SMALLER_BINARY(autovec) // clang/gcc, little-endian x86/arm
#define DUCKDB_AUTOVEC 1
#else
#define DUCKDB_AUTOVEC 0
#endif
#if DUCKDB_AUTOVEC && defined(__x86_64__)
#define DUCKDB_AUTOVEC_X86 1
#else
#define DUCKDB_AUTOVEC_X86 0
#endif
#if defined(__AVX2__)
#define DUCKDB_AUTOVEC_SIMD_BYTES 32 // the registers the kernels are compiled for
#else
#define DUCKDB_AUTOVEC_SIMD_BYTES 16 // NEON, or baseline x86
#endif
#if defined(_MSC_VER)
#define DUCKDB_BITPACKING_RESTRICT
#define DUCKDB_NOINLINE __declspec(noinline)
#else
#define DUCKDB_BITPACKING_RESTRICT __restrict // MSVC cannot parse dependent __restrict pointers
#define DUCKDB_NOINLINE            __attribute__((noinline))
#endif
// Pin the unroll of hot dense loops: ops with no vector instruction compile to a placement-sensitive scalar loop.
#if defined(__clang__)
#define DUCKDB_UNROLL_LOOP _Pragma("clang loop unroll_count(4)")
#elif defined(__GNUC__)
#define DUCKDB_UNROLL_LOOP _Pragma("GCC unroll 8")
#else
#define DUCKDB_UNROLL_LOOP
#endif
// Executor flat loops: unroll only on aarch64. The x86 avx2 vectorizer already unrolls, and the
// pragma multiplies the per-instantiation code size of the widest-instantiated templates.
#if defined(__aarch64__)
#define DUCKDB_UNROLL_FLAT_LOOP DUCKDB_UNROLL_LOOP
#else
#define DUCKDB_UNROLL_FLAT_LOOP
#endif

namespace duckdb {
struct AutoVec {
	//! Types that benefit from staging range comparisons as booleans on the supported targets.
	template <class T>
	static constexpr bool SupportsBatchRangeChecks() {
		// NEON can compare unsigned 64-bit lanes directly and narrow the results efficiently.
#if defined(__aarch64__)
		constexpr idx_t max_width = 8;
#else
		constexpr idx_t max_width = 4;
#endif
		return DUCKDB_AUTOVEC && std::is_integral<T>::value && sizeof(T) >= 2 && sizeof(T) <= max_width;
	}

	static uint8_t PackBooleanByte(const bool *matches) {
		// Pack values without depending on bool's object representation.
		uint8_t bytes[8];
		for (idx_t i = 0; i < 8; i++) {
			bytes[i] = matches[i];
		}
		// Pack eight 0/1 bytes into their corresponding bits.
		uint64_t word;
		std::memcpy(&word, bytes, sizeof(word));
		word = BSwapIfBE(word);
		return static_cast<uint8_t>((word * UINT64_C(0x0102040810204080)) >> 56);
	}

	//! Four consecutive masks of eight booleans each, in input order.
	static std::array<uint8_t, 4> PackBooleanMasks(const bool *matches) {
		std::array<uint8_t, 4> masks;
#if DUCKDB_AUTOVEC_X86 && defined(__AVX2__)
		static_assert(sizeof(bool) == 1, "expected byte booleans");
		using Bytes = char __attribute__((vector_size(32)));
		Bytes bytes;
		std::memcpy(&bytes, matches, sizeof(bytes));
		const auto bits = static_cast<uint32_t>(__builtin_ia32_pmovmskb256(static_cast<Bytes>(bytes == 1)));
		std::memcpy(masks.data(), &bits, sizeof(bits));
#else
		for (idx_t j = 0; j < masks.size(); ++j) {
			masks[j] = PackBooleanByte(matches + 8 * j);
		}
#endif
		return masks;
	}

	//! Pack up to 64 booleans in input order, leaving unused high bits clear.
	static uint64_t PackBooleanWord(const bool *matches, idx_t count) {
		uint64_t result = 0;
		idx_t i = 0;
#if DUCKDB_AUTOVEC
		for (; i + 32 <= count; i += 32) {
			const auto masks = PackBooleanMasks(matches + i);
			uint32_t bits;
			std::memcpy(&bits, masks.data(), sizeof(bits));
			result |= uint64_t(BSwapIfBE(bits)) << i;
		}
#endif
		for (; i < count; ++i) {
			result |= uint64_t(matches[i]) << i;
		}
		return result;
	}

	//! Visit one mask per eight booleans in complete 32-row blocks. Return the number of rows consumed.
	template <class T, class OP>
	static idx_t ForEachPackedBooleanMask(T matches, idx_t count, OP &&op) {
		idx_t i = 0;
		if constexpr (DUCKDB_AUTOVEC && std::is_same<T, const bool *>::value) {
			for (; i + 32 <= count; i += 32) {
				const auto masks = PackBooleanMasks(matches + i);
				for (idx_t j = 0; j < masks.size(); ++j) {
					op(i + 8 * j, masks[j]);
				}
			}
		}
		return i;
	}

	//! Inclusive prefix sum. The unsigned carry wraps at the width of the stored values.
	template <class T>
	static T PrefixSum(T *values, idx_t count, T carry) {
		idx_t i = 0;
		for (; i + 4 <= count; i += 4) {
			carry = values[i] += carry;
			carry = values[i + 1] += carry;
			carry = values[i + 2] += carry;
			carry = values[i + 3] += carry;
		}
		for (; i < count; ++i) {
			carry = values[i] += carry;
		}
		return carry;
	}

#if DUCKDB_AUTOVEC_X86
	//! Four-lane prefix sum for 32-bit deltas. The scalar loop is faster on ARM.
	static uint32_t PrefixSum(uint32_t *values, idx_t count, uint32_t carry) {
		using Lanes = uint32_t __attribute__((vector_size(16)));
		const Lanes zero {};
		Lanes run = zero + carry;
		idx_t i = 0;
		for (; i + 4 <= count; i += 4) {
			Lanes v;
			std::memcpy(&v, values + i, sizeof(v));
			v += __builtin_shufflevector(zero, v, 0, 4, 5, 6);
			v += __builtin_shufflevector(zero, v, 0, 1, 4, 5);
			v += run;
			std::memcpy(values + i, &v, sizeof(v));
			run = zero + v[3];
		}
		carry = run[0];
		for (; i < count; ++i) {
			carry = values[i] += carry;
		}
		return carry;
	}
#endif
};

//! Whether computing all `span` rows densely beats computing the `selected` rows one by one: a dense pass gains
//! `simd_bytes / type_width` per row, and must gain 1.5x since a consumer may read the result through the selection
inline bool DenseAutoVecPaysOff(idx_t selected, idx_t span, idx_t type_width,
                                idx_t simd_bytes = DUCKDB_AUTOVEC_SIMD_BYTES) {
	return type_width && 2 * selected * simd_bytes >= 3 * span * type_width; // 0-width (nested) payloads => no autovec
}

//! Gather packed bytes into words and extract the fields with scalar arithmetic.
template <uint32_t WIDTH, class T>
struct ByteWindowUnpack {
	static constexpr bool SUPPORTED = DUCKDB_AUTOVEC && std::is_integral<T>::value && WIDTH > 0 && WIDTH <= 32 &&
	                                  WIDTH < sizeof(T) * 8;
#if DUCKDB_AUTOVEC
	using UInt8x16 = uint8_t __attribute__((vector_size(16)));
	static constexpr uint32_t window_bits = WIDTH + 8 - std::gcd(WIDTH, uint32_t(8));
	// narrow outputs whose window exceeds 16 bits would otherwise gather four lanes at a time
	static constexpr bool wide = DUCKDB_AUTOVEC_X86 && (sizeof(T) >= 4 ? WIDTH <= 13 : window_bits > 16);
	static constexpr bool packed_word = wide && WIDTH <= 4 && 8 % WIDTH == 0;
	using ArmWord = std::conditional_t<sizeof(T) == 1 || window_bits <= 8, uint8_t,
	                                   std::conditional_t<sizeof(T) <= 2 || window_bits <= 16, uint16_t, uint32_t>>;
	using X86Word = std::conditional_t<!wide && window_bits <= 16, uint16_t, uint32_t>;
	using Word = std::conditional_t<DUCKDB_AUTOVEC_X86, X86Word, ArmWord>;
	static constexpr bool wide_window = wide || (DUCKDB_AUTOVEC_X86 && sizeof(T) <= 2 && window_bits <= 16);
#if defined(__AVX2__)
	static constexpr uint32_t register_bytes = 32;
#else
	static constexpr uint32_t register_bytes = 16;
#endif
	// A broadcast packed word can shift directly into one register of output values.
	static constexpr uint32_t lanes =
	    packed_word ? register_bytes / sizeof(T) : (wide_window ? register_bytes : 16) / sizeof(Word);
	// Split the gather when the packed input spans two 16-byte windows.
	static constexpr uint32_t window_lanes = lanes * WIDTH > 128 ? lanes / 2 : lanes;
	static constexpr idx_t reserve = packed_word ? 0 : (16 + 4 * WIDTH - 1) / (4 * WIDTH);

	template <uint32_t PHASE, uint32_t EXTRA, std::size_t... I>
	static inline auto Gather(UInt8x16 window, std::index_sequence<I...>) {
		// A wrapped index supplies only bits above the last field, which the mask discards.
		return __builtin_shufflevector(
		    window, window,
		    static_cast<int>(((PHASE + (I / sizeof(Word)) * WIDTH) / 8 + I % sizeof(Word) + EXTRA) % 16)...);
	}

	template <uint32_t PHASE, std::size_t... I>
	static constexpr auto Multipliers(std::index_sequence<I...>) {
		// Multiply 16-bit lanes to align the fields for a shared right shift.
		return std::array<uint16_t, sizeof...(I)> {
		    static_cast<uint16_t>(1u << (16 - WIDTH - ((PHASE + I * WIDTH) % 8)))...};
	}

	template <uint32_t BASE>
	__attribute__((always_inline)) static inline void Decode(const uint8_t *DUCKDB_BITPACKING_RESTRICT input,
	                                                         T *DUCKDB_BITPACKING_RESTRICT output, T frame) {
		constexpr uint32_t phase = BASE * WIDTH % 8;
		constexpr Word mask = static_cast<Word>((uint64_t(1) << WIDTH) - 1);
		constexpr bool spills = window_bits > 8 * sizeof(Word);
		Word packed;
		Word words[window_lanes];
		Word extra[window_lanes];
		for (uint32_t start = 0; start < lanes; start += window_lanes) {
			if constexpr (packed_word) {
				std::memcpy(&packed, input + BASE * WIDTH / 32 * sizeof(packed), sizeof(packed));
			} else {
				UInt8x16 window;
				std::memcpy(&window, input + (BASE + start) * WIDTH / 8, sizeof(window));
				auto low = Gather<phase, 0>(window, std::make_index_sequence<window_lanes * sizeof(Word)> {});
				std::memcpy(words, &low, sizeof(low));
				if constexpr (spills) {
					auto high = Gather<phase, 1>(window, std::make_index_sequence<window_lanes * sizeof(Word)> {});
					std::memcpy(extra, &high, sizeof(high));
				}
			}
			// Vectorize the extraction at the input word width even when the result is widened.
#if defined(__clang__) && defined(__OPTIMIZE__)
#if !__has_feature(address_sanitizer) && !__has_feature(undefined_behavior_sanitizer)
#pragma clang loop unroll(disable) vectorize(assume_safety) vectorize_width(window_lanes) interleave_count(1)
#endif
#elif defined(__GNUC__)
#pragma GCC unroll 1
#endif
			for (uint32_t i = 0; i < window_lanes; ++i) {
				const uint32_t shift = (phase + i * WIDTH) % 8;
				if constexpr (packed_word) {
					output[i] = static_cast<T>(frame + ((packed >> (BASE * WIDTH % 32 + i * WIDTH)) & mask));
				} else if constexpr (DUCKDB_AUTOVEC_X86 && sizeof(Word) == 2 && WIDTH % 8 != 0) {
					constexpr uint32_t alignment = 16 - WIDTH;
					static constexpr auto multipliers = Multipliers<phase>(std::make_index_sequence<window_lanes> {});
					Word aligned = static_cast<Word>(uint32_t(words[i]) * multipliers[i]);
					output[start + i] = static_cast<T>(frame + (aligned >> alignment));
				} else {
					Word value = words[i] >> shift;
					if constexpr (spills) {
						// A byte lane shifted left by eight contributes no bits.
						if (sizeof(Word) > 1 || shift != 0) {
							value |= static_cast<Word>(extra[i] << (8 - shift));
						}
					}
					output[start + i] = static_cast<T>(frame + (value & mask));
				}
			}
		}
	}

	template <std::size_t... I>
	__attribute__((always_inline)) static inline void Group(const uint32_t *DUCKDB_BITPACKING_RESTRICT input,
	                                                        T *DUCKDB_BITPACKING_RESTRICT output, T frame,
	                                                        std::index_sequence<I...>) {
		(Decode<I * lanes>(reinterpret_cast<const uint8_t *>(input), output + I * lanes, frame), ...);
	}
	__attribute__((always_inline)) static inline void UnpackGroup(const uint32_t *DUCKDB_BITPACKING_RESTRICT input,
	                                                              T *DUCKDB_BITPACKING_RESTRICT output, T frame) {
		Group(input, output, frame, std::make_index_sequence<32 / lanes> {});
	}
#endif
};

} // namespace duckdb
