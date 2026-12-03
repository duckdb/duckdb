//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/autovec.hpp
//
// Auto-vectorization helpers for bit-unpacking and bitmap materialization.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/smaller_binary.hpp"
#include "duckdb/common/typedefs.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <type_traits>
#include <utility>
#if defined(__x86_64__) && defined(_WIN32)
#include <intrin.h>
#elif defined(__x86_64__)
#include <cpuid.h>
#endif

#if (defined(__clang__) || (defined(__GNUC__) && __GNUC__ >= 12)) && (defined(__x86_64__) || defined(__aarch64__)) &&  \
    __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__ && !DUCKDB_SMALLER_BINARY(autovec) // clang/gcc, little-endian x86/arm
#define DUCKDB_AUTOVEC 1
#else
#define DUCKDB_AUTOVEC 0
#endif
#if DUCKDB_AUTOVEC
#define DUCKDB_AUTOVEC_INLINE __attribute__((always_inline)) // kernel bodies must land inside their caller's copy
#else
#define DUCKDB_AUTOVEC_INLINE
#endif
#if DUCKDB_AUTOVEC && defined(__x86_64__)
#define DUCKDB_AUTOVEC_TARGET     __attribute__((target("avx2"))) // widened x86 kernels
#define DUCKDB_AUTOVEC_X86        1
#define DUCKDB_AUTOVEC_SIMD_BYTES 32 // AVX2 registers
#else
#define DUCKDB_AUTOVEC_TARGET
#define DUCKDB_AUTOVEC_X86        0
#define DUCKDB_AUTOVEC_SIMD_BYTES 16 // NEON (and the baseline x86 kernels)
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
#if DUCKDB_AUTOVEC && defined(__x86_64__)
//! cpuid/xgetbv probe, needs no compiler runtime library unlike __builtin_cpu_supports (clang-cl extensions)
inline bool CpuSupportsAvx2() {
	constexpr uint32_t OSXSAVE_BIT = 1u << 27; // leaf 1 ecx
	constexpr uint32_t AVX_BIT = 1u << 28;     // leaf 1 ecx
	constexpr uint32_t AVX2_BIT = 1u << 5;     // leaf 7 ebx
	constexpr uint64_t XMM_YMM_STATE = 6;      // xcr0: SSE and AVX register state saved by the OS
#if defined(_WIN32)
	int regs[4];
	__cpuid(regs, 0);
	if (static_cast<uint32_t>(regs[0]) < 7) {
		return false;
	}
	__cpuidex(regs, 1, 0);
	const auto ecx1 = static_cast<uint32_t>(regs[2]);
	if (!(ecx1 & OSXSAVE_BIT) || !(ecx1 & AVX_BIT)) {
		return false;
	}
	__cpuidex(regs, 7, 0);
	if (!(static_cast<uint32_t>(regs[1]) & AVX2_BIT)) {
		return false;
	}
	return (_xgetbv(0) & XMM_YMM_STATE) == XMM_YMM_STATE;
#else
	unsigned int eax, ebx, ecx, edx;
	if (!__get_cpuid(0, &eax, &ebx, &ecx, &edx) || eax < 7) {
		return false;
	}
	if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx) || !(ecx & OSXSAVE_BIT) || !(ecx & AVX_BIT)) {
		return false;
	}
	if (!__get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx) || !(ebx & AVX2_BIT)) {
		return false;
	}
	uint32_t xcr0_lo, xcr0_hi;
	__asm__ volatile("xgetbv" : "=a"(xcr0_lo), "=d"(xcr0_hi) : "c"(0));
	return (xcr0_lo & XMM_YMM_STATE) == XMM_YMM_STATE;
#endif
}
#endif
inline bool CpuBenefitsFromAutoVec() {
#if !DUCKDB_AUTOVEC
	return false; // not compiled in
#elif defined(__aarch64__)
	return true; // NEON is always available
#else
	static const bool enabled = CpuSupportsAvx2() && !getenv("DUCKDB_DISABLE_AVX2"); // cached
	return enabled;
#endif
}
template <class T>
static constexpr bool UseShuffleUnpack(uint32_t width) {
	return DUCKDB_AUTOVEC && std::is_integral<T>::value && width > 0 && width <= 32 && width < sizeof(T) * 8;
}
//! Whether kernels compiled for the widened ISA may run at all. Only x86 can lack it at runtime (pre-AVX2);
//! elsewhere the flat loops are plain code and are always reachable.
inline bool CpuCanRunAutoVecKernels() {
#if DUCKDB_AUTOVEC && defined(__x86_64__)
	return CpuBenefitsFromAutoVec();
#else
	return true;
#endif
}
//! Whether computing all `span` rows densely beats computing the `selected` rows one by one: a dense pass gains
//! `simd_bytes / type_width` per row, and must gain 1.5x since a consumer may read the result through the selection
inline bool DenseAutoVecPaysOff(idx_t selected, idx_t span, idx_t type_width,
                                idx_t simd_bytes = DUCKDB_AUTOVEC_SIMD_BYTES) {
	return type_width && 2 * selected * simd_bytes >= 3 * span * type_width; // 0-width (nested) payloads => no autovec
}
//! Run a kernel body in its widened-ISA copy when the CPU has it, else at baseline. The body is a lambda taking a
//! std::bool_constant that says which copy it is; it is written once and compiled into both.
template <class FN>
DUCKDB_AUTOVEC_TARGET static inline auto RunWideKernel(FN &fn) {
	return fn(std::true_type {});
}
template <class FN>
static inline auto RunAutoVecKernel(FN &&fn) {
	if (CpuCanRunAutoVecKernels()) {
		return RunWideKernel(fn);
	}
	return fn(std::false_type {});
}
//! Pack 64 bytes, each 0 or 1, into a bitmap word: byte j becomes bit j
template <class WIDE>
DUCKDB_AUTOVEC_INLINE static inline uint64_t BoolsToBits(const uint8_t *bytes, WIDE) {
	uint64_t word = 0; // the multiply lands byte j on bit 56+j, so the product's top byte is that group's mask
	for (size_t g = 0; g < 8; g++) {
		uint64_t chunk;
		std::memcpy(&chunk, bytes + g * 8, 8);
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
		chunk = __builtin_bswap64(chunk);
#endif
		word |= uint64_t(uint8_t((chunk * 0x0102040810204080ULL) >> 56)) << (g * 8);
	}
	return word;
}
#if DUCKDB_AUTOVEC_X86
// not always_inline: the body lambda is parsed at baseline, this folds in once the lambda sits in the wide copy
DUCKDB_AUTOVEC_TARGET static inline uint64_t BoolsToBits(const uint8_t *bytes, std::true_type) {
	typedef char duckdb_av_c8x32 __attribute__((vector_size(32))); // vpmovmskb takes 32 bytes to 32 bits
	duckdb_av_c8x32 lo, hi;
	std::memcpy(&lo, bytes, 32);
	std::memcpy(&hi, bytes + 32, 32);
	return uint32_t(__builtin_ia32_pmovmskb256((duckdb_av_c8x32)(lo == 1))) |
	       uint64_t(uint32_t(__builtin_ia32_pmovmskb256((duckdb_av_c8x32)(hi == 1)))) << 32;
}
#endif
#if DUCKDB_AUTOVEC
typedef uint8_t UInt8x16 __attribute__((vector_size(16)));
typedef uint32_t UInt32x4 __attribute__((vector_size(16)));
#if DUCKDB_AUTOVEC_X86
//! Shift lanes up by SHIFT, filling from zero: lane i becomes v[i-SHIFT], or 0 below that.
template <class VEC, uint32_t SHIFT, std::size_t... I>
static inline VEC ShiftLanesImpl(VEC z, VEC v, std::index_sequence<I...>) {
	constexpr int N = sizeof(VEC) / sizeof(VEC {}[0]);
	return __builtin_shufflevector(z, v, static_cast<int>(I < SHIFT ? I : N + I - SHIFT)...);
}
//! In-register prefix sum in log2(N) shift-and-add steps. Faster (1.6x) on X86 but slower (0.7x) on ARM.
//! 16-byte lanes only, so baseline SSE2 code may call it without a CPU check.
template <class VEC, uint32_t SHIFT = 1>
static inline VEC PrefixSum(VEC v) {
	constexpr uint32_t N = sizeof(VEC) / sizeof(VEC {}[0]);
	if constexpr (SHIFT < N) {
		v += ShiftLanesImpl<VEC, SHIFT>(VEC {}, v, std::make_index_sequence<N> {});
		return PrefixSum<VEC, SHIFT * 2>(v);
	} else {
		return v;
	}
}
#endif
//! Gather packed bytes into words and extract the fields with scalar arithmetic.
template <uint32_t WIDTH, class T>
struct ByteWindowUnpack {
	static constexpr uint32_t window_bits = WIDTH + 8 - std::gcd(WIDTH, uint32_t(8));
	// narrow outputs whose window exceeds 16 bits would otherwise gather four lanes at a time
	static constexpr bool wide = DUCKDB_AUTOVEC_X86 && (sizeof(T) >= 4 ? WIDTH <= 13 : window_bits > 16);
	static constexpr bool packed_word = wide && WIDTH <= 4 && 8 % WIDTH == 0;
	using ArmWord = std::conditional_t<sizeof(T) == 1 || window_bits <= 8, uint8_t,
	                                   std::conditional_t<sizeof(T) <= 2 || window_bits <= 16, uint16_t, uint32_t>>;
	using X86Word = std::conditional_t<!wide && window_bits <= 16, uint16_t, uint32_t>;
	using Word = std::conditional_t<DUCKDB_AUTOVEC_X86, X86Word, ArmWord>;
	static constexpr bool wide_window = wide || (DUCKDB_AUTOVEC_X86 && sizeof(T) <= 2 && window_bits <= 16);
	// A broadcast packed word can shift directly into one register of output values.
	static constexpr uint32_t lanes = packed_word ? 32 / sizeof(T) : (wide_window ? 32 : 16) / sizeof(Word);
	// Split the gather when the packed input spans two 16-byte windows.
	static constexpr uint32_t window_lanes = lanes * WIDTH > 128 ? lanes / 2 : lanes;
	static constexpr idx_t reserve = packed_word ? 0 : (16 + 4 * WIDTH - 1) / (4 * WIDTH);

	template <uint32_t PHASE, uint32_t EXTRA, std::size_t... I>
	DUCKDB_AUTOVEC_TARGET static inline auto Gather(UInt8x16 window, std::index_sequence<I...>) {
		// A wrapped index supplies only bits above the last field, which the mask discards.
		return __builtin_shufflevector(
		    window, window,
		    static_cast<int>(((PHASE + (I / sizeof(Word)) * WIDTH) / 8 + I % sizeof(Word) + EXTRA) % 16)...);
	}

	template <uint32_t PHASE, std::size_t... I>
	static constexpr auto Multipliers(std::index_sequence<I...>) {
		// AVX2 multiplies 16-bit lanes to align the fields for a shared right shift.
		return std::array<uint16_t, sizeof...(I)> {
		    static_cast<uint16_t>(1u << (16 - WIDTH - ((PHASE + I * WIDTH) % 8)))...};
	}

	template <uint32_t BASE>
	DUCKDB_AUTOVEC_TARGET __attribute__((always_inline)) static inline void
	Decode(const uint8_t *DUCKDB_BITPACKING_RESTRICT input, T *DUCKDB_BITPACKING_RESTRICT output, T frame) {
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
						value |= static_cast<Word>(extra[i] << (8 - shift));
					}
					output[start + i] = static_cast<T>(frame + (value & mask));
				}
			}
		}
	}

	template <std::size_t... I>
	DUCKDB_AUTOVEC_TARGET __attribute__((always_inline)) static inline void
	Group(const uint32_t *DUCKDB_BITPACKING_RESTRICT input, T *DUCKDB_BITPACKING_RESTRICT output, T frame,
	      std::index_sequence<I...>) {
		(Decode<I * lanes>(reinterpret_cast<const uint8_t *>(input), output + I * lanes, frame), ...);
	}
};

template <uint32_t WIDTH, class T>
DUCKDB_AUTOVEC_TARGET static inline void ShuffleUnpackGroup(const uint32_t *DUCKDB_BITPACKING_RESTRICT input,
                                                            T *DUCKDB_BITPACKING_RESTRICT output, T frame) {
	using K = ByteWindowUnpack<WIDTH, T>;
	K::Group(input, output, frame, std::make_index_sequence<32 / K::lanes> {});
}

template <uint32_t WIDTH, class T>
DUCKDB_AUTOVEC_TARGET static inline idx_t ShuffleUnpack(const uint32_t *DUCKDB_BITPACKING_RESTRICT input,
                                                        T *DUCKDB_BITPACKING_RESTRICT output, idx_t groups,
                                                        T frame = 0) {
	constexpr idx_t reserve = ByteWindowUnpack<WIDTH, T>::reserve;
	const idx_t fast = groups > reserve ? groups - reserve : 0;
	for (idx_t group = 0; group < fast; ++group) {
		ShuffleUnpackGroup<WIDTH, T>(input + group * WIDTH, output + group * 32, frame);
	}
	return fast;
}
#endif // DUCKDB_AUTOVEC

} // namespace duckdb
