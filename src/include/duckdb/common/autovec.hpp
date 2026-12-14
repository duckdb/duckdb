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

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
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
#if DUCKDB_AUTOVEC && defined(__x86_64__)
#define DUCKDB_AUTOVEC_TARGET __attribute__((target("avx2"))) // widened x86 kernels
#define DUCKDB_AUTOVEC_X86    1 // x86: AVX2 has no per-lane 8/16-bit shifts, high-align via multiply
#else
#define DUCKDB_AUTOVEC_TARGET
#define DUCKDB_AUTOVEC_X86 0 // NEON shifts every lane width: keep the cheaper shift/combine kernel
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
//! The 31-bit uint32_t kernel would need a second byte window.
template <class T>
static constexpr bool UseShuffleUnpack(uint32_t width) {
	return DUCKDB_AUTOVEC && std::is_integral<T>::value && width > 0 && width <= 32 && width < sizeof(T) * 8 &&
	       !(sizeof(T) == 4 && width == 31);
}
#if DUCKDB_AUTOVEC
typedef uint8_t UInt8x16 __attribute__((vector_size(16)));
typedef uint16_t UInt16x8 __attribute__((vector_size(16)));
typedef uint32_t UInt32x4 __attribute__((vector_size(16)));
typedef uint32_t UInt32x8 __attribute__((vector_size(32)));
typedef uint64_t UInt64x4 __attribute__((vector_size(32)));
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
//! Gather each lane's window byte from BASE on; HI takes the next byte; w1 continues the window past 16 bytes.
template <class VEC, uint32_t WIDTH, uint32_t BASE, bool HI, std::size_t... I>
DUCKDB_AUTOVEC_TARGET static inline VEC GatherImpl(UInt8x16 w0, UInt8x16 w1, std::index_sequence<I...>) {
	constexpr idx_t LB = sizeof(VEC {}[0]);
	constexpr uint32_t WBYTE = (BASE * WIDTH) / 8; // byte the window starts at
	return (VEC)__builtin_shufflevector(
	    w0, w1, static_cast<int>(((BASE + I / LB) * WIDTH) / 8 - WBYTE + (HI ? 1 : 0) + I % LB)...);
}
template <class VEC, uint32_t WIDTH, uint32_t BASE, bool HI = false>
DUCKDB_AUTOVEC_TARGET static inline VEC Gather(UInt8x16 w0, UInt8x16 w1) {
	return GatherImpl<VEC, WIDTH, BASE, HI>(w0, w1, std::make_index_sequence<sizeof(VEC)> {});
}
//! Per-lane constants from offset r = ((BASE+K)*WIDTH)%8; HI_MUL = 2^(LANEBITS-WIDTH-r), 16-bit lanes' only shift.
enum class LaneOp { LO_SHIFT, HI_SHIFT, HI_MUL };
template <LaneOp OP, uint32_t LANEBITS, uint32_t WIDTH>
static constexpr uint64_t LaneVal(uint32_t r) { // r stays a parameter: HI_MUL's shift is negative when unused
	if constexpr (OP == LaneOp::LO_SHIFT) {
		return r;
	} else if constexpr (OP == LaneOp::HI_SHIFT) {
		return 8 - r;
	} else {
		return uint64_t(1) << (LANEBITS - WIDTH - r);
	}
}
template <class VEC, uint32_t WIDTH, uint32_t BASE, LaneOp OP, std::size_t... K>
DUCKDB_AUTOVEC_TARGET static inline VEC LaneConstsImpl(std::index_sequence<K...>) {
	constexpr uint32_t LANEBITS = 8 * sizeof(VEC {}[0]);
	return VEC {static_cast<decltype(VEC {}[0])>(LaneVal<OP, LANEBITS, WIDTH>(((BASE + K) * WIDTH) % 8))...};
}
template <class VEC, uint32_t WIDTH, uint32_t BASE, LaneOp OP>
DUCKDB_AUTOVEC_TARGET static inline VEC LaneConsts() {
	return LaneConstsImpl<VEC, WIDTH, BASE, OP>(std::make_index_sequence<sizeof(VEC) / sizeof(VEC {}[0])> {});
}
//! Does any lane's value spill past its lane after the in-byte shift?
template <class VEC, uint32_t WIDTH, uint32_t BASE>
static constexpr bool ShuffleLaneCrosses() {
	constexpr uint32_t LANEBITS = 8 * sizeof(VEC {}[0]);
	for (uint32_t i = 0; i < sizeof(VEC) / sizeof(VEC {}[0]); i++) {
		if (((BASE + i) * WIDTH) % 8 + WIDTH > LANEBITS) {
			return true;
		}
	}
	return false;
}
//! One kernel per width: gather at the value byte, shift unless byte-aligned, OR the crossing byte, mask, add frame.
template <class VEC, uint32_t WIDTH, uint32_t BASE>
DUCKDB_AUTOVEC_TARGET static inline VEC ShuffleDecode(UInt8x16 w0, UInt8x16 w1, VEC frame) {
	constexpr uint32_t LANEBITS = 8 * sizeof(VEC {}[0]);
	VEC v = Gather<VEC, WIDTH, BASE>(w0, w1);
	if constexpr (DUCKDB_AUTOVEC_X86 && sizeof(VEC {}[0]) == 2 && WIDTH % 8 != 0) {
		static_assert(!ShuffleLaneCrosses<VEC, WIDTH, BASE>(), "high-align needs the field inside its lane");
		return ((v * LaneConsts<VEC, WIDTH, BASE, LaneOp::HI_MUL>()) >> (LANEBITS - WIDTH)) + frame;
	} else {
		if constexpr (WIDTH % 8 != 0) { // byte-aligned widths are a pure gather
			v >>= LaneConsts<VEC, WIDTH, BASE, LaneOp::LO_SHIFT>();
		}
		if constexpr (ShuffleLaneCrosses<VEC, WIDTH, BASE>()) {
			v |= Gather<VEC, WIDTH, BASE, true>(w0, w1) << LaneConsts<VEC, WIDTH, BASE, LaneOp::HI_SHIFT>();
		}
		return (v & (VEC {} + static_cast<decltype(VEC {}[0])>((uint64_t(1) << WIDTH) - 1))) + frame;
	}
}
template <class VEC, uint32_t WIDTH, uint32_t BASE>
DUCKDB_AUTOVEC_TARGET static inline VEC ShuffleDecode(UInt8x16 w, VEC frame) { // window fits one register
	return ShuffleDecode<VEC, WIDTH, BASE>(w, w, frame);
}
//! One shuffle step of a width: the values it decodes, the packed bytes it consumes and the groups at the end of
//! an input whose windows would read past it
template <uint32_t WIDTH, class OUT_T>
struct ShuffleKernel {
	static constexpr idx_t width = WIDTH;
	// a u16 width whose field spills past its lane cannot be high-aligned: decode it in 32-bit lanes
	static constexpr bool wide16 = DUCKDB_AUTOVEC_X86 && sizeof(OUT_T) == 2 && ShuffleLaneCrosses<UInt16x8, WIDTH, 0>();
	static constexpr bool narrow8 =
	    sizeof(OUT_T) == 1 && !DUCKDB_AUTOVEC_X86 && !ShuffleLaneCrosses<UInt8x16, WIDTH, 0>();
	// one window fills one vector of output lanes
	static constexpr bool one_window = narrow8 || (sizeof(OUT_T) == 2 && !wide16);
	// 8-bit lanes have no multiply: decode two windows in 16-bit, narrow at the end
	static constexpr bool byte_pairs = !one_window && sizeof(OUT_T) == 1;
	// one window feeds eight 32-bit lanes (256-bit vectors: gcc scalarizes them on NEON, where the two-window
	// path serves these widths)
	static constexpr bool eight_lanes =
	    !one_window && !byte_pairs && DUCKDB_AUTOVEC_X86 && sizeof(OUT_T) == 8 && WIDTH <= 13;
	// otherwise two windows feed two 32-bit lane groups; widths past 32 never reach here
	static constexpr uint32_t wb1 = (4 * WIDTH) / 8;
	static constexpr idx_t vals = one_window ? 16 / sizeof(OUT_T) : byte_pairs ? 16 : 8;
	// keep constant: (s * vals * WIDTH) / 8 cannot fold
	static constexpr idx_t stride = one_window ? (vals * WIDTH) / 8 : byte_pairs ? 2 * WIDTH : WIDTH;
	static constexpr idx_t margin = one_window ? 16 : byte_pairs ? width + 16 : eight_lanes ? 16 : wb1 + 16;
	static constexpr idx_t reserve = (margin + 4 * width - 1) / (4 * width); // safe overread margin
	static constexpr idx_t steps = 32 / vals;                                // steps per group

	DUCKDB_AUTOVEC_TARGET static inline void Step(const uint8_t *DUCKDB_BITPACKING_RESTRICT p,
	                                              OUT_T *DUCKDB_BITPACKING_RESTRICT out, OUT_T frame) {
		if constexpr (one_window) {
			using VEC = typename std::conditional<sizeof(OUT_T) == 1, UInt8x16, UInt16x8>::type;
			const VEC fr = VEC {} + static_cast<OUT_T>(frame);
			UInt8x16 w;
			std::memcpy(&w, p, 16);
			VEC v = ShuffleDecode<VEC, WIDTH, 0>(w, fr);
			std::memcpy(out, &v, 16);
		} else if constexpr (byte_pairs) {
			const UInt16x8 fr = UInt16x8 {} + static_cast<uint16_t>(frame);
			UInt8x16 w0, w1;
			std::memcpy(&w0, p, 16);
			std::memcpy(&w1, p + WIDTH, 16);
			UInt16x8 a = ShuffleDecode<UInt16x8, WIDTH, 0>(w0, fr);
			UInt16x8 b = ShuffleDecode<UInt16x8, WIDTH, 0>(w1, fr);
			UInt8x16 o = __builtin_shufflevector((UInt8x16)a, (UInt8x16)b, 0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22,
			                                     24, 26, 28, 30);
			std::memcpy(out, &o, 16);
		} else if constexpr (eight_lanes) {
			const UInt32x8 zero {};
			const UInt64x4 fr = UInt64x4 {} + frame;
			UInt8x16 w;
			std::memcpy(&w, p, 16);
			UInt32x8 v = ShuffleDecode<UInt32x8, WIDTH, 0>(w, zero);
			UInt32x4 l = __builtin_shufflevector(v, v, 0, 1, 2, 3);
			UInt32x4 h = __builtin_shufflevector(v, v, 4, 5, 6, 7);
			UInt64x4 wlo = __builtin_convertvector(l, UInt64x4) + fr;
			UInt64x4 whi = __builtin_convertvector(h, UInt64x4) + fr;
			std::memcpy(out + 0, &wlo, 32);
			std::memcpy(out + 4, &whi, 32);
		} else {
			constexpr bool widen = sizeof(OUT_T) == 8;
			const UInt32x4 fr = UInt32x4 {} + static_cast<uint32_t>(widen ? 0 : frame);
			const UInt64x4 fr64 = UInt64x4 {} + static_cast<uint64_t>(widen ? frame : 0);
			UInt8x16 w0, w1;
			std::memcpy(&w0, p, 16);
			std::memcpy(&w1, p + wb1, 16);
			UInt32x4 lo = ShuffleDecode<UInt32x4, WIDTH, 0>(w0, fr);
			UInt32x4 hi = ShuffleDecode<UInt32x4, WIDTH, 4>(w1, fr);
			if constexpr (widen) { // widen the 32-bit detour up and add the 64-bit frame
				UInt64x4 wlo = __builtin_convertvector(lo, UInt64x4) + fr64;
				UInt64x4 whi = __builtin_convertvector(hi, UInt64x4) + fr64;
				std::memcpy(out + 0, &wlo, 32);
				std::memcpy(out + 4, &whi, 32);
			} else if constexpr (sizeof(OUT_T) == 2) { // narrow the wide-lane detour back down
				UInt16x8 o = __builtin_shufflevector((UInt16x8)lo, (UInt16x8)hi, 0, 2, 4, 6, 8, 10, 12, 14);
				std::memcpy(out, &o, 16);
			} else {
				std::memcpy(out + 0, &lo, 16);
				std::memcpy(out + 4, &hi, 16);
			}
		}
	}
};
//! Decode one group that at least ShuffleKernel::reserve groups follow in the input
template <uint32_t WIDTH, class OUT_T>
DUCKDB_AUTOVEC_TARGET static inline void ShuffleUnpackGroup(const uint32_t *DUCKDB_BITPACKING_RESTRICT in,
                                                            OUT_T *DUCKDB_BITPACKING_RESTRICT out, OUT_T frame) {
	using K = ShuffleKernel<WIDTH, OUT_T>;
	const uint8_t *DUCKDB_BITPACKING_RESTRICT base = reinterpret_cast<const uint8_t *>(in);
	DUCKDB_UNROLL_LOOP
	for (idx_t s = 0; s < K::steps; s++) {
		K::Step(base + s * K::stride, out + s * K::vals, frame);
	}
}
//! Decode the leading groups whose windows stay inside the input; returns how many
template <uint32_t WIDTH, class OUT_T>
DUCKDB_AUTOVEC_TARGET static inline idx_t ShuffleUnpack(const uint32_t *DUCKDB_BITPACKING_RESTRICT in,
                                                        OUT_T *DUCKDB_BITPACKING_RESTRICT out, idx_t groups,
                                                        OUT_T frame = 0) {
	using K = ShuffleKernel<WIDTH, OUT_T>;
	const idx_t shuffle_groups = groups > K::reserve ? groups - K::reserve : 0;
	for (idx_t group = 0; group < shuffle_groups; group++) {
		ShuffleUnpackGroup<WIDTH, OUT_T>(in + group * WIDTH, out + group * 32, frame);
	}
	return shuffle_groups;
}
#endif // DUCKDB_AUTOVEC

} // namespace duckdb
