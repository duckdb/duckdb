#include "duckdb/common/crc.hpp"

#include "duckdb/common/helper.hpp"

// One CRC engine, three instantiations: CRC-32/IEEE (gzip), CRC32C
// (Castagnoli) and CRC-64/NVMe. The kernel is slicing-by-16 with compile-time
// tables. A CRC is a serial recurrence, so the only parallelism a core can
// exploit is independent dependency chains: the 16 lookups of one iteration
// are independent, and for the 32-bit CRCs buffers from MULTI_THRESHOLD on are
// split into contiguous blocks whose recurrences run interleaved in one loop
// and are merged with Combine. Appending n zero bytes is linear over GF(2), so
// Combine is a matrix power: the "advance 2^k zero bytes" matrices are built
// on first use (thread-safe magic static), and because init == xorout they act
// directly on finalized values: crc(AB) = M^|B| * crc(A) ^ crc(B). Plain C++17
// without intrinsics or CPU probes, so the unit builds for every target.

namespace duckdb {
namespace {

//===--------------------------------------------------------------------===//
// The engine
//===--------------------------------------------------------------------===//

constexpr uint32_t CRC32IEEE_POLY = 0xEDB88320u;           // CRC-32/IEEE (gzip, zlib), reflected
constexpr uint32_t CRC32C_POLY = 0x82F63B78u;              // Castagnoli, reflected
constexpr uint64_t CRC64NVME_POLY = 0x9A6C9329AC4BC9B5ull; // CRC-64/NVMe, reflected

// Interleaved streams per CRC. Two streams win for the 32-bit registers; the
// 64-bit register runs as a single stream (its tables are twice as large and
// the interleaving does not pay off consistently across cores and compilers).
constexpr int MULTI_LANES_32 = 2;
constexpr int MULTI_LANES_64 = 1;
constexpr size_t MULTI_THRESHOLD = 1024;

//! One CRC: a register type T (the width) and a reflected polynomial. All
//! kernels work in the register domain (register = value ^ XOROUT at the
//! boundaries). INIT == XOROUT == all-ones for all three CRCs; it is what
//! makes `crc = Crc(crc, p, n)` over consecutive chunks a streaming API with 0
//! as the starting value, lets Combine work directly on finalized values, and
//! lets a fresh multi-stream lane start as the register of value 0.
template <typename T, T RPOLY>
struct CrcEngine {
	static constexpr T XOROUT = static_cast<T>(~T(0));
	static constexpr int BITS = int(sizeof(T) * 8);

	//! The slicing-by-16 tables, generated at compile time (16 KiB of .rodata
	//! for a 32-bit CRC, 32 KiB for a 64-bit one): table k advances a byte by
	//! k+1 zero bytes.
	struct Tables {
		T t[16][256];

		constexpr Tables() : t {} {
			for (uint32_t i = 0; i < 256; i++) {
				T c = T(i);
				for (int b = 0; b < 8; b++) {
					c = (c >> 1) ^ ((c & 1) ? RPOLY : 0);
				}
				t[0][i] = c;
			}
			for (int k = 1; k < 16; k++) {
				for (int i = 0; i < 256; i++) {
					t[k][i] = (t[k - 1][i] >> 8) ^ t[0][t[k - 1][i] & 0xFF];
				}
			}
		}
	};
	static constexpr Tables TABLES {};

	static inline T RegIn(T crc) {
		return crc ^ XOROUT;
	}
	static inline T RegOut(T r) {
		return r ^ XOROUT;
	}

	static inline T Step16Reg(T r, const_data_ptr_t p) {
		const auto &t = TABLES.t;
		uint64_t a = LoadLE<uint64_t>(p) ^ r; // for 32-bit registers the upper half of r is zero
		uint64_t b = LoadLE<uint64_t>(p + 8);
		return t[15][a & 0xFF] ^ t[14][(a >> 8) & 0xFF] ^ t[13][(a >> 16) & 0xFF] ^ t[12][(a >> 24) & 0xFF] ^
		       t[11][(a >> 32) & 0xFF] ^ t[10][(a >> 40) & 0xFF] ^ t[9][(a >> 48) & 0xFF] ^ t[8][a >> 56] ^
		       t[7][b & 0xFF] ^ t[6][(b >> 8) & 0xFF] ^ t[5][(b >> 16) & 0xFF] ^ t[4][(b >> 24) & 0xFF] ^
		       t[3][(b >> 32) & 0xFF] ^ t[2][(b >> 40) & 0xFF] ^ t[1][(b >> 48) & 0xFF] ^ t[0][b >> 56];
	}

	//! Single-stream slicing-by-16.
	static T SlicedReg(T r, const_data_ptr_t p, size_t len) {
		while (len >= 16) {
			r = Step16Reg(r, p);
			p += 16;
			len -= 16;
		}
		while (len--) {
			r = TABLES.t[0][(r ^ *p++) & 0xFF] ^ (r >> 8);
		}
		return r;
	}

	// Combine machinery: m[k] advances a CRC state by 2^k zero bytes, so the
	// 64 matrices cover any uint64_t length, including bit 63.
	struct Mat {
		T col[BITS]; // col[j] = operator applied to basis vector 1<<j
	};

	static inline T Apply(const Mat &m, T v) {
		T s = 0;
		for (int j = 0; j < BITS; j++) {
			s ^= m.col[j] & (T(0) - ((v >> j) & 1));
		}
		return s;
	}

	struct ShiftMats {
		Mat m[64];

		ShiftMats() {
			// One zero byte on the reflected register: r' = T0[r & 0xFF] ^ (r >> 8).
			for (int j = 0; j < BITS; j++) {
				T e = T(1) << j;
				m[0].col[j] = TABLES.t[0][e & 0xFF] ^ (e >> 8);
			}
			for (int k = 1; k < 64; k++) {
				for (int j = 0; j < BITS; j++) {
					m[k].col[j] = Apply(m[k - 1], m[k - 1].col[j]);
				}
			}
		}
	};

	//! Advance a (finalized-value or register, it is the same linear operator)
	//! CRC state over n zero bytes.
	static T ZeroAdvance(T v, uint64_t n) {
		static const ShiftMats mats;
		for (int k = 0; n; k++, n >>= 1) {
			if (n & 1) {
				v = Apply(mats.m[k], v);
			}
		}
		return v;
	}

	//! CRC of concat(A, B) from finalized crc(A), crc(B) and |B|.
	static T Combine(T crc_a, T crc_b, uint64_t len_b) {
		return ZeroAdvance(crc_a, len_b) ^ crc_b;
	}

	//! Multi-stream slicing: LANES independent chains in one loop over LANES
	//! contiguous blocks, merged with Combine. Only called with
	//! len >= MULTI_THRESHOLD, so every block holds at least one 16-byte step.
	template <int LANES>
	static T MultiReg(T r, const_data_ptr_t p, size_t len) {
		static_assert(LANES > 1 && MULTI_THRESHOLD >= LANES * size_t(16), "multi-stream needs a 16-byte step per lane");
		size_t block = (len / (LANES * size_t(16))) * 16; // bytes per stream, 16-aligned
		T reg[LANES];
		reg[0] = r;
		for (int k = 1; k < LANES; k++) {
			reg[k] = XOROUT; // a fresh stream: the register of value 0
		}
		for (size_t i = 0; i < block; i += 16) {
			for (int k = 0; k < LANES; k++) {
				reg[k] = Step16Reg(reg[k], p + size_t(k) * block + i);
			}
		}
		T v = RegOut(reg[0]);
		for (int k = 1; k < LANES; k++) {
			v = Combine(v, RegOut(reg[k]), block);
		}
		return SlicedReg(RegIn(v), p + size_t(LANES) * block, len - size_t(LANES) * block);
	}
};

using EngineCrc32Ieee = CrcEngine<uint32_t, CRC32IEEE_POLY>;
using EngineCrc32c = CrcEngine<uint32_t, CRC32C_POLY>;
using EngineCrc64Nvme = CrcEngine<uint64_t, CRC64NVME_POLY>;

//! A public entry point: value in, value out. Multi-stream slicing from
//! MULTI_THRESHOLD on when the CRC has more than one lane, single-stream
//! otherwise.
template <class ENGINE, int LANES, typename T>
T PortableValue(T crc, const void *data, size_t len) {
	auto p = static_cast<const_data_ptr_t>(data);
	T r = ENGINE::RegIn(crc);
	if constexpr (LANES > 1) {
		if (len >= MULTI_THRESHOLD) {
			return ENGINE::RegOut(ENGINE::template MultiReg<LANES>(r, p, len));
		}
	}
	return ENGINE::RegOut(ENGINE::SlicedReg(r, p, len));
}

} // namespace

//===--------------------------------------------------------------------===//
// Public entry points
//===--------------------------------------------------------------------===//

uint32_t Crc32Ieee(uint32_t crc, const void *data, size_t len) {
	return PortableValue<EngineCrc32Ieee, MULTI_LANES_32>(crc, data, len);
}

uint32_t Crc32c(uint32_t crc, const void *data, size_t len) {
	return PortableValue<EngineCrc32c, MULTI_LANES_32>(crc, data, len);
}

uint64_t Crc64Nvme(uint64_t crc, const void *data, size_t len) {
	return PortableValue<EngineCrc64Nvme, MULTI_LANES_64>(crc, data, len);
}

uint32_t Crc32IeeeCombine(uint32_t crc_a, uint32_t crc_b, uint64_t len_b) {
	return EngineCrc32Ieee::Combine(crc_a, crc_b, len_b);
}

uint32_t Crc32cCombine(uint32_t crc_a, uint32_t crc_b, uint64_t len_b) {
	return EngineCrc32c::Combine(crc_a, crc_b, len_b);
}

uint64_t Crc64NvmeCombine(uint64_t crc_a, uint64_t crc_b, uint64_t len_b) {
	return EngineCrc64Nvme::Combine(crc_a, crc_b, len_b);
}

} // namespace duckdb
