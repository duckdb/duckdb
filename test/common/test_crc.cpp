// Conformance and property tests for duckdb/common/crc.hpp. The known-answer
// vectors and the residue/chaining shapes are from awslabs/aws-checksums
// tests/crc_test.c and tests/crc64_test.c, pinned at commit
// bbdc308d5488e8fb09c04c0d17ac6268e6b725d3 (2026-11-02).
#include "catch.hpp"
#include "duckdb/common/crc.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

using namespace duckdb;

namespace {

// Deterministic xorshift, seeded per test case so the data of a test does not
// depend on which tests ran before it.
struct Xorshift {
	explicit Xorshift(uint64_t seed) : state(seed) {
	}
	uint64_t Next() {
		state ^= state << 13;
		state ^= state >> 7;
		state ^= state << 17;
		return state;
	}
	uint64_t state;
};

std::vector<uint8_t> RandomBuffer(Xorshift &rng, size_t size) {
	std::vector<uint8_t> buf(size);
	for (auto &b : buf) {
		b = uint8_t(rng.Next());
	}
	return buf;
}

// The definition of a reflected CRC with init == xorout == all-ones, one bit
// at a time: the independent reference for the table-driven kernels.
template <typename T>
T BitwiseCrc(T poly, T crc, const uint8_t *data, size_t len) {
	T reg = ~crc;
	for (size_t i = 0; i < len; i++) {
		reg ^= data[i];
		for (int bit = 0; bit < 8; bit++) {
			reg = (reg >> 1) ^ ((reg & 1) ? poly : T(0));
		}
	}
	return ~reg;
}

constexpr uint32_t CRC32IEEE_POLY = 0xEDB88320u;
constexpr uint32_t CRC32C_POLY = 0x82F63B78u;
constexpr uint64_t CRC64NVME_POLY = 0x9A6C9329AC4BC9B5ull;

// aws-checksums' known-CRC shape: value, residue (crc of data+crc appended
// little-endian), 2-chunk chaining, and one byte at a time.
template <typename T, typename FUN>
void Known(FUN crc_fn, T residue, const uint8_t *input, size_t length, T expected) {
	T result = crc_fn(0, input, length);
	REQUIRE(result == expected);

	uint8_t le[sizeof(T)];
	for (size_t i = 0; i < sizeof(T); i++) {
		le[i] = uint8_t(result >> (8 * i));
	}
	REQUIRE(crc_fn(result, le, sizeof(T)) == residue);

	T chained = crc_fn(crc_fn(0, input, length / 2), input + length / 2, length - length / 2);
	REQUIRE(chained == expected);

	T byte_wise = 0;
	for (size_t i = 0; i < length; i++) {
		byte_wise = crc_fn(byte_wise, input + i, 1);
	}
	REQUIRE(byte_wise == expected);
}

} // namespace

TEST_CASE("CRC known answers (aws-checksums vectors)", "[crc]") {
	uint8_t zeros[32] = {0};
	uint8_t values[32];
	for (int i = 0; i < 32; i++) {
		values[i] = uint8_t(i);
	}
	const uint8_t *nine = reinterpret_cast<const uint8_t *>("123456789");

	const uint32_t residue_crc32c = ~0xB798B438u;
	Known<uint32_t>(CRC::Crc32c, residue_crc32c, zeros, 32, 0x8A9136AA);
	Known<uint32_t>(CRC::Crc32c, residue_crc32c, values, 32, 0x46DD794E);
	Known<uint32_t>(CRC::Crc32c, residue_crc32c, nine, 9, 0xE3069283);
	const uint32_t residue_crc32ieee = ~0xDEBB20E3u;
	Known<uint32_t>(CRC::Crc32Ieee, residue_crc32ieee, zeros, 32, 0x190A55AD);
	Known<uint32_t>(CRC::Crc32Ieee, residue_crc32ieee, values, 32, 0x91267E8A);
	Known<uint32_t>(CRC::Crc32Ieee, residue_crc32ieee, nine, 9, 0xCBF43926);
	const uint64_t residue_crc64nvme = ~0xF310303B2B6F6E42ull;
	Known<uint64_t>(CRC::Crc64Nvme, residue_crc64nvme, zeros, 32, 0xCF3473434D4ECF3Bull);
	Known<uint64_t>(CRC::Crc64Nvme, residue_crc64nvme, values, 32, 0xB9D9D4A8492CBD7Full);
	Known<uint64_t>(CRC::Crc64Nvme, residue_crc64nvme, nine, 9, 0xAE8B14860A799888ull);

	REQUIRE(CRC::Crc32c(0, "", 0) == 0);
	REQUIRE(CRC::Crc32Ieee(0, "", 0) == 0);
	REQUIRE(CRC::Crc64Nvme(0, "", 0) == 0);
}

// Every kernel path against the bitwise definition: the byte tail and the
// 16-byte steps (lengths 0..63), the single-stream/multi-stream threshold
// (lengths around 1024) and a long multi-stream run, each at every alignment
// of the start address.
TEST_CASE("CRC matches a bitwise reference", "[crc]") {
	Xorshift rng(0x5DEECE66Dull);
	auto buf = RandomBuffer(rng, 70016);
	auto check = [&](size_t offset, size_t len) {
		auto p = buf.data() + offset;
		REQUIRE(CRC::Crc32Ieee(0, p, len) == BitwiseCrc<uint32_t>(CRC32IEEE_POLY, 0, p, len));
		REQUIRE(CRC::Crc32c(0, p, len) == BitwiseCrc<uint32_t>(CRC32C_POLY, 0, p, len));
		REQUIRE(CRC::Crc64Nvme(0, p, len) == BitwiseCrc<uint64_t>(CRC64NVME_POLY, 0, p, len));
	};
	for (size_t offset = 0; offset < 16; offset++) {
		for (size_t len = 0; len < 64; len++) {
			check(offset, len);
		}
		for (size_t len = 1000; len < 1200; len++) {
			check(offset, len);
		}
		check(offset, 70000);
	}

	// A non-zero starting value runs through the same paths.
	uint32_t start32 = uint32_t(rng.Next());
	uint64_t start64 = rng.Next();
	for (size_t len : {size_t(1), size_t(17), size_t(1023), size_t(1024), size_t(70000)}) {
		REQUIRE(CRC::Crc32Ieee(start32, buf.data(), len) ==
		        BitwiseCrc<uint32_t>(CRC32IEEE_POLY, start32, buf.data(), len));
		REQUIRE(CRC::Crc32c(start32, buf.data(), len) == BitwiseCrc<uint32_t>(CRC32C_POLY, start32, buf.data(), len));
		REQUIRE(CRC::Crc64Nvme(start64, buf.data(), len) ==
		        BitwiseCrc<uint64_t>(CRC64NVME_POLY, start64, buf.data(), len));
	}
}

// The streaming update API: random chunkings equal one-shot (chunks cross the
// internal dispatch thresholds in both directions).
TEST_CASE("CRC chunked equals one-shot", "[crc]") {
	Xorshift rng(0x9E3779B97F4A7C15ull);
	auto buf = RandomBuffer(rng, 1 << 20);
	uint32_t one32 = CRC::Crc32c(0, buf.data(), buf.size());
	uint32_t oneieee = CRC::Crc32Ieee(0, buf.data(), buf.size());
	uint64_t one64 = CRC::Crc64Nvme(0, buf.data(), buf.size());
	for (int trial = 0; trial < 10; trial++) {
		uint32_t c32 = 0;
		uint32_t cieee = 0;
		uint64_t c64 = 0;
		size_t pos = 0;
		while (pos < buf.size()) {
			size_t n = std::min<size_t>(rng.Next() % ((buf.size() - pos) / 3 + 1) + 1, buf.size() - pos);
			c32 = CRC::Crc32c(c32, buf.data() + pos, n);
			cieee = CRC::Crc32Ieee(cieee, buf.data() + pos, n);
			c64 = CRC::Crc64Nvme(c64, buf.data() + pos, n);
			pos += n;
		}
		REQUIRE(c32 == one32);
		REQUIRE(cieee == oneieee);
		REQUIRE(c64 == one64);
	}
}

TEST_CASE("CRC combine", "[crc]") {
	Xorshift rng(0xD1B54A32D192ED03ull);
	auto buf = RandomBuffer(rng, 300000);
	uint32_t whole32 = CRC::Crc32c(0, buf.data(), buf.size());
	uint32_t wholeieee = CRC::Crc32Ieee(0, buf.data(), buf.size());
	uint64_t whole64 = CRC::Crc64Nvme(0, buf.data(), buf.size());
	for (int trial = 0; trial < 100; trial++) {
		size_t split = rng.Next() % (buf.size() + 1);
		size_t len_b = buf.size() - split;
		REQUIRE(CRC::Crc32cCombine(CRC::Crc32c(0, buf.data(), split), CRC::Crc32c(0, buf.data() + split, len_b),
		                           len_b) == whole32);
		REQUIRE(CRC::Crc32IeeeCombine(CRC::Crc32Ieee(0, buf.data(), split),
		                              CRC::Crc32Ieee(0, buf.data() + split, len_b), len_b) == wholeieee);
		REQUIRE(CRC::Crc64NvmeCombine(CRC::Crc64Nvme(0, buf.data(), split),
		                              CRC::Crc64Nvme(0, buf.data() + split, len_b), len_b) == whole64);
	}

	// Lengths that do not fit in 32 bits. Combining with crc_b = 0 is a pure
	// zero-advance of crc_a; the expected values are x^(8 * len_b) mod P applied
	// to crc("boundary"), computed independently of this implementation.
	uint32_t vieee = CRC::Crc32Ieee(0, "boundary", 8);
	uint32_t v32 = CRC::Crc32c(0, "boundary", 8);
	uint64_t v64 = CRC::Crc64Nvme(0, "boundary", 8);
	REQUIRE(CRC::Crc32IeeeCombine(vieee, 0, 1ull << 32) == 0x855B4EDAu);
	REQUIRE(CRC::Crc32cCombine(v32, 0, 1ull << 32) == 0xAD3C4F0Fu);
	REQUIRE(CRC::Crc64NvmeCombine(v64, 0, 1ull << 32) == 0xDFA5EC044DCF38F3ull);
	REQUIRE(CRC::Crc64NvmeCombine(v64, 0, 1ull << 63) == 0xE96884408131B91Eull);

	// Zero-advances are additive in the length, so the 2^63 matrix is also
	// checked against two applications of the 2^62 one, and the all-ones
	// length against its (2^63 - 1) + 2^63 split.
	uint64_t quarter = 1ull << 62;
	uint64_t top = 1ull << 63;
	REQUIRE(CRC::Crc32cCombine(CRC::Crc32cCombine(v32, 0, quarter), 0, quarter) == CRC::Crc32cCombine(v32, 0, top));
	REQUIRE(CRC::Crc64NvmeCombine(CRC::Crc64NvmeCombine(v64, 0, quarter), 0, quarter) ==
	        CRC::Crc64NvmeCombine(v64, 0, top));
	REQUIRE(CRC::Crc32cCombine(CRC::Crc32cCombine(v32, 0, top - 1), 0, top) == CRC::Crc32cCombine(v32, 0, ~0ull));
	REQUIRE(CRC::Crc64NvmeCombine(CRC::Crc64NvmeCombine(v64, 0, top - 1), 0, top) ==
	        CRC::Crc64NvmeCombine(v64, 0, ~0ull));
}
