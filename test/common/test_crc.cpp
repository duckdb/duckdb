// Conformance and property tests for duckdb/common/crc.hpp. The known-answer
// vectors and the residue/chaining shapes are from awslabs/aws-checksums
// tests/crc_test.c and tests/crc64_test.c, pinned at commit
// bbdc308d5488e8fb09c04c0d17ac6268e6b725d3 (2026-11-02).
#include "catch.hpp"
#include "duckdb/common/crc.hpp"
#include "duckdb/common/gzip/deflate.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

using namespace duckdb;

namespace {

// Deterministic xorshift so failures reproduce.
uint64_t rng_state = 0x9E3779B97F4A7C15ull;
uint64_t Rng() {
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 7;
	rng_state ^= rng_state << 17;
	return rng_state;
}

std::vector<uint8_t> RandomBuffer(size_t size) {
	std::vector<uint8_t> buf(size);
	for (auto &b : buf) {
		b = uint8_t(Rng());
	}
	return buf;
}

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
	Known<uint32_t>(Crc32c, residue_crc32c, zeros, 32, 0x8A9136AA);
	Known<uint32_t>(Crc32c, residue_crc32c, values, 32, 0x46DD794E);
	Known<uint32_t>(Crc32c, residue_crc32c, nine, 9, 0xE3069283);
	const uint32_t residue_crc32ieee = ~0xDEBB20E3u;
	Known<uint32_t>(Crc32Ieee, residue_crc32ieee, zeros, 32, 0x190A55AD);
	Known<uint32_t>(Crc32Ieee, residue_crc32ieee, values, 32, 0x91267E8A);
	Known<uint32_t>(Crc32Ieee, residue_crc32ieee, nine, 9, 0xCBF43926);
	const uint64_t residue_crc64nvme = ~0xF310303B2B6F6E42ull;
	Known<uint64_t>(Crc64Nvme, residue_crc64nvme, zeros, 32, 0xCF3473434D4ECF3Bull);
	Known<uint64_t>(Crc64Nvme, residue_crc64nvme, values, 32, 0xB9D9D4A8492CBD7Full);
	Known<uint64_t>(Crc64Nvme, residue_crc64nvme, nine, 9, 0xAE8B14860A799888ull);

	REQUIRE(Crc32c(0, "", 0) == 0);
	REQUIRE(Crc32Ieee(0, "", 0) == 0);
	REQUIRE(Crc64Nvme(0, "", 0) == 0);
}

// The streaming update API: random chunkings equal one-shot (chunks cross the
// internal dispatch thresholds in both directions).
TEST_CASE("CRC chunked equals one-shot", "[crc]") {
	auto buf = RandomBuffer(1 << 20);
	uint32_t one32 = Crc32c(0, buf.data(), buf.size());
	uint32_t oneieee = Crc32Ieee(0, buf.data(), buf.size());
	uint64_t one64 = Crc64Nvme(0, buf.data(), buf.size());
	for (int trial = 0; trial < 10; trial++) {
		uint32_t c32 = 0;
		uint32_t cieee = 0;
		uint64_t c64 = 0;
		size_t pos = 0;
		while (pos < buf.size()) {
			size_t n = std::min<size_t>(Rng() % ((buf.size() - pos) / 3 + 1) + 1, buf.size() - pos);
			c32 = Crc32c(c32, buf.data() + pos, n);
			cieee = Crc32Ieee(cieee, buf.data() + pos, n);
			c64 = Crc64Nvme(c64, buf.data() + pos, n);
			pos += n;
		}
		REQUIRE(c32 == one32);
		REQUIRE(cieee == oneieee);
		REQUIRE(c64 == one64);
	}
}

TEST_CASE("CRC combine", "[crc]") {
	auto buf = RandomBuffer(300000);
	uint32_t whole32 = Crc32c(0, buf.data(), buf.size());
	uint32_t wholeieee = Crc32Ieee(0, buf.data(), buf.size());
	uint64_t whole64 = Crc64Nvme(0, buf.data(), buf.size());
	for (int trial = 0; trial < 100; trial++) {
		size_t split = Rng() % (buf.size() + 1);
		size_t len_b = buf.size() - split;
		REQUIRE(Crc32cCombine(Crc32c(0, buf.data(), split), Crc32c(0, buf.data() + split, len_b), len_b) == whole32);
		REQUIRE(Crc32IeeeCombine(Crc32Ieee(0, buf.data(), split), Crc32Ieee(0, buf.data() + split, len_b), len_b) ==
		        wholeieee);
		REQUIRE(Crc64NvmeCombine(Crc64Nvme(0, buf.data(), split), Crc64Nvme(0, buf.data() + split, len_b), len_b) ==
		        whole64);
	}

	// len_b at and beyond bit 63: combining with crc_b = 0 is a pure
	// zero-advance of crc_a, and zero-advances are additive in the length, so
	// the last shift matrix (2^63 zero bytes) is checked against two
	// applications of the 2^62 one, and the all-ones length against its
	// (2^63 - 1) + 2^63 split.
	uint32_t v32 = Crc32c(0, "boundary", 8);
	uint64_t v64 = Crc64Nvme(0, "boundary", 8);
	uint64_t quarter = 1ull << 62;
	uint64_t top = 1ull << 63;
	REQUIRE(Crc32cCombine(Crc32cCombine(v32, 0, quarter), 0, quarter) == Crc32cCombine(v32, 0, top));
	REQUIRE(Crc64NvmeCombine(Crc64NvmeCombine(v64, 0, quarter), 0, quarter) == Crc64NvmeCombine(v64, 0, top));
	REQUIRE(Crc32cCombine(Crc32cCombine(v32, 0, top - 1), 0, top) == Crc32cCombine(v32, 0, ~0ull));
	REQUIRE(Crc64NvmeCombine(Crc64NvmeCombine(v64, 0, top - 1), 0, top) == Crc64NvmeCombine(v64, 0, ~0ull));
}

// Crc32Ieee is the same CRC as gzip's GZipCRC32 - byte-exact across lengths
// crossing all internal dispatch thresholds.
TEST_CASE("CRC32-IEEE equals GZipCRC32", "[crc]") {
	auto buf = RandomBuffer(70000);
	for (size_t len : {size_t(0), size_t(1), size_t(9), size_t(63), size_t(1023), size_t(4097), size_t(70000)}) {
		REQUIRE(Crc32Ieee(0, buf.data(), len) == GZipCRC32(0, buf.data(), len));
		uint32_t start = uint32_t(Rng());
		REQUIRE(Crc32Ieee(start, buf.data(), len) == GZipCRC32(start, buf.data(), len));
	}
}
