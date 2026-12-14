#include "catch.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/vector.hpp"

using namespace duckdb;

namespace {

//! Returns scripted 32-bit words; each 64-bit draw uses two equal halves, so their evaluation order does not matter
struct ScriptedGenerator {
	explicit ScriptedGenerator(duckdb::vector<uint32_t> halves) : words(std::move(halves)) {
	}

	uint32_t operator()() {
		REQUIRE(calls / 2 < words.size());
		return words[calls++ / 2];
	}

	duckdb::vector<uint32_t> words;
	idx_t calls = 0;
};

uint64_t DrawBelow(duckdb::vector<uint32_t> halves, uint64_t bound, idx_t expected_draws) {
	ScriptedGenerator generator(std::move(halves));
	auto result = RandomEngine::NextRandomInteger64Below(generator, bound);
	REQUIRE(generator.calls == expected_draws * 2);
	return result;
}

} // namespace

TEST_CASE("NextRandomInteger64Below rejects the words that would bias the remainder", "[random_engine]") {
	constexpr uint32_t MAX_HALF = NumericLimits<uint32_t>::Maximum();
	// a bound of one accepts every word
	REQUIRE(DrawBelow({MAX_HALF}, 1, 1) == 0);
	// powers of two divide 2^64, so nothing is rejected and the low bits are returned
	REQUIRE(DrawBelow({0}, 2, 1) == 0);
	REQUIRE(DrawBelow({5}, 4, 1) == 1);
	REQUIRE(DrawBelow({MAX_HALF}, UINT64_C(1) << 32, 1) == MAX_HALF);
	REQUIRE(DrawBelow({7}, UINT64_C(1) << 63, 1) == ((UINT64_C(7) << 32) | 7));
	// 2^64 mod 3 is 1: the word 0 is rejected and the next word 2^32 + 1 gives 2
	REQUIRE(DrawBelow({0, 1}, 3, 2) == 2);
	REQUIRE(DrawBelow({1}, 3, 1) == 2);
	// 2^64 mod (2^63 + 1) is 2^63 - 1: words below it are rejected
	const auto large = (UINT64_C(1) << 63) + 1;
	REQUIRE(DrawBelow({0x7FFFFFFF, 0x80000000}, large, 2) == UINT64_C(0x8000000080000000) - large);
	REQUIRE(DrawBelow({MAX_HALF}, large, 1) == NumericLimits<uint64_t>::Maximum() - large);
	// the largest bound only rejects the word 0
	REQUIRE(DrawBelow({0, MAX_HALF}, NumericLimits<uint64_t>::Maximum(), 2) == 0);
}
