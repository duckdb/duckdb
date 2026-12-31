#include "catch.hpp"
#include "duckdb/common/swar.hpp"

using namespace duckdb;

namespace {

uint64_t WordOf(const uint8_t *bytes) {
	return Load<uint64_t>(bytes);
}

uint64_t ReferenceZeroBytes(const uint8_t *bytes) {
	// flags in memory order, as a word
	uint8_t flags[SwarWord::SIZE];
	for (idx_t i = 0; i < SwarWord::SIZE; i++) {
		flags[i] = bytes[i] == 0 ? 0x80 : 0;
	}
	return WordOf(flags);
}

} // namespace

TEST_CASE("SWAR word flags", "[swar]") {
	// every pair of byte values, in the first two lanes, with a third distinct lane
	for (idx_t a = 0; a < 256; a++) {
		for (idx_t b = 0; b < 256; b++) {
			uint8_t bytes[SwarWord::SIZE] = {
			    static_cast<uint8_t>(a), static_cast<uint8_t>(b), 0x42, 0x42, 0x42, 0x42, 0x42, 0x42};
			const auto word = WordOf(bytes);
			const auto exact = SwarWord::ZeroBytes(word);
			REQUIRE(exact == ReferenceZeroBytes(bytes));
			REQUIRE(SwarWord::IsAscii(word) == (a < 0x80 && b < 0x80));
			// the inexact test flags every zero byte and nothing when there is none
			const auto maybe = SwarWord::MaybeZeroBytes(word);
			REQUIRE((exact & ~maybe) == 0);
			if (!exact) {
				REQUIRE(maybe == 0);
			}
		}
	}
	// flag counting and the first flagged byte on every subset of lanes
	for (idx_t subset = 0; subset < 256; subset++) {
		uint8_t bytes[SwarWord::SIZE];
		idx_t expected_count = 0;
		idx_t expected_first = SwarWord::SIZE;
		for (idx_t i = 0; i < SwarWord::SIZE; i++) {
			const bool flagged = (subset >> i) & 1;
			bytes[i] = flagged ? 0 : 1;
			expected_count += flagged;
			if (flagged && expected_first == SwarWord::SIZE) {
				expected_first = i;
			}
		}
		const auto mask = SwarWord::ZeroBytes(WordOf(bytes));
		REQUIRE(SwarWord::CountFlagged(mask) == expected_count);
		if (subset) {
			REQUIRE(SwarWord::FirstFlagged(mask) == expected_first);
		}
	}
	uint8_t bytes[SwarWord::SIZE] = {1, 2, 3, 4, 5, 6, 7, 8};
	REQUIRE(SwarWord::SumBytes(WordOf(bytes)) == 36);
	REQUIRE(SwarWord::SumBytes(SwarWord::Repeat(31)) == 248);
	REQUIRE(SwarWord::Repeat(0x2c) == 0x2c2c2c2c2c2c2c2cULL);
}

TEST_CASE("SWAR limits of bytes", "[swar]") {
	const auto nines = SwarWord::Repeat(9);
	for (uint64_t a = 0; a < 256; a++) {
		for (uint64_t b = 0; b < 256; b++) {
			// neighbors at both ends of the word, a byte past its limit is found whatever the other one is
			REQUIRE(SwarWord::AtMost(a | b << 8, nines) == (a <= 9 && b <= 9));
			REQUIRE(SwarWord::AtMost(a << 48 | b << 56, nines) == (a <= 9 && b <= 9));
		}
		// every byte has its own limit
		REQUIRE(SwarWord::AtMost(a << 16, 0x090009) == (a <= 9));
		REQUIRE(SwarWord::AtMost(a << 8, 0x090009) == (a == 0));
		REQUIRE(SwarWord::AtMost(a << 8, 0x097F09) == (a <= 0x7F));
	}
}

TEST_CASE("SWAR partial loads", "[swar]") {
	for (idx_t size = 1; size <= SwarWord::SIZE; size++) {
		// an allocation of exactly this size, so that a sanitizer reports a read behind it
		vector<data_t> bytes(size);
		uint64_t expected = 0;
		for (idx_t i = 0; i < size; i++) {
			bytes[i] = static_cast<data_t>(0xF1 + i);
			expected |= static_cast<uint64_t>(bytes[i]) << (8 * i);
		}
		REQUIRE(SwarWord::LoadPartial(bytes.data(), size) == expected);
	}
}

TEST_CASE("SWAR digits", "[swar]") {
	constexpr uint64_t limit = 100000000;
	const auto digits_of = [](uint64_t number) {
		uint64_t digits = 0;
		for (idx_t i = 0; i < SwarWord::SIZE; i++) {
			// the last digit is the highest byte
			digits = digits << 8 | number % 10;
			number /= 10;
		}
		return digits;
	};
	// every digit in every place, then numbers over the whole range
	for (uint64_t weight = 1; weight < limit; weight *= 10) {
		for (uint64_t digit = 0; digit < 10; digit++) {
			REQUIRE(SwarWord::DigitsToNumber(digits_of(digit * weight)) == digit * weight);
		}
	}
	for (uint64_t number = 0; number < limit; number += 9973) {
		REQUIRE(SwarWord::DigitsToNumber(digits_of(number)) == number);
	}
	REQUIRE(SwarWord::DigitsToNumber(digits_of(limit - 1)) == limit - 1);
}
