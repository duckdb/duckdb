#include "catch.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/vector.hpp"

using namespace duckdb;

namespace {

constexpr idx_t GROUP_SIZE = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;

bool HugeintBitIsSet(const uhugeint_t &value, idx_t bit) {
	return bit < 64 ? (value.lower >> bit) & 1 : (value.upper >> (bit - 64)) & 1;
}

void SetHugeintBit(uhugeint_t &value, idx_t bit) {
	if (bit < 64) {
		value.lower |= uint64_t(1) << bit;
	} else {
		value.upper |= uint64_t(1) << (bit - 64);
	}
}

//! A sentinel for output that must be overwritten.
const uhugeint_t UNWRITTEN(0xDEADBEEFDEADBEEF, 0xDEADBEEFDEADBEEF);

//! A group of random values below 2^width, with all-zero and all-ones values in the first two slots. With
//! `bits_above_width`, the bits above the width are random too, which packing must drop.
vector<uhugeint_t> RandomGroup(RandomEngine &random, bitpacking_width_t width, bool bits_above_width = false) {
	vector<uhugeint_t> values(GROUP_SIZE);
	for (idx_t i = 0; i < GROUP_SIZE; i++) {
		for (idx_t bit = 0; bit < 128; bit++) {
			const bool random_bit = random.NextRandomInteger() % 2;
			if (bit < width ? (i == 1 || (i > 1 && random_bit)) : (bits_above_width && random_bit)) {
				SetHugeintBit(values[i], bit);
			}
		}
	}
	return values;
}

//! `value` with the bits from `width` on cleared.
uhugeint_t LowBits(const uhugeint_t &value, bitpacking_width_t width) {
	uhugeint_t result(0, 0);
	for (idx_t bit = 0; bit < width; bit++) {
		if (HugeintBitIsSet(value, bit)) {
			SetHugeintBit(result, bit);
		}
	}
	return result;
}

//! The expected packed words, written one bit at a time, with value i in bits [i * width, (i + 1) * width).
vector<uint32_t> ReferencePack(const vector<uhugeint_t> &values, bitpacking_width_t width) {
	vector<uint32_t> words(width, 0);
	for (idx_t i = 0; i < GROUP_SIZE; i++) {
		for (idx_t bit = 0; bit < width; bit++) {
			if (HugeintBitIsSet(values[i], bit)) {
				const auto position = i * width + bit;
				words[position / 32] |= uint32_t(1) << (position % 32);
			}
		}
	}
	return words;
}

//! `value` as a signed `width`-bit number, with bit width - 1 copied into every bit above it.
hugeint_t SignExtended(const uhugeint_t &value, bitpacking_width_t width) {
	uhugeint_t result = value;
	if (HugeintBitIsSet(value, width - 1)) {
		for (idx_t bit = width; bit < 128; bit++) {
			SetHugeintBit(result, bit);
		}
	}
	hugeint_t signed_result;
	signed_result.lower = result.lower;
	signed_result.upper = static_cast<int64_t>(result.upper);
	return signed_result;
}

} // namespace

TEST_CASE("Bitpacking packs 128-bit values at every width", "[bitpacking]") {
	RandomEngine random(42);
	for (idx_t width = 0; width <= 128; width++) {
		const auto bit_width = static_cast<bitpacking_width_t>(width);
		for (idx_t round = 0; round < 8; round++) {
			auto values = RandomGroup(random, bit_width, round % 2 == 1);
			const auto expected = ReferencePack(values, bit_width);
			// One word past the group, which packing must leave alone.
			vector<uint32_t> packed(width + 1, 0xA5A5A5A5);
			BitpackingPrimitives::PackBlock<uhugeint_t>(data_ptr_cast(packed.data()), values.data(), bit_width);
			for (idx_t word = 0; word < width; word++) {
				REQUIRE(packed[word] == expected[word]);
			}
			REQUIRE(packed[width] == 0xA5A5A5A5);

			vector<uhugeint_t> unpacked(GROUP_SIZE, UNWRITTEN);
			BitpackingPrimitives::UnPackBlock<uhugeint_t>(data_ptr_cast(unpacked.data()),
			                                              const_data_ptr_cast(packed.data()), bit_width);
			for (idx_t i = 0; i < GROUP_SIZE; i++) {
				REQUIRE(unpacked[i] == LowBits(values[i], bit_width));
			}
		}
	}
}

TEST_CASE("Bitpacking unpacks 128-bit values sign extended at every width", "[bitpacking]") {
	RandomEngine random(7);
	for (idx_t width = 1; width < 128; width++) {
		const auto bit_width = static_cast<bitpacking_width_t>(width);
		auto values = RandomGroup(random, bit_width);
		auto packed = ReferencePack(values, bit_width);

		const hugeint_t unwritten(static_cast<int64_t>(UNWRITTEN.upper), UNWRITTEN.lower);
		vector<hugeint_t> extended(GROUP_SIZE, unwritten);
		BitpackingPrimitives::UnPackBlock<hugeint_t>(data_ptr_cast(extended.data()), const_data_ptr_cast(packed.data()),
		                                             bit_width);
		vector<hugeint_t> plain(GROUP_SIZE, unwritten);
		BitpackingPrimitives::UnPackBlock<hugeint_t>(data_ptr_cast(plain.data()), const_data_ptr_cast(packed.data()),
		                                             bit_width, true);
		for (idx_t i = 0; i < GROUP_SIZE; i++) {
			REQUIRE(extended[i] == SignExtended(values[i], bit_width));
			REQUIRE(plain[i].lower == values[i].lower);
			REQUIRE(static_cast<uint64_t>(plain[i].upper) == values[i].upper);
		}
	}
}
