#include "duckdb/common/bitpacking.hpp"

namespace duckdb {

// A group of 32 values of `width` bits is a stream of `width` 32-bit words, with value i in bits [i * width,
// (i + 1) * width), lowest bit first.

static constexpr idx_t GROUP_SIZE = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
static constexpr uint32_t WORD_BITS = 32;
static constexpr idx_t WORDS_PER_VALUE = sizeof(uhugeint_t) / sizeof(uint32_t);
//! The most words a value spans, starting at a bit offset within a word.
static constexpr idx_t MAX_SPAN_WORDS = WORDS_PER_VALUE + 1;
static constexpr idx_t MAX_GROUP_WORDS = GROUP_SIZE * WORDS_PER_VALUE;

//! `word >> (WORD_BITS - shift)` for a shift below WORD_BITS, which is 0 when the shift is 0.
static inline uint32_t ShiftRightComplement(uint32_t word, uint32_t shift) {
	return (word >> 1) >> (WORD_BITS - 1 - shift);
}

//! `word << (WORD_BITS - shift)` for a shift below WORD_BITS, which is 0 when the shift is 0.
static inline uint32_t ShiftLeftComplement(uint32_t word, uint32_t shift) {
	return (word << 1) << (WORD_BITS - 1 - shift);
}

//! The mask of the low `width` bits, as four words.
static void WidthMask(bitpacking_width_t width, uint32_t mask[WORDS_PER_VALUE]) {
	for (idx_t word = 0; word < WORDS_PER_VALUE; word++) {
		const idx_t low_bit = WORD_BITS * word;
		if (width >= low_bit + WORD_BITS) {
			mask[word] = NumericLimits<uint32_t>::Maximum();
		} else if (width <= low_bit) {
			mask[word] = 0;
		} else {
			mask[word] = (1U << (width - low_bit)) - 1;
		}
	}
}

//===--------------------------------------------------------------------===//
// Up to 64 bits, where a value's bits below the width are all in its lower half
//===--------------------------------------------------------------------===//

static void PackLowerHalves(const uhugeint_t *__restrict in, uint32_t *__restrict out, bitpacking_width_t width) {
	uint64_t lower[GROUP_SIZE];
	for (idx_t i = 0; i < GROUP_SIZE; i++) {
		lower[i] = in[i].lower;
	}
	duckdb_fastpforlib::fastpack(lower, out, width);
}

static void UnpackLowerHalves(const uint32_t *__restrict in, uhugeint_t *__restrict out, bitpacking_width_t width) {
	uint64_t lower[GROUP_SIZE];
	duckdb_fastpforlib::fastunpack(in, lower, width);
	for (idx_t i = 0; i < GROUP_SIZE; i++) {
		out[i].lower = lower[i];
		out[i].upper = 0;
	}
}

//===--------------------------------------------------------------------===//
// Over 64 bits, where each value is shifted into place as four 32-bit words
//===--------------------------------------------------------------------===//

static void PackWords(const uhugeint_t *__restrict in, uint32_t *__restrict out, bitpacking_width_t width) {
	uint32_t mask[WORDS_PER_VALUE];
	WidthMask(width, mask);
	// Built in a buffer longer than the group, since the last value's words can extend past it.
	uint32_t words[MAX_GROUP_WORDS + MAX_SPAN_WORDS] = {};
	for (idx_t i = 0; i < GROUP_SIZE; i++) {
		const idx_t first_bit = i * width;
		const idx_t first_word = first_bit / WORD_BITS;
		const auto shift = static_cast<uint32_t>(first_bit % WORD_BITS);
		uint32_t value[WORDS_PER_VALUE];
		value[0] = static_cast<uint32_t>(in[i].lower) & mask[0];
		value[1] = static_cast<uint32_t>(in[i].lower >> WORD_BITS) & mask[1];
		value[2] = static_cast<uint32_t>(in[i].upper) & mask[2];
		value[3] = static_cast<uint32_t>(in[i].upper >> WORD_BITS) & mask[3];
		auto target = words + first_word;
		target[0] |= value[0] << shift;
		for (idx_t word = 1; word < WORDS_PER_VALUE; word++) {
			target[word] |= (value[word] << shift) | ShiftRightComplement(value[word - 1], shift);
		}
		target[WORDS_PER_VALUE] |= ShiftRightComplement(value[WORDS_PER_VALUE - 1], shift);
	}
	memcpy(out, words, width * sizeof(uint32_t));
}

static void UnpackWords(const uint32_t *__restrict in, uhugeint_t *__restrict out, bitpacking_width_t width) {
	uint32_t mask[WORDS_PER_VALUE];
	WidthMask(width, mask);
	// The group's words followed by zeros, so that reading a value's last words never runs past the input.
	uint32_t words[MAX_GROUP_WORDS + MAX_SPAN_WORDS] = {};
	memcpy(words, in, width * sizeof(uint32_t));
	for (idx_t i = 0; i < GROUP_SIZE; i++) {
		const idx_t first_bit = i * width;
		const auto shift = static_cast<uint32_t>(first_bit % WORD_BITS);
		const auto source = words + first_bit / WORD_BITS;
		uint32_t value[WORDS_PER_VALUE];
		for (idx_t word = 0; word < WORDS_PER_VALUE; word++) {
			value[word] = ((source[word] >> shift) | ShiftLeftComplement(source[word + 1], shift)) & mask[word];
		}
		out[i].lower = static_cast<uint64_t>(value[0]) | (static_cast<uint64_t>(value[1]) << WORD_BITS);
		out[i].upper = static_cast<uint64_t>(value[2]) | (static_cast<uint64_t>(value[3]) << WORD_BITS);
	}
}

//===--------------------------------------------------------------------===//
// HugeIntPacker
//===--------------------------------------------------------------------===//

void HugeIntPacker::Pack(const uhugeint_t *__restrict in, uint32_t *__restrict out, bitpacking_width_t width) {
	D_ASSERT(width <= 128);
	if (width == 0) {
		return;
	}
	if (width <= 64) {
		PackLowerHalves(in, out, width);
	} else {
		PackWords(in, out, width);
	}
}

void HugeIntPacker::Unpack(const uint32_t *__restrict in, uhugeint_t *__restrict out, bitpacking_width_t width) {
	D_ASSERT(width <= 128);
	if (width <= 64) {
		UnpackLowerHalves(in, out, width);
	} else {
		UnpackWords(in, out, width);
	}
}

} // namespace duckdb
