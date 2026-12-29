//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/swar.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! SWAR primitives over the eight bytes of a uint64_t, the masks flag a byte by setting its high bit
struct SwarWord {
	static constexpr idx_t SIZE = sizeof(uint64_t);
	static constexpr uint64_t LSB = 0x0101010101010101ULL;
	static constexpr uint64_t MSB = 0x8080808080808080ULL;
	static constexpr uint64_t LOW7 = 0x7F7F7F7F7F7F7F7FULL;

	//! A word with every byte set to `byte`
	static constexpr uint64_t Repeat(uint8_t byte) {
		return LSB * byte;
	}

	//! Flags every byte of `word` that is zero, exact for all byte values
	static inline uint64_t ZeroBytes(uint64_t word) {
		return ~(((word & LOW7) + LOW7) | word) & MSB;
	}

	//! Flags every zero byte of `word` and possibly bytes above one, cheaper than ZeroBytes for callers that verify
	static inline uint64_t MaybeZeroBytes(uint64_t word) {
		return (word - LSB) & ~word & MSB;
	}

	//! Whether no byte of `word` has its high bit set
	static inline bool IsAscii(uint64_t word) {
		return (word & MSB) == 0;
	}

	//! Whether every byte of `word` is at most the byte of `limits` in its place, limits have no high bit set
	static inline bool AtMost(uint64_t word, uint64_t limits) {
		D_ASSERT(IsAscii(limits));
		// a byte past its limit sets its high bit when the room below 0x80 is added
		return (((word + (LOW7 - limits)) | word) & MSB) == 0;
	}

	//! Loads the `size` (1 to 8) bytes at `ptr` and no others, the first is the lowest byte, missing ones are zero
	static inline uint64_t LoadPartial(const_data_ptr_t ptr, idx_t size) {
		D_ASSERT(size > 0 && size <= SIZE);
		if (size >= sizeof(uint32_t)) {
			// two halves, which overlap below eight bytes
			const idx_t half = size - sizeof(uint32_t);
			return LoadLE<uint32_t>(ptr) | static_cast<uint64_t>(LoadLE<uint32_t>(ptr + half)) << (8 * half);
		}
		const idx_t middle = size / 2;
		const idx_t last = size - 1;
		return static_cast<uint64_t>(ptr[0]) | static_cast<uint64_t>(ptr[middle]) << (8 * middle) |
		       static_cast<uint64_t>(ptr[last]) << (8 * last);
	}

	//! The number that eight digits form, each byte is a value of 0 to 9 and the lowest byte the first digit
	static inline uint64_t DigitsToNumber(uint64_t digits) {
		// every other byte is a number of two digits, their weighted sum ends up in the high half
		const uint64_t pairs = digits * 10 + (digits >> 8);
		return ((pairs & EVEN_PAIRS) * EVEN_WEIGHTS + ((pairs >> 16) & EVEN_PAIRS) * ODD_WEIGHTS) >> 32;
	}

	//! Sums up the individual bytes of `word`, only valid if the sum does not exceed 255
	static inline idx_t SumBytes(uint64_t word) {
		return static_cast<idx_t>((word * LSB) >> 56);
	}

	//! The number of flagged bytes in a mask
	static inline idx_t CountFlagged(uint64_t mask) {
		// every flagged byte has its high bit set, shifted down each byte is a zero or a one
		return SumBytes(mask >> 7);
	}

	//! The index (in memory order) of the first flagged byte in a mask
	static inline idx_t FirstFlagged(uint64_t mask) {
#if DUCKDB_IS_BIG_ENDIAN
		return CountZeros<uint64_t>::Leading(mask) / 8;
#else
		return CountZeros<uint64_t>::Trailing(mask) / 8;
#endif
	}

	//! Packs the flags of a mask into the low eight bits, byte i (in memory order) to bit i
	static inline uint64_t PackFlags(uint64_t mask) {
#if DUCKDB_IS_BIG_ENDIAN
		mask = BSwap(mask);
#endif
		return ((mask >> 7) * PACK_MULTIPLIER) >> 56;
	}

private:
	//! Moves the flag of byte i to bit 56 + i
	static constexpr uint64_t PACK_MULTIPLIER = 0x0102040810204080ULL;
	//! The first and the third of the four pairs of digits, with the weights of these and of the other two
	static constexpr uint64_t EVEN_PAIRS = 0x000000FF000000FFULL;
	static constexpr uint64_t EVEN_WEIGHTS = (1000000ULL << 32) + 100;
	static constexpr uint64_t ODD_WEIGHTS = (10000ULL << 32) + 1;
};

//! Bit masks over blocks of 64 bytes, one bit per byte (bit i is byte i)
struct SwarBlock {
	static constexpr idx_t SIZE = 64;
	static constexpr idx_t WORDS = SIZE / SwarWord::SIZE;

	//! A byte pattern repeated over a word, a byte matches when it equals `value` on the bits set in `mask`
	struct BytePattern {
		//! Matches one byte
		static BytePattern Byte(uint8_t byte) {
			return BytePattern(byte, 0xff);
		}
		//! Matches both bytes, and every byte that agrees with them on the bits where they agree
		static BytePattern Either(uint8_t a, uint8_t b) {
			const auto mask = static_cast<uint8_t>(~(a ^ b));
			return BytePattern(a, mask);
		}
		uint64_t value;
		uint64_t mask;

	private:
		BytePattern(uint8_t value_p, uint8_t mask_p)
		    : value(SwarWord::Repeat(value_p & mask_p)), mask(SwarWord::Repeat(mask_p)) {
		}
	};

	//! The fewest and the most patterns MaybeAnyMask takes at once
	static constexpr idx_t MIN_PATTERNS = 2;
	static constexpr idx_t MAX_PATTERNS = 5;

	//! Whether any byte of the block has its high bit set, so the block is not all ASCII
	static inline bool HasHighBits(const_data_ptr_t block) {
		uint64_t bits = 0;
		for (idx_t i = 0; i < WORDS; i++) {
			bits |= Load<uint64_t>(block + i * SwarWord::SIZE);
		}
		return (bits & 0x8080808080808080ULL) != 0;
	}

	//! Mask of the bytes matching any pattern plus possibly bytes right above a match, no match is ever missed
	static inline uint64_t MaybeAnyMask(const_data_ptr_t block, const vector<BytePattern> &patterns) {
		//! We have between 2 (delimiter/newline) and 5 (delimiter,newline,comment,quote,escape) patterns
		switch (patterns.size()) {
		case 2:
			return MaybeAnyMaskUnrolled<2>(block, patterns);
		case 3:
			return MaybeAnyMaskUnrolled<3>(block, patterns);
		case 4:
			return MaybeAnyMaskUnrolled<4>(block, patterns);
		case 5:
			return MaybeAnyMaskUnrolled<5>(block, patterns);
		default:
			throw InternalException("SwarBlock::MaybeAnyMask takes %d to %d patterns, got %d", MIN_PATTERNS,
			                        MAX_PATTERNS, patterns.size());
		}
	}

private:
	//! MaybeAnyMask with the pattern loop unrolled for a count known at compile time
	template <idx_t PATTERN_COUNT>
	static inline uint64_t MaybeAnyMaskUnrolled(const_data_ptr_t block, const vector<BytePattern> &patterns) {
		uint64_t mask = 0;
		for (idx_t i = 0; i < WORDS; i++) {
			const auto word = Load<uint64_t>(block + i * SwarWord::SIZE);
			uint64_t flags = 0;
			for (idx_t p = 0; p < PATTERN_COUNT; p++) {
				flags |= SwarWord::MaybeZeroBytes((word & patterns.get(p).mask) ^ patterns.get(p).value);
			}
			mask |= SwarWord::PackFlags(flags) << (i * SwarWord::SIZE);
		}
		return mask;
	}
};

} // namespace duckdb
