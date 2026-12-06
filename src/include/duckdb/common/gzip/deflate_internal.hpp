//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/gzip/deflate_internal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/winapi.hpp"
#include "duckdb/common/typedefs.hpp"

#include <cstring>
#if defined(_MSC_VER)
#include <intrin.h>
#endif

namespace duckdb {
namespace deflate_internal {

static constexpr uint32_t MAX_CODEWORD_LENGTH = 15;

//! Computes length-limited Huffman code lengths. At least two symbols always receive a code, so that the
//! resulting code is complete.
DUCKDB_API void BuildCodeLengths(const uint32_t *freq, uint32_t num_symbols, uint32_t max_bits, uint8_t *lens);

static constexpr uint8_t PRECODE_ORDER[19] = {16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15};

static constexpr uint16_t LENGTH_BASE[29] = {3,  4,  5,  6,  7,  8,  9,  10, 11,  13,  15,  17,  19,  23, 27,
                                             31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258};
static constexpr uint8_t LENGTH_EXTRA[29] = {0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2,
                                             2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0};
static constexpr uint16_t DIST_BASE[30] = {1,    2,    3,    4,    5,    7,    9,    13,    17,    25,
                                           33,   49,   65,   97,   129,  193,  257,  385,   513,   769,
                                           1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577};
static constexpr uint8_t DIST_EXTRA[30] = {0, 0, 0, 0, 1, 1, 2, 2,  3,  3,  4,  4,  5,  5,  6,
                                           6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13};

static inline uint64_t LoadLE64(const uint8_t *ptr) {
	uint64_t value;
	memcpy(&value, ptr, sizeof(value));
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
	value = __builtin_bswap64(value);
#endif
	return value;
}

static inline uint32_t LoadLE32(const uint8_t *ptr) {
	uint32_t value;
	memcpy(&value, ptr, sizeof(value));
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
	value = __builtin_bswap32(value);
#endif
	return value;
}

static inline void StoreLE64(uint8_t *ptr, uint64_t value) {
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
	value = __builtin_bswap64(value);
#endif
	memcpy(ptr, &value, sizeof(value));
}

static inline uint32_t CountTrailingZeros64(uint64_t value) {
#if defined(_MSC_VER) && defined(_M_X64)
	unsigned long index;
	_BitScanForward64(&index, value);
	return static_cast<uint32_t>(index);
#elif defined(__GNUC__) || defined(__clang__)
	return static_cast<uint32_t>(__builtin_ctzll(value));
#else
	uint32_t count = 0;
	while (!(value & 1)) {
		value >>= 1;
		count++;
	}
	return count;
#endif
}

//! Index of the highest set bit, value must be non-zero
static inline uint32_t HighestBit32(uint32_t value) {
#if defined(_MSC_VER)
	unsigned long index;
	_BitScanReverse(&index, value);
	return static_cast<uint32_t>(index);
#elif defined(__GNUC__) || defined(__clang__)
	return 31U - static_cast<uint32_t>(__builtin_clz(value));
#else
	uint32_t index = 0;
	while (value >>= 1) {
		index++;
	}
	return index;
#endif
}

//! Reverses the lowest `bits` (<= 16) bits of value
static constexpr uint32_t ReverseCodeBits(uint32_t value, uint32_t bits) {
	value = ((value >> 1) & 0x5555U) | ((value & 0x5555U) << 1);
	value = ((value >> 2) & 0x3333U) | ((value & 0x3333U) << 2);
	value = ((value >> 4) & 0x0F0FU) | ((value & 0x0F0FU) << 4);
	value = ((value >> 8) & 0x00FFU) | ((value & 0x00FFU) << 8);
	return (value & 0xFFFFU) >> (16 - bits);
}

} // namespace deflate_internal
} // namespace duckdb
