#include "duckdb/common/gzip/deflate.hpp"

#include <cstring>

namespace duckdb {

namespace {

struct CRCTables {
	uint32_t table[8][256];

	CRCTables() {
		for (uint32_t i = 0; i < 256; i++) {
			uint32_t crc = i;
			for (int bit = 0; bit < 8; bit++) {
				crc = (crc >> 1) ^ (0xEDB88320U & (0U - (crc & 1)));
			}
			table[0][i] = crc;
		}
		for (uint32_t i = 0; i < 256; i++) {
			for (int k = 1; k < 8; k++) {
				table[k][i] = (table[k - 1][i] >> 8) ^ table[0][table[k - 1][i] & 0xFF];
			}
		}
	}
};

const CRCTables &GetCRCTables() {
	static const CRCTables tables;
	return tables;
}

} // namespace

uint32_t GZipCRC32(uint32_t crc, const void *data_p, idx_t size) {
	auto &t = GetCRCTables().table;
	auto data = static_cast<const uint8_t *>(data_p);
	crc = ~crc;
	while (size > 0 && (reinterpret_cast<uintptr_t>(data) & 7) != 0) {
		crc = (crc >> 8) ^ t[0][(crc ^ *data++) & 0xFF];
		size--;
	}
	while (size >= 8) {
		uint64_t word;
		memcpy(&word, data, 8);
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
		word = __builtin_bswap64(word);
#endif
		word ^= crc;
		crc = t[7][word & 0xFF] ^ t[6][(word >> 8) & 0xFF] ^ t[5][(word >> 16) & 0xFF] ^ t[4][(word >> 24) & 0xFF] ^
		      t[3][(word >> 32) & 0xFF] ^ t[2][(word >> 40) & 0xFF] ^ t[1][(word >> 48) & 0xFF] ^ t[0][word >> 56];
		data += 8;
		size -= 8;
	}
	while (size > 0) {
		crc = (crc >> 8) ^ t[0][(crc ^ *data++) & 0xFF];
		size--;
	}
	return ~crc;
}

} // namespace duckdb
