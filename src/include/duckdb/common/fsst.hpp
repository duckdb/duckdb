//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/fsst.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/fsst.hpp"
#include "fsst.h"
#include "duckdb/common/vector/string_vector.hpp"

namespace duckdb {

class Value;
class Vector;
struct string_t;

typedef struct {
	uint32_t dict_size;
	uint32_t dict_end;
	uint32_t bitpacking_width;
	uint32_t fsst_symbol_table_offset;
} fsst_compression_header_t;

class FSSTPrimitives {
private:
	// This allows us to decode FSST strings efficiently directly into a string_t (if inlined)
	// The decode will overflow a bit into "extra_space", but "str" will contain the full string
	struct StringWithExtraSpace {
		string_t str;
		// INLINE_BYTES instead of INLINE_LENGTH so this isn't 0-length array when building with DUCKDB_DEBUG_NO_INLINE
		uint64_t extra_space[string_t::INLINE_BYTES];
	};

	[[noreturn]] DUCKDB_API static void ThrowInvalidCompressedString();

public:
	//! Extra output capacity so duckdb_fsst_decompress stays on its 8-byte store fast path (posOut + 32 <= size)
	static constexpr idx_t DECOMPRESS_PADDING = 32;

	static string_t DecompressValue(void *duckdb_fsst_decoder, ArenaAllocator &str_allocator,
	                                const char *compressed_string, const idx_t compressed_string_len) {
		if (DUCKDB_UNLIKELY(compressed_string_len == 0)) {
			return string_t(nullptr, 0);
		}
		const auto max_uncompressed_length = compressed_string_len * 8 + DECOMPRESS_PADDING;
		const auto fsst_decoder = static_cast<duckdb_fsst_decoder_t *>(duckdb_fsst_decoder);
		const auto compressed_string_ptr = (const unsigned char *)compressed_string; // NOLINT
		const auto target_ptr = str_allocator.Reserve(max_uncompressed_length);
		const auto decompressed_string_size = duckdb_fsst_decompress(
		    fsst_decoder, compressed_string_len, compressed_string_ptr, max_uncompressed_length, target_ptr);
		if (DUCKDB_UNLIKELY(decompressed_string_size == DUCKDB_FSST_DECOMPRESS_INVALID_INPUT)) {
			ThrowInvalidCompressedString();
		}
		D_ASSERT(decompressed_string_size <= compressed_string_len * 8);
		auto result = string_t(const_char_ptr_cast(target_ptr), UnsafeNumericCast<uint32_t>(decompressed_string_size));
		if (decompressed_string_size > string_t::INLINE_LENGTH) {
			str_allocator.AdvanceHead(decompressed_string_size);
		}
		return result;
	}
	static string_t DecompressInlinedValue(void *duckdb_fsst_decoder, const char *compressed_string,
	                                       const idx_t compressed_string_len) {
		const auto fsst_decoder = static_cast<duckdb_fsst_decoder_t *>(duckdb_fsst_decoder);
		const auto compressed_string_ptr = (const unsigned char *)compressed_string; // NOLINT
		StringWithExtraSpace result;
		const auto target_ptr = (unsigned char *)result.str.GetPrefixWriteable(); // NOLINT
		const auto decompressed_string_size =
		    duckdb_fsst_decompress(fsst_decoder, compressed_string_len, compressed_string_ptr,
		                           string_t::INLINE_LENGTH + sizeof(StringWithExtraSpace::extra_space), target_ptr);
		if (decompressed_string_size == DUCKDB_FSST_DECOMPRESS_INVALID_INPUT) {
			ThrowInvalidCompressedString();
		}
		if (decompressed_string_size > string_t::INLINE_LENGTH) {
			throw DataCorruptionException(
			    "Corrupt database file: decoded FSST string of >=%llu bytes (should be <=%llu bytes)",
			    decompressed_string_size, string_t::INLINE_LENGTH);
		}
		D_ASSERT(decompressed_string_size <= string_t::INLINE_LENGTH);
		result.str.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(decompressed_string_size), string_t::INLINE_LENGTH);
		return result.str;
	}
	static string DecompressValue(void *duckdb_fsst_decoder, const char *compressed_string,
	                              const idx_t compressed_string_len, vector<unsigned char> &decompress_buffer);
};
} // namespace duckdb
