//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/gzip/gzip_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/winapi.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {

//! One-shot GZIP (RFC 1952) compression and decompression of in-memory buffers
struct GZipStream {
	static constexpr uint8_t GZIP_HEADER_MINSIZE = 10;
	static constexpr uint8_t GZIP_FOOTER_SIZE = 8;
	static constexpr uint8_t GZIP_COMPRESSION_DEFLATE = 0x08;
	static constexpr unsigned char GZIP_FLAG_UNSUPPORTED = 0x1 | 0x2 | 0x4 | 0x10 | 0x20;

	//! Upper bound on the compressed size (including header and footer) of input_size bytes
	DUCKDB_API static idx_t MaxCompressedLength(idx_t input_size);
	DUCKDB_API static void InitializeGZIPHeader(unsigned char *gzip_header);
	DUCKDB_API static void InitializeGZIPFooter(unsigned char *gzip_footer, uint32_t crc, idx_t uncompressed_size);
	//! Whether the data starts with a gzip header
	DUCKDB_API static bool IsGZip(const char *data, idx_t size);
	//! Decompress a complete gzip stream of one or more members
	DUCKDB_API static string DecompressString(const char *data, idx_t size);
	DUCKDB_API static string DecompressString(const string &data);

	//! Compresses into out_data, which must have room for MaxCompressedLength(uncompressed_size) bytes.
	//! out_size is set to the compressed size. Throws on failure.
	DUCKDB_API void Compress(const char *uncompressed_data, idx_t uncompressed_size, char *out_data, idx_t *out_size);
	//! Decompresses one or more concatenated gzip members into out_data. Returns the remaining space in out_data.
	//! Throws on failure.
	DUCKDB_API idx_t Decompress(const char *compressed_data, idx_t compressed_size, char *out_data, idx_t out_size);
};

} // namespace duckdb
