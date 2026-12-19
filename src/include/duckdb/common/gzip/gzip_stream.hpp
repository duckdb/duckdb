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
#include "duckdb/common/gzip/deflate.hpp"

namespace duckdb {

//! Decodes a gzip (RFC 1952) stream of one or more members, which is passed in pieces
class GZipStreamDecoder {
public:
	//! Without streaming, all output must be written to one contiguous buffer (see DeflateDecompressor), and errors
	//! are reported as invalid input rather than I/O errors
	DUCKDB_API explicit GZipStreamDecoder(bool streaming);

public:
	//! Decode as much of [in, in_end) into [out, out_end) as fits, advancing both pointers. Stops early only once
	//! the output is full
	DUCKDB_API void Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t &out, data_ptr_t out_end);
	//! Called once the input ran out, throws if the stream is incomplete
	DUCKDB_API void Finish();

private:
	enum class State : uint8_t { HEADER, EXTRA_LENGTH, EXTRA_DATA, FILE_NAME, COMMENT, HEADER_CRC, DEFLATE, FOOTER };

	//! Consume member header (or footer) bytes, returns true once the deflate data of a member starts
	bool ConsumeHeader(const_data_ptr_t &in, const_data_ptr_t in_end);
	void VerifyHeader() const;
	[[noreturn]] void Fail(const string &message) const;

private:
	bool streaming;
	DeflateDecompressor inflater;
	State state = State::HEADER;
	idx_t state_bytes_remaining = 0;
	idx_t header_size = 0;
	idx_t header_bytes = 0;
	uint8_t header[10];
	idx_t xlen_bytes = 0;
	uint8_t xlen[2];
	//! Number of members whose header was read
	idx_t member_count = 0;
};

//! One-shot GZIP (RFC 1952) compression and decompression of in-memory buffers
struct GZipStream {
	static constexpr uint8_t GZIP_HEADER_MINSIZE = 10;
	static constexpr uint8_t GZIP_FOOTER_SIZE = 8;
	static constexpr uint8_t GZIP_COMPRESSION_DEFLATE = 0x08;
	static constexpr uint8_t GZIP_FLAG_TEXT = 0x01;
	static constexpr uint8_t GZIP_FLAG_HCRC = 0x02;
	static constexpr uint8_t GZIP_FLAG_EXTRA = 0x04;
	static constexpr uint8_t GZIP_FLAG_NAME = 0x08;
	static constexpr uint8_t GZIP_FLAG_COMMENT = 0x10;
	//! RFC 1952 reserved flag bits (bits 5..7 must be zero)
	static constexpr unsigned char GZIP_FLAG_UNSUPPORTED = 0xE0;
	static constexpr idx_t GZIP_HEADER_MAXSIZE = 1u << 15;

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
