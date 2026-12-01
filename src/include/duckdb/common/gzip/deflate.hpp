//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/gzip/deflate.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/winapi.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <cstddef>

namespace duckdb {

//! CRC-32 (IEEE 802.3, as used by gzip). Pass 0 as the initial value.
DUCKDB_API uint32_t GZipCRC32(uint32_t crc, const void *data, idx_t size);

enum class InflateStatus : uint8_t {
	//! All input was consumed, more input is required to make progress
	NEED_INPUT,
	//! The output buffer is full, call again with more output space
	NEED_OUTPUT,
	//! The final block was decoded. Input following the stream is not consumed.
	STREAM_END,
	//! The stream is corrupt: see ErrorMessage()
	DATA_ERROR
};

//! Streaming decoder for raw DEFLATE (RFC 1951) data
class DeflateDecompressor {
public:
	//! If streaming is true the decoder keeps the last 32KB of output as history, so that a stream can be
	//! decoded through output buffers that do not retain earlier output. Otherwise all output of a stream must
	//! be written to one contiguous buffer: each Inflate call has to continue at the output pointer the previous
	//! call returned, as earlier output is referenced in place.
	DUCKDB_API explicit DeflateDecompressor(bool streaming = false);
	DUCKDB_API ~DeflateDecompressor();

	DeflateDecompressor(const DeflateDecompressor &) = delete;
	DeflateDecompressor &operator=(const DeflateDecompressor &) = delete;

public:
	//! Reset the decoder to decode a new stream
	DUCKDB_API void Reset();
	//! Decode from [in, in_end) into [out, out_end). Both pointers are advanced past the processed bytes.
	DUCKDB_API InflateStatus Inflate(const uint8_t *&in, const uint8_t *in_end, uint8_t *&out, uint8_t *out_end);

	const char *ErrorMessage() const {
		return error;
	}

private:
	enum class State : uint8_t {
		BLOCK_HEADER,
		STORED_LENGTH,
		STORED_COPY,
		DYNAMIC_COUNTS,
		DYNAMIC_PRECODE,
		DYNAMIC_LENGTHS,
		BLOCK_SYMBOLS,
		MATCH_COPY,
		FINISH,
		DONE,
		FAILED
	};

	static constexpr idx_t WINDOW_SIZE = 32768;
	static constexpr idx_t LITLEN_TABLE_CAPACITY = 2560;
	static constexpr idx_t DIST_TABLE_CAPACITY = 1024;

private:
	bool BuildDynamicTables();
	void SaveWindow(const uint8_t *out_base, const uint8_t *out_end);
	InflateStatus Fail(const char *message);

private:
	bool streaming;
	State state = State::BLOCK_HEADER;
	bool final_block = false;
	uint64_t bitbuf = 0;
	uint32_t bitcount = 0;
	//! Remaining stored bytes / pending match length
	uint32_t length = 0;
	uint32_t match_dist = 0;
	//! Dynamic header state
	uint32_t num_litlen = 0;
	uint32_t num_dist = 0;
	uint32_t num_precode = 0;
	uint32_t header_index = 0;
	const char *error = nullptr;

	const uint32_t *litlen_table = nullptr;
	const uint32_t *dist_table = nullptr;

	idx_t window_size = 0;
	unsafe_unique_array<uint8_t> window;
	//! Non-streaming mode: start of the stream's output, and where the next call has to continue writing
	uint8_t *stream_origin = nullptr;
	uint8_t *stream_next = nullptr;

	uint8_t lens[288 + 32 + 16];
	uint32_t dynamic_litlen_table[LITLEN_TABLE_CAPACITY];
	uint32_t dynamic_dist_table[DIST_TABLE_CAPACITY];
	uint32_t precode_table[128];
};

//! Block-based DEFLATE (RFC 1951) encoder: hash-chain matching with lazy evaluation and dynamic Huffman codes
class DeflateCompressor {
public:
	//! level: 1 (fastest) to 9 (best compression)
	DUCKDB_API explicit DeflateCompressor(int level = 6);
	DUCKDB_API ~DeflateCompressor();

	DeflateCompressor(const DeflateCompressor &) = delete;
	DeflateCompressor &operator=(const DeflateCompressor &) = delete;

public:
	//! Upper bound on the compressed size of input_size bytes
	DUCKDB_API static idx_t MaxCompressedSize(idx_t input_size);

	//! One-shot: compresses the input as a complete DEFLATE stream into out (capacity MaxCompressedSize(size)).
	//! Returns the compressed size. Cannot be combined with Write/Finish.
	DUCKDB_API idx_t Compress(const uint8_t *input, idx_t input_size, uint8_t *out);

	//! Streaming: add input. Compressed data accumulates in the output buffer.
	DUCKDB_API void Write(const uint8_t *input, idx_t input_size);
	//! Streaming: flush all input and terminate the stream
	DUCKDB_API void Finish();
	//! Compressed bytes that have been produced and not yet released
	DUCKDB_API uint8_t *Output();
	DUCKDB_API idx_t OutputSize() const;
	//! Release the output, to be called after it was consumed
	DUCKDB_API void ClearOutput();

private:
	struct Impl;
	unique_ptr<Impl> impl;
};

} // namespace duckdb
