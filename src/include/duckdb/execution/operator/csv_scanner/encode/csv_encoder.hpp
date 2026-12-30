//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/csv_scanner/encode/csv_encoder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/encoding_function.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

struct DBConfig;

//! Struct that holds encoder buffers
struct CSVEncoderBuffer {
	CSVEncoderBuffer() : encoded_buffer_size(0) {};
	void Initialize(idx_t encoded_buffer_size);

	char *Ptr() const;

	idx_t GetCapacity() const;

	idx_t GetSize() const;

	void SetSize(const idx_t buffer_size);

	bool HasDataToRead() const;

	void Reset();
	idx_t cur_pos = 0;
	//! The actual encoded buffer size, from the last file_handle read.
	idx_t actual_encoded_buffer_size = 0;
	//! If this is the last buffer
	bool last_buffer = false;

private:
	//! The encoded buffer, we only have one per file, so we cache it and make sure to pass over unused bytes.
	duckdb::unique_ptr<char[]> encoded_buffer;
	//! The encoded buffer size is defined as buffer_size/GetRatio()
	idx_t encoded_buffer_size;
};

class CSVEncoder {
public:
	//! Constructor, basically takes an encoding and the output buffer size
	CSVEncoder(ClientContext &context, const string &encoding_name, idx_t buffer_size);
	//! Main encode function, it reads the file into an encoded buffer and converts it to the output buffer
	idx_t Encode(FileHandle &file_handle_input, char *output_buffer, const idx_t decoded_buffer_size);
	//! Resets the encoder so the file can be read again from the beginning
	void Reset();
	//! The encoded bytes read from the file
	idx_t EncodedBytesRead() const {
		return encoded_bytes_read;
	}
	//! The encoded bytes that were decoded, the rest of the bytes read waits for the next call
	idx_t EncodedBytesDecoded() const {
		return encoded_bytes_read - (encoded_buffer.GetSize() - encoded_buffer.cur_pos) - has_pass_on_byte;
	}
	string encoding_name;

private:
	Context &context;

	//! The actual encoded buffer
	CSVEncoderBuffer encoded_buffer;
	//! Decoded bytes that did not fit in the output buffer yet
	string pending_decoded;
	idx_t pending_pos = 0;
	//! The streaming overload of the encoding's scalar function, executed on (encoded buffer, is_last)
	unique_ptr<Expression> decode_expression;
	unique_ptr<ExpressionExecutor> decode_executor;
	DataChunk decode_input;
	//! The maximum number of input bytes that make up one character
	idx_t minimum_input_window = 1;
	//! The (mark, encoding) pairs that pick the decoder from the start of the file
	vector<pair<string, string>> byte_order_marks;
	//! The maximum number of input bytes decoded per call, so the decoded string stays cache resident
	static constexpr idx_t MAX_DECODE_SLICE = idx_t(64) * 1024;
	//! Pass-on Byte, used to check if we are done with the file, but must be appended to next buffer
	char pass_on_byte;
	bool has_pass_on_byte = false;
	idx_t encoded_bytes_read = 0;

private:
	//! Decodes the encoded buffer into the output buffer until either one is exhausted
	idx_t DecodeBuffer(char *output_buffer, idx_t output_pos, idx_t output_size);
	//! Binds the streaming overload of the encoding's scalar function as the decoder
	shared_ptr<const ScalarFunction> BindDecoder(ClientContext &context, ScalarFunctionCatalogEntry &entry);
	//! Binds the decoder of the encoding picked by the byte order mark at the start of the file
	void DetectByteOrder();
	//! Runs the encoding's scalar function over the input, returns the number of bytes consumed.
	//! The decoded string lives in the result vector.
	idx_t Decode(const char *input, idx_t input_size, bool is_last, Vector &result, string_t &decoded);
};
} // namespace duckdb
