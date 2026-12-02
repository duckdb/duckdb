//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/file_compression_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/file_compression_type.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/function/scalar_function.hpp"

namespace duckdb {
class ClientContext;
class Expression;
class ExpressionExecutor;
struct CreateFunctionInfo;

//! A file compression codec is a set of scalar functions in the system "compression" schema, so extensions and the C
//! API can add codecs. For a codec <name>:
//! * <name>_decompress(data BLOB) -> BLOB decompresses a complete stream.
//! * <name>_decompress(data BLOB, is_last BOOLEAN, max_output UBIGINT) -> STRUCT(decompressed BLOB, consumed UBIGINT)
//!   decompresses a stream that is passed in pieces, one row after the other, keeping the decoder in the local state
//!   of the function. A row consumes a prefix of data and decompresses at most max_output bytes. Once a row with
//!   is_last consumes all of its data with room left in the output, the stream must be complete, and the next row
//!   starts a new stream.
//! * <name>_frames(data BLOB) -> STRUCT(frames STRUCT(compressed_end UBIGINT, decompressed_size UBIGINT)[], recognized
//!   BOOLEAN) (optional) finds the frames of a stream passed in pieces, without decompressing it: the frames that end
//!   in the piece, with their end offset in the stream and their decompressed size (NULL if the frame does not store
//!   it). recognized is false once the stream is not made of frames the function knows. Readers decompress frames
//!   with known sizes in parallel.
//! * <name>_compress(data BLOB [, level INTEGER]) -> BLOB (optional) compresses a complete stream.
//! The decompress functions have a LIST(VARCHAR) property FILE_EXTENSIONS_PROPERTY: the file extensions (e.g. ".gz")
//! a compressed file is detected by.
struct FileCompressionFunction {
	static constexpr const char *SCHEMA = "compression";
	static constexpr const char *FILE_EXTENSIONS_PROPERTY = "duckdb.compression.file_extensions";

	DUCKDB_API static string DecompressName(const string &codec);
	DUCKDB_API static string FramesName(const string &codec);
	DUCKDB_API static string CompressName(const string &codec);
	//! Places a function in the system compression schema
	DUCKDB_API static void SetSchema(CreateFunctionInfo &info);
	DUCKDB_API static LogicalType StreamResultType();
	DUCKDB_API static LogicalType FramesResultType();
	//! Whether there are functions to decompress the codec
	DUCKDB_API static bool Exists(ClientContext &context, const string &codec);
};

//! The buffers of one FileDecoder::Decode call, the decoder advances the pointers past what it used
struct FileDecodeBuffers {
	const_data_ptr_t in;
	const_data_ptr_t in_end;
	data_ptr_t out;
	data_ptr_t out_end;
};

//! A frame of a compressed stream: a part that is decompressed without the data before it
struct FileCompressionFrame {
	//! The offset in the stream at which the frame ends
	idx_t compressed_end = 0;
	//! The size of the frame once decompressed, if the format stores it
	optional_idx decompressed_size;
};

//! The decoder of a codec implemented in C++, which decompresses a stream of one or more frames
class FileDecoder {
public:
	DUCKDB_API virtual ~FileDecoder();

	//! Decode as much of the input into the output as fits, advancing the pointers in buffers
	virtual void Decode(FileDecodeBuffers &buffers) = 0;
	//! Called once the input ran out and the output was drained, throws if the stream is incomplete
	virtual void Finish() = 0;
};

//! The frame scanner of a codec implemented in C++
class FileFrameScanner {
public:
	DUCKDB_API virtual ~FileFrameScanner();

	//! Scan the next bytes of the stream, appending the frames that end in them. Returns false if the stream is not
	//! made of frames the scanner knows
	virtual bool Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames) = 0;
};

typedef unique_ptr<FileDecoder> (*create_file_decoder_t)();
typedef unique_ptr<FileFrameScanner> (*create_file_frame_scanner_t)();
//! Compress a complete stream at the given level, appending to output
typedef void (*file_compress_t)(const_data_ptr_t input, idx_t input_size, int32_t level, string &output);

//! A codec implemented in C++
struct FileCompressionCodecFunctions {
	string name;
	vector<string> file_extensions;
	create_file_decoder_t create_decoder = nullptr;
	//! Optional
	create_file_frame_scanner_t create_frame_scanner = nullptr;
	//! Optional
	file_compress_t compress = nullptr;
	int32_t default_level = 0;

	//! The function sets of the codec, to register in the compression schema
	DUCKDB_API vector<ScalarFunctionSet> CreateFunctions() const;
};

//! The functions of a codec, bound to read files
class FileCompressionCodec {
public:
	FileCompressionCodec(ClientContext &context, string name, shared_ptr<const ScalarFunction> decompress,
	                     shared_ptr<const ScalarFunction> frames);
	~FileCompressionCodec();

	//! The codec to read a file with that was opened with the given compression (auto-detected by its file
	//! extension). nullptr if the file is uncompressed or there are no functions for the codec
	DUCKDB_API static shared_ptr<FileCompressionCodec> Find(ClientContext &context,
	                                                        const FileCompressionType &compression, const string &path);

	const string &GetName() const {
		return name;
	}
	bool HasFrames() const {
		return frames_expression != nullptr;
	}

private:
	friend class FileDecompressionExecutor;
	friend class FileFrameScanExecutor;

	ClientContext &context;
	string name;
	shared_ptr<const ScalarFunction> decompress;
	shared_ptr<const ScalarFunction> frames;
	unique_ptr<Expression> decompress_expression;
	unique_ptr<Expression> frames_expression;
};

//! Decompresses one stream at a time by running the streaming decompress function of a codec. Every thread that
//! decompresses has its own
class FileDecompressionExecutor {
public:
	//! The output of a call is bounded so that it stays in the CPU cache while it is copied out
	static constexpr idx_t MAX_OUTPUT_SLICE = 1ULL << 18;

	FileDecompressionExecutor(const FileCompressionCodec &codec, string path);
	~FileDecompressionExecutor();

	//! Decompress from [in, in_end) into [out, out + capacity), advancing in past the consumed input. Returns the
	//! number of bytes written. With is_last, the stream ends with the input: Complete() tells once it was verified
	idx_t Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t out, idx_t capacity, bool is_last);
	//! Whether the stream was completed by the last Decode call, the next call starts a new stream
	bool Complete() const {
		return complete;
	}

private:
	string path;
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input;
	DataChunk output;
	bool complete = false;
};

//! Finds the frames of a stream fed in order by running the frames function of a codec
class FileFrameScanExecutor {
public:
	explicit FileFrameScanExecutor(const FileCompressionCodec &codec);
	~FileFrameScanExecutor();

	//! Returns false if the stream is not made of frames the codec knows
	bool Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames);

private:
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input;
	DataChunk output;
};

} // namespace duckdb
