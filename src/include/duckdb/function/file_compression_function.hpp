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
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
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
//! * <name>_decompress(data BLOB, is_first BOOLEAN, is_last BOOLEAN, max_output UBIGINT)
//!   -> STRUCT(decompressed BLOB, consumed UBIGINT, finished BOOLEAN) decompresses a stream that is passed in pieces,
//!   in consecutive rows: like nextval, it runs in order (ordered execution) and keeps the decoder in its local state.
//!   A row with is_first starts a new stream. A row consumes a prefix of data and decompresses at most max_output
//!   bytes. is_last marks the last piece of the stream: finished is set once its input is consumed and all output
//!   produced, after the function verified that the stream is complete.
//! * <name>_frames(data BLOB, is_first BOOLEAN) -> STRUCT(frames STRUCT(compressed_end UBIGINT, decompressed_size
//!   UBIGINT)[], recognized BOOLEAN) (optional) finds the frames of a stream passed in pieces in consecutive rows,
//!   without decompressing it: the frames that end in the piece, with their end offset in the stream (which a row
//!   with is_first starts) and their decompressed size (NULL if the frame does not store it). recognized is false
//!   once the stream is not made of frames the function knows. Readers decompress frames with known sizes in
//!   parallel.
//! * <name>_decompress(data BLOB, decompressed_size UBIGINT) -> BLOB (optional) decompresses a complete stream whose
//!   decompressed size is known, such as a Parquet page, and throws if it does not decompress to that size.
//! * <name>_compress(data BLOB [, level INTEGER]) -> BLOB (optional) compresses a complete stream. Files are written
//!   as the concatenated outputs of compressing consecutive pieces of the data (frames), so the streaming decompress
//!   function must accept such a stream. The function has a UBIGINT property FRAME_SIZE_PROPERTY: the size of the
//!   pieces (DEFAULT_FRAME_SIZE if it has none).
//! A codec that only has the sized decompress function, such as snappy, compresses blocks rather than files.
//! The functions of a codec are found by their VARCHAR property CODEC_PROPERTY, the codec name, and their arguments:
//! the names above are a convention for calling them in SQL. The streaming decompress function has a LIST(VARCHAR)
//! property FILE_EXTENSIONS_PROPERTY: the file extensions (e.g. ".gz") a compressed file is detected by. The compress
//! functions have a BOOLEAN property COMPRESS_PROPERTY set to true, as they take the arguments of a decompress
//! function.
struct FileCompressionFunction {
	static constexpr const char *SCHEMA = "compression";
	static constexpr const char *CODEC_PROPERTY = "duckdb.compression.codec";
	static constexpr const char *FILE_EXTENSIONS_PROPERTY = "duckdb.compression.file_extensions";
	static constexpr const char *COMPRESS_PROPERTY = "duckdb.compression.compress";
	static constexpr const char *FRAME_SIZE_PROPERTY = "duckdb.compression.frame_size";
	static constexpr idx_t DEFAULT_FRAME_SIZE = 1ULL << 20;

	DUCKDB_API static string DecompressName(const string &codec);
	DUCKDB_API static string FramesName(const string &codec);
	DUCKDB_API static string CompressName(const string &codec);
	//! Places a function in the system compression schema
	DUCKDB_API static void SetSchema(CreateFunctionInfo &info);
	//! The arguments of the streaming decompress function: (data, is_first, is_last, max_output)
	DUCKDB_API static vector<LogicalType> StreamArguments();
	DUCKDB_API static LogicalType StreamResultType();
	//! The arguments of the sized decompress function: (data, decompressed_size)
	DUCKDB_API static vector<LogicalType> SizedDecompressArguments();
	//! The arguments of the frames function: (data, is_first)
	DUCKDB_API static vector<LogicalType> FramesArguments();
	DUCKDB_API static LogicalType FramesResultType();
	//! Whether there are functions to decompress the codec
	DUCKDB_API static bool Exists(ClientContext &context, const string &codec);
	//! The compression type a user named: a built-in one or a codec with functions. Throws otherwise
	DUCKDB_API static FileCompressionType ParseCompression(optional_ptr<ClientContext> context,
	                                                       const string &compression);
	//! The codec a file extension of the path names (e.g. "gzip" for ".gz"), empty if there is none
	DUCKDB_API static string DetectCodec(ClientContext &context, const string &path);
	//! The codec to read a file with that was opened with the given compression (auto-detected by its file
	//! extension). Empty if the file is uncompressed or there are no functions for the codec
	DUCKDB_API static string FindCodec(ClientContext &context, const FileCompressionType &compression,
	                                   const string &path);
	//! The streaming decompress function of a codec, nullptr if it has none
	DUCKDB_API static shared_ptr<const ScalarFunction> GetStreamDecompress(ClientContext &context, const string &codec);
	//! The frames function of a codec, nullptr if it has none
	DUCKDB_API static shared_ptr<const ScalarFunction> GetFrames(ClientContext &context, const string &codec);
	//! The sized decompress function of a codec, nullptr if it has none
	DUCKDB_API static shared_ptr<const ScalarFunction> GetSizedDecompress(ClientContext &context, const string &codec);
	//! The compress function of a codec, with a level argument if with_level is set. nullptr if it has none
	DUCKDB_API static shared_ptr<const ScalarFunction> GetCompress(ClientContext &context, const string &codec,
	                                                               bool with_level);
	//! The size of the pieces a file is compressed in with the compress function
	DUCKDB_API static idx_t GetFrameSize(const ScalarFunction &compress);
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
//! Decompress a complete stream into exactly output_size bytes, throws if it decompresses to another size
typedef void (*file_decompress_sized_t)(const_data_ptr_t input, idx_t input_size, data_ptr_t output, idx_t output_size);

//! A codec implemented in C++
struct FileCompressionCodecFunctions {
	string name;
	vector<string> file_extensions;
	//! Optional for codecs that only decompress blocks of known size: then decompress_sized is required
	create_file_decoder_t create_decoder = nullptr;
	//! Optional
	create_file_frame_scanner_t create_frame_scanner = nullptr;
	//! Optional, if not set the sized decompress function runs the decoder
	file_decompress_sized_t decompress_sized = nullptr;
	//! Optional
	file_compress_t compress = nullptr;
	//! Optional, compresses the frames files are written in, if they are stored differently from a complete stream
	file_compress_t compress_frame = nullptr;
	//! Whether the compress function takes a level
	bool compress_has_level = true;
	int32_t default_level = 0;
	//! The size of the pieces files are compressed in
	idx_t frame_size = FileCompressionFunction::DEFAULT_FRAME_SIZE;

	//! The function sets of the codec, to register in the compression schema
	DUCKDB_API vector<ScalarFunctionSet> CreateFunctions() const;
};

//! Decompresses one stream at a time by running the streaming decompress function of a codec. Every thread that
//! decompresses has its own
class FileDecompressionExecutor {
public:
	//! The output of a call is bounded so that it stays in the CPU cache while it is copied out
	static constexpr idx_t MAX_OUTPUT_SLICE = 1ULL << 18;

	FileDecompressionExecutor(ClientContext &context, const ScalarFunction &function, string path);
	~FileDecompressionExecutor();

	//! The next Decode call starts a new stream
	void StartStream();
	//! Decompress from [in, in_end) into [out, out + capacity), advancing in past the consumed input. Returns the
	//! number of bytes written. With is_last, the stream ends with the input
	idx_t Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t out, idx_t capacity, bool is_last);
	//! Whether the function reported the stream as finished (and verified it)
	bool Finished() const {
		return finished;
	}

private:
	string path;
	unique_ptr<Expression> expression;
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input;
	DataChunk output;
	bool start_stream = false;
	bool finished = false;
};

//! Decompresses complete streams of known decompressed size by running the sized decompress function of a codec
class BlockDecompressionExecutor {
public:
	BlockDecompressionExecutor(ClientContext &context, const ScalarFunction &function);
	~BlockDecompressionExecutor();

	//! Decompress [in, in + in_size) into exactly out_size bytes at out
	void Decompress(const_data_ptr_t in, idx_t in_size, data_ptr_t out, idx_t out_size);

private:
	unique_ptr<Expression> expression;
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input;
	DataChunk output;
	//! Set if the function is a C++ codec, which then decompresses into out directly
	file_decompress_sized_t decompress_sized = nullptr;
	create_file_decoder_t create_decoder = nullptr;
};

//! Compresses complete streams by running the compress function of a codec
class BlockCompressionExecutor {
public:
	//! With a level, function must be the compress function that takes one. With file_frames, the executor
	//! compresses the frames of a file
	BlockCompressionExecutor(ClientContext &context, const ScalarFunction &function, optional<int32_t> level,
	                         bool file_frames = false);
	~BlockCompressionExecutor();

	//! Compress [in, in + in_size), the result is valid until the next call or Release
	string_t Compress(const_data_ptr_t in, idx_t in_size);
	//! Free the memory of the last result
	void Release();

private:
	unique_ptr<Expression> expression;
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input;
	DataChunk output;
	int32_t level = 0;
	bool has_level = false;
	//! Set if the function is a C++ codec, which then compresses into compressed directly
	file_compress_t compress = nullptr;
	string compressed;
};

//! Finds the frames of a stream fed in order by running the frames function of a codec
class FileFrameScanExecutor {
public:
	FileFrameScanExecutor(ClientContext &context, const ScalarFunction &function);
	~FileFrameScanExecutor();

	//! Scan the next piece of the stream, the first call starts it. Returns false if the stream is not made of frames
	//! the codec knows
	bool Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames);

private:
	unique_ptr<Expression> expression;
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input;
	DataChunk output;
	bool start_stream = true;
};

} // namespace duckdb
