//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/compression/compression_codec.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/file_compression_type.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {
class DatabaseInstance;

//! The buffers of one StreamDecoder::Decode call, the decoder advances the pointers past what it used
struct StreamDecodeBuffers {
	const_data_ptr_t in;
	const_data_ptr_t in_end;
	data_ptr_t out;
	data_ptr_t out_end;
};

//! Decompresses a compressed stream, which can consist of several frames
class StreamDecoder {
public:
	DUCKDB_API virtual ~StreamDecoder();

	//! Decode as much of the input into the output as fits, advancing the pointers in buffers
	DUCKDB_API virtual void Decode(StreamDecodeBuffers &buffers) = 0;
	//! Called after the input ran out and Decode stopped producing output, throws if the stream is truncated
	DUCKDB_API virtual void Finish() = 0;
};

//! A frame of a compressed stream: a part that is decoded without the data before it
struct CompressedFrame {
	//! The offset in the compressed stream at which the frame ends
	idx_t compressed_end = 0;
	//! The size of the frame once decompressed, if the format stores it
	optional_idx decompressed_size;
};

//! Finds the frames of a compressed stream without decompressing it, fed the stream in order
class StreamFrameScanner {
public:
	DUCKDB_API virtual ~StreamFrameScanner();

	//! Scan the next bytes of the stream, appending the frames that end in them.
	//! Returns false if the stream does not consist of frames the scanner recognizes, it is no longer used then
	DUCKDB_API virtual bool Scan(const_data_ptr_t data, idx_t size, vector<CompressedFrame> &frames) = 0;
};

//! A compression format files can be read with
class FileCompressionCodec {
public:
	DUCKDB_API explicit FileCompressionCodec(FileCompressionType type);
	DUCKDB_API virtual ~FileCompressionCodec();

	DUCKDB_API const FileCompressionType &GetType() const;
	//! Whether a file with this (lower case) path is compressed with this codec, when detecting it from the name
	DUCKDB_API virtual bool CanHandleFile(const string &path) const;
	//! Create a decoder for a stream of this format, the path is used in error messages
	DUCKDB_API virtual unique_ptr<StreamDecoder> CreateDecoder(const string &path) const = 0;
	//! Create a scanner that finds the frames of a stream, or nullptr if the format has no frames to find
	DUCKDB_API virtual unique_ptr<StreamFrameScanner> CreateFrameScanner() const;

private:
	FileCompressionType type;
};

//! The compression codecs of a database: gzip is built in, extensions add others (zstd comes with parquet)
class FileCompressionCodecRegistry {
public:
	FileCompressionCodecRegistry();

	DUCKDB_API static FileCompressionCodecRegistry &Get(DatabaseInstance &db);

	DUCKDB_API void Register(shared_ptr<FileCompressionCodec> codec);
	//! The codec to read a file opened with the given compression with, or nullptr if the file is uncompressed or
	//! the codec is not registered
	DUCKDB_API shared_ptr<FileCompressionCodec> Find(const FileCompressionType &compression, const string &path) const;

private:
	mutable mutex lock;
	vector<shared_ptr<FileCompressionCodec>> codecs;
};

} // namespace duckdb
