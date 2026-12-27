//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_compression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "parquet_types.h"

namespace duckdb {
class ExtensionLoader;

//! Registers the codecs of Parquet pages that core does not have (snappy, lz4_raw, lz4_hadoop and brotli) in the
//! compression schema
void RegisterParquetCompressionFunctions(ExtensionLoader &loader);

//! Decompresses Parquet pages through the compression functions of their codec. Not thread-safe: every scan thread
//! has its own
class ParquetPageDecompressor {
public:
	explicit ParquetPageDecompressor(ClientContext &context);
	~ParquetPageDecompressor();

	//! Decompress a page into exactly dst_size bytes
	void Decompress(duckdb_parquet::CompressionCodec::type codec, const_data_ptr_t src, idx_t src_size, data_ptr_t dst,
	                idx_t dst_size, const string &file_name);

private:
	BlockDecompressionExecutor &GetExecutor(const string &codec, const string &file_name);

private:
	ClientContext &context;
	unordered_map<string, unique_ptr<BlockDecompressionExecutor>> executors;
};

//! Compresses Parquet pages through the compress function of a codec. Not thread-safe
class ParquetPageCompressor {
public:
	ParquetPageCompressor(ClientContext &context, duckdb_parquet::CompressionCodec::type codec,
	                      int64_t compression_level);
	~ParquetPageCompressor();

	//! Compress a page, the result is valid until the next call or Release
	string_t Compress(const_data_ptr_t data, idx_t size);
	//! Free the memory of the last result
	void Release();

private:
	unique_ptr<BlockCompressionExecutor> executor;
};

} // namespace duckdb
