//===----------------------------------------------------------------------===//
//                         DuckDB
//
// zstd_codec.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {
class ExtensionLoader;

//! Registers the zstd functions of the compression schema: zstd_decompress, zstd_frames and zstd_compress
void RegisterZstdFileCompression(ExtensionLoader &loader);

} // namespace duckdb
