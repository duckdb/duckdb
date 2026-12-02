//===----------------------------------------------------------------------===//
//                         DuckDB
//
// zstd_codec.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/compression/compression_codec.hpp"

namespace duckdb {

//! Reads zstd streams of one or more frames. Frames that store their content size are decoded in parallel
class ZstdCodec : public FileCompressionCodec {
public:
	ZstdCodec();

	unique_ptr<StreamDecoder> CreateDecoder(const string &path) const override;
	unique_ptr<StreamFrameScanner> CreateFrameScanner() const override;
};

} // namespace duckdb
