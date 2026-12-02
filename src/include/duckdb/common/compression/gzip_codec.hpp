//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/compression/gzip_codec.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/compression/compression_codec.hpp"

namespace duckdb {

//! Reads gzip streams of one or more members. The members of BGZF files (as written by bgzip) store their sizes, so
//! their frames are found without decompressing
class GZipCodec : public FileCompressionCodec {
public:
	GZipCodec();

	unique_ptr<StreamDecoder> CreateDecoder(const string &path) const override;
	unique_ptr<StreamFrameScanner> CreateFrameScanner() const override;
};

} // namespace duckdb
