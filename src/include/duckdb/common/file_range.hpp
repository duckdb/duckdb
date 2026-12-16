//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/file_range.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/typedefs.hpp"

namespace duckdb {

//! A byte range in a file, represented by its offset and length.
struct FileRange {
	FileRange(idx_t offset_p, idx_t length_p) : offset(offset_p), length(length_p) {
	}

	bool Contains(const FileRange &other) const {
		return other.offset >= offset && other.offset - offset <= length &&
		       other.length <= length - (other.offset - offset);
	}

	bool operator==(const FileRange &other) const {
		return offset == other.offset && length == other.length;
	}

	idx_t offset;
	idx_t length;
};

} // namespace duckdb
