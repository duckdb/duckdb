//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/default_index_build.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/index/index_type.hpp"

namespace duckdb {

//! The index build of an index type that only creates instances: one empty instance that every scanned chunk is
//! inserted into
struct DefaultIndexBuild {
	//! Whether the index type has every build callback of its own
	static bool HasBuildCallbacks(const IndexType &index_type);
	//! Sets the default build callbacks on the index type and returns their bind data
	static unique_ptr<IndexBuildBindData> Bind(IndexType &index_type);
};

} // namespace duckdb
