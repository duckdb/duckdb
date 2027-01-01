//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc_chunker.cpp
//
//
//===----------------------------------------------------------------------===//

#include "writer/parquet_cdc_chunker.hpp"

namespace duckdb {

void ParquetContentDefinedChunker::RollBytes(const_data_ptr_t data, idx_t len) {
	chunk_size += len;
	if (chunk_size < min_chunk_size) {
		return;
	}
	auto ptr = data;
	for (idx_t i = 0; i < len; i++) {
		rolling_hash = (rolling_hash << 1) + PARQUET_CDC_GEAR_TABLES[nth_run][ptr[i]];
		has_matched = has_matched || ((rolling_hash & rolling_hash_mask) == 0);
	}
}

bool ParquetContentDefinedChunker::NeedNewChunk() {
	if (has_matched) {
		has_matched = false;
		nth_run++;
		if (nth_run >= PARQUET_CDC_NUM_GEAR_TABLES) {
			nth_run = 0;
			chunk_size = 0;
			return true;
		}
	}
	if (chunk_size >= max_chunk_size) {
		chunk_size = 0;
		return true;
	}
	return false;
}

} // namespace duckdb
