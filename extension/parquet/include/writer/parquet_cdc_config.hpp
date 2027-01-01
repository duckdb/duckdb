//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc_config.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class Value;

//! Everything the content_defined_chunking COPY option means: whether a file cuts its data pages at
//! content-defined boundaries, and if so the smallest and largest page that can produce, in
//! uncompressed value bytes, plus the normalisation level. Owned here so that the option is parsed,
//! validated and carried as one value - the writers only ever see a ParquetCdcConfig. The defaults,
//! the mask arithmetic and the validation live in the .cpp; this header only carries the contract.
struct ParquetCdcConfig {
	bool enabled = false;
	//! The smallest page such a boundary will produce. Together with the maximum it fixes the average
	//! page, which comes out (min + max) / 2 long - Arrow's semantics.
	idx_t min_chunk_size = 0;
	//! The largest page such a boundary will produce
	idx_t max_chunk_size = 0;
	//! Bits taken off the boundary mask on top of what the two sizes imply; 0 is Arrow's default
	int32_t norm_level = 0;

	//! A disabled configuration carrying Arrow's default sizes - what not asking for chunking means
	ParquetCdcConfig();

	//! Parses the COPY option value: false/true takes or declines the defaults, a STRUCT of optional
	//! fields picks sizes - {min_chunk_size: '64KB'} keeps the default maximum. Throws BinderException
	//! for anything else, and validates that the sizes imply a usable boundary mask. Sizes beyond
	//! 'max_page_size' - the writer's absolute page limit - are refused.
	static ParquetCdcConfig Parse(const Value &value, idx_t max_page_size);

	bool operator==(const ParquetCdcConfig &other) const {
		return enabled == other.enabled && min_chunk_size == other.min_chunk_size &&
		       max_chunk_size == other.max_chunk_size && norm_level == other.norm_level;
	}

	//! Arrow's CalculateMask: aim the predicate at ((min + max) / 2 - min) / 8 bytes, then keep that many
	//! low bits off the mask. With the defaults this leaves the top 15 bits of 64, i.e. a hit every 32768
	//! hashed bytes per table. Throws if the numbers cannot be turned into a usable mask; Arrow throws the
	//! same way.
	static uint64_t CalculateMask(idx_t min_chunk_size, idx_t max_chunk_size, int32_t norm_level);

	void Serialize(Serializer &serializer) const;
	static ParquetCdcConfig Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
