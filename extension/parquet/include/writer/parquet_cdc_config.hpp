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
#include "writer/parquet_cdc_gear_tables.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class Value;

//! Default for the minimum page size, matching Arrow's parquet::WriterProperties defaults
static constexpr idx_t PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE = 256ULL * 1024ULL;
//! Default for the maximum page size, matching Arrow's defaults
static constexpr idx_t PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE = 1024ULL * 1024ULL;
//! Default normalisation level, matching Arrow's default. Raising it makes boundaries rarer and
//! pages more uniform; Arrow recommends leaving it alone on spinning disk, raising it to 1-3 on
//! systems that read many files concurrently.
static constexpr int32_t PARQUET_CDC_DEFAULT_NORM_LEVEL = 0;

//! Everything the content_defined_chunking COPY option means: whether a file cuts its data pages at
//! content-defined boundaries, and if so the smallest and largest page that can produce, in
//! uncompressed value bytes, plus the normalisation level. Owned here so that the option is parsed,
//! validated and carried as one value - the writers only ever see a ParquetCdcConfig.
struct ParquetCdcConfig {
	bool enabled = false;
	//! The smallest page such a boundary will produce. Together with the maximum it fixes the average
	//! page, which comes out (min + max) / 2 long - Arrow's semantics.
	idx_t min_chunk_size = PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE;
	//! The largest page such a boundary will produce
	idx_t max_chunk_size = PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE;
	//! Bits taken off the boundary mask on top of what the two sizes imply; 0 is Arrow's default
	int32_t norm_level = PARQUET_CDC_DEFAULT_NORM_LEVEL;

	//! Parses the COPY option value: false/true takes or declines the defaults, a STRUCT of optional
	//! fields picks sizes - {min_chunk_size: '64KB'} keeps the default maximum. Throws BinderException
	//! for anything else, and validates that the sizes imply a usable boundary mask. Sizes beyond
	//! 'max_page_size' - the writer's absolute page limit - are refused.
	static ParquetCdcConfig Parse(const Value &value, idx_t max_page_size);

	bool operator==(const ParquetCdcConfig &other) const {
		return enabled == other.enabled && min_chunk_size == other.min_chunk_size &&
		       max_chunk_size == other.max_chunk_size && norm_level == other.norm_level;
	}

	//! floor(log2(value)), and 0 for value 0 - which is what Arrow's bit_width(target) - 1 comes out to.
	static constexpr idx_t FloorLog2(idx_t value) {
		idx_t bits = 0;
		while (value > 1) {
			value >>= 1;
			bits++;
		}
		return bits;
	}

	//! The arithmetic behind CalculateMask, constexpr so it can be asserted against Arrow's numbers. Assumes
	//! max_chunk_size > min_chunk_size, which CalculateMask checks before calling.
	static constexpr int64_t MaskBitsFor(idx_t min_chunk_size, idx_t max_chunk_size, int32_t norm_level) {
		idx_t avg_chunk_size = (min_chunk_size + max_chunk_size) / 2;
		idx_t target_chunk_size = (avg_chunk_size - min_chunk_size) / PARQUET_CDC_NUM_GEAR_TABLES;
		return static_cast<int64_t>(FloorLog2(target_chunk_size)) - norm_level;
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
