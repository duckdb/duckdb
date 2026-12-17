//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc_config.cpp
//
//
//===----------------------------------------------------------------------===//

#include "writer/parquet_cdc_config.hpp"

#include "duckdb/main/config.hpp"
#include "writer/parquet_cdc_gear_tables.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

//! Default for the minimum page size, matching Arrow's parquet::WriterProperties defaults
static constexpr idx_t PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE = 256ULL * 1024ULL;
//! Default for the maximum page size, matching Arrow's defaults
static constexpr idx_t PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE = 1024ULL * 1024ULL;
//! Default normalisation level, matching Arrow's default. Raising it takes bits off the boundary mask, which
//! makes boundaries more frequent and pages more even; Arrow recommends leaving it alone on spinning disk,
//! raising it to 1-3 on systems that read many files concurrently.
static constexpr int32_t PARQUET_CDC_DEFAULT_NORM_LEVEL = 0;

//! floor(log2(value)), and 0 for value 0 - which is what Arrow's bit_width(target) - 1 comes out to.
static constexpr idx_t ParquetCdcFloorLog2(idx_t value) {
	idx_t bits = 0;
	while (value > 1) {
		value >>= 1;
		bits++;
	}
	return bits;
}

//! The arithmetic behind CalculateMask, constexpr so it can be asserted against Arrow's numbers. Assumes
//! max_chunk_size > min_chunk_size, which CalculateMask checks before calling.
static constexpr int64_t ParquetCdcMaskBitsFor(idx_t min_chunk_size, idx_t max_chunk_size, int32_t norm_level) {
	idx_t avg_chunk_size = (min_chunk_size + max_chunk_size) / 2;
	idx_t target_chunk_size = (avg_chunk_size - min_chunk_size) / PARQUET_CDC_NUM_GEAR_TABLES;
	return static_cast<int64_t>(ParquetCdcFloorLog2(target_chunk_size)) - norm_level;
}

//! Arrow's own unit test pins the mask implied by its default sizes to the top 15 bits of the 64 bit hash. A
//! port that does not reproduce that number is not running the same algorithm, so this is the cheapest piece of
//! cross-implementation conformance there is.
static_assert(ParquetCdcMaskBitsFor(PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE, PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE,
                                    PARQUET_CDC_DEFAULT_NORM_LEVEL) == 15,
              "Arrow's default chunk sizes must imply a 15 bit mask");

ParquetCdcConfig::ParquetCdcConfig()
    : min_chunk_size(PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE), max_chunk_size(PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE),
      norm_level(PARQUET_CDC_DEFAULT_NORM_LEVEL) {
}

uint64_t ParquetCdcConfig::CalculateMask(idx_t min_chunk_size, idx_t max_chunk_size, int32_t norm_level) {
	if (max_chunk_size <= min_chunk_size) {
		throw BinderException("content_defined_chunking: max_chunk_size (%llu) must be greater than "
		                      "min_chunk_size (%llu)",
		                      max_chunk_size, min_chunk_size);
	}
	int64_t effective_bits = ParquetCdcMaskBitsFor(min_chunk_size, max_chunk_size, norm_level);
	if (effective_bits < 1 || effective_bits > 63) {
		throw BinderException("content_defined_chunking: the number of bits in the CDC mask must be between 1 and "
		                      "63, got %d - adjust min_chunk_size, max_chunk_size or norm_level",
		                      effective_bits);
	}
	return ~uint64_t(0) << (64 - uint64_t(effective_bits));
}

//! Parse a size given for the content_defined_chunking option: a plain number of bytes, or a size string like
//! '256KiB'. Sizes count uncompressed value bytes, before any encoding. A zero minimum means "no minimum", which
//! Arrow allows; a zero maximum would mean nothing sensible, so it is refused. Sizes go through DuckDB's memory
//! parser, where 'MB' is 10^6 and 'MiB' is 2^20 while Arrow takes plain byte counts - a page meant to line up with
//! another writer's should therefore be given a bare byte count, since that difference moves every boundary after
//! the page that fills to the ceiling.
static idx_t ParseParquetCdcChunkSize(const Value &value, const string &field_name, bool allow_zero,
                                      idx_t max_page_size) {
	if (value.IsNull()) {
		throw BinderException("content_defined_chunking: '%s' cannot be NULL", field_name);
	}
	uint64_t size;
	if (value.type().id() == LogicalTypeId::VARCHAR) {
		string text = StringValue::Get(value);
		StringUtil::Trim(text);
		if (!text.empty() && text.find_first_not_of("0123456789") == string::npos) {
			// a bare number is a plain byte count, which is what the other parquet writers take. DuckDB's
			// memory parser wants a unit and rejects those, so they are handled here rather than by it
			try {
				size = std::stoull(text);
			} catch (const std::invalid_argument &) {
				throw BinderException("content_defined_chunking: '%s' is out of range for '%s'", text, field_name);
			} catch (const std::out_of_range &) {
				throw BinderException("content_defined_chunking: '%s' is out of range for '%s'", text, field_name);
			}
		} else {
			// an unset result means "no limit" - '-1', 'none', 'null' - which is not a page size here. Both the
			// throw and the unset result are handled here: the latter would trip GetIndex's assertion in a
			// CRASH_ON_ASSERT build, the former would surface the parser's own message
			optional_idx limit;
			try {
				limit = DBConfig::ParseMemoryLimit(text);
			} catch (std::exception &) {
				throw BinderException("content_defined_chunking: '%s' is not a size for '%s' - use a number of "
				                      "bytes or a size like '256KiB', where KB is 10^3 and KiB is 2^10",
				                      text, field_name);
			}
			if (!limit.IsValid()) {
				throw BinderException("content_defined_chunking: '%s' is not a size for '%s' - use a number of "
				                      "bytes or a size like '256KiB', where KB is 10^3 and KiB is 2^10",
				                      text, field_name);
			}
			size = limit.GetIndex();
		}
	} else {
		try {
			size = value.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
		} catch (std::exception &) {
			throw BinderException("content_defined_chunking: '%s' is not a size for '%s' - use a number of bytes "
			                      "or a size like '256KiB'",
			                      value.ToString(), field_name);
		}
	}
	if (size == 0 && !allow_zero) {
		throw BinderException("content_defined_chunking: '%s' must be at least 1 byte", field_name);
	}
	if (size > max_page_size) {
		// no page can be bigger than the writer's absolute page limit, so a larger minimum could only ever be
		// ignored
		throw BinderException("content_defined_chunking: '%s' cannot exceed %llu bytes", field_name, max_page_size);
	}
	return size;
}

ParquetCdcConfig ParquetCdcConfig::Parse(const Value &value, idx_t max_page_size) {
	ParquetCdcConfig result;
	if (value.IsNull()) {
		throw BinderException("content_defined_chunking cannot be NULL");
	}
	if (value.type().id() == LogicalTypeId::STRUCT) {
		// fields are optional; whether the sizes make a usable mask is checked below
		auto &children = StructValue::GetChildren(value);
		optional_idx min_chunk_size, max_chunk_size;
		int32_t norm_level = PARQUET_CDC_DEFAULT_NORM_LEVEL;
		for (idx_t i = 0; i < children.size(); i++) {
			const auto &name = StructType::GetChildName(value.type(), i);
			if (name == "min_chunk_size") {
				min_chunk_size = ParseParquetCdcChunkSize(children[i], name.GetIdentifierName(), true, max_page_size);
			} else if (name == "max_chunk_size") {
				max_chunk_size = ParseParquetCdcChunkSize(children[i], name.GetIdentifierName(), false, max_page_size);
			} else if (name == "norm_level") {
				if (children[i].IsNull()) {
					throw BinderException("content_defined_chunking: 'norm_level' cannot be NULL");
				}
				try {
					norm_level = children[i].DefaultCastAs(LogicalType::INTEGER).GetValue<int32_t>();
				} catch (std::exception &ex) {
					// ex.what() carries the serialized JSON form; the raw message is what the option user should see
					throw BinderException("content_defined_chunking: invalid 'norm_level': %s",
					                      ErrorData(ex).RawMessage());
				}
			} else {
				throw BinderException("content_defined_chunking: unknown field '%s', the fields are "
				                      "'min_chunk_size', 'max_chunk_size' and 'norm_level'",
				                      name.GetIdentifierName());
			}
		}
		result.min_chunk_size =
		    min_chunk_size.IsValid() ? min_chunk_size.GetIndex() : PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE;
		// a minimum without a maximum keeps the default maximum even when that leaves no room for it,
		// because raising the ceiling the user did not ask about is a worse answer than telling them
		result.max_chunk_size =
		    max_chunk_size.IsValid() ? max_chunk_size.GetIndex() : PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE;
		result.norm_level = norm_level;
		// whether the sizes make a usable mask is part of parsing: an option that cannot cut is refused here
		CalculateMask(result.min_chunk_size, result.max_chunk_size, result.norm_level);
		result.enabled = true;
	} else {
		// a plain boolean: true takes the defaults, false leaves the configuration exactly as not asking
		// for chunking at all, sizes included
		result.enabled = BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
	}
	return result;
}

void ParquetCdcConfig::Serialize(Serializer &serializer) const {
	serializer.WritePropertyWithDefault<bool>(100, "enabled", enabled, false);
	serializer.WritePropertyWithDefault<idx_t>(101, "min_chunk_size", min_chunk_size,
	                                           PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE);
	serializer.WritePropertyWithDefault<idx_t>(102, "max_chunk_size", max_chunk_size,
	                                           PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE);
	serializer.WritePropertyWithDefault<int32_t>(103, "norm_level", norm_level, PARQUET_CDC_DEFAULT_NORM_LEVEL);
}

ParquetCdcConfig ParquetCdcConfig::Deserialize(Deserializer &deserializer) {
	ParquetCdcConfig result;
	deserializer.ReadPropertyWithExplicitDefault<bool>(100, "enabled", result.enabled, false);
	deserializer.ReadPropertyWithExplicitDefault<idx_t>(101, "min_chunk_size", result.min_chunk_size,
	                                                    PARQUET_CDC_DEFAULT_MIN_CHUNK_SIZE);
	deserializer.ReadPropertyWithExplicitDefault<idx_t>(102, "max_chunk_size", result.max_chunk_size,
	                                                    PARQUET_CDC_DEFAULT_MAX_CHUNK_SIZE);
	deserializer.ReadPropertyWithExplicitDefault<int32_t>(103, "norm_level", result.norm_level,
	                                                      PARQUET_CDC_DEFAULT_NORM_LEVEL);
	if (result.enabled) {
		// the same validation parsing applies: a configuration that cannot cut is not usable
		CalculateMask(result.min_chunk_size, result.max_chunk_size, result.norm_level);
	}
	return result;
}

} // namespace duckdb
