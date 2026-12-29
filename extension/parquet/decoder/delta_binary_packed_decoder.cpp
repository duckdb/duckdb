#include "decoder/delta_binary_packed_decoder.hpp"

#include <stdexcept>

#include "column_reader.hpp"
#include "parquet_reader.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "parquet_column_schema.hpp"
#include "parquet_types.h"
#include "resizable_buffer.hpp"

namespace duckdb {
class Vector;

static idx_t GetDeltaBinaryPackedValueSize(duckdb_parquet::Type::type parquet_type) {
	switch (parquet_type) {
	case duckdb_parquet::Type::INT32:
		return sizeof(int32_t);
	case duckdb_parquet::Type::INT64:
		return sizeof(int64_t);
	default:
		throw std::runtime_error("DELTA_BINARY_PACKED should only be INT32 or INT64");
	}
}

static void DecodeDeltaBinaryPackedBatch(DbpDecoder &decoder, duckdb_parquet::Type::type parquet_type,
                                         data_ptr_t target, idx_t count) {
	if (parquet_type == duckdb_parquet::Type::INT32) {
		decoder.GetBatch<int32_t>(target, count);
	} else {
		D_ASSERT(parquet_type == duckdb_parquet::Type::INT64);
		decoder.GetBatch<int64_t>(target, count);
	}
}

DeltaBinaryPackedDecoder::DeltaBinaryPackedDecoder(ColumnReader &reader)
    : reader(reader), decoded_data_buffer(reader.encoding_buffers[0]) {
}

void DeltaBinaryPackedDecoder::InitializePage() {
	auto &block = reader.block;
	block_offset = block->GetOffset();
	idx_t dbp_len;
	auto loc = block->ConsumeRemaining(dbp_len);
	dbp_decoder = make_uniq<DbpDecoder>(loc, dbp_len);
}

void DeltaBinaryPackedDecoder::Rebase() {
	ColumnReader::RebaseDecoder(dbp_decoder, *reader.block, block_offset);
}

void DeltaBinaryPackedDecoder::Read(uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset) {
	const auto parquet_type = reader.Schema().parquet_type;
	const auto value_size = GetDeltaBinaryPackedValueSize(parquet_type);
	const auto valid_count = reader.GetValidCount(defines, read_count, result_offset);

	if (valid_count == read_count && reader.SupportsDirectPlainDecode()) {
		if (read_count == 0) {
			return;
		}
		D_ASSERT(GetTypeIdSize(result.GetType().InternalType()) == value_size);
		auto target = FlatVector::GetDataMutable(result) + result_offset * value_size;
		DecodeDeltaBinaryPackedBatch(*dbp_decoder, parquet_type, target, read_count);
		return;
	}

	decoded_data_buffer.Resize(reader.GetAllocator(), value_size * valid_count);
	DecodeDeltaBinaryPackedBatch(*dbp_decoder, parquet_type, decoded_data_buffer.GetCurrentLoc(), valid_count);
	// Plain() will put NULLs in the right place
	reader.Plain(decoded_data_buffer, defines, read_count, result_offset, result);
}

void DeltaBinaryPackedDecoder::Skip(uint8_t *defines, idx_t skip_count) {
	idx_t valid_count = reader.GetValidCount(defines, skip_count);
	switch (reader.Schema().parquet_type) {
	case duckdb_parquet::Type::INT32:
		dbp_decoder->Skip<int32_t>(valid_count);
		break;
	case duckdb_parquet::Type::INT64:
		dbp_decoder->Skip<int64_t>(valid_count);
		break;

	default:
		throw std::runtime_error("DELTA_BINARY_PACKED should only be INT32 or INT64");
	}
}

} // namespace duckdb
