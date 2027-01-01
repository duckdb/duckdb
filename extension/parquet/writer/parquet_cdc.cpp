//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc.cpp
//
//
//===----------------------------------------------------------------------===//

#include "writer/parquet_cdc.hpp"

#include "column_writer.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

//! The types that get content-defined boundaries, and the bytes they are hashed as, are Arrow's, so
//! that a column cut here and the same column cut by an Arrow writer land between the same values.
bool ParquetCdc::SupportedType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		return true;
	default:
		return false;
	}
}

//! The bytes of one valid fixed-width value, in the machine's byte order - which is what an Arrow
//! writer hashes too, so parity assumes both run on the same endianness, as Arrow's own does.
//! Cuts come out relative to 'row_offset', the column's first row of this chunk in the row group.
template <typename T>
static void RollCdcFixedWidthValues(ParquetContentDefinedChunker &chunker, Vector &input, idx_t count,
                                    uint16_t max_define, idx_t row_offset, vector<idx_t> &cuts) {
	auto values = input.Values<T>();
	const bool feed_levels = max_define > 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = values[i];
		const bool is_valid = entry.IsValid();
		if (feed_levels) {
			chunker.RollLevel(is_valid ? max_define : static_cast<uint16_t>(max_define - 1));
		}
		if (is_valid) {
			chunker.RollFixedWidth(entry.GetValue());
		}
		if (chunker.NeedNewChunk()) {
			cuts.push_back(row_offset + i);
		}
	}
}

//! The bytes of one valid string or blob, with no length prefix
static void RollCdcStringValues(ParquetContentDefinedChunker &chunker, Vector &input, idx_t count, uint16_t max_define,
                                idx_t row_offset, vector<idx_t> &cuts) {
	auto values = input.Values<string_t>();
	const bool feed_levels = max_define > 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = values[i];
		const bool is_valid = entry.IsValid();
		if (feed_levels) {
			chunker.RollLevel(is_valid ? max_define : static_cast<uint16_t>(max_define - 1));
		}
		if (is_valid) {
			auto &value = entry.GetValue();
			chunker.RollBytes(const_data_ptr_cast(value.GetData()), value.GetSize());
		}
		if (chunker.NeedNewChunk()) {
			cuts.push_back(row_offset + i);
		}
	}
}

const ParquetCdcBoundaries::ColumnCuts *ParquetCdcBoundaries::FindColumn(idx_t column_index) const {
	for (auto &column : columns) {
		if (column.column_index == column_index) {
			return &column;
		}
	}
	return nullptr;
}

//! Rolls one column's chunker over one chunk of its values. A nullable column's definition levels are
//! part of what the chunker sees, exactly as they are in Arrow - which means a null moves the hash,
//! so null density shifts boundaries - and a non-nullable column has no levels to feed, in Arrow either.
static void RollCdcValues(ParquetContentDefinedChunker &chunker, Vector &input, idx_t count, uint16_t max_define,
                          idx_t row_offset, vector<idx_t> &cuts) {
	D_ASSERT(ParquetCdc::SupportedType(input.GetType()));
	switch (input.GetType().id()) {
	case LogicalTypeId::BOOLEAN:
		RollCdcFixedWidthValues<bool>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::TINYINT:
		RollCdcFixedWidthValues<int8_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::SMALLINT:
		RollCdcFixedWidthValues<int16_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::INTEGER:
		RollCdcFixedWidthValues<int32_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::BIGINT:
		RollCdcFixedWidthValues<int64_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::UTINYINT:
		RollCdcFixedWidthValues<uint8_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::USMALLINT:
		RollCdcFixedWidthValues<uint16_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::UINTEGER:
		RollCdcFixedWidthValues<uint32_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::UBIGINT:
		RollCdcFixedWidthValues<uint64_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::FLOAT:
		RollCdcFixedWidthValues<float>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::DOUBLE:
		RollCdcFixedWidthValues<double>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::DATE:
		RollCdcFixedWidthValues<int32_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		RollCdcFixedWidthValues<int64_t>(chunker, input, count, max_define, row_offset, cuts);
		break;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		RollCdcStringValues(chunker, input, count, max_define, row_offset, cuts);
		break;
	default:
		throw InternalException("Content-defined chunking called for unsupported type %s", input.GetType().ToString());
	}
}

ParquetCdc::ParquetCdc(const ParquetCdcConfig &config_p, const vector<unique_ptr<ColumnWriter>> &column_writers) {
	if (!config_p.enabled) {
		return;
	}
	const auto mask =
	    ParquetCdcConfig::CalculateMask(config_p.min_chunk_size, config_p.max_chunk_size, config_p.norm_level);
	for (idx_t i = 0; i < column_writers.size(); i++) {
		auto &column_writer = *column_writers[i];
		if (!SupportedType(column_writer.Type())) {
			continue;
		}
		chunkers.emplace_back(i, static_cast<uint16_t>(column_writer.MaxDefine()), mask, config_p.min_chunk_size,
		                      config_p.max_chunk_size);
	}
}

unique_ptr<ParquetCdcBoundaries> ParquetCdc::Scan(ColumnDataCollection &buffer, ClientContext &context) {
	auto result = make_uniq<ParquetCdcBoundaries>();
	if (chunkers.empty()) {
		return result;
	}
	// only the columns whose pages are cut by content are projected, in file order. The cuts are
	// row-group-relative, so their positions do not depend on how the collection is chunked.
	vector<column_t> cut_column_ids;
	for (auto &chunker : chunkers) {
		ParquetCdcBoundaries::ColumnCuts cuts;
		cuts.column_index = chunker.column_index;
		result->columns.push_back(std::move(cuts));
		cut_column_ids.push_back(chunker.column_index);
	}
	idx_t row_offset = 0;
	for (auto &chunk : buffer.Chunks(cut_column_ids)) {
		context.InterruptCheck();
		for (idx_t i = 0; i < chunkers.size(); i++) {
			auto &cuts = result->columns[i].cut_positions;
			RollCdcValues(chunkers[i].chunker, chunk.data[i], chunk.size(), chunkers[i].max_define, row_offset, cuts);
		}
		row_offset += chunk.size();
	}
	return result;
}

unique_ptr<PageCutCursor> ParquetCdc::CutCursorForColumn(const ParquetCdcBoundaries *boundaries, idx_t column_index) {
	if (!boundaries) {
		// the row group was not prepared from cuts at all - it cuts its pages by size alone
		return nullptr;
	}
	auto *cuts = boundaries->FindColumn(column_index);
	if (!cuts) {
		// not one of the columns whose pages are cut by content
		return nullptr;
	}
	return make_uniq<PageCutCursor>(cuts->cut_positions);
}

} // namespace duckdb
