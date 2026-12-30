//===----------------------------------------------------------------------===//
//                         DuckDB
//
// reader/null_column_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "column_reader.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/vector/constant_vector.hpp"

namespace duckdb {

class NullColumnReader : public ColumnReader {
public:
	static constexpr const PhysicalType TYPE = PhysicalType::INVALID;

public:
	NullColumnReader(const ParquetReader &reader, const ParquetColumnSchema &schema) : ColumnReader(reader, schema) {};

	shared_ptr<ResizeableBuffer> dict;

public:
	void Plain(ByteBuffer &plain_data, uint8_t *defines, uint64_t num_values, idx_t result_offset,
	           Vector &result) override {
		(void)defines;
		(void)plain_data;

		auto &result_mask = FlatVector::ValidityMutable(result);
		for (idx_t row_idx = 0; row_idx < num_values; row_idx++) {
			result_mask.SetInvalid(row_idx + result_offset);
		}
	}
};

//! Reads a column that the file does not contain: every value is NULL and no column chunk is read
class OmittedColumnReader : public ColumnReader {
public:
	static constexpr const PhysicalType TYPE = PhysicalType::INVALID;

public:
	OmittedColumnReader(const ParquetReader &reader, const ParquetColumnSchema &schema) : ColumnReader(reader, schema) {
	}

public:
	//! The levels in 'input' are left untouched: they come from the sibling columns
	idx_t Read(ColumnReaderInput &input, Vector &result) override {
		ConstantVector::SetNull(result, count_t(input.num_values));
		return input.num_values;
	}
	void InitializeRead(idx_t row_group_index, idx_t row_group_num_rows, const duckdb_parquet::ColumnChunkList &columns,
	                    duckdb_apache::thrift::protocol::TProtocol &protocol,
	                    ParquetPageDecompressor &decompressor) override {
	}
	void Skip(idx_t num_values) override {
	}
	idx_t GroupRowsAvailable() override {
		return NumericLimits<idx_t>::Maximum();
	}
	void GatherColumnChunks(unordered_set<idx_t> &column_chunks) override {
	}
	idx_t FileOffset() const override {
		return 0;
	}
	void RegisterPrefetch(ThriftFileTransport &transport, bool allow_merge) override {
	}
	void InitializePageIndex(const ParquetRowGroupPageIndex &page_index) override {
	}
};

} // namespace duckdb
