//===----------------------------------------------------------------------===//
//                         DuckDB
//
// decoder/alp_decoder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/typedefs.hpp"

namespace duckdb {
class ColumnReader;
class Vector;

class AlpDecoder {
public:
	explicit AlpDecoder(ColumnReader &reader);

	void InitializePage(idx_t page_value_count);
	void Read(const uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset);
	void Skip(const uint8_t *defines, idx_t skip_count);

private:
	[[noreturn]] void CorruptPage(const char *reason) const;
	void CheckValueCount(idx_t value_count, idx_t row_count) const;

	template <class T>
	void ReadValues(const uint8_t *defines, idx_t read_count, Vector &result, idx_t result_offset);
	template <class T>
	void DecodeVector(idx_t vector_start);

	ColumnReader &reader;
	//! Offsets into the current page remain valid if the page buffer moves.
	idx_t offsets_start = 0;
	idx_t offsets_size = 0;
	idx_t payload_size = 0;
	idx_t vector_size = 0;
	idx_t num_values = 0;
	idx_t value_offset = 0;
	idx_t decoded_start = 0;
	idx_t decoded_end = 0;
};

} // namespace duckdb
