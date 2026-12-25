//===----------------------------------------------------------------------===//
//                         DuckDB
//
// writer/parquet_cdc.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/vector.hpp"
#include "writer/parquet_cdc_chunker.hpp"
#include "writer/parquet_cdc_config.hpp"

namespace duckdb {

class ClientContext;
class ColumnDataCollection;
class ColumnWriter;
class PageCutCursor;

//! Content-defined page boundaries for one row group: the row-group-relative value indices opening a new page,
//! per CDC-cut top-level column. ParquetCdc produces them; page preparation only reads them.
struct ParquetCdcBoundaries {
	struct ColumnCuts {
		idx_t column_index = 0;
		vector<idx_t> cut_positions;
	};

	const ColumnCuts *FindColumn(idx_t column_index) const;

	vector<ColumnCuts> columns;
};

//! The content-defined chunking of one parquet file: which top-level columns get their pages cut by
//! content, the chunkers that decide where - one per column, whose state carries over from row group
//! to row group as Arrow's do - and the cuts of a row group once its values have been rolled through
//! them. Owned by the ParquetWriter of the file; the writers themselves only see the answer, handed
//! to them as ParquetCdcBoundaries and consumed through a PageCutCursor while a row group is being prepared.
class ParquetCdc {
public:
	//! The types whose bytes DuckDB and an Arrow writer are guaranteed to agree on, which is what makes
	//! boundaries comparable across clients: the fixed width integers, floats, dates and timestamps of
	//! the same unit, and the bytes of strings and blobs with no length prefix.
	//!
	//! Everything else is left out because its canonical bytes are DuckDB's own, and cutting at content
	//! with bytes no one else hashes would produce boundaries that look comparable and are not: DECIMAL
	//! (Arrow's chunker reads decimal128 arrays, sixteen bytes, where DuckDB stores a DECIMAL(9,2) in
	//! four), ENUM (the dictionary codes, whose numbering is DuckDB's), HUGEINT, UUID (Arrow's is a
	//! sixteen byte fixed size binary), INTERVAL and BIT (no Arrow equivalent), TIME (Arrow's is 32 or
	//! 64 bits depending on unit while DuckDB's is always 64), and everything nested, which Arrow cuts
	//! at repetition level boundaries rather than per value and which is not handled here at all.
	static bool SupportedType(const LogicalType &type);

	//! Builds the CDC component of one file from its configuration and its top-level column writers:
	//! which columns get their pages cut by content, and one chunker per such column
	ParquetCdc(const ParquetCdcConfig &config, const vector<unique_ptr<ColumnWriter>> &column_writers);

	//! Whether any column of the file gets its pages cut by content: files whose columns are all
	//! ineligible keep their ordinary fast path entirely
	bool HasCutColumns() const {
		return !chunkers.empty();
	}

	//! Rolls the chunkers over a row group in file order, writing nothing. COPY guarantees that order;
	//! see PhysicalBatchCopyToFile.
	unique_ptr<ParquetCdcBoundaries> Scan(ColumnDataCollection &buffer, ClientContext &context);

	//! The cursor over this column's cuts, scoped to the preparation of one row group; null when the
	//! column's pages are not cut by content
	static unique_ptr<PageCutCursor> CutCursorForColumn(const ParquetCdcBoundaries *boundaries, idx_t column_index);

private:
	//! One cut column of the file: where it sits in the schema, how deep its definition levels go,
	//! and the chunker whose state carries across the row groups
	struct ColumnChunker {
		ColumnChunker(idx_t column_index_p, uint16_t max_define_p, uint64_t mask, idx_t min_chunk_size,
		              idx_t max_chunk_size)
		    : column_index(column_index_p), max_define(max_define_p), chunker(mask, min_chunk_size, max_chunk_size) {
		}

		idx_t column_index;
		uint16_t max_define;
		ParquetContentDefinedChunker chunker;
	};

	vector<ColumnChunker> chunkers;
};

} // namespace duckdb
