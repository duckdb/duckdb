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
class ColumnWriterState;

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
bool ParquetCdcSupportedType(const LogicalType &type);

//! Content-defined page boundaries for one row group: the row-group-relative value indices opening a new page,
//! per CDC-cut top-level column. ParquetCdc produces them; page preparation only reads them.
struct ParquetCdcBoundaries {
	struct ColumnCuts {
		idx_t column_index = 0;
		vector<idx_t> cut_positions;
	};

	const ColumnCuts *FindColumn(idx_t column_index) const {
		for (auto &column : columns) {
			if (column.column_index == column_index) {
				return &column;
			}
		}
		return nullptr;
	}

	vector<ColumnCuts> columns;
};

//! One column's view of the cuts it is preparing a row group from, scoped to that preparation: the
//! cut positions are borrowed from the row group's ParquetCdcBoundaries, which outlive the write
//! states they are bound to. Prepare walks the column's rows in order, so the cursor hands out the
//! cuts in order and checks that the rows it is asked about line up with them.
class ParquetCdcCutCursor {
public:
	ParquetCdcCutCursor() = default;
	explicit ParquetCdcCutCursor(const vector<idx_t> &cut_positions_p) : cuts(&cut_positions_p) {
	}

	bool Active() const {
		return cuts != nullptr;
	}

	idx_t RowsSeen() const {
		return rows_seen;
	}

	//! Whether the value at 'row' opens a new page, consuming the cut when it does. A cut behind the
	//! row it is asked about means the positions are not the ordered, row-group-relative ones the
	//! scan produced - a broken plan would silently misplace every page after it.
	bool CutAt(idx_t row) {
		if (next_cut >= cuts->size()) {
			return false;
		}
		const auto cut = (*cuts)[next_cut];
		if (cut < row) {
			throw InternalException("Content-defined page cuts arrived out of order (cut %llu before row %llu)", cut,
			                        row);
		}
		if (cut > row) {
			return false;
		}
		next_cut++;
		return true;
	}

	//! 'rows' more values of this column were prepared
	void AdvanceRows(idx_t rows) {
		rows_seen += rows;
	}

	//! The row group is done: every cut was offered a row and every row was seen. Then the borrowed
	//! cuts are forgotten - a prepared row group carries no CDC state.
	void Finish(idx_t row_count) {
		if (cuts && (next_cut != cuts->size() || rows_seen != row_count)) {
			throw InternalException("Content-defined page cuts were not fully consumed (%llu of %llu cuts, %llu of "
			                        "%llu rows)",
			                        next_cut, cuts->size(), rows_seen, row_count);
		}
		cuts = nullptr;
		next_cut = 0;
		rows_seen = 0;
	}

private:
	const vector<idx_t> *cuts = nullptr;
	idx_t next_cut = 0;
	idx_t rows_seen = 0;
};

//! The content-defined chunking of one parquet file: which top-level columns get their pages cut by
//! content, the chunkers that decide where - one per column, whose state carries over from row group
//! to row group as Arrow's do - and the cuts of a row group once its values have been rolled through
//! them. Owned by the ParquetWriter of the file; the writers themselves only see the answer, handed
//! to them as ParquetCdcBoundaries and consumed through a ParquetCdcCutCursor while a row group is
//! being prepared.
class ParquetCdc {
public:
	explicit ParquetCdc(const ParquetCdcConfig &config_p) : config(config_p) {
	}

	//! Rolls the chunkers over a row group in file order, writing nothing. COPY guarantees that order;
	//! see PhysicalBatchCopyToFile. The first call fixes which columns are cut, from the file's
	//! top-level column writers.
	unique_ptr<ParquetCdcBoundaries> Scan(const vector<unique_ptr<ColumnWriter>> &column_writers,
	                                      ColumnDataCollection &buffer, ClientContext &context);

	//! Binds one column's cuts to its write state for the duration of preparing one row group. No-op
	//! for a row group that was not prepared from cuts, and for columns without cuts.
	static void AttachColumnCuts(const ColumnWriter &column_writer, ColumnWriterState &state, idx_t column_index,
	                             const ParquetCdcBoundaries *boundaries);

	//! Asserts a column consumed every cut and every row of the row group, then unbinds it.
	static void FinishColumnCuts(ColumnWriterState &state, idx_t row_count);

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

	void InitializeSchema(const vector<unique_ptr<ColumnWriter>> &column_writers);
	idx_t FindChunkerIndex(idx_t column_index) const;

	ParquetCdcConfig config;
	bool schema_initialized = false;
	vector<ColumnChunker> chunkers;
};

} // namespace duckdb
