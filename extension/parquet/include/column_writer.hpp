//===----------------------------------------------------------------------===//
//                         DuckDB
//
// column_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string>
#include <vector>

#include "duckdb.hpp"
#include "parquet_types.h"
#include "parquet_column_schema.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "parquet_arena.h"
#include "parquet_compression.hpp"

namespace duckdb_parquet {
class RowGroup;
class SchemaElement;
} // namespace duckdb_parquet

namespace duckdb {
class MemoryStream;
class ParquetWriter;
class ColumnWriterPageState;
class PrimitiveColumnWriterState;
struct ChildFieldIDs;
struct ShreddingType;
class ResizeableBuffer;
class ParquetBloomFilter;
class AllocatedData;
class BoundReferenceExpression;
class ClientContext;
class Expression;
class Vector;
struct ValidityMask;

//! Page cut positions of one column of one row group: the row-relative value indices that open a new page,
//! such as the boundaries a content-defined chunker found. Page preparation consumes them through a cursor
//! that is scoped to that preparation: the caller owns it, hands it to every Prepare call of the column, and
//! checks that it was fully consumed when the column is done. It is default-constructed - inactive - for
//! columns whose pages are cut by size alone.
class PageCutCursor {
public:
	PageCutCursor() = default;
	explicit PageCutCursor(const vector<idx_t> &cut_positions_p) : cuts(&cut_positions_p) {
	}

	bool Active() const;

	idx_t RowsSeen() const;

	//! Whether the value at 'row' opens a new page, consuming the cut when it does. A cut behind the row it is
	//! asked about means the positions are not the ordered, row-relative ones that were produced - preparation
	//! would silently misplace every page after it. Called once per value of a cut column, so it stays inline.
	bool CutAt(idx_t row) {
		if (next_cut >= cuts->size()) {
			return false;
		}
		const auto cut = (*cuts)[next_cut];
		if (cut < row) {
			throw InternalException("Page cuts arrived out of order (cut %llu before row %llu)", cut, row);
		}
		if (cut > row) {
			return false;
		}
		next_cut++;
		return true;
	}

	//! Whether one of the cuts falls within 'rows' rows starting at 'begin': preparation can keep its fast
	//! path for spans without a cut
	bool HasCutInRange(idx_t begin, idx_t rows);

	//! 'rows' more values of this column were prepared
	void AdvanceRows(idx_t rows);

	//! The row group is done: every cut was offered a row and every row was seen. Then the borrowed cuts are
	//! forgotten - a prepared row group carries no cursor.
	void Finish(idx_t row_count);

private:
	const vector<idx_t> *cuts = nullptr;
	idx_t next_cut = 0;
	idx_t rows_seen = 0;
};

class ColumnWriterState {
public:
	virtual ~ColumnWriterState();

	unsafe_vector<uint16_t> definition_levels;
	unsafe_vector<uint16_t> repetition_levels;
	unsafe_vector<uint8_t> is_empty;
	idx_t parent_null_count = 0;
	idx_t null_count = 0;
	optional_ptr<idx_t> fallback_filter_bytes_remaining;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		D_ASSERT(dynamic_cast<const TARGET *>(this));
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class ColumnWriterPageState {
public:
	virtual ~ColumnWriterPageState() {
	}

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		D_ASSERT(dynamic_cast<const TARGET *>(this));
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct ParquetAnalyzeSchemaState {
public:
	ParquetAnalyzeSchemaState() {
	}
	virtual ~ParquetAnalyzeSchemaState() {
	}

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		D_ASSERT(dynamic_cast<const TARGET *>(this));
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class ColumnWriter {
protected:
	static constexpr uint16_t PARQUET_DEFINE_VALID = UINT16_C(65535);

public:
	ColumnWriter(ParquetWriter &writer, ParquetColumnSchema &&column_schema, vector<Identifier> schema_path);
	virtual ~ColumnWriter();

public:
	const LogicalType &Type() const {
		return column_schema.type;
	}
	const ParquetColumnSchema &Schema() const {
		return column_schema;
	}
	ParquetColumnSchema &Schema() {
		return column_schema;
	}
	inline idx_t SchemaIndex() const {
		D_ASSERT(column_schema.schema_index.IsValid());
		return column_schema.schema_index.GetIndex();
	}
	inline idx_t MaxDefine() const {
		return column_schema.max_define;
	}
	idx_t MaxRepeat() const {
		return column_schema.max_repeat;
	}
	virtual bool HasTransform() {
		for (auto &child_writer : child_writers) {
			if (child_writer->HasTransform()) {
				throw NotImplementedException("ColumnWriter of type '%s' requires a transform, but is not a root "
				                              "column, this isn't supported currently",
				                              child_writer->Type());
			}
		}
		return false;
	}
	virtual LogicalType TransformedType() const {
		throw NotImplementedException("Writer does not have a transformed type");
	}
	virtual unique_ptr<Expression> TransformExpression(unique_ptr<BoundReferenceExpression> expr) {
		throw NotImplementedException("Writer does not have a transform expression");
	}

	virtual unique_ptr<ParquetAnalyzeSchemaState> AnalyzeSchemaInit() {
		return nullptr;
	}

	const vector<unique_ptr<ColumnWriter>> &ChildWriters() const {
		return child_writers;
	}

	//! Mark this writer (and descendants) as REQUIRED in the Parquet schema
	void MarkRepetitionRequired();

	virtual void AnalyzeSchema(ParquetAnalyzeSchemaState &state, Vector &input, idx_t count) {
		throw NotImplementedException("Writer doesn't require an AnalyzeSchema pass");
	}

	virtual void AnalyzeSchemaFinalize(const ParquetAnalyzeSchemaState &state) {
		throw NotImplementedException("Writer doesn't require an AnalyzeSchemaFinalize pass");
	}

	virtual bool TryExportPreparedShreddingType(ShreddingType &result) const;

	virtual bool SupportsBloomFilterFallback() const {
		return false;
	}

	virtual idx_t FinalizeSchema(duckdb_parquet::SchemaElementList &schemas) = 0;

	//! Create the column writer for a specific type recursively
	static unique_ptr<ColumnWriter> CreateWriterRecursive(ClientContext &context, ParquetWriter &writer,
	                                                      vector<Identifier> path_in_schema, const LogicalType &type,
	                                                      const Identifier &name, bool allow_geometry,
	                                                      optional_ptr<const ChildFieldIDs> field_ids,
	                                                      optional_ptr<const ShreddingType> shredding_types,
	                                                      idx_t max_repeat = 0, idx_t max_define = 1,
	                                                      bool can_have_nulls = true);

	virtual unique_ptr<ColumnWriterState> InitializeWriteState(duckdb_parquet::RowGroup &row_group) = 0;

	//! indicates whether the write need to analyse the data before preparing it
	virtual bool HasAnalyze() {
		return false;
	}

	virtual void Analyze(ColumnWriterState &state, ColumnWriterState *parent, Vector &vector, idx_t count) {
		throw NotImplementedException("Writer does not need analysis");
	}

	//! Called after all data has been passed to Analyze
	virtual void FinalizeAnalyze(ColumnWriterState &state) {
		throw NotImplementedException("Writer does not need analysis");
	}

	//! Whether Analyze and Write accept constant and dictionary vectors as the top-level column input
	virtual bool HandlesCompactVectors() const {
		return false;
	}

	virtual void Prepare(ColumnWriterState &state, ColumnWriterState *parent, Vector &vector, idx_t count,
	                     bool vector_can_span_multiple_pages, PageCutCursor *page_cuts) = 0;

	virtual void BeginWrite(ColumnWriterState &state) = 0;
	virtual void Write(ColumnWriterState &state, Vector &vector, idx_t count) = 0;
	virtual void PrepareWrite(ColumnWriterState &state) = 0;
	virtual void FinalizeWrite(ColumnWriterState &state) = 0;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		D_ASSERT(dynamic_cast<const TARGET *>(this));
		return reinterpret_cast<const TARGET &>(*this);
	}

	//! The size of a page as stored in its header, throws if it does not fit
	static int32_t PageHeaderSize(idx_t size, const char *size_name);

protected:
	void HandleDefineLevels(ColumnWriterState &state, ColumnWriterState *parent, const ValidityMask &validity,
	                        const idx_t count, const uint16_t define_value, const uint16_t null_value) const;
	void HandleRepeatLevels(ColumnWriterState &state_p, ColumnWriterState *parent, idx_t count) const;

	//! Compress a page through the compress function of the codec
	void CompressPage(MemoryStream &temp_writer, size_t &compressed_size, data_ptr_t &compressed_data,
	                  AllocatedData &compressed_buf);

	void DecrementMaxDefineRecursive();

public:
	ParquetWriter &writer;
	//! The parent writer (if this is a nested field)
	optional_ptr<ColumnWriter> parent;
	ParquetColumnSchema column_schema;
	vector<Identifier> schema_path;
	bool can_have_nulls;
	bool bloom_filter_fallback = false;

protected:
	vector<unique_ptr<ColumnWriter>> child_writers;
};

} // namespace duckdb
