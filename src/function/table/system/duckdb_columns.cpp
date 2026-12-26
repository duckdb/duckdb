#include "duckdb/function/table_function_input.hpp"
#include "duckdb/function/table/system_functions.hpp"
#include "duckdb/common/atomic.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/table/system_catalog_scanner.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/main/query_result.hpp"

#include <set>

namespace duckdb {

struct DuckDBColumnsData : public GlobalTableFunctionState {
	DuckDBColumnsData() : offset(0), column_offset(0) {
	}

	vector<reference<CatalogEntry>> entries;
	vector<ColumnIndex> column_ids;
	atomic<idx_t> offset;
	idx_t column_offset;
	SystemCatalogScannerStats stats;
};

static unique_ptr<FunctionData> DuckDBColumnsBind(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("database_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("database_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("schema_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("schema_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("table_oid");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("column_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("column_index");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("comment");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("internal");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("column_default");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("is_nullable");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("data_type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("data_type_id");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("character_maximum_length");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("numeric_precision");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("numeric_precision_radix");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("numeric_scale");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("tags");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	names.emplace_back("is_generated");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("generation_expression");
	return_types.emplace_back(LogicalType::VARCHAR);

	SystemCatalogIdentityColumns columns;
	columns.entry_name = "table_name";
	columns.entry_oid = "table_oid";
	return SystemCatalogScanner::CreateBindData(names, return_types, columns);
}

static unique_ptr<GlobalTableFunctionState> DuckDBColumnsInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = make_uniq<DuckDBColumnsData>();
	if (input.projection_ids.empty()) {
		result->column_ids = input.column_indexes;
	} else {
		result->column_ids.reserve(input.projection_ids.size());
		for (auto proj_id : input.projection_ids) {
			result->column_ids.push_back(input.column_indexes[proj_id]);
		}
	}

	// collect the tables and views that survive the pushed-down filters
	result->entries = SystemCatalogScanner::GetEntries(context, input, CatalogType::TABLE_ENTRY, result->stats);
	return std::move(result);
}

static virtual_column_map_t DuckDBColumnsVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data) {
	virtual_column_map_t result;
	result.emplace(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN));
	return result;
}

class ColumnHelper {
public:
	virtual ~ColumnHelper() {
	}

	virtual StandardEntry &Entry() = 0;
	virtual idx_t NumColumns() = 0;
	virtual optional_ptr<const Identifier> ColumnName(idx_t col) = 0;
	virtual const LogicalType &ColumnType(idx_t col) = 0;
	virtual const Value ColumnDefault(idx_t col) = 0;
	virtual bool IsNullable(idx_t col) = 0;
	virtual const Value ColumnComment(idx_t col) = 0;
	virtual const Value ColumnTags(idx_t col) = 0;
	virtual bool IsGenerated(idx_t col) = 0;
	virtual const Value GenerationExpression(idx_t col) = 0;

	void WriteColumns(idx_t start_col, idx_t end_col, idx_t row_offset, const vector<ColumnIndex> &column_ids,
	                  DataChunk &output);
};

class TableColumnHelper : public ColumnHelper {
public:
	explicit TableColumnHelper(TableCatalogEntry &entry) : entry(entry) {
	}

	StandardEntry &Entry() override {
		return entry;
	}
	idx_t NumColumns() override {
		return entry.GetColumns().LogicalColumnCount();
	}
	optional_ptr<const Identifier> ColumnName(idx_t col) override {
		return entry.GetColumn(LogicalIndex(col)).Name();
	}
	const LogicalType &ColumnType(idx_t col) override {
		return entry.GetColumn(LogicalIndex(col)).Type();
	}
	const Value ColumnDefault(idx_t col) override {
		auto &column = entry.GetColumn(LogicalIndex(col));
		if (column.Generated()) {
			return Value(column.GeneratedExpression().ToString());
		} else if (column.HasDefaultValue()) {
			return Value(column.DefaultValue().ToString());
		}
		return Value();
	}
	bool IsNullable(idx_t col) override {
		if (!not_null_initialized) {
			for (auto &constraint : entry.GetConstraints()) {
				if (constraint->type == ConstraintType::NOT_NULL) {
					auto &not_null = constraint->Cast<NotNullConstraint>();
					not_null_cols.insert(not_null.index.index);
				}
			}
			not_null_initialized = true;
		}
		return not_null_cols.find(col) == not_null_cols.end();
	}
	const Value ColumnComment(idx_t col) override {
		return entry.GetColumn(LogicalIndex(col)).Comment();
	}
	const Value ColumnTags(idx_t col) override {
		return Value::MAP(entry.GetColumn(LogicalIndex(col)).Tags());
	}
	bool IsGenerated(idx_t col) override {
		return entry.GetColumn(LogicalIndex(col)).Generated();
	}
	const Value GenerationExpression(idx_t col) override {
		auto &column = entry.GetColumn(LogicalIndex(col));
		if (!column.Generated()) {
			return Value();
		}
		return Value(column.GeneratedExpression().ToString());
	}

private:
	TableCatalogEntry &entry;
	std::set<idx_t> not_null_cols;
	bool not_null_initialized = false;
};

class ViewColumnHelper : public ColumnHelper {
public:
	explicit ViewColumnHelper(ClientContext &context, ViewCatalogEntry &entry) : entry(entry) {
		view_columns = entry.GetColumnInfo();
		if (!view_columns) {
			try {
				// try to bind the view if it is not yet bound
				entry.BindView(context);
			} catch (std::exception &ex) {
			}
			view_columns = entry.GetColumnInfo();
		}
	}

	StandardEntry &Entry() override {
		return entry;
	}
	idx_t NumColumns() override {
		return view_columns ? view_columns->types.size() : 1;
	}
	optional_ptr<const Identifier> ColumnName(idx_t col) override {
		if (!view_columns) {
			return nullptr;
		}
		if (col < entry.aliases.size()) {
			return entry.aliases[col];
		}
		if (!names_deduplicated) {
			column_names = view_columns->names;
			QueryResult::DeduplicateColumns(column_names);
			names_deduplicated = true;
		}
		return column_names[col];
	}
	const LogicalType &ColumnType(idx_t col) override {
		return view_columns ? view_columns->types[col] : invalid_type;
	}
	const Value ColumnDefault(idx_t col) override {
		return Value();
	}
	bool IsNullable(idx_t col) override {
		return true;
	}
	const Value ColumnComment(idx_t col) override {
		return view_columns ? entry.GetColumnComment(col) : Value();
	}
	const Value ColumnTags(idx_t col) override {
		InsertionOrderPreservingMap<string> empty;
		return Value::MAP(empty);
	}
	bool IsGenerated(idx_t col) override {
		return false;
	}
	const Value GenerationExpression(idx_t col) override {
		return Value();
	}

private:
	ViewCatalogEntry &entry;
	shared_ptr<ViewColumnInfo> view_columns;
	vector<Identifier> column_names;
	bool names_deduplicated = false;
	LogicalType invalid_type = LogicalType::INVALID;
};

template <class T>
static void WriteRepeated(Vector &col_vector, idx_t offset, idx_t count, T val) {
	auto writer = FlatVector::Writer<T>(col_vector, count, offset);
	for (idx_t i = 0; i < count; i++) {
		writer.WriteValue(val);
	}
}

static void WriteRepeatedString(Vector &col_vector, idx_t offset, idx_t count, const Identifier &val) {
	D_ASSERT(count > 0);
	auto writer = FlatVector::Writer<string_t>(col_vector, count, offset);
	auto str = writer.WriteValue(string_t(val.GetIdentifierName()));
	for (idx_t i = 1; i < count; i++) {
		writer.WriteStringRef(str);
	}
}

struct NumericTypeInfo {
	int64_t precision;
	int32_t radix;
	int64_t scale;
	bool valid;
};

static NumericTypeInfo GetNumericTypeInfo(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		return {NumericCast<int64_t>(DecimalType::GetWidth(type)), 10,
		        NumericCast<int64_t>(DecimalType::GetScale(type)), true};
	case LogicalTypeId::HUGEINT:
		return {128, 2, 0, true};
	case LogicalTypeId::BIGINT:
		return {64, 2, 0, true};
	case LogicalTypeId::INTEGER:
		return {32, 2, 0, true};
	case LogicalTypeId::SMALLINT:
		return {16, 2, 0, true};
	case LogicalTypeId::TINYINT:
		return {8, 2, 0, true};
	case LogicalTypeId::FLOAT:
		return {24, 2, 0, true};
	case LogicalTypeId::DOUBLE:
		return {53, 2, 0, true};
	default:
		return {0, 0, 0, false};
	}
}

void ColumnHelper::WriteColumns(idx_t start_col, idx_t end_col, idx_t row_offset, const vector<ColumnIndex> &column_ids,
                                DataChunk &output) {
	D_ASSERT(output.ColumnCount() == column_ids.size());
	idx_t count = end_col - start_col;
	if (count == 0) {
		return;
	}
	auto &entry = Entry();

	for (idx_t c = 0; c < column_ids.size(); c++) {
		if (column_ids[c].IsEmptyColumn()) {
			continue;
		}
		auto &col_vector = output.data[c];
		auto column_id = column_ids[c].GetPrimaryIndex();
		switch (column_id) {
		case 0: // database_name, VARCHAR
			WriteRepeatedString(col_vector, row_offset, count, entry.catalog.GetName());
			break;
		case 1: // database_oid, BIGINT
			WriteRepeated<int64_t>(col_vector, row_offset, count, NumericCast<int64_t>(entry.catalog.GetOid()));
			break;
		case 2: // schema_name, VARCHAR
			WriteRepeatedString(col_vector, row_offset, count, entry.schema.name);
			break;
		case 3: // schema_oid, BIGINT
			WriteRepeated<int64_t>(col_vector, row_offset, count, NumericCast<int64_t>(entry.schema.oid));
			break;
		case 4: // table_name, VARCHAR
			WriteRepeatedString(col_vector, row_offset, count, entry.name);
			break;
		case 5: // table_oid, BIGINT
			WriteRepeated<int64_t>(col_vector, row_offset, count, NumericCast<int64_t>(entry.oid));
			break;
		case 6: { // column_name, VARCHAR
			auto writer = FlatVector::Writer<string_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				auto name = ColumnName(i);
				if (!name) {
					writer.WriteNull();
				} else {
					writer.WriteValue(string_t(name->GetIdentifierName()));
				}
			}
			break;
		}
		case 7: { // column_index, INTEGER
			auto writer = FlatVector::Writer<int32_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				writer.WriteValue(UnsafeNumericCast<int32_t>(i + 1));
			}
			break;
		}
		case 8: // comment, VARCHAR
			for (idx_t i = start_col; i < end_col; i++) {
				col_vector.Append(ColumnComment(i));
			}
			break;
		case 9: // internal, BOOLEAN
			WriteRepeated<bool>(col_vector, row_offset, count, entry.internal);
			break;
		case 10: // column_default, VARCHAR
			for (idx_t i = start_col; i < end_col; i++) {
				col_vector.Append(ColumnDefault(i));
			}
			break;
		case 11: { // is_nullable, BOOLEAN
			auto writer = FlatVector::Writer<bool>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				writer.WriteValue(IsNullable(i));
			}
			break;
		}
		case 12: { // data_type, VARCHAR
			auto writer = FlatVector::Writer<string_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				const auto &type = ColumnType(i);
				if (type.id() == LogicalTypeId::INVALID) {
					writer.WriteNull();
				} else {
					auto type_str = type.ToString();
					writer.WriteValue(string_t(type_str));
				}
			}
			break;
		}
		case 13: { // data_type_id, BIGINT
			auto writer = FlatVector::Writer<int64_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				const auto &type = ColumnType(i);
				if (type.id() == LogicalTypeId::INVALID) {
					writer.WriteNull();
				} else {
					writer.WriteValue(static_cast<int64_t>(type.id()));
				}
			}
			break;
		}
		case 14: // character_maximum_length, INTEGER
			// FIXME: need check constraints in place to set this correctly for VARCHAR
			// populated as a constant NULL vector once per chunk in DuckDBColumnsFunction
			break;
		case 15: { // numeric_precision, BIGINT
			auto writer = FlatVector::Writer<int64_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				auto info = GetNumericTypeInfo(ColumnType(i));
				if (!info.valid) {
					writer.WriteNull();
				} else {
					writer.WriteValue(info.precision);
				}
			}
			break;
		}
		case 16: { // numeric_precision_radix, INTEGER
			auto writer = FlatVector::Writer<int32_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				auto info = GetNumericTypeInfo(ColumnType(i));
				if (!info.valid) {
					writer.WriteNull();
				} else {
					writer.WriteValue(info.radix);
				}
			}
			break;
		}
		case 17: { // numeric_scale, BIGINT
			auto writer = FlatVector::Writer<int64_t>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				auto info = GetNumericTypeInfo(ColumnType(i));
				if (!info.valid) {
					writer.WriteNull();
				} else {
					writer.WriteValue(info.scale);
				}
			}
			break;
		}
		case 18: // tags, MAP(VARCHAR, VARCHAR)
			for (idx_t i = start_col; i < end_col; i++) {
				col_vector.Append(ColumnTags(i));
			}
			break;
		case 19: { // is_generated, BOOLEAN
			auto writer = FlatVector::Writer<bool>(col_vector, count, row_offset);
			for (idx_t i = start_col; i < end_col; i++) {
				writer.WriteValue(IsGenerated(i));
			}
			break;
		}
		case 20: // generation_expression, VARCHAR
			for (idx_t i = start_col; i < end_col; i++) {
				col_vector.Append(GenerationExpression(i));
			}
			break;
		default:
			throw InternalException("Unsupported column index for duckdb_columns");
		}
	}
}

static void DuckDBColumnsFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBColumnsData>();
	if (data.offset >= data.entries.size()) {
		// finished returning values
		return;
	}

	// We need to track the offset of the relation we're writing as well as the last column
	// we wrote from that relation (if any); it's possible that we can fill up the output
	// with a partial list of columns from a relation and will need to pick up processing the
	// next chunk at the same spot.
	idx_t next = data.offset;
	idx_t column_offset = data.column_offset;
	idx_t index = 0;
	auto write_entry = [&](ColumnHelper &column_helper) {
		// another connection can rebind a view to fewer columns between two chunks
		idx_t columns = MaxValue<idx_t>(column_helper.NumColumns(), column_offset);

		// Check to see if we are going to exceed the maximum index for a DataChunk
		if (index + (columns - column_offset) > STANDARD_VECTOR_SIZE) {
			idx_t column_limit = column_offset + (STANDARD_VECTOR_SIZE - index);
			column_helper.WriteColumns(column_offset, column_limit, index, data.column_ids, output);
			index = STANDARD_VECTOR_SIZE;

			// Make the current column limit the column offset when we process the next chunk
			column_offset = column_limit;
		} else {
			// Otherwise, write all of the columns from the current relation and
			// then move on to the next one.
			column_helper.WriteColumns(column_offset, columns, index, data.column_ids, output);
			index += columns - column_offset;
			next++;
			column_offset = 0;
		}
	};
	while (next < data.entries.size() && index < STANDARD_VECTOR_SIZE) {
		auto &entry = data.entries[next].get();
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY: {
			TableColumnHelper column_helper(entry.Cast<TableCatalogEntry>());
			write_entry(column_helper);
			break;
		}
		case CatalogType::VIEW_ENTRY: {
			ViewColumnHelper column_helper(context, entry.Cast<ViewCatalogEntry>());
			write_entry(column_helper);
			break;
		}
		default:
			throw NotImplementedException({{"catalog_type", CatalogTypeToString(entry.type)}},
			                              "Unsupported catalog type for duckdb_columns");
		}
	}
	if (index > 0) {
		for (idx_t c = 0; c < data.column_ids.size(); c++) {
			if (data.column_ids[c].IsEmptyColumn() ||
			    (!data.column_ids[c].IsVirtualColumn() && data.column_ids[c].GetPrimaryIndex() == 14)) {
				output.data[c].Reference(Value(output.data[c].GetType()), count_t(index));
			}
		}
	}
	output.CheckCardinality(index);
	data.offset.store(next, std::memory_order_relaxed);
	data.column_offset = column_offset;
}

static double DuckDBColumnsProgress(ClientContext &context, const FunctionData *bind_data,
                                    const GlobalTableFunctionState *global_state) {
	auto &data = global_state->Cast<DuckDBColumnsData>();
	if (data.entries.empty()) {
		return 100.0;
	}
	return 100.0 * static_cast<double>(data.offset) / static_cast<double>(data.entries.size());
}

static void DuckDBColumnsGetMetrics(TableFunctionGetMetricsInput &input) {
	SystemCatalogScanner::ReportMetrics(input, input.global_state->Cast<DuckDBColumnsData>().stats);
}

void DuckDBColumnsFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction columns("duckdb_columns", {}, DuckDBColumnsFunction, DuckDBColumnsBind, DuckDBColumnsInit);
	columns.projection_pushdown = true;
	columns.filter_prune = true;
	columns.get_virtual_columns = DuckDBColumnsVirtualColumns;
	SystemCatalogScanner::RegisterPushdown(columns);
	columns.get_metrics = DuckDBColumnsGetMetrics;
	columns.table_scan_progress = DuckDBColumnsProgress;
	set.AddFunction(columns);
}

} // namespace duckdb
