#include "duckdb/function/table_function_input.hpp"
#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/table/system_catalog_scanner.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table_storage_info.hpp"

namespace duckdb {

namespace {

enum DuckDBTablesColumn : idx_t {
	DATABASE_NAME = 0,
	DATABASE_OID = 1,
	SCHEMA_NAME = 2,
	SCHEMA_OID = 3,
	TABLE_NAME = 4,
	TABLE_OID = 5,
	COMMENT = 6,
	TAGS = 7,
	INTERNAL = 8,
	TEMPORARY = 9,
	HAS_PRIMARY_KEY = 10,
	ESTIMATED_SIZE = 11,
	COLUMN_COUNT = 12,
	INDEX_COUNT = 13,
	CHECK_CONSTRAINT_COUNT = 14,
	SQL = 15,
};

bool IsNamesOnlyColumn(idx_t column_id) {
	switch (column_id) {
	case DuckDBTablesColumn::DATABASE_NAME:
	case DuckDBTablesColumn::DATABASE_OID:
	case DuckDBTablesColumn::SCHEMA_NAME:
	case DuckDBTablesColumn::SCHEMA_OID:
	case DuckDBTablesColumn::TABLE_NAME:
	case DuckDBTablesColumn::INTERNAL:
		return true;
	default:
		return false;
	}
}

} // namespace

struct DuckDBTablesData : public GlobalTableFunctionState {
	DuckDBTablesData() : names_only(false), offset(0) {
	}

	vector<reference<CatalogEntry>> entries;
	vector<SystemCatalogEntryName> entry_names;
	vector<ColumnIndex> column_ids;
	bool names_only;
	idx_t offset;
	SystemCatalogScannerStats stats;
};

static unique_ptr<FunctionData> DuckDBTablesBind(ClientContext &context, TableFunctionBindInput &input,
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

	names.emplace_back("comment");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("tags");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	names.emplace_back("internal");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("temporary");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("has_primary_key");
	return_types.emplace_back(LogicalType::BOOLEAN);

	names.emplace_back("estimated_size");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("column_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("index_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("check_constraint_count");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("sql");
	return_types.emplace_back(LogicalType::VARCHAR);

	SystemCatalogIdentityColumns columns;
	columns.entry_name = "table_name";
	columns.entry_oid = "table_oid";
	return SystemCatalogScanner::CreateBindData(names, return_types, columns);
}

static bool CanUseNamesOnly(TableFunctionInitInput &input) {
	if (!input.bind_data) {
		return false;
	}
	if (SystemCatalogScanner::GetEntryFilters(input).GetOid()) {
		return false;
	}
	for (auto &col : input.column_indexes) {
		if (!col.HasPrimaryIndex() || col.IsVirtualColumn()) {
			return false;
		}
		if (!IsNamesOnlyColumn(col.GetPrimaryIndex())) {
			return false;
		}
	}
	return true;
}

unique_ptr<GlobalTableFunctionState> DuckDBTablesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = make_uniq<DuckDBTablesData>();
	result->column_ids = input.column_indexes;
	result->names_only = CanUseNamesOnly(input);

	if (result->names_only) {
		result->entry_names =
		    SystemCatalogScanner::GetEntryNames(context, input, CatalogType::TABLE_ENTRY, result->stats);
	} else {
		// collect the tables that survive the pushed-down filters
		result->entries = SystemCatalogScanner::GetEntries(context, input, CatalogType::TABLE_ENTRY, result->stats);
	}
	return std::move(result);
}

static idx_t CheckConstraintCount(TableCatalogEntry &table) {
	idx_t check_count = 0;
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type == ConstraintType::CHECK) {
			check_count++;
		}
	}
	return check_count;
}

void DuckDBTablesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBTablesData>();
	if (data.names_only) {
		if (data.offset >= data.entry_names.size()) {
			return;
		}
		idx_t count = 0;
		while (data.offset < data.entry_names.size() && count < STANDARD_VECTOR_SIZE) {
			auto &item = data.entry_names[data.offset++];
			if (item.type != CatalogType::TABLE_ENTRY) {
				continue;
			}
			auto &schema = item.schema.get();
			for (idx_t c = 0; c < data.column_ids.size(); c++) {
				auto column_id = data.column_ids[c].GetPrimaryIndex();
				auto &col_vector = output.data[c];
				switch (column_id) {
				case DuckDBTablesColumn::DATABASE_NAME:
					// database_name, VARCHAR
					col_vector.Append(Value(schema.catalog.GetName()));
					break;
				case DuckDBTablesColumn::DATABASE_OID:
					// database_oid, BIGINT
					col_vector.Append(Value::BIGINT(NumericCast<int64_t>(schema.catalog.GetOid())));
					break;
				case DuckDBTablesColumn::SCHEMA_NAME:
					// schema_name, VARCHAR
					col_vector.Append(Value(schema.name));
					break;
				case DuckDBTablesColumn::SCHEMA_OID:
					// schema_oid, BIGINT
					col_vector.Append(Value::BIGINT(NumericCast<int64_t>(schema.oid)));
					break;
				case DuckDBTablesColumn::TABLE_NAME:
					// table_name, VARCHAR
					col_vector.Append(Value(item.name));
					break;
				case DuckDBTablesColumn::INTERNAL:
					// internal, BOOLEAN
					col_vector.Append(Value::BOOLEAN(item.internal));
					break;
				default:
					throw InternalException("Unsupported column index for names-only duckdb_tables");
				}
			}
			count++;
		}
		return;
	}

	if (data.offset >= data.entries.size()) {
		// finished returning values
		return;
	}
	bool needs_storage_info = false;
	for (auto &col : data.column_ids) {
		if (col.HasPrimaryIndex() && !col.IsVirtualColumn()) {
			auto column_id = col.GetPrimaryIndex();
			if (column_id == DuckDBTablesColumn::ESTIMATED_SIZE || column_id == DuckDBTablesColumn::INDEX_COUNT) {
				needs_storage_info = true;
				break;
			}
		}
	}

	// start returning values
	// either fill up the chunk or return all the remaining columns
	idx_t count = 0;
	while (data.offset < data.entries.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = data.entries[data.offset++].get();

		if (entry.type != CatalogType::TABLE_ENTRY) {
			continue;
		}
		auto &table = entry.Cast<TableCatalogEntry>();
		TableStorageInfo storage_info;
		if (needs_storage_info) {
			storage_info = table.GetStorageInfo(context);
		}

		for (idx_t c = 0; c < data.column_ids.size(); c++) {
			auto column_id = data.column_ids[c].GetPrimaryIndex();
			auto &col_vector = output.data[c];
			switch (column_id) {
			case DuckDBTablesColumn::DATABASE_NAME:
				// database_name, VARCHAR
				col_vector.Append(Value(table.catalog.GetName()));
				break;
			case DuckDBTablesColumn::DATABASE_OID:
				// database_oid, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(table.catalog.GetOid())));
				break;
			case DuckDBTablesColumn::SCHEMA_NAME:
				// schema_name, VARCHAR
				col_vector.Append(Value(table.schema.name));
				break;
			case DuckDBTablesColumn::SCHEMA_OID:
				// schema_oid, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(table.schema.oid)));
				break;
			case DuckDBTablesColumn::TABLE_NAME:
				// table_name, VARCHAR
				col_vector.Append(Value(table.name));
				break;
			case DuckDBTablesColumn::TABLE_OID:
				// table_oid, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(table.oid)));
				break;
			case DuckDBTablesColumn::COMMENT:
				// comment, VARCHAR
				col_vector.Append(Value(table.comment));
				break;
			case DuckDBTablesColumn::TAGS:
				// tags, MAP(VARCHAR, VARCHAR)
				col_vector.Append(Value::MAP(table.tags));
				break;
			case DuckDBTablesColumn::INTERNAL:
				// internal, BOOLEAN
				col_vector.Append(Value::BOOLEAN(table.internal));
				break;
			case DuckDBTablesColumn::TEMPORARY:
				// temporary, BOOLEAN
				col_vector.Append(Value::BOOLEAN(table.temporary));
				break;
			case DuckDBTablesColumn::HAS_PRIMARY_KEY:
				// has_primary_key, BOOLEAN
				col_vector.Append(Value::BOOLEAN(table.HasPrimaryKey()));
				break;
			case DuckDBTablesColumn::ESTIMATED_SIZE: {
				// estimated_size, BIGINT
				Value card_val = !storage_info.cardinality.IsValid()
				                     ? Value()
				                     : Value::BIGINT(NumericCast<int64_t>(storage_info.cardinality.GetIndex()));
				col_vector.Append(card_val);
				break;
			}
			case DuckDBTablesColumn::COLUMN_COUNT:
				// column_count, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(table.GetColumns().LogicalColumnCount())));
				break;
			case DuckDBTablesColumn::INDEX_COUNT:
				// index_count, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(storage_info.index_info.size())));
				break;
			case DuckDBTablesColumn::CHECK_CONSTRAINT_COUNT:
				// check_constraint_count, BIGINT
				col_vector.Append(Value::BIGINT(NumericCast<int64_t>(CheckConstraintCount(table))));
				break;
			case DuckDBTablesColumn::SQL: {
				// sql, VARCHAR
				auto table_info = table.GetInfo();
				table_info->StripCatalogQualification();
				col_vector.Append(Value(table_info->ToString()));
				break;
			}
			default:
				throw InternalException("Unsupported column index for duckdb_tables");
			}
		}
		count++;
	}
}

static void DuckDBTablesGetMetrics(TableFunctionGetMetricsInput &input) {
	SystemCatalogScanner::ReportMetrics(input, input.global_state->Cast<DuckDBTablesData>().stats);
}

void DuckDBTablesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = TableFunction("duckdb_tables", {}, DuckDBTablesFunction, DuckDBTablesBind, DuckDBTablesInit);
	function.projection_pushdown = true;
	SystemCatalogScanner::RegisterPushdown(function);
	function.get_metrics = DuckDBTablesGetMetrics;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
