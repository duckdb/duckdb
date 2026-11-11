#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/sorted/sort_maintenance.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

#include <initializer_list>

namespace duckdb {

struct SortDatabaseData : public GlobalTableFunctionState {
	vector<shared_ptr<AttachedDatabase>> databases;
	idx_t offset = 0;
};

struct SortStatusData : public SortDatabaseData {
	vector<SortTableObservation> tables;
	idx_t table_offset = 0;
};

static vector<shared_ptr<AttachedDatabase>> SortDatabases(ClientContext &context) {
	vector<shared_ptr<AttachedDatabase>> result;
	for (auto &db : DatabaseManager::Get(context).GetDatabases(context)) {
		if (!db->IsSystem() && !db->IsTemporary() && db->GetVisibility() != AttachVisibility::HIDDEN &&
		    db->GetCatalog().IsDuckCatalog() && !db->GetCatalog().InMemory()) {
			result.push_back(db);
		}
	}
	return result;
}

static Value SortOptionalText(const string &text) {
	return text.empty() ? Value(LogicalType::VARCHAR) : Value(text);
}

static void AppendStatusRow(DataChunk &output, std::initializer_list<Value> values) {
	D_ASSERT(values.size() == output.ColumnCount());
	idx_t col = 0;
	for (auto &value : values) {
		output.data[col++].Append(value);
	}
}

static unique_ptr<FunctionData> SortStatusBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
                                               vector<Identifier> &names) {
	names = {"database_name",  "rule_id",          "rule_version", "vacuum_tasks", "explicit_sorts",
	         "rows_rewritten", "maintenance_ms",   "art_ms",       "wait_ms",      "last_attempt",
	         "status",         "last_skip_reason", "last_error"};
	types = {LogicalType::VARCHAR, LogicalType::UUID,      LogicalType::UBIGINT, LogicalType::UBIGINT,
	         LogicalType::UBIGINT, LogicalType::UBIGINT,   LogicalType::DOUBLE,  LogicalType::DOUBLE,
	         LogicalType::DOUBLE,  LogicalType::TIMESTAMP, LogicalType::VARCHAR, LogicalType::VARCHAR,
	         LogicalType::VARCHAR};
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> SortStatusInit(ClientContext &context, TableFunctionInitInput &) {
	auto result = make_uniq<SortStatusData>();
	result->databases = SortDatabases(context);
	return std::move(result);
}

static void SortStatusFunction(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<SortStatusData>();
	idx_t count = 0;
	while (count < STANDARD_VECTOR_SIZE) {
		if (state.table_offset == state.tables.size()) {
			if (state.offset == state.databases.size()) {
				break;
			}
			state.tables = SortObservation::ReadTables(*state.databases[state.offset++]);
			state.table_offset = 0;
			if (state.tables.empty()) {
				continue;
			}
		}
		auto &entry = state.tables[state.table_offset++];
		auto &metrics = entry.metrics;
		AppendStatusRow(
		    output,
		    {Value(state.databases[state.offset - 1]->GetName()), Value::UUID(entry.rule_id),
		     Value::UBIGINT(entry.rule_version), Value::UBIGINT(metrics.vacuum_tasks),
		     Value::UBIGINT(metrics.explicit_sorts), Value::UBIGINT(metrics.rows_rewritten),
		     Value::DOUBLE(double(metrics.maintenance_us) / 1000), Value::DOUBLE(double(metrics.art_us) / 1000),
		     Value::DOUBLE(double(metrics.wait_us) / 1000),
		     metrics.last_attempt.value ? Value::TIMESTAMP(metrics.last_attempt) : Value(LogicalType::TIMESTAMP),
		     Value(metrics.status), SortOptionalText(metrics.skip_reason), SortOptionalText(metrics.last_error)});
		count++;
	}
}

struct SortLayoutBindData : public TableFunctionData {
	explicit SortLayoutBindData(DuckTableEntry &table) : table(table) {
	}
	DuckTableEntry &table;
};

struct SortLayoutData : public GlobalTableFunctionState {
	bool finished = false;
};

static unique_ptr<FunctionData> SortLayoutBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &types, vector<Identifier> &names) {
	names = {"database_name",     "schema_path",      "table_name", "rule_id",
	         "rule_version",      "total_row_groups", "total_rows", "progress_records",
	         "valid_row_groups",  "ordered_rows",     "run_count",  "stale_progress_records",
	         "max_overlap_depth", "unknown_ranges"};
	types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::UUID,
	         LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::UBIGINT,
	         LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::UBIGINT,
	         LogicalType::UBIGINT, LogicalType::UBIGINT};
	if (input.inputs[0].IsNull()) {
		throw BinderException("duckdb_sort_layout table name cannot be NULL");
	}
	QualifiedName name;
	string error;
	if (!QualifiedName::TryParse(input.inputs[0].GetValue<string>(), name, error)) {
		throw ParserException(error);
	}
	CatalogEntryRetriever retriever(context);
	name = Binder::BindTableName(retriever, name);
	auto &table = Catalog::GetEntry<TableCatalogEntry>(context, name);
	if (!table.IsDuckTable()) {
		throw BinderException("duckdb_sort_layout requires a native DuckDB table");
	}
	Binder::RegisterEntryRead(input.binder, context, table);
	return make_uniq<SortLayoutBindData>(table.Cast<DuckTableEntry>());
}

static void SortLayoutFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<SortLayoutData>();
	if (state.finished) {
		return;
	}
	auto &table = input.bind_data->Cast<SortLayoutBindData>().table;
	auto checkpoint_lock = DuckTransactionManager::Get(table.catalog.GetAttached()).TrySharedCheckpointLock();
	auto lock = table.GetStorage().TryLockSortLayout();
	if (!checkpoint_lock || !lock.owns_lock()) {
		throw InvalidInputException("TABLE_BUSY: cannot inspect SORTED BY layout for %s", table.name);
	}
	auto rule = SortMetadata::GetRule(context, table);
	if (!rule) {
		throw InvalidInputException("Table %s has no SORTED BY rule", table.name);
	}
	auto keys = BindSortKeySQL(context, table.GetColumns(), rule->keys);
	SortFingerprintState fingerprints(table.catalog.GetAttached());
	auto layout = InspectSortLayout(context, table, *rule, keys, fingerprints);
	AppendStatusRow(
	    output, {Value(table.catalog.GetName()), Value(table.schema.GetSchemaName()), Value(table.name),
	             Value::UUID(rule->id), Value::UBIGINT(rule->version), Value::UBIGINT(layout.row_groups),
	             Value::UBIGINT(layout.rows), Value::UBIGINT(layout.progress_records),
	             Value::UBIGINT(layout.valid_groups), Value::UBIGINT(layout.ordered_rows), Value::UBIGINT(layout.runs),
	             Value::UBIGINT(layout.progress_records - MinValue(layout.progress_records, layout.valid_groups)),
	             Value::UBIGINT(layout.max_overlap_depth), Value::UBIGINT(layout.unknown_ranges)});
	state.finished = true;
}

static unique_ptr<FunctionData> SortCheckpointBind(ClientContext &, TableFunctionBindInput &,
                                                   vector<LogicalType> &types, vector<Identifier> &names) {
	names = {"database_name", "full_checkpoints", "concurrent_checkpoints", "failed_checkpoints", "checkpoint_ms",
	         "wait_ms",       "last_error"};
	types = {LogicalType::VARCHAR, LogicalType::UBIGINT, LogicalType::UBIGINT, LogicalType::UBIGINT,
	         LogicalType::DOUBLE,  LogicalType::DOUBLE,  LogicalType::VARCHAR};
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> SortCheckpointInit(ClientContext &context, TableFunctionInitInput &) {
	auto result = make_uniq<SortDatabaseData>();
	result->databases = SortDatabases(context);
	return std::move(result);
}

static void SortCheckpointFunction(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<SortDatabaseData>();
	idx_t count = 0;
	while (state.offset < state.databases.size() && count < STANDARD_VECTOR_SIZE) {
		auto &db = *state.databases[state.offset++];
		auto metrics = SortObservation::ReadCheckpoint(db);
		AppendStatusRow(output,
		                {Value(db.GetName()), Value::UBIGINT(metrics.full_checkpoints),
		                 Value::UBIGINT(metrics.concurrent_checkpoints), Value::UBIGINT(metrics.failed_checkpoints),
		                 Value::DOUBLE(double(metrics.checkpoint_us) / 1000),
		                 Value::DOUBLE(double(metrics.wait_us) / 1000), SortOptionalText(metrics.last_error)});
		count++;
	}
}

void DuckDBSortStatusFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(TableFunction("duckdb_sort_status", {}, SortStatusFunction, SortStatusBind, SortStatusInit));
	set.AddFunction(
	    TableFunction("duckdb_sort_layout", {LogicalType::VARCHAR}, SortLayoutFunction, SortLayoutBind,
	                  [](ClientContext &, TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
		                  return make_uniq<SortLayoutData>();
	                  }));
	set.AddFunction(TableFunction("duckdb_sort_checkpoint_stats", {}, SortCheckpointFunction, SortCheckpointBind,
	                              SortCheckpointInit));
}

} // namespace duckdb
