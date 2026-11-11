#include "duckdb/storage/sorted/sort_metadata.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/iterator.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/delete_state.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/transaction/local_storage.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

static constexpr const char *SORT_SCHEMA = "__duckdb_sort";
static constexpr const char *SORT_OWNER_TAG = "duckdb_sort_metadata";
static constexpr const char *SORT_OWNER_TAG_VALUE = "1";
static constexpr uint16_t SORT_FORMAT_VERSION = 1;

struct MetadataColumn {
	const char *name;
	LogicalType type;
};

static const vector<MetadataColumn> RULE_COLUMNS {{"rule_id", LogicalType::UUID},
                                                  {"schema_path", LogicalType::VARCHAR},
                                                  {"table_name", LogicalType::VARCHAR},
                                                  {"rule_version", LogicalType::UBIGINT},
                                                  {"sort_keys", LogicalType::LIST(LogicalType::VARCHAR)},
                                                  {"format_version", LogicalType::USMALLINT}};

static const vector<MetadataColumn> PROGRESS_COLUMNS {{"rule_id", LogicalType::UUID},
                                                      {"rule_version", LogicalType::UBIGINT},
                                                      {"run_id", LogicalType::UUID},
                                                      {"row_start", LogicalType::BIGINT},
                                                      {"row_count", LogicalType::UBIGINT},
                                                      {"layout_fingerprint", LogicalType::VARCHAR},
                                                      {"format_version", LogicalType::USMALLINT}};

// Metadata tables

static optional_ptr<DuckTableEntry> GetMetadataTable(ClientContext &context, Catalog &catalog, bool groups) {
	if (!catalog.IsDuckCatalog() || catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog() || catalog.InMemory()) {
		return nullptr;
	}
	auto entry = catalog.GetEntry(context, CatalogType::TABLE_ENTRY, Identifier(SORT_SCHEMA),
	                              Identifier(groups ? "groups" : "rules"), OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		return nullptr;
	}
	auto owner = entry->tags.find(SORT_OWNER_TAG);
	if (owner == entry->tags.end()) {
		return nullptr;
	}
	if (entry->type != CatalogType::TABLE_ENTRY || !entry->Cast<TableCatalogEntry>().IsDuckTable()) {
		throw InvalidInputException("SORTED BY metadata must be stored in native tables");
	}
	auto &table = entry->Cast<DuckTableEntry>();
	const auto &expected = groups ? PROGRESS_COLUMNS : RULE_COLUMNS;
	if (owner->second != SORT_OWNER_TAG_VALUE || table.GetColumns().PhysicalColumnCount() != expected.size() ||
	    table.GetColumns().LogicalColumnCount() != expected.size()) {
		throw InvalidInputException("Invalid SORTED BY auxiliary table %s.%s", SORT_SCHEMA, table.name);
	}
	for (idx_t i = 0; i < expected.size(); i++) {
		auto &column = table.GetColumns().GetColumn(PhysicalIndex(i));
		if (column.Name() != Identifier(expected[i].name) || column.Type() != expected[i].type) {
			throw InvalidInputException("Invalid SORTED BY auxiliary table column %s", expected[i].name);
		}
	}
	return table;
}

static optional_ptr<DuckTableEntry> GetRuleTable(ClientContext &context, Catalog &catalog) {
	return GetMetadataTable(context, catalog, false);
}

static optional_ptr<DuckTableEntry> GetProgressTable(ClientContext &context, Catalog &catalog) {
	return GetMetadataTable(context, catalog, true);
}

static void MarkWrite(ClientContext &context, Catalog &catalog, DatabaseModificationType modifications) {
	auto &db = catalog.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot modify SORTED BY metadata in a read-only database");
	}
	MetaTransaction::Get(context).ModifyDatabase(context, db, modifications);
}

static void EnsureMetadataTables(ClientContext &context, Catalog &catalog) {
	if (GetRuleTable(context, catalog) && GetProgressTable(context, catalog)) {
		return;
	}
	MarkWrite(context, catalog, DatabaseModificationType::CREATE_CATALOG_ENTRY);
	CreateSchemaInfo schema;
	schema.SetQualifiedName(QualifiedName(catalog.GetName(), Identifier(SORT_SCHEMA), Identifier()));
	schema.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateSchema(context, schema);
	for (bool groups : {false, true}) {
		if (GetMetadataTable(context, catalog, groups)) {
			continue;
		}
		auto info = make_uniq<CreateTableInfo>(
		    QualifiedName(catalog.GetName(), Identifier(SORT_SCHEMA), Identifier(groups ? "groups" : "rules")));
		const auto &columns = groups ? PROGRESS_COLUMNS : RULE_COLUMNS;
		for (idx_t i = 0; i < columns.size(); i++) {
			info->columns.AddColumn(ColumnDefinition(Identifier(columns[i].name), columns[i].type));
			info->constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(i)));
		}
		if (groups) {
			info->constraints.push_back(
			    make_uniq<UniqueConstraint>(vector<Identifier> {Identifier("rule_id"), Identifier("row_start")}, true));
		} else {
			info->constraints.push_back(make_uniq<UniqueConstraint>(vector<Identifier> {Identifier("rule_id")}, true));
			info->constraints.push_back(make_uniq<UniqueConstraint>(
			    vector<Identifier> {Identifier("schema_path"), Identifier("table_name")}, false));
		}
		info->tags.insert(SORT_OWNER_TAG, string(SORT_OWNER_TAG_VALUE));
		catalog.CreateTable(context, std::move(info));
	}
}

// Metadata values and filters

static Value SchemaPath(QualifiedName name) {
	name.StripCatalog();
	return Value(name.Parent().ToString());
}

static vector<string> ReadStrings(const Value &list) {
	if (list.IsNull()) {
		throw InvalidInputException("SORTED BY metadata contains a NULL list");
	}
	vector<string> result;
	for (auto &value : ListValue::GetChildren(list)) {
		if (value.IsNull()) {
			throw InvalidInputException("SORTED BY metadata contains a NULL list element");
		}
		result.push_back(value.GetValue<string>());
	}
	return result;
}

static Value StringList(const vector<string> &strings) {
	vector<Value> values;
	for (auto &value : strings) {
		values.emplace_back(value);
	}
	return Value::LIST(LogicalType::VARCHAR, std::move(values));
}

static TableFilterSet RuleFilters(const Value &schema, const Value &name) {
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(1),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, schema));
	filters.PushFilter(ProjectionIndex(2),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, name));
	return filters;
}

static TableFilterSet ProgressFilters(const hugeint_t &rule_id) {
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::UUID(rule_id)));
	return filters;
}

// Metadata scans and deletion

static void ScanMetadata(ClientContext &context, DuckTableEntry &table,
                         const std::function<void(DataChunk &)> &callback,
                         optional_ptr<TableFilterSet> filters = nullptr, bool include_row_id = false) {
	auto &storage = table.GetStorage();
	auto &transaction = DuckTransaction::Get(context, table.catalog.GetAttached());
	vector<StorageIndex> columns;
	auto types = table.GetTypes();
	for (idx_t i = 0; i < types.size(); i++) {
		columns.emplace_back(i);
	}
	if (include_row_id) {
		columns.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		types.push_back(LogicalType::ROW_TYPE);
	}
	TableScanState scan;
	storage.InitializeScan(context, transaction, scan, columns, filters);
	DataChunk chunk;
	chunk.Initialize(context, types);
	while (true) {
		chunk.Reset();
		if (filters) {
			// Persistent and local scans share the same filter shortcuts.
			scan.GetFilterInfo().CheckAllFilters();
		}
		storage.Scan(transaction, chunk, scan);
		if (chunk.size() == 0) {
			break;
		}
		callback(chunk);
	}
}

static bool TryScanMetadataIndex(ClientContext &context, DuckTableEntry &table, const vector<column_t> &key_columns,
                                 const vector<Value> &key_values, TableFilterSet &filters,
                                 const std::function<void(DataChunk &)> &callback, bool include_row_id = false,
                                 optional_ptr<const Value> upper_bound = nullptr, bool vacuum_locked = false) {
	D_ASSERT(!key_values.empty() && key_columns.size() == key_values.size());
	auto &storage = table.GetStorage();
	storage.BindIndexes(context);
	// Keep collected rowids and the fetched row-group tree consistent with native index scans.
	unique_ptr<StorageLockKey> vacuum_lock;
	if (!vacuum_locked) {
		vacuum_lock = DuckTransactionManager::Get(table.catalog.GetAttached()).SharedVacuumLock();
	}
	auto &transaction = DuckTransaction::Get(context, table.catalog);
	unsafe_vector<row_t> row_ids;
	bool found_index = false;
	for (auto entry : storage.GetDataTableInfo()->GetIndexes().BuiltIndexEntries()) {
		if (!entry->AddedBefore(transaction.view.visibility_bound)) {
			continue;
		}
		D_ASSERT(entry->GetBindState() == IndexBindState::BOUND);
		D_ASSERT(entry->GetIndexType() == ART::TYPE_NAME);
		auto index = entry->GetReadHandle<ART>();
		if (index->GetColumnIds() != key_columns) {
			continue;
		}
		D_ASSERT(index->IsUnique());
		D_ASSERT(index->UnboundExpressionCount() == key_columns.size());
		idx_t key_count = upper_bound ? 2 : 1;
		DataChunk key_chunk;
		key_chunk.Initialize(context, index->GetLogicalTypes(), key_count);
		for (idx_t i = 0; i < key_values.size(); i++) {
			key_chunk.data[i].Append(key_values[i]);
			if (upper_bound) {
				if (i + 1 == key_values.size()) {
					key_chunk.data[i].Append(*upper_bound);
				} else {
					key_chunk.data[i].Append(key_values[i]);
				}
			}
		}
		ArenaAllocator arena(Allocator::Get(context));
		unsafe_vector<ARTKey> encoded_keys(key_count);
		index->GenerateKeys(arena, key_chunk, encoded_keys);
		optional_ptr<const ARTKey> upper_key = upper_bound ? &encoded_keys[1] : nullptr;
		auto max_count = upper_bound ? NumericLimits<idx_t>::Maximum() : STANDARD_VECTOR_SIZE;
		RowIdVectorOutput candidates(max_count);
		if (!index->Lookup(encoded_keys[0], candidates, upper_key)) {
			return false;
		}
		for (auto delta_type : {IndexDeltaType::DELETED_ROWS_IN_USE, IndexDeltaType::ADDED_DATA}) {
			auto delta = index.FindDelta(delta_type);
			if (delta && !delta->Lookup(encoded_keys[0], candidates, upper_key)) {
				return false;
			}
		}
		row_ids = candidates.TakeRows();
		found_index = true;
		break;
	}
	if (!found_index) {
		return false;
	}
	auto &local = LocalStorage::Get(transaction);
	if (row_ids.empty() && !local.GetStorage(storage)) {
		return true;
	}
	auto types = table.GetTypes();
	vector<StorageIndex> columns;
	for (idx_t i = 0; i < types.size(); i++) {
		columns.emplace_back(i);
	}
	if (include_row_id) {
		columns.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		types.push_back(LogicalType::ROW_TYPE);
	}
	DataChunk chunk;
	chunk.Initialize(context, types);
	if (!row_ids.empty()) {
		D_ASSERT(!filters.HasMultiColumnFilters());
		vector<ScanFilter> scan_filters;
		for (auto &filter : filters) {
			scan_filters.emplace_back(context, filter.GetIndex(), columns, filter.Filter());
		}
		ColumnFetchState fetch(context.GetContext());
		for (idx_t offset = 0; offset < row_ids.size(); offset += STANDARD_VECTOR_SIZE) {
			auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_ids.size() - offset);
			Vector ids(LogicalType::ROW_TYPE, data_ptr_cast(row_ids.data() + offset), count);
			chunk.Reset();
			storage.Fetch(transaction, chunk, columns, ids, count, fetch);
			SelectionVector selection;
			auto matches = chunk.size();
			for (auto &filter : scan_filters) {
				ColumnSegment::FilterSelection(selection, chunk.data[filter.scan_column_index.GetIndex()],
				                               *filter.filter_state, chunk.size(), matches);
			}
			if (matches != chunk.size()) {
				chunk.Slice(selection, matches);
			}
			callback(chunk);
		}
	}
	if (local.GetStorage(storage)) {
		TableScanState scan;
		scan.Initialize(columns, context, filters);
		local.InitializeScan(context.GetContext(), storage, scan.local_state, filters);
		while (true) {
			chunk.Reset();
			local.Scan(scan.local_state, columns, chunk);
			if (chunk.size() == 0) {
				break;
			}
			callback(chunk);
		}
	}
	return true;
}

static optional<hugeint_t> DeleteMetadata(ClientContext &context, DuckTableEntry &table, TableFilterSet &filters,
                                          optional_ptr<const QualifiedName> rule_name = nullptr) {
	optional<hugeint_t> deleted_rule;
	auto &storage = table.GetStorage();
	vector<unique_ptr<BoundConstraint>> constraints;
	unique_ptr<TableDeleteState> state;
	LocalAppendState delete_index_state {};
	auto types = table.GetTypes();
	vector<column_t> columns;
	for (idx_t i = 0; i < types.size(); i++) {
		columns.push_back(i);
	}
	auto remove = [&](DataChunk &chunk) {
		if (chunk.size() == 0) {
			return;
		}
		if (rule_name) {
			if (deleted_rule || chunk.size() != 1) {
				throw InvalidInputException("Duplicate SORTED BY rule for %s", rule_name->ToString());
			}
			deleted_rule = chunk.GetValue(0, 0).GetValue<hugeint_t>();
		}
		if (!state) {
			MarkWrite(context, table.catalog, DatabaseModificationType::DELETE_DATA);
			auto binder = Binder::CreateBinder(context);
			constraints = binder->BindConstraints(table);
			state = storage.InitializeDelete(table, context, constraints);
			if (storage.HasUniqueIndexes()) {
				storage.InitializeLocalStorage(delete_index_state, table, context, constraints);
			}
		}
		auto &row_ids = chunk.data.back();
		if (delete_index_state.storage) {
			DataChunk deleted_rows;
			deleted_rows.InitializeEmpty(types);
			deleted_rows.ReferenceColumns(chunk, columns);
			delete_index_state.storage->AppendToDeleteIndexes(row_ids, deleted_rows);
		}
		storage.Delete(*state, context, table, row_ids, chunk.size());
	};
	if (rule_name && TryScanMetadataIndex(context, table, {1, 2},
	                                      {SchemaPath(*rule_name), Value(rule_name->Name().GetIdentifierName())},
	                                      filters, remove, true)) {
		return deleted_rule;
	}
	ScanMetadata(context, table, remove, filters, true);
	return deleted_rule;
}

static optional<hugeint_t> ClearRule(ClientContext &context, DuckTableEntry &table, const QualifiedName &name) {
	auto filters = RuleFilters(SchemaPath(name), Value(name.Name().GetIdentifierName()));
	return DeleteMetadata(context, table, filters, name);
}

static void ClearProgress(ClientContext &context, Catalog &catalog, const hugeint_t &rule_id) {
	auto table = GetProgressTable(context, catalog);
	if (!table) {
		return;
	}
	auto filters = ProgressFilters(rule_id);
	DeleteMetadata(context, *table, filters);
}

// Rule reads and writes

static TableSortRule ReadRuleRow(DataChunk &chunk, idx_t row) {
	if (chunk.GetValue(0, row).IsNull() || chunk.GetValue(3, row).IsNull() || chunk.GetValue(5, row).IsNull() ||
	    chunk.GetValue(5, row).GetValue<uint16_t>() != SORT_FORMAT_VERSION) {
		throw InvalidInputException("Invalid or unsupported SORTED BY rule");
	}
	TableSortRule rule;
	rule.id = chunk.GetValue(0, row).GetValue<hugeint_t>();
	rule.version = chunk.GetValue(3, row).GetValue<uint64_t>();
	rule.keys = ReadStrings(chunk.GetValue(4, row));
	if (rule.version == 0 || rule.keys.empty()) {
		throw InvalidInputException("Invalid SORTED BY rule");
	}
	return rule;
}

static optional<TableSortRule> ReadRule(ClientContext &context, Catalog &catalog, const QualifiedName &name) {
	auto table = GetRuleTable(context, catalog);
	if (!table) {
		return nullopt;
	}
	optional<TableSortRule> result;
	auto schema = SchemaPath(name);
	auto table_name = Value(name.Name().GetIdentifierName());
	auto read = [&](DataChunk &chunk) {
		for (idx_t i = 0; i < chunk.size(); i++) {
			if (result) {
				throw InvalidInputException("Duplicate SORTED BY rule for %s", name.ToString());
			}
			result = ReadRuleRow(chunk, i);
		}
	};
	auto filters = RuleFilters(schema, table_name);
	if (!TryScanMetadataIndex(context, *table, {1, 2}, {schema, table_name}, filters, read)) {
		ScanMetadata(context, *table, read, filters);
	}
	return result;
}

optional<TableSortRule> SortMetadata::GetRule(ClientContext &context, TableCatalogEntry &table) {
	if (!table.IsDuckTable() || table.temporary || IsMetadataTable(table)) {
		return nullopt;
	}
	return ReadRule(context, table.catalog, table.schema.GetQualifiedName(table.name));
}

SortRuleMap SortMetadata::ReadRules(ClientContext &context, Catalog &catalog) {
	SortRuleMap result;
	auto table = GetRuleTable(context, catalog);
	if (!table) {
		return result;
	}
	ScanMetadata(context, *table, [&](DataChunk &chunk) {
		for (idx_t i = 0; i < chunk.size(); i++) {
			auto schema = chunk.GetValue(1, i);
			auto name = chunk.GetValue(2, i);
			if (schema.IsNull() || name.IsNull()) {
				throw InvalidInputException("Invalid SORTED BY rule name");
			}
			auto qualified_name = schema.GetValue<string>() + "." + SQLIdentifier(name.GetValue<string>());
			if (!result.emplace(std::move(qualified_name), ReadRuleRow(chunk, i)).second) {
				throw InvalidInputException("Duplicate SORTED BY rule");
			}
		}
	});
	return result;
}

optional_ptr<const TableSortRule> SortMetadata::GetRule(const SortRuleMap &rules, const TableCatalogEntry &table) {
	if (rules.empty()) {
		return nullptr;
	}
	auto name = table.schema.GetQualifiedName(table.name);
	name.StripCatalog();
	auto rule = rules.find(name.ToString());
	return rule == rules.end() ? nullptr : &rule->second;
}

static void WriteRule(ClientContext &context, Catalog &catalog, const QualifiedName &name, const TableSortRule &rule) {
	EnsureMetadataTables(context, catalog);
	auto &table = *GetRuleTable(context, catalog);
	auto schema = SchemaPath(name);
	ClearRule(context, table, name);
	MarkWrite(context, catalog, DatabaseModificationType::INSERT_DATA);
	InternalAppender appender(context, table);
	appender.AppendRow(Value::UUID(rule.id), schema, Value(name.Name().GetIdentifierName()),
	                   Value::UBIGINT(rule.version), StringList(rule.keys), Value::USMALLINT(SORT_FORMAT_VERSION));
	appender.Close();
}

// Rule DDL

bool SortMetadata::IsMetadataTable(const TableCatalogEntry &table) {
	auto path = table.schema.GetQualifiedName(table.name).Path();
	return path.size() >= 3 && path[1] == Identifier(SORT_SCHEMA);
}

void SortMetadata::VerifyTarget(TableCatalogEntry &table) {
	if (!table.IsDuckTable() || table.temporary || table.internal || table.catalog.IsSystemCatalog() ||
	    table.catalog.InMemory() || IsMetadataTable(table)) {
		throw BinderException("SORTED BY only supports persistent native user tables");
	}
	if (table.catalog.GetAttached().IsReadOnly()) {
		throw BinderException("Cannot change SORTED BY in a read-only database");
	}
}

static void TouchTableDefinition(ClientContext &context, DuckTableEntry &table) {
	MarkWrite(context, table.catalog, DatabaseModificationType::ALTER_TABLE);
	// A native catalog write makes auxiliary rule changes conflict with concurrent table DDL.
	SetCommentInfo info;
	info.entry_catalog_type = CatalogType::TABLE_ENTRY;
	info.comment_value = table.comment;
	info.SetQualifiedName(table.schema.GetQualifiedName(table.name));
	table.catalog.Alter(context, info);
}

TableSortRule SortMetadata::CreateRule(ClientContext &context, DuckTableEntry &table, const BoundSortKeys &keys) {
	VerifyTarget(table);
	D_ASSERT(!keys.sql.empty());
	TableSortRule rule {UUIDv4::GenerateRandomUUID(), 1, keys.sql};
	DropRule(context, table);
	WriteRule(context, table.catalog, table.schema.GetQualifiedName(table.name), rule);
	return rule;
}

TableSortRule SortMetadata::SetRule(ClientContext &context, DuckTableEntry &table, const BoundSortKeys &keys) {
	VerifyTarget(table);
	D_ASSERT(!keys.sql.empty());
	TouchTableDefinition(context, table);
	auto current = GetRule(context, table);
	if (current && current->keys == keys.sql) {
		return *current;
	}
	TableSortRule rule {UUIDv4::GenerateRandomUUID(), 1, keys.sql};
	if (current) {
		if (current->version == NumericLimits<uint64_t>::Maximum()) {
			throw InvalidInputException("SORTED BY rule version is exhausted");
		}
		rule.id = current->id;
		rule.version = current->version + 1;
		ClearProgress(context, table.catalog, current->id);
	}
	WriteRule(context, table.catalog, table.schema.GetQualifiedName(table.name), rule);
	return rule;
}

void SortMetadata::ResetRule(ClientContext &context, DuckTableEntry &table) {
	VerifyTarget(table);
	TouchTableDefinition(context, table);
	DropRule(context, table);
}

void SortMetadata::DropRule(ClientContext &context, TableCatalogEntry &table) {
	auto &catalog = table.catalog;
	if (!table.IsDuckTable() || table.temporary || IsMetadataTable(table) || catalog.IsSystemCatalog() ||
	    catalog.IsTemporaryCatalog() || catalog.InMemory() || !catalog.GetAttached().GetStorageManager().IsLoaded()) {
		return;
	}
	auto rules = GetRuleTable(context, table.catalog);
	if (!rules) {
		return;
	}
	auto id = ClearRule(context, *rules, table.schema.GetQualifiedName(table.name));
	if (id) {
		ClearProgress(context, table.catalog, *id);
	}
}

void SortMetadata::VerifyAlter(ClientContext &context, TableCatalogEntry &table, const AlterInfo &info) {
	if (info.type != AlterType::ALTER_TABLE) {
		return;
	}
	auto &alter = info.Cast<AlterTableInfo>();
	switch (alter.alter_table_type) {
	case AlterTableType::REMOVE_COLUMN:
	case AlterTableType::ALTER_COLUMN_TYPE:
	case AlterTableType::ADD_FIELD:
	case AlterTableType::REMOVE_FIELD:
	case AlterTableType::RENAME_FIELD:
		break;
	default:
		return;
	}
	auto rule = GetRule(context, table);
	if (!rule) {
		return;
	}
	auto column_name = alter.GetColumnName();
	if (!table.GetColumns().ColumnExists(column_name)) {
		return;
	}
	auto &column = table.GetColumns().GetColumn(column_name);
	if (column.Generated()) {
		return;
	}
	auto keys = BindSortKeySQL(context, table.GetColumns(), rule->keys);
	for (auto dependency : keys.dependencies) {
		if (dependency == column.Physical().index) {
			throw BinderException("RESET SORTED BY before dropping or changing the type of sorting column %s",
			                      column_name);
		}
	}
}

void SortMetadata::UpdateRuleForRename(ClientContext &context, Catalog &catalog, const QualifiedName &old_name,
                                       const AlterInfo &info) {
	if (info.type != AlterType::ALTER_TABLE) {
		return;
	}
	auto &alter = info.Cast<AlterTableInfo>();
	if (alter.alter_table_type != AlterTableType::RENAME_TABLE &&
	    alter.alter_table_type != AlterTableType::RENAME_COLUMN) {
		return;
	}
	auto rule = ReadRule(context, catalog, old_name);
	if (!rule) {
		return;
	}
	auto name = old_name;
	if (alter.alter_table_type == AlterTableType::RENAME_TABLE) {
		name = old_name.WithName(alter.Cast<RenameTableInfo>().new_table_name);
		auto &rules = *GetRuleTable(context, catalog);
		ClearRule(context, rules, old_name);
	} else {
		auto &rename = alter.Cast<RenameColumnInfo>();
		auto parser = Parser::GetBuiltinParser();
		bool changed = false;
		for (auto &sql : rule->keys) {
			bool key_changed = false;
			auto expression = parser.ParseSingleExpression(sql);
			ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
			    *expression, [&](ColumnRefExpression &reference) {
				    if (!reference.IsQualified() && reference.GetColumnName() == rename.old_name) {
					    reference.ColumnNamesMutable()[0] = rename.new_name;
					    key_changed = true;
				    }
			    });
			if (key_changed) {
				sql = expression->ToString();
				changed = true;
			}
		}
		if (!changed) {
			return;
		}
	}
	WriteRule(context, catalog, name, *rule);
}

// Progress reads and writes

static optional<SortGroupProgress> ReadProgressRow(DataChunk &chunk, idx_t row) {
	SortGroupProgress progress;
	progress.run_id = chunk.GetValue(2, row).GetValue<hugeint_t>();
	progress.row_start = chunk.GetValue(3, row).GetValue<row_t>();
	progress.row_count = chunk.GetValue(4, row).GetValue<idx_t>();
	progress.fingerprint = chunk.GetValue(5, row).GetValue<string>();
	if (progress.row_start < 0 || progress.row_count == 0 || progress.row_start >= MAX_ROW_ID ||
	    progress.row_count > idx_t(MAX_ROW_ID - progress.row_start) || progress.fingerprint.empty()) {
		return nullopt;
	}
	return progress;
}

vector<SortGroupProgress> SortMetadata::ReadProgress(ClientContext &context, TableCatalogEntry &table,
                                                     const TableSortRule &rule, bool vacuum_locked) {
	vector<SortGroupProgress> result;
	auto groups = GetProgressTable(context, table.catalog);
	if (!groups) {
		return result;
	}
	auto filters = ProgressFilters(rule.id);
	filters.PushFilter(ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL,
	                                                                                Value::UBIGINT(rule.version)));
	filters.PushFilter(ProjectionIndex(6), ExpressionFilter::CreateComparisonFilter(
	                                           ExpressionType::COMPARE_EQUAL, Value::USMALLINT(SORT_FORMAT_VERSION)));
	auto read = [&](DataChunk &chunk) {
		for (idx_t i = 0; i < chunk.size(); i++) {
			auto progress = ReadProgressRow(chunk, i);
			if (progress) {
				result.push_back(std::move(*progress));
			}
		}
	};
	auto upper = Value::BIGINT(NumericLimits<int64_t>::Maximum());
	if (!TryScanMetadataIndex(context, *groups, {0, 3},
	                          {Value::UUID(rule.id), Value::BIGINT(NumericLimits<int64_t>::Minimum())}, filters, read,
	                          false, upper, vacuum_locked)) {
		ScanMetadata(context, *groups, read, filters);
	}
	return result;
}

bool SortMetadata::WriteProgress(ClientContext &context, TableCatalogEntry &table, const TableSortRule &rule,
                                 const vector<SortGroupProgress> &groups) {
	auto current = GetRule(context, table);
	if (!current || current->id != rule.id || current->version != rule.version || current->keys != rule.keys) {
		return false;
	}
	unordered_set<row_t> starts;
	for (auto &group : groups) {
		if (group.row_start < 0 || group.row_start >= MAX_ROW_ID || group.row_count == 0 ||
		    group.row_count > idx_t(MAX_ROW_ID - group.row_start) || group.fingerprint.empty() ||
		    !starts.insert(group.row_start).second) {
			throw InvalidInputException("Invalid SORTED BY progress range");
		}
	}
	EnsureMetadataTables(context, table.catalog);
	ClearProgress(context, table.catalog, rule.id);
	auto &target = *GetProgressTable(context, table.catalog);
	MarkWrite(context, table.catalog, DatabaseModificationType::INSERT_DATA);
	InternalAppender appender(context, target);
	for (auto &group : groups) {
		appender.AppendRow(Value::UUID(rule.id), Value::UBIGINT(rule.version), Value::UUID(group.run_id),
		                   Value::BIGINT(group.row_start), Value::UBIGINT(group.row_count), Value(group.fingerprint),
		                   Value::USMALLINT(SORT_FORMAT_VERSION));
	}
	appender.Close();
	return true;
}

} // namespace duckdb
