#include "duckdb/transaction/wal_write_state.hpp"

#include "duckdb/catalog/catalog_entry/duck_index_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/chunk_info.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_version_manager.hpp"
#include "duckdb/storage/table/update_segment.hpp"
#include "duckdb/storage/write_ahead_log.hpp"
#include "duckdb/transaction/append_info.hpp"
#include "duckdb/transaction/delete_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/update_info.hpp"

namespace duckdb {

WALWriteState::WALWriteState(DuckTransaction &transaction_p, WriteAheadLog &log,
                             optional_ptr<StorageCommitState> commit_state)
    : transaction(transaction_p), log(log), commit_state(commit_state), current_table_entry(nullptr) {
}

void WALWriteState::SwitchTable(DuckTableEntry &table_entry, UndoFlags new_op) {
	if (current_table_entry.get() != &table_entry) {
		// write the current table to the log
		log.WriteSetTable(QualifiedName(table_entry.schema.GetSchemaPath(), table_entry.name));
		current_table_entry = table_entry;
	}
}

static unique_ptr<ParseInfo> ReadAlterInfo(data_ptr_t dataptr) {
	// the extra data after the entry
	auto extra_data_size = Load<idx_t>(dataptr);
	auto extra_data = data_ptr_cast(dataptr + sizeof(idx_t));

	MemoryStream source(extra_data, extra_data_size);
	BinaryDeserializer deserializer(source);
	deserializer.Begin();
	auto parse_info = deserializer.ReadProperty<unique_ptr<ParseInfo>>(101, "alter_info");
	deserializer.End();
	return parse_info;
}

//! Returns the ALTER TYPE whose converted values are written to the WAL, if the ALTER is one
static optional_ptr<const ChangeColumnTypeInfo> GetConvertedValuesInfo(DuckTableEntry &new_table,
                                                                       const AlterInfo &alter_info) {
	if (alter_info.type != AlterType::ALTER_TABLE ||
	    alter_info.Cast<AlterTableInfo>().alter_table_type != AlterTableType::ALTER_COLUMN_TYPE) {
		return nullptr;
	}
	auto &info = alter_info.Cast<AlterTableInfo>().Cast<ChangeColumnTypeInfo>();
	auto &type = new_table.GetColumn(info.column_path[0]).Type();
	if (!type.SupportsRegularUpdate() || type.InternalType() == PhysicalType::STRUCT) {
		// only the values of a column that is updated as a whole are written as an update
		return nullptr;
	}
	auto &storage_manager = new_table.GetStorage().GetAttached().GetStorageManager();
	if (storage_manager.HasStorageVersion() &&
	    StorageManager::IsPriorToVersion(StorageVersion::V2_0_0, storage_manager.GetStorageVersion())) {
		// older versions cannot replay updates that an ALTER of the same table follows
		return nullptr;
	}
	return &info;
}

idx_t WALWriteState::EstimatedAlterSize(CatalogEntry &entry, data_ptr_t dataptr) {
	auto &parent = entry.Parent();
	if (parent.type != CatalogType::TABLE_ENTRY || entry.type != CatalogType::TABLE_ENTRY || entry.temporary ||
	    parent.temporary) {
		return 0;
	}
	auto parse_info = ReadAlterInfo(dataptr);
	auto &new_table = parent.Cast<DuckTableEntry>();
	auto info = GetConvertedValuesInfo(new_table, parse_info->Cast<AlterInfo>());
	if (!info) {
		return 0;
	}
	// the converted values and their row ids, without compression
	auto &type = new_table.GetColumn(info->column_path[0]).Type();
	auto row_count = entry.Cast<DuckTableEntry>().GetStorage().GetNextRowId();
	auto value_size = GetTypeIdSize(type.InternalType()) + sizeof(row_t);
	auto &column = new_table.GetColumn(info->column_path[0]);
	// another ALTER can hold the lock of the table statistics until it has converted all rows, so use the row groups
	auto stats = BaseStatistics::CreateEmpty(type).ToUnique();
	auto collection = new_table.GetStorage().GetRowGroupCollection();
	for (idx_t i = 0; i < collection->GetRowGroupCount(); i++) {
		collection->GetRowGroup(UnsafeNumericCast<int64_t>(i))->MergeIntoStatistics(column.StorageOid(), *stats);
	}
	if (stats->GetStatsType() == StatisticsType::STRING_STATS && StringStats::HasMaxStringLength(*stats)) {
		// the longest string bounds the size of every string
		value_size += StringStats::MaxStringLength(*stats);
	}
	return row_count * value_size;
}

void WALWriteState::WriteAlterColumnType(DuckTableEntry &old_table, DuckTableEntry &new_table,
                                         const ChangeColumnTypeInfo &info) {
	// Replaying the conversion would run its expression again, which can give other values than this run did
	// (settings, volatile functions, casts of extensions that are not loaded). Write the converted values instead: as
	// a column that is added, filled, used as the conversion and dropped again.
	auto data = info.GetAlterEntryData();
	auto &column = new_table.GetColumn(info.column_path[0]);
	string values_name = "__duckdb_alter_type_values";
	while (old_table.ColumnExists(Identifier(values_name))) {
		values_name += "_";
	}
	const Identifier values_identifier(values_name);

	AddColumnInfo add_values(data, ColumnDefinition(values_identifier, column.Type()), false, AddColumnConstraints());
	log.WriteAlter(old_table, add_values);

	log.WriteSetTable(QualifiedName(old_table.schema.GetSchemaPath(), old_table.name));
	current_table_entry = nullptr;
	// the values and their validity are separate updates, as they are for an UPDATE
	const vector<column_t> values_column {old_table.GetColumns().PhysicalColumnCount()};
	const vector<column_t> validity_column {values_column[0], 0};
	DataChunk validity_chunk;
	validity_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BOOLEAN, LogicalType::ROW_TYPE});
	new_table.GetStorage().ScanColumnWithRowIds(
	    column.StorageOid(), old_table.GetStorage().GetNextRowId(), [&](DataChunk &chunk) {
		    // the row ids stay a sequence
		    chunk.data[0].Flatten();
		    log.WriteUpdate(chunk, values_column);

		    validity_chunk.Reset();
		    auto validity_writer = FlatVector::Writer<bool>(validity_chunk.data[0], chunk.size());
		    auto validity = chunk.data[0].Validity();
		    for (idx_t i = 0; i < validity.size(); i++) {
			    if (validity.IsValid(i)) {
				    validity_writer.WriteValue(true);
			    } else {
				    validity_writer.WriteNull();
			    }
		    }
		    validity_chunk.data[1].Reference(chunk.data[1]);
		    validity_chunk.CheckCardinality(chunk.size());
		    log.WriteUpdate(validity_chunk, validity_column);
	    });

	ChangeColumnTypeInfo use_values(data, info.column_path, column.Type(),
	                                make_uniq<ColumnRefExpression>(values_identifier));
	log.WriteAlter(old_table, use_values);

	RemoveColumnInfo drop_values(data, values_name, false, false);
	log.WriteAlter(old_table, drop_values);
}

void WALWriteState::WriteCatalogEntry(CatalogEntry &entry, data_ptr_t dataptr) {
	if (entry.temporary || entry.Parent().temporary) {
		return;
	}

	// look at the type of the parent entry
	auto &parent = entry.Parent();

	switch (parent.type) {
	case CatalogType::TRIGGER_ENTRY:
		D_ASSERT(entry.type != CatalogType::RENAMED_ENTRY);
		if (entry.type == parent.type) {
			// Column-rename propagation from the owning ALTER TABLE — the ALTER_INFO record
			// already covers this on replay; writing a second CREATE_TRIGGER would be redundant.
			return;
		}
		log.WriteCreateTrigger(parent.Cast<TriggerCatalogEntry>());
		break;
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
	case CatalogType::INDEX_ENTRY:
	case CatalogType::SEQUENCE_ENTRY:
	case CatalogType::TYPE_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		if (entry.type == CatalogType::RENAMED_ENTRY || entry.type == parent.type) {
			// ALTER statement
			auto parse_info = ReadAlterInfo(dataptr);
			auto &alter_info = parse_info->Cast<AlterInfo>();
			if (parent.type == CatalogType::TABLE_ENTRY) {
				auto &new_table = parent.Cast<DuckTableEntry>();
				auto convert_info = GetConvertedValuesInfo(new_table, alter_info);
				if (convert_info) {
					WriteAlterColumnType(entry.Cast<DuckTableEntry>(), new_table, *convert_info);
					break;
				}
			}
			log.WriteAlter(entry, alter_info);
		} else {
			switch (parent.type) {
			case CatalogType::TABLE_ENTRY:
				// CREATE TABLE statement
				log.WriteCreateTable(parent.Cast<TableCatalogEntry>());
				break;
			case CatalogType::VIEW_ENTRY:
				// CREATE VIEW statement
				log.WriteCreateView(parent.Cast<ViewCatalogEntry>());
				break;
			case CatalogType::INDEX_ENTRY:
				// CREATE INDEX statement
				log.WriteCreateIndex(parent.Cast<IndexCatalogEntry>());
				break;
			case CatalogType::SEQUENCE_ENTRY:
				// CREATE SEQUENCE statement
				log.WriteCreateSequence(parent.Cast<SequenceCatalogEntry>());
				break;
			case CatalogType::TYPE_ENTRY:
				// CREATE TYPE statement
				log.WriteCreateType(parent.Cast<TypeCatalogEntry>());
				break;
			case CatalogType::MACRO_ENTRY:
				log.WriteCreateMacro(parent.Cast<ScalarMacroCatalogEntry>());
				break;
			case CatalogType::TABLE_MACRO_ENTRY:
				log.WriteCreateTableMacro(parent.Cast<TableMacroCatalogEntry>());
				break;
			default:
				throw InternalException("Don't know how to create this type!");
			}
		}
		break;
	case CatalogType::SCHEMA_ENTRY:
		if (entry.type == CatalogType::RENAMED_ENTRY || entry.type == CatalogType::SCHEMA_ENTRY) {
			// ALTER TABLE statement, skip it
			return;
		}
		log.WriteCreateSchema(parent.Cast<SchemaCatalogEntry>());
		break;
	case CatalogType::RENAMED_ENTRY:
		// This is a rename, nothing needs to be done for this
		break;
	case CatalogType::DELETED_ENTRY:
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY: {
			auto &table_entry = entry.Cast<DuckTableEntry>();
			D_ASSERT(table_entry.IsDuckTable());
			log.WriteDropTable(table_entry);
			break;
		}
		case CatalogType::SCHEMA_ENTRY:
			log.WriteDropSchema(entry.Cast<SchemaCatalogEntry>());
			break;
		case CatalogType::VIEW_ENTRY:
			log.WriteDropView(entry.Cast<ViewCatalogEntry>());
			break;
		case CatalogType::SEQUENCE_ENTRY:
			log.WriteDropSequence(entry.Cast<SequenceCatalogEntry>());
			break;
		case CatalogType::MACRO_ENTRY:
			log.WriteDropMacro(entry.Cast<ScalarMacroCatalogEntry>());
			break;
		case CatalogType::TABLE_MACRO_ENTRY:
			log.WriteDropTableMacro(entry.Cast<TableMacroCatalogEntry>());
			break;
		case CatalogType::TYPE_ENTRY:
			log.WriteDropType(entry.Cast<TypeCatalogEntry>());
			break;
		case CatalogType::INDEX_ENTRY: {
			log.WriteDropIndex(entry.Cast<IndexCatalogEntry>());
			break;
		}
		case CatalogType::TRIGGER_ENTRY:
			log.WriteDropTrigger(entry.Cast<TriggerCatalogEntry>());
			break;
		case CatalogType::RENAMED_ENTRY:
		case CatalogType::PREPARED_STATEMENT:
		case CatalogType::SCALAR_FUNCTION_ENTRY:
		case CatalogType::DEPENDENCY_ENTRY:
		case CatalogType::SECRET_ENTRY:
		case CatalogType::SECRET_TYPE_ENTRY:
		case CatalogType::SECRET_FUNCTION_ENTRY:
			// do nothing, prepared statements and scalar functions aren't persisted to disk
			break;
		default:
			throw InternalException("Don't know how to drop this type!");
		}
		break;
	case CatalogType::PREPARED_STATEMENT:
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::COPY_FUNCTION_ENTRY:
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
	case CatalogType::COLLATION_ENTRY:
	case CatalogType::COORDINATE_SYSTEM_ENTRY:
	case CatalogType::DEPENDENCY_ENTRY:
	case CatalogType::SECRET_ENTRY:
	case CatalogType::SECRET_TYPE_ENTRY:
	case CatalogType::SECRET_FUNCTION_ENTRY:
		// do nothing, these entries are not persisted to disk
		break;
	default:
		throw InternalException("UndoBuffer - don't know how to write this entry to the WAL");
	}
}

void WALWriteState::WriteDelete(DeleteInfo &info) {
	// switch to the current table, if necessary
	SwitchTable(*info.table, UndoFlags::DELETE_TUPLE);

	if (!delete_chunk) {
		delete_chunk = make_uniq<DataChunk>();
		vector<LogicalType> delete_types = {LogicalType::ROW_TYPE};
		delete_chunk->Initialize(Allocator::DefaultAllocator(), delete_types);
	}
	auto rows = FlatVector::GetDataMutable<row_t>(delete_chunk->data[0]);
	if (info.is_consecutive) {
		for (idx_t i = 0; i < info.count; i++) {
			rows[i] = UnsafeNumericCast<int64_t>(info.base_row + i);
		}
	} else {
		auto delete_rows = info.GetRows();
		for (idx_t i = 0; i < info.count; i++) {
			rows[i] = UnsafeNumericCast<int64_t>(info.base_row) + delete_rows[i];
		}
	}
	delete_chunk->SetChildCardinality(info.count);
	log.WriteDelete(*delete_chunk);
}

void WALWriteState::WriteUpdate(UpdateInfo &info) {
	// switch to the current table, if necessary
	auto &column_data = info.segment->column_data;

	SwitchTable(*info.table, UndoFlags::UPDATE_TUPLE);

	// reuse or initialize a compact update chunk sized for this update
	const LogicalType validity_type(LogicalType::BOOLEAN);
	const auto &update_type = column_data.type.id() == LogicalTypeId::VALIDITY ? validity_type : column_data.type;
	if (update_chunk && update_chunk->GetCapacity() >= info.N &&
	    update_chunk->data[0].GetType().EqualsIncludingCollation(update_type)) {
		update_chunk->Reset();
	} else {
		if (!update_chunk) {
			update_chunk = make_uniq<DataChunk>();
		} else {
			update_chunk->Destroy();
		}
		vector<LogicalType> update_types = {update_type, LogicalType::ROW_TYPE};
		update_chunk->Initialize(Allocator::DefaultAllocator(), update_types, UpdateInfo::GetCompactCapacity(info.N));
	}

	// fetch only this transaction's updated values densely into the chunk
	info.segment->FetchCommitted(info, update_chunk->data[0]);

	// write the dense row ids into the chunk
	{
		auto tuples = info.GetTuples();
		auto row_id_writer = FlatVector::Writer<row_t>(update_chunk->data[1], info.N);
		idx_t start = info.row_group_start + info.vector_index * STANDARD_VECTOR_SIZE;
		for (idx_t i = 0; i < info.N; i++) {
			row_id_writer.WriteValue(UnsafeNumericCast<row_t>(start + tuples[i]));
		}
	}
	update_chunk->CheckCardinality(info.N);

	// construct the column index path
	vector<column_t> column_indexes;
	reference<const ColumnData> current_column_data = column_data;
	while (current_column_data.get().HasParent()) {
		column_indexes.push_back(current_column_data.get().column_index);
		current_column_data = current_column_data.get().Parent();
	}
	column_indexes.push_back(info.column_index);
	std::reverse(column_indexes.begin(), column_indexes.end());

	log.WriteUpdate(*update_chunk, column_indexes);
}

//! Whether the sequence was dropped by a committed transaction or by this one, so the WAL holds its DROP and
//! replaying a value of it would fail or apply to a new sequence of the same name
static bool SequenceIsDropped(const DuckTransaction &transaction, SequenceCatalogEntry &sequence) {
	D_ASSERT(sequence.set);
	CatalogTransaction commit_txn(sequence.catalog.GetDatabase(), transaction.GetTransactionId(),
	                              VisibilityBound::AllCommitted());
	auto current = sequence.set->GetEntry(commit_txn, sequence.name);
	return !current || current->oid != sequence.oid;
}

void WALWriteState::CommitEntry(UndoFlags type, data_ptr_t data) {
	switch (type) {
	case UndoFlags::CATALOG_ENTRY: {
		// set the commit timestamp of the catalog entry to the given id
		auto catalog_entry = Load<CatalogEntry *>(data);
		D_ASSERT(catalog_entry->HasParent());
		// push the catalog update to the WAL
		WriteCatalogEntry(*catalog_entry, data + sizeof(CatalogEntry *));
		break;
	}
	case UndoFlags::INSERT_TUPLE: {
		// append:
		auto info = reinterpret_cast<AppendInfo *>(data);
		if (!info->table->GetStorage().IsTemporary()) {
			info->table->GetStorage().WriteToLog(log, info->start_row, info->count, commit_state.get());
		}
		break;
	}
	case UndoFlags::DELETE_TUPLE: {
		// deletion:
		auto info = reinterpret_cast<DeleteInfo *>(data);
		if (!info->table->GetStorage().IsTemporary()) {
			WriteDelete(*info);
		}
		break;
	}
	case UndoFlags::UPDATE_TUPLE: {
		// update:
		auto info = reinterpret_cast<UpdateInfo *>(data);
		// update infos without updates were replaced by a larger update info
		if (info->N > 0 && !info->segment->column_data.GetTableInfo().IsTemporary()) {
			WriteUpdate(*info);
		}
		break;
	}
	case UndoFlags::ATTACHED_DATABASE:
	case UndoFlags::UPDATE_ROWS:
		break;
	case UndoFlags::SEQUENCE_VALUE: {
		auto info = Load<SequenceValue *>(data);
		if (!SequenceIsDropped(transaction, *info->entry)) {
			log.WriteSequenceValue(*info);
		}
		break;
	}
	default:
		throw InternalException("UndoBuffer - don't know how to commit this type!");
	}
}

} // namespace duckdb
