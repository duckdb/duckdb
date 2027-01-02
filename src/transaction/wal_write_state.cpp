#include "duckdb/transaction/wal_write_state.hpp"
#include "duckdb/common/vector/vector_writer.hpp"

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
#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/storage/data_table.hpp"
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

WALWriteState::~WALWriteState() {
	D_ASSERT(Exception::UncaughtException() || pending_tables.empty());
}

void WALWriteState::SwitchTable(DuckTableEntry &table_entry) {
	if (current_table_entry.get() != &table_entry) {
		// write the current table to the log
		log.WriteSetTable(QualifiedName(table_entry.schema.GetSchemaPath(), table_entry.name));
		current_table_entry = table_entry;
	}
}

WALWriteState::PendingTableWrites &WALWriteState::GetOrCreateTableWrites(DuckTableEntry &table_entry) {
	for (auto &entry : pending_tables) {
		if (&entry.table.get() == &table_entry) {
			return entry;
		}
	}
	pending_tables.emplace_back(table_entry);
	return pending_tables.back();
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
			// ALTER statement, read the extra data after the entry
			auto extra_data_size = Load<idx_t>(dataptr);
			auto extra_data = data_ptr_cast(dataptr + sizeof(idx_t));

			MemoryStream source(extra_data, extra_data_size);
			BinaryDeserializer deserializer(source);
			deserializer.Begin();
			auto parse_info = deserializer.ReadProperty<unique_ptr<ParseInfo>>(101, "alter_info");
			deserializer.End();

			auto &alter_info = parse_info->Cast<AlterInfo>();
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

static bool MatchesColumnPath(const ColumnData &column_data, idx_t top_col, const vector<column_t> &path) {
	D_ASSERT(!path.empty());
	if (path[0] != top_col) {
		return false;
	}
	if (!column_data.HasParent()) {
		return path.size() == 1;
	}
	idx_t idx = path.size();
	reference<const ColumnData> current = column_data;
	while (current.get().HasParent()) {
		if (idx <= 1) {
			return false;
		}
		--idx;
		if (path[idx] != current.get().column_index) {
			return false;
		}
		current = current.get().Parent();
	}
	return idx == 1;
}

static vector<column_t> BuildColumnPath(const ColumnData &column_data, idx_t top_col) {
	vector<column_t> column_indexes;
	reference<const ColumnData> current = column_data;
	while (current.get().HasParent()) {
		column_indexes.push_back(current.get().column_index);
		current = current.get().Parent();
	}
	column_indexes.push_back(top_col);
	std::reverse(column_indexes.begin(), column_indexes.end());
	return column_indexes;
}

void WALWriteState::FlushUpdate(DuckTableEntry &table_entry, PendingUpdate &pending_update) {
	if (pending_update.chunk->size() == 0) {
		return;
	}
	SwitchTable(table_entry);
	log.WriteUpdate(*pending_update.chunk, pending_update.column_path);
	pending_update.chunk->Reset();
}

void WALWriteState::FlushTable(PendingTableWrites &table_writes) {
	// Flush updates on this table first so an update to a row always precedes its delete.
	for (auto &pending_update : table_writes.updates) {
		FlushUpdate(table_writes.table.get(), pending_update);
	}
	if (table_writes.delete_chunk && table_writes.delete_chunk->size() > 0) {
		SwitchTable(table_writes.table.get());
		log.WriteDelete(*table_writes.delete_chunk);
		table_writes.delete_chunk->Reset();
	}
}

void WALWriteState::Flush() {
	for (auto &table_writes : pending_tables) {
		FlushTable(table_writes);
	}
	pending_tables.clear();
}

void WALWriteState::WriteDelete(DeleteInfo &info) {
	D_ASSERT(info.count > 0 && info.count <= STANDARD_VECTOR_SIZE);
	auto &table_writes = GetOrCreateTableWrites(*info.table);
	if (!table_writes.delete_chunk) {
		table_writes.delete_chunk = make_uniq<DataChunk>();
		vector<LogicalType> delete_types = {LogicalType::ROW_TYPE};
		table_writes.delete_chunk->Initialize(Allocator::DefaultAllocator(), delete_types,
		                                      UpdateInfo::GetCompactCapacity(info.count));
	}
	auto &delete_chunk = *table_writes.delete_chunk;
	auto offset = delete_chunk.size();
	if (offset + info.count > STANDARD_VECTOR_SIZE) {
		FlushTable(table_writes);
		offset = 0;
	}
	auto new_size = offset + info.count;
	delete_chunk.data[0].Reserve(new_size);
	auto writer = FlatVector::Writer<row_t>(delete_chunk.data[0], info.count, offset);
	if (info.is_consecutive) {
		for (idx_t i = 0; i < info.count; i++) {
			writer.WriteValue(UnsafeNumericCast<row_t>(info.base_row + i));
		}
	} else {
		auto delete_rows = info.GetRows();
		for (idx_t i = 0; i < info.count; i++) {
			writer.WriteValue(UnsafeNumericCast<row_t>(info.base_row + delete_rows[i]));
		}
	}
}

void WALWriteState::WriteUpdate(UpdateInfo &info) {
	D_ASSERT(info.N > 0 && info.N <= STANDARD_VECTOR_SIZE);
	auto &column_data = info.segment->column_data;
	const LogicalType validity_type(LogicalType::BOOLEAN);
	const auto &update_type = column_data.type.id() == LogicalTypeId::VALIDITY ? validity_type : column_data.type;

	auto &table_writes = GetOrCreateTableWrites(*info.table);
	optional_ptr<PendingUpdate> pending_update;
	for (auto &candidate : table_writes.updates) {
		if (MatchesColumnPath(column_data, info.column_index, candidate.column_path)) {
			pending_update = candidate;
			break;
		}
	}
	if (!pending_update) {
		auto chunk = make_uniq<DataChunk>();
		vector<LogicalType> update_types = {update_type, LogicalType::ROW_TYPE};
		chunk->Initialize(Allocator::DefaultAllocator(), update_types, UpdateInfo::GetCompactCapacity(info.N));
		table_writes.updates.emplace_back(BuildColumnPath(column_data, info.column_index), std::move(chunk));
		pending_update = table_writes.updates.back();
	}

	auto &chunk = *pending_update->chunk;
	D_ASSERT(chunk.data[0].GetType().EqualsIncludingCollation(update_type));

	auto offset = chunk.size();
	if (offset + info.N > STANDARD_VECTOR_SIZE) {
		FlushUpdate(*info.table, *pending_update);
		offset = 0;
	}
	auto new_size = offset + info.N;
	chunk.data[0].Reserve(new_size);
	chunk.data[1].Reserve(new_size);

	// fetch only this transaction's updated values densely into the chunk
	info.segment->FetchCommitted(info, chunk.data[0], offset);

	// write the dense row ids into the chunk
	{
		auto tuples = info.GetTuples();
		auto row_id_writer = FlatVector::Writer<row_t>(chunk.data[1], info.N, offset);
		idx_t start = info.row_group_start + info.vector_index * STANDARD_VECTOR_SIZE;
		for (idx_t i = 0; i < info.N; i++) {
			row_id_writer.WriteValue(UnsafeNumericCast<row_t>(start + tuples[i]));
		}
	}
	chunk.CheckCardinality(new_size);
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
		Flush();
		current_table_entry = nullptr;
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
			Flush();
			current_table_entry = nullptr;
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
			Flush();
			log.WriteSequenceValue(*info);
		}
		break;
	}
	default:
		throw InternalException("UndoBuffer - don't know how to commit this type!");
	}
}

} // namespace duckdb
