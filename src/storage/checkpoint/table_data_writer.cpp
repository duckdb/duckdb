#include "duckdb/storage/checkpoint/table_data_writer.hpp"
#include "duckdb/common/shared_ptr_ipp.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/storage/checkpoint/pending_publication.hpp"
#include "duckdb/storage/checkpoint/table_index_writer.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/storage/checkpoint/table_data_reader.hpp"
#include "duckdb/storage/index_storage_info.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/storage/table/table_statistics.hpp"
#include "duckdb/storage/data_table.hpp"

namespace duckdb {

TableDataWriter::TableDataWriter(TableCatalogEntry &table_p, Context &context_p)
    : table(table_p.Cast<DuckTableEntry>()), context(context_p) {
	D_ASSERT(table_p.IsDuckTable());

	auto storage_compatibility = StorageCompatibility::FromDatabase(table_p.ParentCatalog().GetAttached());
	if (storage_compatibility.storage_version < StorageVersion::V1_4_4) {
		// older storage versions require legacy start row to be written
		require_legacy_start_row = true;
	}
	can_persist_rowid_gaps = storage_compatibility.CanPersistRowIdGaps();
}

TableDataWriter::~TableDataWriter() {
}

void TableDataWriter::WriteTableData(Serializer &metadata_serializer) {
	// start scanning the table and append the data to the uncompressed segments
	table.GetStorage().Checkpoint(*this, metadata_serializer);
}

void TableDataWriter::AddPendingPublication(unique_ptr<PendingPublication> publication) {
	throw InternalException("This table writer does not support deferred publication");
}

void TableDataWriter::AddRowGroup(RowGroupPointer &&row_group_pointer, unique_ptr<RowGroupWriter> writer) {
	row_group_pointers.push_back(std::move(row_group_pointer));
}

AttachedDatabase &TableDataWriter::GetAttached() {
	return table.ParentCatalog().GetAttached();
}

DatabaseInstance &TableDataWriter::GetDatabase() {
	return table.ParentCatalog().GetDatabase();
}

unique_ptr<TaskExecutor> TableDataWriter::CreateTaskExecutor() {
	return make_uniq<TaskExecutor>(context);
}

Context &TableDataWriter::GetContext() const {
	return context;
}

SingleFileTableDataWriter::SingleFileTableDataWriter(SingleFileCheckpointWriter &checkpoint_manager,
                                                     TableCatalogEntry &table, MetadataWriter &table_data_writer,
                                                     MetadataWriter &stats_writer)
    : TableDataWriter(table, checkpoint_manager.GetContext()), checkpoint_manager(checkpoint_manager),
      table_data_writer(table_data_writer), stats_writer(stats_writer) {
}

unique_ptr<RowGroupWriter> SingleFileTableDataWriter::GetRowGroupWriter() {
	return make_uniq<SingleFileRowGroupWriter>(table, checkpoint_manager.partial_block_manager, *this,
	                                           table_data_writer);
}

CheckpointOptions SingleFileTableDataWriter::GetCheckpointOptions() const {
	return checkpoint_manager.GetCheckpointOptions();
}

MetadataManager &SingleFileTableDataWriter::GetMetadataManager() {
	return checkpoint_manager.GetMetadataManager();
}

void SingleFileTableDataWriter::WriteUnchangedTable(MetaBlockPointer pointer,
                                                    const vector<MetaBlockPointer> &metadata_pointers, idx_t total_rows,
                                                    idx_t next_row_id) {
	existing_pointer = pointer;
	existing_pointers = metadata_pointers;
	existing_rows = total_rows;
	existing_next_row_id = next_row_id;
	auto &metadata_manager = GetMetadataManager();
	relocate_header = Settings::Get<ExperimentalRelocateTableHeadersSetting>(GetDatabase()) &&
	                  metadata_manager.SeparatesPools() && !metadata_manager.InAttachPool(pointer) &&
	                  checkpoint_manager.ReserveHeaderRelocation(metadata_pointers.size());
}

void SingleFileTableDataWriter::VerifyRelocatedHeader(RowGroupCollection &collection,
                                                      const vector<RowGroupPointer> &pointers) {
	idx_t row_group_idx = 0;
	for (auto &node : collection.GetRowGroups()->SegmentNodes()) {
		if (row_group_idx >= pointers.size()) {
			break;
		}
		auto &pointer = pointers[row_group_idx];
		auto &row_group = node.GetNode();
		if (node.GetRowStart() != pointer.row_start || row_group.count != pointer.tuple_count ||
		    row_group.GetColumnStartPointers() != pointer.data_pointers) {
			throw InternalException("Row group %llu of an unchanged table differs on disk from memory", row_group_idx);
		}
		row_group_idx++;
	}
	if (row_group_idx != pointers.size()) {
		throw InternalException("An unchanged table has %llu row groups on disk but %llu in memory", pointers.size(),
		                        row_group_idx);
	}
}

MetaBlockPointer SingleFileTableDataWriter::WriteTableHeader(const TableStatistics &stats,
                                                             vector<RowGroupPointer> &pointers,
                                                             RowGroupCollection &collection, Serializer &serializer) {
	auto supports_per_column_writes = collection.SupportsPerColumnWrites();
	// store the current position in the metadata writer: this is where the table's header starts
	auto pointer = stats_writer.GetMetaBlockPointer();
	vector<MetaBlockPointer> written_pointers;
	stats_writer.SetWrittenPointers(written_pointers);

	// Serialize statistics as a single unit
	BinarySerializer stats_serializer(stats_writer, serializer.GetOptions());
	stats_serializer.Begin();
	stats.Serialize(stats_serializer);
	stats_serializer.End();

	// now start writing the row group pointers to disk
	stats_writer.Write<uint64_t>(pointers.size());
	// loading reads only the statistics, so long row group lists go to the default pool or to blocks of their own
	auto sub_block_size = stats_writer.GetManager().GetMetadataBlockSize();
	auto own_blocks_size = sub_block_size * MetadataManager::METADATA_BLOCK_COUNT / 2;
	MemoryStream list_start;
	bool own_blocks = false;
	for (auto &row_group_pointer : pointers) {
		// Each RowGroup is its own unit
		BinarySerializer row_group_serializer(own_blocks ? static_cast<WriteStream &>(stats_writer) : list_start,
		                                      serializer.GetOptions());
		row_group_serializer.Begin();
		RowGroup::Serialize(row_group_pointer, row_group_serializer, supports_per_column_writes);
		row_group_serializer.End();
		if (!own_blocks && list_start.GetPosition() >= own_blocks_size) {
			own_blocks = true;
			stats_writer.SetOwnBlocks(true);
			stats_writer.WriteData(list_start.GetData(), list_start.GetPosition());
		}
	}
	if (own_blocks) {
		stats_writer.EndChain();
		stats_writer.SetOwnBlocks(false);
	} else if (list_start.GetPosition() > sub_block_size) {
		stats_writer.SetPool(MetadataPool::DEFAULT);
		stats_writer.WriteData(list_start.GetData(), list_start.GetPosition());
		stats_writer.EndChain();
		stats_writer.SetPool(MetadataPool::ATTACH);
	} else {
		stats_writer.WriteData(list_start.GetData(), list_start.GetPosition());
	}
	stats_writer.SetWrittenPointers(nullptr);
	collection.FinalizeCheckpoint(pointer, written_pointers);
	return pointer;
}

void SingleFileTableDataWriter::PrepareColumnMetadata(const vector<idx_t> &written_row_groups) {
	D_ASSERT(column_metadata.empty());
	column_metadata.resize(written_row_groups.size());
	for (idx_t column_idx = 0; column_idx < written_row_groups.size(); column_idx++) {
		column_metadata[column_idx].total_row_groups = written_row_groups[column_idx];
	}
}

MetadataWriter &SingleFileTableDataWriter::GetColumnMetadataWriter(ColumnMetadataState &column) {
	// the first row groups stay row-major, so that queries reading only the start of a table touch few blocks
	static constexpr idx_t ROW_MAJOR_ROW_GROUPS = 8;
	if (!column.writer && column.written_row_groups >= ROW_MAJOR_ROW_GROUPS) {
		// a column whose remaining metadata fills half a metadata block or more gets blocks of its own
		auto &manager = table_data_writer.GetManager();
		auto min_bytes = manager.GetMetadataBlockSize() * MetadataManager::METADATA_BLOCK_COUNT / 2;
		auto remaining = column.total_row_groups - column.written_row_groups;
		if (column.written_bytes * remaining >= min_bytes * column.written_row_groups) {
			column.writer = make_uniq<MetadataWriter>(manager, nullptr, MetadataPool::DEFAULT, true);
		}
	}
	return column.writer ? *column.writer : table_data_writer;
}

MetadataWriter &SingleFileTableDataWriter::StartColumnMetadata(idx_t column_idx) {
	if (column_idx >= column_metadata.size()) {
		return table_data_writer;
	}
	auto &column = column_metadata[column_idx];
	auto &writer = GetColumnMetadataWriter(column);
	column.start_bytes = writer.GetTotalWritten();
	return writer;
}

void SingleFileTableDataWriter::FinishColumnMetadata(idx_t column_idx) {
	if (column_idx >= column_metadata.size()) {
		return;
	}
	auto &column = column_metadata[column_idx];
	auto &writer = column.writer ? *column.writer : table_data_writer;
	column.written_bytes += writer.GetTotalWritten() - column.start_bytes;
	column.written_row_groups++;
	if (column.writer) {
		// wide tables have many column writers, so only the one in use keeps its block pinned
		column.writer->Unpin();
	}
}

void SingleFileTableDataWriter::FlushColumnMetadata() {
	for (auto &column : column_metadata) {
		if (column.writer) {
			column.writer->Flush();
		}
	}
	column_metadata.clear();
}

unique_ptr<TableIndexWriter> SingleFileTableDataWriter::GetTableIndexWriter(StorageVersion version) {
	return make_uniq<SingleFileTableIndexWriter>(checkpoint_manager, version);
}

bool SingleFileTableDataWriter::CanDeferPublication() const {
	return !GetRebuildIndexes();
}

void SingleFileTableDataWriter::AddPendingPublication(unique_ptr<PendingPublication> publication) {
	D_ASSERT(CanDeferPublication());
	checkpoint_manager.AddPendingPublication(std::move(publication));
}

void SingleFileTableDataWriter::FlushPartialBlocks() {
	checkpoint_manager.partial_block_manager.FlushPartialBlocks(checkpoint_manager.GetContext());
}

void SingleFileTableDataWriter::FinalizeTable(const TableStatistics &global_stats, DataTableInfo &info,
                                              RowGroupCollection &collection,
                                              const vector<shared_ptr<const IndexStorageInfo>> &index_infos,
                                              Serializer &serializer) {
	MetaBlockPointer pointer;
	idx_t total_rows;
	idx_t next_row_id;
	auto debug_verify_blocks = Settings::Get<DebugVerifyBlocksSetting>(GetDatabase());
	FlushColumnMetadata();
	auto &metadata_manager = checkpoint_manager.GetMetadataManager();
	if (relocate_header && !collection.GetRowGroups()->AllRowGroupsLoaded()) {
		// row group pointers that are still to be loaded are read from the header on disk, which must stay
		relocate_header = false;
	}
	if (!existing_pointer.IsValid()) {
		pointer = WriteTableHeader(global_stats, row_group_pointers, collection, serializer);
		total_rows = 0;
		next_row_id = 0;
		for (auto &row_group_pointer : row_group_pointers) {
			total_rows += row_group_pointer.tuple_count;
			auto row_group_end = row_group_pointer.row_start + row_group_pointer.tuple_count;
			if (row_group_end > next_row_id) {
				next_row_id = row_group_end;
			}
		}
	} else if (relocate_header) {
		// read the header of the unchanged table from disk and write it again, which keeps its statistics as they are
		auto bound_info = Binder::BindCreateTableCheckpoint(table.GetInfo(), table.schema);
		vector<RowGroupPointer> existing_row_groups;
		MetadataReader reader(metadata_manager, existing_pointer);
		TableDataReader data_reader(reader, *bound_info, existing_pointer);
		data_reader.ReadTableData();
		for (idx_t row_group = 0; row_group < bound_info->data->row_group_count; ++row_group) {
			BinaryDeserializer deserializer(reader);
			deserializer.Begin();
			existing_row_groups.push_back(RowGroup::Deserialize(deserializer));
			deserializer.End();
		}
		if (debug_verify_blocks) {
			VerifyRelocatedHeader(collection, existing_row_groups);
		}
		pointer = WriteTableHeader(bound_info->data->table_stats, existing_row_groups, collection, serializer);
		total_rows = existing_rows.GetIndex();
		next_row_id = existing_next_row_id.GetIndex();
	} else {
		// we have existing metadata and the table is unchanged - write a pointer to the existing metadata
		pointer = existing_pointer;
		total_rows = existing_rows.GetIndex();
		next_row_id = existing_next_row_id.GetIndex();
		D_ASSERT(next_row_id >= total_rows);

		// label the blocks as used again to prevent them from being freed
		metadata_manager.ClearModifiedBlocks(existing_pointers);

		// verify that existing_pointers indeed corresponds to the metadata blocks
		if (debug_verify_blocks) {
			vector<MetaBlockPointer> read_pointers;
			MetadataReader reader(metadata_manager, pointer, read_pointers);
			auto bound_info = Binder::BindCreateTableCheckpoint(table.GetInfo(), table.schema);
			TableDataReader data_reader(reader, *bound_info, pointer);
			data_reader.ReadTableData();
			for (idx_t row_group = 0; row_group < bound_info->data->row_group_count; ++row_group) {
				BinaryDeserializer deserializer(reader);
				deserializer.Begin();
				auto row_group_pointer = RowGroup::Deserialize(deserializer);
				deserializer.End();
			}
			set<idx_t> existing_block_ids;
			for (auto &ptr : existing_pointers) {
				existing_block_ids.insert(ptr.block_pointer);
			}
			set<idx_t> all_read_block_ids;
			for (auto &ptr : read_pointers) {
				all_read_block_ids.insert(ptr.block_pointer);
			}
			if (existing_block_ids != all_read_block_ids) {
				std::stringstream oss;
				oss << "Existing: ";
				for (auto &block : existing_pointers) {
					oss << block << ", ";
				}
				oss << "\n";
				oss << "Read: ";
				for (auto &block : read_pointers) {
					oss << block << ", ";
				}
				oss << "\n";
				throw InternalException("Reading existing blocks does not yield same blocks: " + oss.str());
			}
		}
	}

	D_ASSERT(next_row_id >= total_rows);
	// Now begin the metadata as a unit
	// Pointer to the table itself goes to the metadata stream.
	serializer.WriteProperty(101, "table_pointer", pointer);
	serializer.WriteProperty(102, "total_rows", total_rows);

	if (debug_verify_blocks) {
		for (const auto &index_info : index_infos) {
			for (const auto &allocator : index_info->allocator_infos) {
				for (const auto &block : allocator.block_pointers) {
					checkpoint_manager.verify_block_usage_count[block.block_id]++;
				}
			}
		}
	}

	// write empty block pointers for forwards compatibility
	const vector<BlockPointer> compat_block_pointers;
	serializer.WriteProperty(103, "index_pointers", compat_block_pointers);
	serializer.WriteList(104, "index_storage_infos", index_infos.size(),
	                     [&](Serializer::List &list, idx_t i) { list.WriteElement(*index_infos[i]); });

	if (serializer.ShouldSerialize(StorageVersion::V2_0_0)) {
		serializer.WriteProperty(105, "next_row_id", next_row_id);
	}
	// ¬serializer.ShouldSerialize(StorageVersion::V2_0_0) ==> (next_row_id == total_rows)
	D_ASSERT(serializer.ShouldSerialize(StorageVersion::V2_0_0) || (next_row_id == total_rows));
}

} // namespace duckdb
