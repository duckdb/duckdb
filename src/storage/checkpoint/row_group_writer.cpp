#include "duckdb/storage/checkpoint/table_data_writer.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/storage/table/column_checkpoint_state.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"

namespace duckdb {

RowGroupWriter::RowGroupWriter(TableDataWriter &writer, TableCatalogEntry &table,
                               PartialBlockManager &partial_block_manager)
    : writer(writer), table(table), partial_block_manager(partial_block_manager) {
	for (auto &col : table.GetColumns().Physical()) {
		compression_types.push_back(col.CompressionType());
	}
}

DatabaseInstance &RowGroupWriter::GetDatabase() {
	return table.ParentCatalog().GetDatabase();
}

AttachedDatabase &RowGroupWriter::GetAttachedDatabase() {
	return table.ParentCatalog().GetAttached();
}

SingleFileRowGroupWriter::SingleFileRowGroupWriter(TableCatalogEntry &table, PartialBlockManager &partial_block_manager,
                                                   SingleFileTableDataWriter &writer, MetadataWriter &table_data_writer)
    : RowGroupWriter(writer, table, partial_block_manager), table_writer(writer), table_data_writer(table_data_writer),
      column_idx(DConstants::INVALID_INDEX) {
}

MetadataWriter &SingleFileRowGroupWriter::GetColumnWriter() {
	return column_writer ? *column_writer : table_data_writer;
}

CheckpointOptions SingleFileRowGroupWriter::GetCheckpointOptions() const {
	return writer.GetCheckpointOptions();
}

WriteStream &SingleFileRowGroupWriter::GetPayloadWriter() {
	return GetColumnWriter();
}

MetaBlockPointer SingleFileRowGroupWriter::GetMetaBlockPointer() {
	return GetColumnWriter().GetMetaBlockPointer();
}

optional_ptr<MetadataManager> SingleFileRowGroupWriter::GetMetadataManager() {
	return table_data_writer.GetManager();
}

void SingleFileRowGroupWriter::StartWritingColumn(idx_t column_idx_p, vector<MetaBlockPointer> &column_metadata) {
	D_ASSERT(!column_writer);
	column_idx = column_idx_p;
	column_writer = table_writer.StartColumnMetadata(column_idx);
	column_writer->SetWrittenPointers(column_metadata);
}

void SingleFileRowGroupWriter::FinishWritingColumn() {
	D_ASSERT(column_writer);
	column_writer->SetWrittenPointers(nullptr);
	table_writer.FinishColumnMetadata(column_idx);
	column_writer = nullptr;
}

} // namespace duckdb
