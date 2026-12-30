#include "duckdb/storage/block.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_checkpoint_state.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/partial_block_manager.hpp"
#include "duckdb/storage/table/row_group.hpp"

namespace duckdb {

ColumnCheckpointState::ColumnCheckpointState(const RowGroup &row_group, ColumnData &original_column, Context &context,
                                             PartialBlockManager &partial_block_manager)
    : row_group(row_group), original_column(original_column), context(context),
      partial_block_manager(partial_block_manager), original_column_mutable(original_column) {
}

ColumnCheckpointState::~ColumnCheckpointState() {
}

void ColumnCheckpointState::CheckpointUpdates(VisibilityBound visibility_bound, const BaseStatistics &old_stats) {
	auto &target = result_column ? *result_column : original_column_mutable;
	original_column_mutable.CheckpointUpdates(target, visibility_bound, *global_stats, old_stats);
}

unique_ptr<BaseStatistics> ColumnCheckpointState::GetStatistics() {
	D_ASSERT(global_stats);
	return std::move(global_stats);
}

shared_ptr<ColumnData> ColumnCheckpointState::CreateEmptyColumnData() {
	throw InternalException("CreateEmptyColumnData not implemented for this column checkpoint state");
}

void ColumnCheckpointState::InitializeSegmentScan(ColumnScanState &state) {
	original_column_mutable.InitializeSegmentScan(state);
}

idx_t ColumnCheckpointState::ScanSegmentRange(ColumnScanState &state, Vector &result, idx_t scan_count) {
	return original_column_mutable.ScanSegmentRange(state, result, scan_count);
}

ColumnData &ColumnCheckpointState::GetResultColumn() {
	if (!result_column) {
		result_column = CreateEmptyColumnData();
	}
	return *result_column;
}

shared_ptr<ColumnData> ColumnCheckpointState::GetFinalResult() {
	if (!result_column) {
		// no result column instantiated - that means we haven't changed anything and can directly return the
		// original column
		return original_column_mutable.shared_from_this();
	}
	result_column->SetCount(original_column.count.load());
	return result_column;
}

void ColumnCheckpointState::FlushSegment(unique_ptr<ColumnSegment> segment, BufferHandle handle, idx_t segment_size) {
	handle.Destroy();
	FlushSegmentInternal(std::move(segment), segment_size);
}

void ColumnCheckpointState::FlushSegmentInternal(unique_ptr<ColumnSegment> segment, idx_t segment_size) {
	auto block_size = partial_block_manager.GetBlockManager().GetBlockSize();
	if (segment_size > block_size) {
		throw InternalException("segment size exceeds block size in ColumnCheckpointState::FlushSegmentInternal");
	}

	auto tuple_count = segment->count.load();
	if (tuple_count == 0) { // LCOV_EXCL_START
		return;
	} // LCOV_EXCL_STOP
	auto byte_size = NumericCast<uint32_t>(segment_size);

	// the result column owns the segment before a pending partial block can refer to it
	auto &result_segment = *segment;
	GetResultColumn().GetSegmentTree().AppendSegment(std::move(segment));
	D_ASSERT(result_column);
	result_segment.SetByteSize(byte_size);

	// Merge the segment statistics into the global statistics.
	global_stats->Merge(result_segment.GetStats());

	BlockPointer block_ptr;

	if (result_segment.GetStats().IsConstant()) {
		// Constant block.
		result_segment.ConvertToPersistentConstant();
	} else if (segment_size != 0) {
		// Non-constant block with data that has to go to disk.
		auto &db = original_column.GetDatabase();
		auto &buffer_manager = BufferManager::GetBufferManager(db);
		auto source = buffer_manager.Pin(result_segment.GetBlockHandle());

		// The pending block shares ownership of the result column, so the segment outlives the pending block.
		shared_ptr<BlockPackable> packable(result_column, &result_segment);
		if (auto new_block_ptr =
		        partial_block_manager.Write(context, std::move(packable), std::move(source), byte_size)) {
			block_ptr = *new_block_ptr;
		};
	} else {
		// Empty segment, which does not have to go to disk.
		// We still need to change its type to persistent, because we need to write its metadata.
		result_segment.SetSegmentType(ColumnSegmentType::PERSISTENT);
		result_segment.GetBlockHandle().reset();
	}

	// construct the data pointer
	DataPointer data_pointer(result_segment.GetStats().Copy());
	data_pointer.block_pointer = block_ptr;
	data_pointer.row_start = 0;
	if (!data_pointers.empty()) {
		auto &last_pointer = data_pointers.back();
		data_pointer.row_start = last_pointer.row_start + last_pointer.tuple_count;
	}
	data_pointer.tuple_count = tuple_count;
	auto &compression_function = result_segment.GetCompressionFunction();
	data_pointer.compression_type = compression_function.type;
	data_pointer.byte_size = byte_size;
	if (compression_function.serialize_state) {
		data_pointer.segment_state = compression_function.serialize_state(result_segment);
	}

	data_pointers.push_back(std::move(data_pointer));
}

PersistentColumnData ColumnCheckpointState::ToPersistentData() {
	auto &type = result_column ? result_column->type : original_column.type;
	PersistentColumnData data(type);
	data.pointers = std::move(data_pointers);
	return data;
}

} // namespace duckdb
