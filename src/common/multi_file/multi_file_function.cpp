#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/common/multi_file/union_by_name.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

namespace duckdb {

MultiFileGlobalState::MultiFileGlobalState(MultiFileList &file_list_p) : file_list(file_list_p) {
}

MultiFileGlobalState::MultiFileGlobalState(unique_ptr<MultiFileList> owned_file_list_p)
    : file_list(*owned_file_list_p), owned_file_list(std::move(owned_file_list_p)) {
}

MultiFileGlobalState::~MultiFileGlobalState() {
	if (read_ahead) {
		// the file opens scheduled on the async pool reference this state - wait for them before it goes away
		read_ahead->CancelAndDrain();
	}
}

bool MultiFileGlobalState::UseFileRowStop() const {
	return row_limit.IsValid() && !filters && !row_counting_broken;
}

void MultiFileGlobalState::CaptureFileRowCount(MultiFileReaderData &reader_data) {
	if (!UseFileRowStop()) {
		return;
	}
	if (!reader_data.reader || reader_data.reader->deletion_filter) {
		// a skipped file emits no rows and a deletion filter drops an unknown number of them. Count none, so
		// the accumulated count stays a lower bound of the emitted rows.
		reader_data.known_row_count = 0;
		return;
	}
	reader_data.known_row_count = reader_data.reader->TryGetFileRowCount();
}

void MultiFileGlobalState::UpdateCountedFileRows() {
	if (!UseFileRowStop()) {
		return;
	}
	const auto limit = row_limit.GetIndex();
	while (counted_file_rows < limit && counted_file_index < readers.size()) {
		auto &reader_data = *readers[counted_file_index];
		if (!reader_data.known_row_count.IsValid()) {
			if (reader_data.file_state == MultiFileFileState::UNOPENED ||
			    reader_data.file_state == MultiFileFileState::OPENING) {
				// the count may still arrive when the file is opened
				break;
			}
			// the file is open and its reader cannot report a row count. The file-level stop is off for this scan.
			row_counting_broken = true;
			return;
		}
		counted_file_rows += reader_data.known_row_count.GetIndex();
		counted_file_index++;
	}
}

bool MultiFileGlobalState::FileIsUnneeded(idx_t file_idx) {
	if (!UseFileRowStop()) {
		return false;
	}
	UpdateCountedFileRows();
	return !row_counting_broken && counted_file_rows >= row_limit.GetIndex() && file_idx >= counted_file_index;
}

bool MultiFileGlobalState::PastOpenHorizon(idx_t file_idx) {
	// the files already counted are proven to cover the row limit from the horizon on
	const auto open_horizon = FileOpenHorizon();
	return open_horizon.IsValid() && file_idx >= open_horizon.GetIndex();
}

optional_idx MultiFileGlobalState::FileOpenHorizon() {
	if (!UseFileRowStop()) {
		return optional_idx();
	}
	UpdateCountedFileRows();
	if (row_counting_broken || counted_file_rows < row_limit.GetIndex()) {
		// nothing proven yet: opening ahead must proceed unhindered, an unknown or low count never gates it
		return optional_idx();
	}
	// proven: no file at or past the counted prefix is needed
	return counted_file_index;
}

MultiFileFilterProjection::MultiFileFilterProjection(ClientContext &context, const MultiFileReaderData &reader_data,
                                                     const MultiFileGlobalState &gstate,
                                                     ExpressionExecutor &mapping_executor) {
	D_ASSERT(!gstate.projection_ids.empty() && reader_data.filter_after_mapping);
	// Convert the requested outputs in the same order as an unfiltered projection, then add
	// any inputs used only by the predicate. Extra reader columns and unary-only inputs stay pruned.
	vector<optional_idx> positions(gstate.scanned_types.size());
	vector<LogicalType> types;
	auto add_column = [&](idx_t id) {
		positions[id] = types.size();
		types.push_back(gstate.scanned_types[id]);
		mapping_executor.AddExpression(*reader_data.expressions[id]);
		return positions[id].GetIndex();
	};
	for (auto id : gstate.projection_ids) {
		output_columns.push_back(add_column(id));
	}
	filter = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
	    reader_data.filter_after_mapping->Copy(), [&](const BoundReferenceExpression &ref) {
		    const auto id = ref.Index();
		    return ref.WithIndex(positions[id].IsValid() ? positions[id].GetIndex() : add_column(id));
	    });
	ExpressionFilter::CopyVerificationStats(*reader_data.filter_after_mapping, *filter);
	chunk.Initialize(context, types);
}

MultiFileReaderInterface::~MultiFileReaderInterface() {
}

void MultiFileReaderInterface::InitializeInterface(ClientContext &context, MultiFileReader &reader,
                                                   MultiFileList &file_list) {
}

void MultiFileReaderInterface::InitializeFileOptions(MultiFileOptions &file_options) {
}

void MultiFileReaderInterface::FinalizeCopyBind(ClientContext &context, BaseFileReaderOptions &options,
                                                const vector<Identifier> &expected_names,
                                                const vector<LogicalType> &expected_types) {
}

optional_idx MultiFileReaderInterface::MaxThreads(const MultiFileBindData &bind_data_p,
                                                  const MultiFileGlobalState &global_state,
                                                  FileExpandResult expand_result) {
	return optional_idx();
}

optional_idx MultiFileReaderInterface::MaxThreads(ClientContext &context, const MultiFileBindData &bind_data_p,
                                                  const MultiFileGlobalState &global_state,
                                                  FileExpandResult expand_result) {
	return MaxThreads(bind_data_p, global_state, expand_result);
}

void MultiFileReaderInterface::CombineSchemas(ClientContext &context,
                                              const vector<shared_ptr<BaseUnionData>> &union_data, bool union_by_name,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	identifier_map_t<idx_t> union_names_map;
	for (auto &data : union_data) {
		UnionByName::CombineUnionTypes(data->names, data->types, return_types, names, union_names_map);
	}
}

void MultiFileReaderInterface::FinalizeBindData(MultiFileBindData &multi_file_data) {
}

shared_ptr<BaseFileReader> MultiFileReaderInterface::CreateReader(ClientContext &context, const OpenFileInfo &file,
                                                                  BaseFileReaderOptions &options,
                                                                  const MultiFileOptions &file_options) {
	throw InternalException("MultiFileReaderInterface::CreateReader is not implemented for this file interface");
}

void MultiFileReaderInterface::GetBindInfo(const TableFunctionData &bind_data, BindInfo &info) {
}

void MultiFileReaderInterface::GetVirtualColumns(ClientContext &context, MultiFileBindData &bind_data,
                                                 virtual_column_map_t &result) {
}

void MultiFileReaderInterface::FinishReading(ClientContext &context, GlobalTableFunctionState &global_state,
                                             LocalTableFunctionState &local_state) {
}

unique_ptr<MultiFileReaderInterface> MultiFileReaderInterface::Copy() {
	throw InternalException("MultiFileReaderInterface::Copy is not implemented for this file interface");
}

FileGlobInput MultiFileReaderInterface::GetGlobInput() {
	return FileGlobOptions::DISALLOW_EMPTY;
}

} // namespace duckdb
