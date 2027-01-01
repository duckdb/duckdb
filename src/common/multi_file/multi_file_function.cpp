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
                                              bool sampled_all_files, vector<LogicalType> &return_types,
                                              vector<Identifier> &names) {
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
