#include "duckdb/execution/index/default_index_build.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/index_storage_info.hpp"
#include "duckdb/storage/table_io_manager.hpp"

namespace duckdb {

namespace {

struct DefaultIndexBuildBindData : public IndexBuildBindData {
	index_create_function_t create_instance = nullptr;
	shared_ptr<IndexTypeInfo> index_info;
};

struct DefaultIndexBuildGlobalState : public IndexBuildGlobalState {
	//! The index every thread inserts into under the index lock
	unique_ptr<BoundIndex> index;
};

unique_ptr<IndexBuildGlobalState> DefaultBuildGlobalInit(IndexBuildInitGlobalStateInput &input) {
	auto &bind_data = input.bind_data->Cast<DefaultIndexBuildBindData>();
	auto &storage = input.table.GetStorage();
	IndexStorageInfo storage_info;
	CreateIndexInput create_input(input.context, TableIOManager::Get(storage), storage.db, input.info.constraint_type,
	                              input.info.GetIndexName(), input.storage_ids, input.expressions, storage_info,
	                              input.info.options, bind_data.index_info);
	auto state = make_uniq<DefaultIndexBuildGlobalState>();
	state->index = bind_data.create_instance(create_input);
	if (!state->index) {
		throw InternalException("Index type \"%s\" did not create an index", input.info.index_type);
	}
	return std::move(state);
}

unique_ptr<IndexBuildLocalState> DefaultBuildLocalInit(IndexBuildInitLocalStateInput &input) {
	return make_uniq<IndexBuildLocalState>();
}

void DefaultBuildSink(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	auto &index = *input.global_state.Cast<DefaultIndexBuildGlobalState>().index;
	IndexLock lock(index);
	auto error = index.Insert(lock, key_chunk, row_chunk.data[0]);
	if (error.HasError()) {
		error.Throw();
	}
}

void DefaultBuildCombine(IndexBuildCombineInput &input) {
}

unique_ptr<BoundIndex> DefaultBuildFinalize(IndexBuildFinalizeInput &input) {
	return std::move(input.global_state.Cast<DefaultIndexBuildGlobalState>().index);
}

} // namespace

bool DefaultIndexBuild::HasBuildCallbacks(const IndexType &index_type) {
	return index_type.build_bind && index_type.build_global_init && index_type.build_local_init &&
	       index_type.build_sink && index_type.build_combine && index_type.build_finalize;
}

unique_ptr<IndexBuildBindData> DefaultIndexBuild::Bind(IndexType &index_type) {
	auto bind_data = make_uniq<DefaultIndexBuildBindData>();
	bind_data->create_instance = index_type.create_instance;
	bind_data->index_info = index_type.index_info;

	index_type.build_bind = nullptr;
	index_type.build_sort = nullptr;
	index_type.build_global_init = DefaultBuildGlobalInit;
	index_type.build_local_init = DefaultBuildLocalInit;
	index_type.build_sink = DefaultBuildSink;
	index_type.build_combine = DefaultBuildCombine;
	index_type.build_finalize = DefaultBuildFinalize;
	return std::move(bind_data);
}

} // namespace duckdb
