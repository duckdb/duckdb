#include "duckdb/common/optional_idx.hpp"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"

#include <algorithm>

namespace duckdb::capiv2 {

class CV2CopyFunctionInfo final : public CopyFunctionInfo {
public:
	// COPY ... TO
	duckdb_v2_copy_to_bind_callback_fn to_bind_cb = nullptr;
	duckdb_v2_copy_to_batch_size_callback_fn to_batch_size_cb = nullptr;
	duckdb_v2_copy_to_init_callback_fn to_init_cb = nullptr;
	duckdb_v2_copy_to_batch_callback_fn to_batch_cb = nullptr;
	duckdb_v2_copy_to_flush_callback_fn to_flush_cb = nullptr;
	duckdb_v2_copy_to_finalize_callback_fn to_finalize_cb = nullptr;
	duckdb_v2_copy_to_statistics_callback_fn to_statistics_cb = nullptr;
	duckdb_v2_copy_to_file_size_callback_fn to_file_size_cb = nullptr;
	// COPY ... FROM
	//! The table function the COPY FROM side reads through
	Identifier from_table_function;

	shared_ptr<CV2UserData> user_data = nullptr;

	bool HasCopyTo() const {
		return to_bind_cb || to_batch_size_cb || to_init_cb || to_batch_cb || to_flush_cb || to_finalize_cb ||
		       to_statistics_cb || to_file_size_cb;
	}
	bool HasCopyFrom() const {
		return !from_table_function.empty();
	}
};

//! The bind data of a bound COPY TO statement. Besides the user's own bind data it shares
//! ownership of the function info: the later hooks only receive the bind data, so it is their only route to the
//! callbacks.
class CV2CopyFunctionData final : public FunctionData {
public:
	shared_ptr<CV2UserData> handle;
	shared_ptr<CopyFunctionInfo> info;

	auto Copy() const -> unique_ptr<FunctionData> override {
		auto copy = make_uniq<CV2CopyFunctionData>();
		copy->handle = handle;
		copy->info = info;
		return std::move(copy);
	}

	auto Equals(const FunctionData &other) const -> bool override {
		const auto &other_data = other.Cast<CV2CopyFunctionData>();
		return handle && other_data.handle && handle->Equals(*other_data.handle);
	}
};

class CV2CopyToGlobalState final : public GlobalFunctionData {
public:
	CV2UserData handle;
	//! Where the statistics of the file are reported, when the statement asks for them
	optional_ptr<CopyFunctionFileStatistics> written_statistics;
	//! What the file size hook needs, as the engine calls it with the global state alone
	duckdb_v2_copy_to_file_size_callback_fn file_size_cb = nullptr;
	void *user_data = nullptr;
	void *bind_data = nullptr;
	//! Serializes the flushes of callers that sink into the file directly (see CV2CopyToSink)
	mutex flush_lock;
};

//! The local state of callers that sink into a file directly rather than through the batch interface
class CV2CopyToLocalState final : public LocalFunctionData {};

class CV2CopyToBatchData final : public PreparedBatchData {
public:
	CV2UserData handle;
};

//! The statement's options, snapshotted for the duration of a bind callback and ordered by name so that indices
//! are predictable.
using CV2CopyOptionList = vector<std::pair<const Identifier *, const vector<Value> *>>;

static auto CV2CopyCollectOptions(const identifier_map_t<vector<Value>> &options) -> CV2CopyOptionList {
	CV2CopyOptionList result;
	for (auto &entry : options) {
		result.emplace_back(&entry.first, &entry.second);
	}
	std::sort(result.begin(), result.end(),
	          [](const CV2CopyOptionList::value_type &a, const CV2CopyOptionList::value_type &b) {
		          return StringUtil::Lower(a.first->GetIdentifierName()) <
		                 StringUtil::Lower(b.first->GetIdentifierName());
	          });
	return result;
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO callback info
//----------------------------------------------------------------------------------------------------------------------

class CV2CopyToBindInfo {
public:
	void *in_user_data = nullptr;
	const string *in_file_path = nullptr;
	const vector<Identifier> *in_names = nullptr;
	const vector<LogicalType> *in_types = nullptr;
	CV2CopyOptionList in_options;

	shared_ptr<CV2UserData> out_bind_data;
};

static auto Convert(duckdb_v2_copy_to_bind_info_handle info) -> CV2CopyToBindInfo * {
	return reinterpret_cast<CV2CopyToBindInfo *>(info);
}
static auto Convert(CV2CopyToBindInfo *info) -> duckdb_v2_copy_to_bind_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_bind_info_handle>(info);
}

class CV2CopyToBatchSizeInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;

	optional_idx out_target;
};

static auto Convert(duckdb_v2_copy_to_batch_size_info_handle info) -> CV2CopyToBatchSizeInfo * {
	return reinterpret_cast<CV2CopyToBatchSizeInfo *>(info);
}
static auto Convert(CV2CopyToBatchSizeInfo *info) -> duckdb_v2_copy_to_batch_size_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_batch_size_info_handle>(info);
}

class CV2CopyToInitInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;
	const string *in_file_path = nullptr;

	duckdb_v2_opaque out_init_data = {};
};

static auto Convert(duckdb_v2_copy_to_init_info_handle info) -> CV2CopyToInitInfo * {
	return reinterpret_cast<CV2CopyToInitInfo *>(info);
}
static auto Convert(CV2CopyToInitInfo *info) -> duckdb_v2_copy_to_init_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_init_info_handle>(info);
}

class CV2CopyToBatchInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;
	void *in_init_data = nullptr;
	// The batch, until the callback takes it; whatever is left is destroyed with the args.
	unique_ptr<ColumnDataCollection> in_collection;

	duckdb_v2_opaque out_batch_data = {};
};

static auto Convert(duckdb_v2_copy_to_batch_info_handle info) -> CV2CopyToBatchInfo * {
	return reinterpret_cast<CV2CopyToBatchInfo *>(info);
}
static auto Convert(CV2CopyToBatchInfo *info) -> duckdb_v2_copy_to_batch_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_batch_info_handle>(info);
}

class CV2CopyToFlushInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;
	void *in_init_data = nullptr;
	void *in_batch_data = nullptr;
};

static auto Convert(duckdb_v2_copy_to_flush_info_handle info) -> CV2CopyToFlushInfo * {
	return reinterpret_cast<CV2CopyToFlushInfo *>(info);
}
static auto Convert(CV2CopyToFlushInfo *info) -> duckdb_v2_copy_to_flush_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_flush_info_handle>(info);
}

class CV2CopyToFinalizeInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;
	void *in_init_data = nullptr;
};

static auto Convert(duckdb_v2_copy_to_finalize_info_handle info) -> CV2CopyToFinalizeInfo * {
	return reinterpret_cast<CV2CopyToFinalizeInfo *>(info);
}
static auto Convert(CV2CopyToFinalizeInfo *info) -> duckdb_v2_copy_to_finalize_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_finalize_info_handle>(info);
}

class CV2CopyToStatisticsInfo {
public:
	void *in_user_data = nullptr;
	void *in_bind_data = nullptr;
	void *in_init_data = nullptr;

	idx_t out_row_count = 0;
	idx_t out_file_size_bytes = 0;
	bool out_has_footer_size = false;
	idx_t out_footer_size_bytes = 0;
	InsertionOrderPreservingMap<Value> out_extra_info;
};

static auto Convert(duckdb_v2_copy_to_statistics_info_handle info) -> CV2CopyToStatisticsInfo * {
	return reinterpret_cast<CV2CopyToStatisticsInfo *>(info);
}
static auto Convert(CV2CopyToStatisticsInfo *info) -> duckdb_v2_copy_to_statistics_info_handle {
	return reinterpret_cast<duckdb_v2_copy_to_statistics_info_handle>(info);
}

//----------------------------------------------------------------------------------------------------------------------
// Shared helpers
//----------------------------------------------------------------------------------------------------------------------

static auto GetFunctionInfo(const FunctionData &bind_data) -> const CV2CopyFunctionInfo & {
	return bind_data.Cast<CV2CopyFunctionData>().info->Cast<CV2CopyFunctionInfo>();
}

static auto GetUserData(const CV2CopyFunctionInfo &info) -> void * {
	return info.user_data ? info.user_data->GetData() : nullptr;
}

static auto GetUserBindData(const FunctionData &bind_data) -> void * {
	const auto &handle = bind_data.Cast<CV2CopyFunctionData>().handle;
	return handle ? handle->GetData() : nullptr;
}

static auto MakeBindData(const shared_ptr<CopyFunctionInfo> &info, shared_ptr<CV2UserData> handle)
    -> unique_ptr<CV2CopyFunctionData> {
	auto result = make_uniq<CV2CopyFunctionData>();
	result->info = info;
	result->handle = std::move(handle);
	return result;
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO hooks
//----------------------------------------------------------------------------------------------------------------------

static auto CV2CopyToBind(ClientContext &context, CopyFunctionBindInput &input, const vector<Identifier> &names,
                          const vector<LogicalType> &sql_types) -> unique_ptr<FunctionData> {
	if (!input.function_info) {
		// the bind reaches the callbacks through the function info, which a caller that binds the copy function
		// itself has to pass along
		throw InvalidInputException("The COPY TO bind of a copy function was called without its function info");
	}
	const auto &info = input.function_info->Cast<CV2CopyFunctionInfo>();

	CV2CopyToBindInfo args = {};
	args.in_user_data = GetUserData(info);
	args.in_file_path = &input.info.file_path;
	args.in_names = &names;
	args.in_types = &sql_types;
	args.in_options = CV2CopyCollectOptions(input.info.options);

	// The bind callback is optional: without one, the statement carries no bind data.
	CV2ErrorInfo err = {};
	if (info.to_bind_cb) {
		auto err_ptr = Convert(&err);
		CV2CallbackContext callback_context(context);
		info.to_bind_cb(Convert(&args), Convert(&callback_context), &err_ptr);
	}

	auto result = MakeBindData(input.function_info, std::move(args.out_bind_data));
	if (err.HasError()) {
		err.ThrowAsException();
	}
	return std::move(result);
}

static auto CV2CopyToBatchSize(ClientContext &context, const FunctionData &bind_data) -> optional_idx {
	const auto &info = GetFunctionInfo(bind_data);

	CV2CopyToBatchSizeInfo args = {};
	args.in_user_data = GetUserData(info);
	args.in_bind_data = GetUserBindData(bind_data);

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(context);
	info.to_batch_size_cb(Convert(&args), Convert(&callback_context), &err_ptr);

	if (err.HasError()) {
		err.ThrowAsException();
	}
	if (!args.out_target.IsValid()) {
		// without a target a batch is a vector, which the batch copy only cuts when told so
		return optional_idx(STANDARD_VECTOR_SIZE);
	}
	if (args.out_target == 0) {
		throw InvalidInputException("The batch size callback must set a target greater than 0.");
	}
	return args.out_target;
}

static auto CV2CopyToInitGlobal(ClientContext &context, const FunctionData &bind_data, const string &file_path)
    -> unique_ptr<GlobalFunctionData> {
	const auto &info = GetFunctionInfo(bind_data);

	CV2CopyToInitInfo args = {};
	args.in_user_data = GetUserData(info);
	args.in_bind_data = GetUserBindData(bind_data);
	args.in_file_path = &file_path;

	// The init callback is optional: without one, the file carries no init data.
	CV2ErrorInfo err = {};
	if (info.to_init_cb) {
		auto err_ptr = Convert(&err);
		CV2CallbackContext callback_context(context);
		info.to_init_cb(Convert(&args), Convert(&callback_context), &err_ptr);
	}

	auto result = make_uniq<CV2CopyToGlobalState>();
	result->file_size_cb = info.to_file_size_cb;
	result->user_data = args.in_user_data;
	result->bind_data = args.in_bind_data;
	if (args.out_init_data.ptr) {
		result->handle = CV2UserData(args.out_init_data.ptr, args.out_init_data.destroy, args.out_init_data.equals);
	}

	if (err.HasError()) {
		err.ThrowAsException();
	}

	return std::move(result);
}

static auto CV2CopyToPrepareBatch(ClientContext &context, const FunctionData &bind_data, GlobalFunctionData &gstate,
                                  unique_ptr<ColumnDataCollection> collection) -> unique_ptr<PreparedBatchData> {
	const auto &info = GetFunctionInfo(bind_data);

	CV2CopyToBatchInfo args = {};
	args.in_user_data = GetUserData(info);
	args.in_bind_data = GetUserBindData(bind_data);
	args.in_init_data = gstate.Cast<CV2CopyToGlobalState>().handle.GetData();
	args.in_collection = std::move(collection);

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(context);
	info.to_batch_cb(Convert(&args), Convert(&callback_context), &err_ptr);

	auto result = make_uniq<CV2CopyToBatchData>();
	if (args.out_batch_data.ptr) {
		result->handle = CV2UserData(args.out_batch_data.ptr, args.out_batch_data.destroy, args.out_batch_data.equals);
	}

	if (err.HasError()) {
		err.ThrowAsException();
	}

	return std::move(result);
}

static auto CV2CopyToFlushBatch(ClientContext &context, const FunctionData &bind_data, GlobalFunctionData &gstate,
                                PreparedBatchData &batch) -> void {
	const auto &info = GetFunctionInfo(bind_data);

	CV2CopyToFlushInfo args = {};
	args.in_user_data = GetUserData(info);
	args.in_bind_data = GetUserBindData(bind_data);
	args.in_init_data = gstate.Cast<CV2CopyToGlobalState>().handle.GetData();
	args.in_batch_data = batch.Cast<CV2CopyToBatchData>().handle.GetData();

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(context);
	info.to_flush_cb(Convert(&args), Convert(&callback_context), &err_ptr);

	if (err.HasError()) {
		err.ThrowAsException();
	}
}

static auto CV2CopyToReportStatistics(ClientContext &context, const FunctionData &bind_data,
                                      CV2CopyToGlobalState &gstate) -> void {
	const auto &info = GetFunctionInfo(bind_data);

	CV2CopyToStatisticsInfo args = {};
	args.in_user_data = GetUserData(info);
	args.in_bind_data = GetUserBindData(bind_data);
	args.in_init_data = gstate.handle.GetData();

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(context);
	info.to_statistics_cb(Convert(&args), Convert(&callback_context), &err_ptr);

	if (err.HasError()) {
		err.ThrowAsException();
	}
	gstate.written_statistics->row_count = args.out_row_count;
	gstate.written_statistics->file_size_bytes = args.out_file_size_bytes;
	if (args.out_has_footer_size) {
		gstate.written_statistics->footer_size_bytes = Value::UBIGINT(args.out_footer_size_bytes);
	}
	for (auto &entry : args.out_extra_info) {
		gstate.written_statistics->extra_info.insert(entry.first, entry.second);
	}
}

static auto CV2CopyToFinalize(ClientContext &context, const FunctionData &bind_data, GlobalFunctionData &gstate_p)
    -> void {
	const auto &info = GetFunctionInfo(bind_data);
	auto &gstate = gstate_p.Cast<CV2CopyToGlobalState>();

	// Always wired, as the engine requires a finalize hook; the user's callback is optional.
	if (info.to_finalize_cb) {
		CV2CopyToFinalizeInfo args = {};
		args.in_user_data = GetUserData(info);
		args.in_bind_data = GetUserBindData(bind_data);
		args.in_init_data = gstate.handle.GetData();

		CV2ErrorInfo err = {};
		auto err_ptr = Convert(&err);
		CV2CallbackContext callback_context(context);
		info.to_finalize_cb(Convert(&args), Convert(&callback_context), &err_ptr);

		if (err.HasError()) {
			err.ThrowAsException();
		}
	}
	// the statistics describe the finished file, so they are reported once it is finalized
	if (gstate.written_statistics) {
		CV2CopyToReportStatistics(context, bind_data, gstate);
	}
}

//! The engine asks for the size of the file being written to decide whether to rotate to the next one
static auto CV2CopyToFileSize(GlobalFunctionData &gstate_p) -> idx_t {
	auto &gstate = gstate_p.Cast<CV2CopyToGlobalState>();

	CV2CopyToStatisticsInfo args = {};
	args.in_user_data = gstate.user_data;
	args.in_bind_data = gstate.bind_data;
	args.in_init_data = gstate.handle.GetData();

	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	gstate.file_size_cb(Convert(&args), &err_ptr);
	if (err.HasError()) {
		err.ThrowAsException();
	}
	return args.out_file_size_bytes;
}

//! The engine asks where to report the statistics of a file right after creating it, before anything is written to it
static auto CV2CopyToGetWrittenStatistics(ClientContext &context, const FunctionData &bind_data,
                                          GlobalFunctionData &gstate, CopyFunctionFileStatistics &statistics) -> void {
	gstate.Cast<CV2CopyToGlobalState>().written_statistics = &statistics;
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO sink interface
//----------------------------------------------------------------------------------------------------------------------
// COPY TO itself drives the function through its batch interface. These hooks serve callers that write a file through
// the copy function directly, sinking chunks into it one at a time - every chunk is written as a batch of its own.

static auto CV2CopyToInitLocal(ExecutionContext &context, const FunctionData &bind_data)
    -> unique_ptr<LocalFunctionData> {
	return make_uniq<CV2CopyToLocalState>();
}

static auto CV2CopyToSink(ExecutionContext &context, const FunctionData &bind_data, GlobalFunctionData &gstate,
                          LocalFunctionData &lstate, DataChunk &input) -> void {
	if (input.size() == 0) {
		return;
	}
	auto batch = make_uniq<ColumnDataCollection>(context.client, input.GetTypes());
	batch->Append(input);
	auto prepared = CV2CopyToPrepareBatch(context.client, bind_data, gstate, std::move(batch));
	// batches are never flushed concurrently for the same file
	lock_guard<mutex> guard(gstate.Cast<CV2CopyToGlobalState>().flush_lock);
	CV2CopyToFlushBatch(context.client, bind_data, gstate, *prepared);
}

// Batches are prepared by any thread: in order when the insertion order is kept, as they come otherwise
static auto CV2CopyToExecutionMode(bool preserve_insertion_order, bool supports_batch_index)
    -> CopyFunctionExecutionMode {
	if (!preserve_insertion_order) {
		return CopyFunctionExecutionMode::PARALLEL_COPY_TO_FILE;
	}
	if (supports_batch_index) {
		return CopyFunctionExecutionMode::BATCH_COPY_TO_FILE;
	}
	return CopyFunctionExecutionMode::REGULAR_COPY_TO_FILE;
}

// Without a batch size the batch copy merges whole row groups into a batch, so only the other modes cut vectors
static auto CV2CopyToUnsizedExecutionMode(bool preserve_insertion_order, bool supports_batch_index)
    -> CopyFunctionExecutionMode {
	if (!preserve_insertion_order) {
		return CopyFunctionExecutionMode::PARALLEL_COPY_TO_FILE;
	}
	return CopyFunctionExecutionMode::REGULAR_COPY_TO_FILE;
}

static auto CV2CopyToCombine(ExecutionContext &context, const FunctionData &bind_data, GlobalFunctionData &gstate,
                             LocalFunctionData &lstate) -> void {
}

//! A copy of the overloads of a table function, nullptr if there is none
static auto CopyReaderOverloads(optional_ptr<CatalogEntry> entry) -> unique_ptr<TableFunctionSet> {
	if (!entry) {
		return nullptr;
	}
	return make_uniq<TableFunctionSet>(entry->Cast<TableFunctionCatalogEntry>().functions);
}

//----------------------------------------------------------------------------------------------------------------------
// Function handle
//----------------------------------------------------------------------------------------------------------------------

class CV2CopyFunction {
public:
	explicit CV2CopyFunction(DatabaseInstance &db) : db(db) {
	}

	//! Validates the configuration and builds the copy function to register on `target`.
	CopyFunction Build(DatabaseInstance &target, optional_ptr<const TableFunctionSet> from_overloads) {
		CheckRegistrationTarget(db, target, "copy function");
		if (name.empty()) {
			throw InvalidInputException("Function name cannot be empty.");
		}
		const bool has_copy_to = info.HasCopyTo();
		const bool has_copy_from = info.HasCopyFrom();
		optional<TableFunction> from_function;
		if (has_copy_from && from_overloads) {
			from_function = SelectReadFunction(*from_overloads, info.from_table_function);
		}
		if (!has_copy_to && !has_copy_from) {
			throw InvalidInputException(
			    "At least one of the COPY TO and COPY FROM sides must be set for the function.");
		}
		if (has_copy_to) {
			if (!info.to_batch_cb) {
				throw InvalidInputException("Batch callback must be set for the COPY TO side of the function.");
			}
			if (!info.to_flush_cb) {
				throw InvalidInputException("Flush callback must be set for the COPY TO side of the function.");
			}
		}
		if (has_copy_from && !from_function) {
			throw InvalidInputException("The table function %s to read with does not exist.", info.from_table_function);
		}

		// the registration consumes the user data, the rest of the configuration stays on the handle for reuse
		auto function_info = make_shared_ptr<CV2CopyFunctionInfo>(info);
		info.user_data = nullptr;

		CopyFunction function(name);
		if (has_copy_to) {
			function.copy_to_bind = CV2CopyToBind;
			function.copy_to_initialize_global = CV2CopyToInitGlobal;
			function.prepare_batch = CV2CopyToPrepareBatch;
			function.flush_batch = CV2CopyToFlushBatch;
			function.copy_to_finalize = CV2CopyToFinalize;
			function.copy_to_initialize_local = CV2CopyToInitLocal;
			function.copy_to_sink = CV2CopyToSink;
			function.copy_to_combine = CV2CopyToCombine;
			if (function_info->to_batch_size_cb) {
				function.execution_mode = CV2CopyToExecutionMode;
				function.desired_batch_size = CV2CopyToBatchSize;
			} else {
				function.execution_mode = CV2CopyToUnsizedExecutionMode;
			}
			if (function_info->to_file_size_cb) {
				function.file_size_bytes = CV2CopyToFileSize;
			}
			if (function_info->to_statistics_cb) {
				function.copy_to_get_written_statistics = CV2CopyToGetWrittenStatistics;
			}
		}
		if (has_copy_from) {
			function.copy_from_bind = TableFunctionMultiFileWrapper::IsMultiFileFunction(*from_function)
			                              ? TableFunctionMultiFileWrapper::MultiFileBindCopy
			                              : CopyFromTableFunctionBind;
			function.copy_from_function = std::move(*from_function);
		}
		function.function_info = std::move(function_info);
		function.extension = extension;

		return function;
	}

private:
	//! The overload that reads a file: a multi-file function's, or the one that takes the path, of type VARCHAR or
	//! ANY, as its only required argument
	static TableFunction SelectReadFunction(const TableFunctionSet &overloads, const Identifier &name) {
		for (auto &function : overloads.functions) {
			if (TableFunctionMultiFileWrapper::IsMultiFileFunction(*function)) {
				return *function;
			}
		}
		for (auto &function : overloads.functions) {
			auto &signature = function->GetSignature();
			if (signature.GetPositionalParameterCount() < 1 || !signature.GetParameter(0).AcceptsPosition() ||
			    signature.GetRequiredParameterCount() != 1 || function->in_out_function || !function->bind) {
				continue;
			}
			auto &type = signature.GetParameter(0).GetType();
			if (type == LogicalType::VARCHAR || type.id() == LogicalTypeId::ANY) {
				return *function;
			}
		}
		throw InvalidInputException("The table function %s to read with has no overload that takes just a path, of "
		                            "type VARCHAR or ANY.",
		                            name);
	}

public:
	//! The database it was created for: the only one it can be registered on.
	DatabaseInstance &db;
	CV2CopyFunctionInfo info;
	Identifier name;
	string extension;
};

static auto Convert(duckdb_v2_copy_function_handle func) -> CV2CopyFunction * {
	return reinterpret_cast<CV2CopyFunction *>(func);
}
static auto Convert(CV2CopyFunction *func) -> duckdb_v2_copy_function_handle {
	return reinterpret_cast<duckdb_v2_copy_function_handle>(func);
}

//! The column and option accessors of the two bind infos share their bodies.
template <class INFO>
static auto GetColumnType(INFO &args, idx_t index, const char *function) -> duckdb_v2_logical_type_handle {
	const auto &types = *args.in_types;
	if (index >= types.size()) {
		throw InvalidInputException("Index out of bounds in %s", function);
	}
	return Convert(types[index]);
}

template <class INFO>
static auto GetColumnName(INFO &args, idx_t index, const char *function) -> const auto & {
	const auto &names = *args.in_names;
	if (index >= names.size()) {
		throw InvalidInputException("Index out of bounds in %s", function);
	}
	return names[index];
}

template <class INFO>
static auto GetOption(INFO &args, idx_t index, const char *function) -> const CV2CopyOptionList::value_type & {
	if (index >= args.in_options.size()) {
		throw InvalidInputException("Index out of bounds in %s", function);
	}
	return args.in_options[index];
}

//! One value per option: a bare option reads as true, a single value as itself, and a list as a tuple of its
//! elements, i.e. an unnamed struct.
template <class INFO>
static auto GetOptionValue(INFO &args, idx_t index, const char *function) -> duckdb_v2_value_handle {
	const auto &values = *GetOption(args, index, function).second;
	if (values.empty()) {
		return Convert(new Value(Value::BOOLEAN(true)));
	}
	if (values.size() == 1) {
		return Convert(new Value(values[0]));
	}
	return Convert(new Value(Value::TUPLE(values)));
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_copy_function_create(duckdb_v2_factory_handle factory,
                                               duckdb_v2_copy_function_handle *function,
                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(factory);
	DUCKDB_CHECK_ARG(function);
	*function = nullptr;
	return WithErrorHandler(err, [&]() {
		auto result = duckdb::make_uniq<CV2CopyFunction>(Convert(factory)->GetDatabase());
		*function = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_function_set_name(duckdb_v2_copy_function_handle function, const char *name,
                                                 idx_t name_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(
	    err, [&]() { Convert(function)->name = duckdb::Identifier(ConvertIdentifierName(name, name_length)); });
}

DUCKDB_V2_ERROR duckdb_v2_copy_function_set_file_extension(duckdb_v2_copy_function_handle function,
                                                           const char *extension, idx_t extension_length,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(extension, extension_length);
	return WithErrorHandler(err, [&]() {
		duckdb::string value(Convert(extension, extension_length));
		if (!value.empty() && value[0] == '.') {
			throw duckdb::InvalidInputException("The file extension of a copy function is set without its leading dot, "
			                                    "e.g. \"parquet\" rather than \".parquet\".");
		}
		Convert(function)->extension = std::move(value);
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_function_set_user_data(duckdb_v2_copy_function_handle function, duckdb_v2_opaque *data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		Convert(function)->info.user_data =
		    duckdb::make_shared_ptr<CV2UserData>(data->ptr, data->destroy, data->equals);
	});
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO callbacks
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_bind_callback(duckdb_v2_copy_function_handle function,
                                                    duckdb_v2_copy_to_bind_callback_fn callback,
                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_bind_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_batch_size_callback(duckdb_v2_copy_function_handle function,
                                                          duckdb_v2_copy_to_batch_size_callback_fn callback,
                                                          duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_batch_size_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_init_callback(duckdb_v2_copy_function_handle function,
                                                    duckdb_v2_copy_to_init_callback_fn callback,
                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_init_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_batch_callback(duckdb_v2_copy_function_handle function,
                                                     duckdb_v2_copy_to_batch_callback_fn callback,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_batch_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_flush_callback(duckdb_v2_copy_function_handle function,
                                                     duckdb_v2_copy_to_flush_callback_fn callback,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_flush_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_finalize_callback(duckdb_v2_copy_function_handle function,
                                                        duckdb_v2_copy_to_finalize_callback_fn callback,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_finalize_cb = callback; });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO bind
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_user_data(duckdb_v2_copy_to_bind_info_handle info, void **data,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_set_bind_data(duckdb_v2_copy_to_bind_info_handle info, duckdb_v2_opaque *data,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		Convert(info)->out_bind_data =
		    data->ptr ? duckdb::make_shared_ptr<CV2UserData>(data->ptr, data->destroy, data->equals) : nullptr;
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_file_path(duckdb_v2_copy_to_bind_info_handle info, const char **path,
                                                     idx_t *path_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(path);
	DUCKDB_CHECK_ARG(path_length);
	return WithErrorHandler(err, [&]() { SetStringOut(path, path_length, *Convert(info)->in_file_path); });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_column_count(duckdb_v2_copy_to_bind_info_handle info, idx_t *count,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(info)->in_types->size(); });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_column_type(duckdb_v2_copy_to_bind_info_handle info, idx_t index,
                                                       duckdb_v2_logical_type_handle *type,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(type);
	*type = nullptr;
	return WithErrorHandler(
	    err, [&]() { *type = GetColumnType(*Convert(info), index, "duckdb_v2_copy_to_bind_get_column_type"); });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_column_name(duckdb_v2_copy_to_bind_info_handle info, idx_t index,
                                                       const char **name, idx_t *name_length,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(name);
	DUCKDB_CHECK_ARG(name_length);
	return WithErrorHandler(err, [&]() {
		SetStringOut(name, name_length, GetColumnName(*Convert(info), index, "duckdb_v2_copy_to_bind_get_column_name"));
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_option_count(duckdb_v2_copy_to_bind_info_handle info, idx_t *count,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(info)->in_options.size(); });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_option_name(duckdb_v2_copy_to_bind_info_handle info, idx_t index,
                                                       const char **name, idx_t *name_length,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(name);
	DUCKDB_CHECK_ARG(name_length);
	return WithErrorHandler(err, [&]() {
		SetStringOut(name, name_length,
		             *GetOption(*Convert(info), index, "duckdb_v2_copy_to_bind_get_option_name").first);
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_bind_get_option_value(duckdb_v2_copy_to_bind_info_handle info, idx_t index,
                                                        duckdb_v2_value_handle *value,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(value);
	*value = nullptr;
	return WithErrorHandler(
	    err, [&]() { *value = GetOptionValue(*Convert(info), index, "duckdb_v2_copy_to_bind_get_option_value"); });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO batch size
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_size_get_user_data(duckdb_v2_copy_to_batch_size_info_handle info, void **data,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_size_get_bind_data(duckdb_v2_copy_to_batch_size_info_handle info, void **data,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_size_set_target(duckdb_v2_copy_to_batch_size_info_handle info, idx_t rows,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() { Convert(info)->out_target = rows; });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO init
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_init_get_user_data(duckdb_v2_copy_to_init_info_handle info, void **data,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_init_get_bind_data(duckdb_v2_copy_to_init_info_handle info, void **data,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_init_get_file_path(duckdb_v2_copy_to_init_info_handle info, const char **path,
                                                     idx_t *path_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(path);
	DUCKDB_CHECK_ARG(path_length);
	return WithErrorHandler(err, [&]() { SetStringOut(path, path_length, *Convert(info)->in_file_path); });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_init_set_init_data(duckdb_v2_copy_to_init_info_handle info, duckdb_v2_opaque *data,
                                                     duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { Convert(info)->out_init_data = *data; });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO batch
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_get_user_data(duckdb_v2_copy_to_batch_info_handle info, void **data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_get_bind_data(duckdb_v2_copy_to_batch_info_handle info, void **data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_get_init_data(duckdb_v2_copy_to_batch_info_handle info, void **data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_init_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_take_input(duckdb_v2_copy_to_batch_info_handle info,
                                                   duckdb_v2_column_data_collection_handle *collection,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(collection);
	*collection = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &batch_info = *Convert(info);
		if (!batch_info.in_collection) {
			throw duckdb::InvalidInputException("The batch input was already taken.");
		}
		*collection = Convert(batch_info.in_collection.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_batch_set_batch_data(duckdb_v2_copy_to_batch_info_handle info, duckdb_v2_opaque *data,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { Convert(info)->out_batch_data = *data; });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO flush
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_flush_get_user_data(duckdb_v2_copy_to_flush_info_handle info, void **data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_flush_get_bind_data(duckdb_v2_copy_to_flush_info_handle info, void **data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_flush_get_init_data(duckdb_v2_copy_to_flush_info_handle info, void **data,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_init_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_flush_get_batch_data(duckdb_v2_copy_to_flush_info_handle info, void **data,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_batch_data; });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO finalize
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_finalize_get_user_data(duckdb_v2_copy_to_finalize_info_handle info, void **data,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_finalize_get_bind_data(duckdb_v2_copy_to_finalize_info_handle info, void **data,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_finalize_get_init_data(duckdb_v2_copy_to_finalize_info_handle info, void **data,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_init_data; });
}

//----------------------------------------------------------------------------------------------------------------------
// COPY FROM
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_from_set_table_function(duckdb_v2_copy_function_handle function, const char *name,
                                                       idx_t name_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(
	    err, [&]() { Convert(function)->info.from_table_function = duckdb::Identifier(Convert(name, name_length)); });
}

//----------------------------------------------------------------------------------------------------------------------
// Register / destroy
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_connection_register_copy_function(duckdb_v2_connection_handle conn,
                                                            duckdb_v2_copy_function_handle function,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(conn);
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		auto &context = *Convert(conn)->context;
		context.RunFunctionInTransaction([&]() {
			auto &catalog = duckdb::Catalog::GetSystemCatalog(context);
			duckdb::unique_ptr<duckdb::TableFunctionSet> from_overloads;
			if (Convert(function)->info.HasCopyFrom()) {
				auto from_entry = catalog.GetEntry(
				    context, duckdb::CatalogType::TABLE_FUNCTION_ENTRY, duckdb::Identifier::DefaultSchema(),
				    Convert(function)->info.from_table_function, duckdb::OnEntryNotFound::RETURN_NULL);
				from_overloads = CopyReaderOverloads(from_entry);
			}
			auto info = duckdb::CreateCopyFunctionInfo(Convert(function)->Build(*context.db, from_overloads.get()));
			info.on_conflict = duckdb::OnCreateConflict::ALTER_ON_CONFLICT;
			catalog.CreateCopyFunction(context, info);
		});
	});
}

DUCKDB_V2_ERROR duckdb_v2_extension_register_copy_function(duckdb_v2_extension_handle extension,
                                                           duckdb_v2_copy_function_handle function,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() {
		auto &loader = GetExtensionLoader(extension);
		duckdb::unique_ptr<duckdb::TableFunctionSet> from_overloads;
		if (Convert(function)->info.HasCopyFrom()) {
			from_overloads =
			    CopyReaderOverloads(loader.TryGetTableFunction(Convert(function)->info.from_table_function));
		}
		loader.RegisterFunction(Convert(function)->Build(loader.GetDatabaseInstance(), from_overloads.get()));
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_function_destroy(duckdb_v2_copy_function_handle *function) {
	return WithErrorHandler(nullptr, [&]() {
		if (!function) {
			return;
		}
		if (*function) {
			delete Convert(*function);
			*function = nullptr;
		}
	});
}

//----------------------------------------------------------------------------------------------------------------------
// COPY TO Statistics
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_statistics_callback(duckdb_v2_copy_function_handle function,
                                                          duckdb_v2_copy_to_statistics_callback_fn callback,
                                                          duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_statistics_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_get_user_data(duckdb_v2_copy_to_statistics_info_handle info, void **data,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_get_bind_data(duckdb_v2_copy_to_statistics_info_handle info, void **data,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_bind_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_get_init_data(duckdb_v2_copy_to_statistics_info_handle info, void **data,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->in_init_data; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_set_row_count(duckdb_v2_copy_to_statistics_info_handle info,
                                                           idx_t row_count, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() { Convert(info)->out_row_count = row_count; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_set_file_size(duckdb_v2_copy_to_statistics_info_handle info,
                                                           idx_t file_size_bytes, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() { Convert(info)->out_file_size_bytes = file_size_bytes; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_set_file_size_callback(duckdb_v2_copy_function_handle function,
                                                         duckdb_v2_copy_to_file_size_callback_fn callback,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(function);
	return WithErrorHandler(err, [&]() { Convert(function)->info.to_file_size_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_set_footer_size(duckdb_v2_copy_to_statistics_info_handle info,
                                                             idx_t footer_size_bytes,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		Convert(info)->out_has_footer_size = true;
		Convert(info)->out_footer_size_bytes = footer_size_bytes;
	});
}

DUCKDB_V2_ERROR duckdb_v2_copy_to_statistics_set_extra_info(duckdb_v2_copy_to_statistics_info_handle info,
                                                            const char *name, idx_t name_length, idx_t value,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(name);
	return WithErrorHandler(err, [&]() {
		auto &extra_info = Convert(info)->out_extra_info;
		duckdb::string key(name, name_length);
		auto existing = extra_info.find(key);
		if (existing != extra_info.end()) {
			extra_info.erase(existing);
		}
		extra_info.insert(key, duckdb::Value::UBIGINT(value));
	});
}
