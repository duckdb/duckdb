#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/scan_state.hpp"

namespace duckdb::capiv2 {

//! The callbacks and the user data of a registered index type
class CV2IndexTypeInfo : public IndexTypeInfo {
public:
	void *GetUserData() const {
		return user_data ? user_data->GetData() : nullptr;
	}

public:
	string name;
	duckdb_v2_index_type_create_callback_fn create_cb = nullptr;
	duckdb_v2_index_type_destroy_callback_fn destroy_cb = nullptr;
	duckdb_v2_index_type_append_callback_fn append_cb = nullptr;
	duckdb_v2_index_type_delete_callback_fn delete_cb = nullptr;
	duckdb_v2_index_type_clear_callback_fn clear_cb = nullptr;
	duckdb_v2_index_type_size_callback_fn size_cb = nullptr;
	duckdb_v2_index_type_scan_init_callback_fn scan_init_cb = nullptr;
	duckdb_v2_index_type_scan_callback_fn scan_cb = nullptr;
	shared_ptr<CV2UserData> user_data;
};

//! A strategy of an index type being built
struct CV2IndexStrategy {
	DUCKDB_V2_INDEX_STRATEGY_KIND kind;
	IndexFilterStrategy filter;
};

using CV2IndexOptions = vector<std::pair<string, Value>>;

//! One index as its callbacks see it
struct CV2IndexInfo {
	CV2IndexInfo(const CV2IndexTypeInfo &type_info, const Identifier &name, const vector<LogicalType> &key_types,
	             const CV2IndexOptions &options, void *state)
	    : user_data(type_info.GetUserData()), name(name), key_types(key_types), options(options), state(state) {
	}

	void *user_data;
	const Identifier &name;
	const vector<LogicalType> &key_types;
	//! The WITH options, ordered by name
	const CV2IndexOptions &options;
	void *state;
	//! Only the create callback sets the state
	bool can_set_state = false;
	//! Whether the create callback set the state
	bool state_was_set = false;
};

static auto Convert(duckdb_v2_index_info_handle info) -> CV2IndexInfo * {
	return reinterpret_cast<CV2IndexInfo *>(info);
}
static auto Convert(CV2IndexInfo *info) -> duckdb_v2_index_info_handle {
	return reinterpret_cast<duckdb_v2_index_info_handle>(info);
}

static const CV2IndexOptions::value_type &GetIndexOption(const CV2IndexInfo &info, idx_t index,
                                                         const char *function_name) {
	if (index >= info.options.size()) {
		throw InvalidInputException("Index out of bounds in %s", function_name);
	}
	return info.options[index];
}

//! An index whose contents live behind the callbacks of an index type
class CV2BoundIndex : public BoundIndex {
public:
	CV2BoundIndex(CreateIndexInput &input, shared_ptr<IndexTypeInfo> info_p, CV2IndexOptions options_p)
	    : BoundIndex(input.name, info_p->Cast<CV2IndexTypeInfo>().name, input.constraint_type, input.column_ids,
	                 input.table_io_manager, input.unbound_expressions, input.db),
	      info_holder(std::move(info_p)), info(info_holder->Cast<CV2IndexTypeInfo>()), options(std::move(options_p)) {
	}

	~CV2BoundIndex() override {
		// An index whose create callback failed without setting a state never existed
		if (!info.destroy_cb || (!created && !has_state)) {
			return;
		}
		auto index_info = GetInfo();
		info.destroy_cb(Convert(&index_info));
	}

	//! Runs the create callback. The state it set is destroyed with the index, also when the callback fails.
	void Create() {
		auto index_info = GetInfo();
		index_info.can_set_state = true;
		CV2ErrorInfo err = {};
		auto err_ptr = Convert(&err);
		info.create_cb(Convert(&index_info), &err_ptr);
		state = index_info.state;
		has_state = index_info.state_was_set;
		if (err.HasError()) {
			err.ThrowAsException();
		}
		created = true;
	}

public:
	ErrorData Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) override {
		l.AssertHeld(*this);
		DataChunk keys;
		InitializeExpressionChunk(keys, chunk.size());
		try {
			ExecuteExpressions(chunk, keys);
		} catch (std::exception &ex) {
			return ErrorData(ex);
		}
		return Insert(l, keys, row_ids);
	}

	ErrorData Insert(IndexLock &l, DataChunk &keys, Vector &row_ids) override {
		l.AssertHeld(*this);
		try {
			InvokeWithRows(info.append_cb, keys, row_ids);
		} catch (std::exception &ex) {
			return ErrorData(ex);
		}
		return ErrorData();
	}

	ErrorData Insert(IndexLock &l, DataChunk &keys, Vector &row_ids, IndexAppendInfo &) override {
		return Insert(l, keys, row_ids);
	}

	idx_t TryDelete(IndexLock &l, DataChunk &entries, Vector &row_ids, optional_ptr<SelectionVector> deleted_sel,
	                optional_ptr<SelectionVector>) override {
		l.AssertHeld(*this);
		DataChunk keys;
		InitializeExpressionChunk(keys, entries.size());
		ExecuteExpressions(entries, keys);
		InvokeWithRows(info.delete_cb, keys, row_ids);
		// The index type reports no rows it did not hold
		if (deleted_sel) {
			for (idx_t i = 0; i < entries.size(); i++) {
				deleted_sel->set_index(i, i);
			}
		}
		return entries.size();
	}

	void ResetStorage(IndexLock &l) override {
		l.AssertHeld(*this);
		auto index_info = GetInfo();
		// Clearing runs where nothing can fail, so a reported error is dropped
		CV2ErrorInfo err = {};
		auto err_ptr = Convert(&err);
		info.clear_cb(Convert(&index_info), &err_ptr);
	}

	idx_t GetInMemorySize(IndexLock &l) const override {
		l.AssertHeld(*this);
		if (!info.size_cb) {
			return 0;
		}
		auto index_info = GetInfo();
		idx_t size = 0;
		CV2ErrorInfo err = {};
		auto err_ptr = Convert(&err);
		info.size_cb(Convert(&index_info), &size, &err_ptr);
		if (err.HasError()) {
			err.ThrowAsException();
		}
		return size;
	}

	bool MergeIndexes(IndexLock &l, BoundIndex &) override {
		l.AssertHeld(*this);
		throw NotImplementedException("Index type \"%s\" does not support merging indexes", index_type);
	}

	string GetConstraintViolationMessage(VerifyExistenceType, idx_t, DataChunk &) const override {
		throw NotImplementedException("Index type \"%s\" does not support constraints", index_type);
	}

	// Nothing of the index lives in DuckDB: there is nothing to vacuum or verify
	void Vacuum(IndexLock &l) override {
		l.AssertHeld(*this);
	}
	void Verify(IndexLock &l) override {
		l.AssertHeld(*this);
	}
	void VerifyAllocations(IndexLock &l) override {
		l.AssertHeld(*this);
	}
	void VerifyBuffers(IndexLock &l) override {
		l.AssertHeld(*this);
	}
	string ToString(IndexLock &l, bool) override {
		l.AssertHeld(*this);
		return string();
	}

	CV2IndexInfo GetInfo() const {
		return CV2IndexInfo(info, name, logical_types, options, state);
	}

private:
	//! Passes the rows that have no NULL key to an append or delete callback
	template <class FUN>
	void InvokeWithRows(FUN callback, DataChunk &keys, Vector &row_ids) {
		const auto count = keys.size();
		SelectionVector sel(count);
		const auto valid_count = SelectRowsWithoutNull(keys, sel);
		if (valid_count == 0) {
			return;
		}
		DataChunk valid_keys;
		valid_keys.InitializeEmpty(keys.GetTypes());
		Vector valid_row_ids(row_ids.GetType());
		if (valid_count == count) {
			valid_keys.Reference(keys);
			valid_row_ids.Reference(row_ids);
		} else {
			valid_keys.Slice(keys, sel, valid_count);
			valid_row_ids.Slice(row_ids, sel, valid_count);
		}
		// An index type gets plain vectors: no sequence or dictionary to decode
		valid_keys.Flatten();
		valid_row_ids.Flatten();

		auto index_info = GetInfo();
		CV2ErrorInfo err = {};
		auto err_ptr = Convert(&err);
		callback(Convert(&index_info), Convert(&valid_keys), Convert(&valid_row_ids), &err_ptr);
		if (err.HasError()) {
			err.ThrowAsException();
		}
	}

	//! Selects the rows in which every key is valid, returning how many there are
	static idx_t SelectRowsWithoutNull(DataChunk &keys, SelectionVector &sel) {
		const auto count = keys.size();
		vector<UnifiedVectorFormat> formats(keys.ColumnCount());
		bool can_have_null = false;
		for (idx_t col_idx = 0; col_idx < keys.ColumnCount(); col_idx++) {
			keys.data[col_idx].ToUnifiedFormat(formats[col_idx]);
			can_have_null = can_have_null || formats[col_idx].validity.CanHaveNull();
		}
		if (!can_have_null) {
			return count;
		}
		idx_t valid_count = 0;
		for (idx_t row_idx = 0; row_idx < count; row_idx++) {
			bool valid = true;
			for (auto &format : formats) {
				valid = valid && format.validity.RowIsValid(format.sel->get_index(row_idx));
			}
			if (valid) {
				sel.set_index(valid_count++, row_idx);
			}
		}
		return valid_count;
	}

private:
	shared_ptr<IndexTypeInfo> info_holder;
	const CV2IndexTypeInfo &info;
	CV2IndexOptions options;
	//! The state the create callback set, released by the destroy callback
	void *state = nullptr;
	bool has_state = false;
	//! Whether the create callback succeeded
	bool created = false;
};

static unique_ptr<BoundIndex> CV2CreateIndex(CreateIndexInput &input) {
	if (!input.index_info) {
		throw InternalException("an index type of the C API is created without its index type info");
	}
	auto &info = input.index_info->Cast<CV2IndexTypeInfo>();
	if (input.constraint_type != IndexConstraintType::NONE) {
		throw NotImplementedException(
		    "Index type \"%s\" cannot enforce a constraint: create the index without UNIQUE or PRIMARY KEY", info.name);
	}
	if (!input.db.GetStorageManager().InMemory()) {
		throw NotImplementedException("Index type \"%s\" cannot be stored yet: create the index on a table of an "
		                              "in-memory database or on a temporary table",
		                              info.name);
	}

	CV2IndexOptions options;
	for (auto &option : input.options) {
		options.emplace_back(option.first, option.second);
	}
	std::sort(options.begin(), options.end(),
	          [](const CV2IndexOptions::value_type &a, const CV2IndexOptions::value_type &b) {
		          return StringUtil::CILessThan(a.first, b.first);
	          });
	auto index = make_uniq<CV2BoundIndex>(input, input.index_info, std::move(options));
	index->Create();
	return std::move(index);
}

//! The scan state the scan init callback set
struct CV2IndexScanState : public IndexScanState {
	explicit CV2IndexScanState(CV2UserData state_p) : state(std::move(state_p)) {
	}

	CV2UserData state;
};

//! The scan keys of a scan as the callbacks see them
struct CV2IndexScanKeys {
	explicit CV2IndexScanKeys(const vector<IndexScanKey> &scan_keys) : scan_keys(scan_keys) {
	}

	const vector<IndexScanKey> &scan_keys;
};

static auto Convert(duckdb_v2_index_scan_keys_handle keys) -> CV2IndexScanKeys * {
	return reinterpret_cast<CV2IndexScanKeys *>(keys);
}
static auto Convert(CV2IndexScanKeys *keys) -> duckdb_v2_index_scan_keys_handle {
	return reinterpret_cast<duckdb_v2_index_scan_keys_handle>(keys);
}

static const IndexScanKey &GetScanKey(duckdb_v2_index_scan_keys_handle keys, idx_t index, const char *function_name) {
	auto &scan_keys = Convert(keys)->scan_keys;
	if (index >= scan_keys.size()) {
		throw InvalidInputException("Index out of bounds in %s", function_name);
	}
	return scan_keys[index];
}

//! The scan the scan init callback starts and the scan state it sets
struct CV2IndexScanInitInfo {
	explicit CV2IndexScanInitInfo(const IndexScanInitInput &input)
	    : scan_keys(input.scan_keys), table_rows(input.table_rows) {
	}

	CV2IndexScanKeys scan_keys;
	idx_t table_rows;
	//! Set when the callback sets a row limit
	optional_idx row_limit;
	//! Set when the callback sets a scan state
	unique_ptr<CV2IndexScanState> scan_state;
	//! Whether the callback declined the scan
	bool declined = false;
};

static auto Convert(duckdb_v2_index_scan_init_info_handle init) -> CV2IndexScanInitInfo * {
	return reinterpret_cast<CV2IndexScanInitInfo *>(init);
}
static auto Convert(CV2IndexScanInitInfo *init) -> duckdb_v2_index_scan_init_info_handle {
	return reinterpret_cast<duckdb_v2_index_scan_init_info_handle>(init);
}

//! One step of a scan as the scan callback sees it
struct CV2IndexScanInfo {
	CV2IndexScanInfo(const IndexScanInput &input, Vector &row_ids)
	    : scan_state(input.state.Cast<CV2IndexScanState>().state.GetData()), row_ids(row_ids) {
	}

	void *scan_state;
	Vector &row_ids;
	//! The number of row ids the callback reported
	idx_t count = 0;
};

static auto Convert(duckdb_v2_index_scan_info_handle scan) -> CV2IndexScanInfo * {
	return reinterpret_cast<CV2IndexScanInfo *>(scan);
}
static auto Convert(CV2IndexScanInfo *scan) -> duckdb_v2_index_scan_info_handle {
	return reinterpret_cast<duckdb_v2_index_scan_info_handle>(scan);
}

static unique_ptr<IndexScanState> CV2IndexScanInit(IndexScanInitInput &input) {
	auto &type_info = input.index_info->Cast<CV2IndexTypeInfo>();
	auto index_info = input.index.Cast<CV2BoundIndex>().GetInfo();
	CV2IndexScanInitInfo init(input);
	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(input.context);
	type_info.scan_init_cb(Convert(&index_info), Convert(&init), Convert(&callback_context), &err_ptr);
	if (err.HasError()) {
		err.ThrowAsException();
	}
	if (init.declined) {
		return nullptr;
	}
	input.row_limit = init.row_limit;
	if (!init.scan_state) {
		return make_uniq<CV2IndexScanState>(CV2UserData());
	}
	return std::move(init.scan_state);
}

static idx_t CV2IndexScan(IndexScanInput &input, Vector &row_ids) {
	auto &type_info = input.index_info->Cast<CV2IndexTypeInfo>();
	auto index_info = input.index.Cast<CV2BoundIndex>().GetInfo();
	CV2IndexScanInfo scan(input, row_ids);
	CV2ErrorInfo err = {};
	auto err_ptr = Convert(&err);
	CV2CallbackContext callback_context(input.context);
	type_info.scan_cb(Convert(&index_info), Convert(&scan), Convert(&callback_context), &err_ptr);
	if (err.HasError()) {
		err.ThrowAsException();
	}
	if (scan.count > STANDARD_VECTOR_SIZE) {
		throw InvalidInputException("The scan callback of index type \"%s\" reported %llu row ids, more than the "
		                            "%llu the vector has room for",
		                            type_info.name, scan.count, idx_t(STANDARD_VECTOR_SIZE));
	}
	if (row_ids.GetVectorType() != VectorType::FLAT_VECTOR) {
		throw InvalidInputException("The scan callback of index type \"%s\" must leave the row id vector flat",
		                            type_info.name);
	}
	return scan.count;
}

class CV2IndexType {
public:
	explicit CV2IndexType(DatabaseInstance &db) : db(db) {
	}

	//! Validates the configuration and returns the index type to install on `target`.
	IndexType Build(DatabaseInstance &target) {
		CheckRegistrationTarget(db, target, "index type");
		if (info.name.empty()) {
			throw InvalidInputException("Index type name cannot be empty.");
		}
		IndexType result;
		result.name = info.name;
		const bool has_scan_cbs = info.scan_init_cb && info.scan_cb;
		const bool any_scan_cb = info.scan_init_cb || info.scan_cb;
		if (any_scan_cb && !has_scan_cbs) {
			throw InvalidInputException(
			    "The scan init and scan callbacks of an index type must be set both or not at all.");
		}
		if (!has_scan_cbs && !strategies.empty()) {
			throw InvalidInputException("Filter strategies require the scan init and scan callbacks of an index type.");
		}
		for (auto &strategy : strategies) {
			if (strategy->filter.function_name.empty()) {
				throw InvalidInputException("A function name must be set for every strategy of an index type.");
			}
			result.AddFilterStrategy(strategy->filter);
		}
		if (!info.create_cb) {
			if (info.destroy_cb || info.append_cb || info.delete_cb || info.clear_cb || info.size_cb || any_scan_cb) {
				throw InvalidInputException(
				    "A create callback must be set for an index type that has other callbacks.");
			}
		}
		// The registered index type keeps the configuration of this moment
		result.index_info = make_shared_ptr<CV2IndexTypeInfo>(info);
		if (!info.create_cb) {
			return result;
		}
		if (!info.append_cb || !info.delete_cb || !info.clear_cb) {
			throw InvalidInputException(
			    "The append, delete and clear callbacks must be set for an index type that has a create callback.");
		}
		result.create_instance = CV2CreateIndex;
		if (has_scan_cbs) {
			result.scan_init = CV2IndexScanInit;
			result.scan = CV2IndexScan;
		}
		return result;
	}

public:
	//! The database it was created for: the only one it can be registered on.
	DatabaseInstance &db;
	CV2IndexTypeInfo info;
	//! Each strategy keeps its address, as handles to them are handed out
	vector<unique_ptr<CV2IndexStrategy>> strategies;
};

static auto Convert(duckdb_v2_index_type_handle type) -> CV2IndexType * {
	return reinterpret_cast<CV2IndexType *>(type);
}
static auto Convert(CV2IndexType *type) -> duckdb_v2_index_type_handle {
	return reinterpret_cast<duckdb_v2_index_type_handle>(type);
}

static auto Convert(duckdb_v2_index_strategy_handle strategy) -> CV2IndexStrategy * {
	return reinterpret_cast<CV2IndexStrategy *>(strategy);
}
static auto Convert(CV2IndexStrategy *strategy) -> duckdb_v2_index_strategy_handle {
	return reinterpret_cast<duckdb_v2_index_strategy_handle>(strategy);
}

} // namespace duckdb::capiv2

//----------------------------------------------------------------------------------------------------------------------
// Public Functions
//----------------------------------------------------------------------------------------------------------------------

using namespace duckdb::capiv2;

DUCKDB_V2_ERROR duckdb_v2_index_type_create(duckdb_v2_factory_handle factory, duckdb_v2_index_type_handle *type,
                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(factory);
	DUCKDB_CHECK_ARG(type);
	*type = nullptr;
	return WithErrorHandler(err, [&]() {
		auto result = duckdb::make_uniq<CV2IndexType>(Convert(factory)->GetDatabase());
		*type = Convert(result.release());
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_name(duckdb_v2_index_type_handle type, const char *name, idx_t name_length,
                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(
	    err, [&]() { Convert(type)->info.name = duckdb::string(ConvertIdentifierName(name, name_length)); });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_user_data(duckdb_v2_index_type_handle type, duckdb_v2_opaque *data,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		Convert(type)->info.user_data = duckdb::make_shared_ptr<CV2UserData>(data->ptr, data->destroy, data->equals);
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_create_callback(duckdb_v2_index_type_handle type,
                                                         duckdb_v2_index_type_create_callback_fn callback,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.create_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_destroy_callback(duckdb_v2_index_type_handle type,
                                                          duckdb_v2_index_type_destroy_callback_fn callback,
                                                          duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.destroy_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_append_callback(duckdb_v2_index_type_handle type,
                                                         duckdb_v2_index_type_append_callback_fn callback,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.append_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_delete_callback(duckdb_v2_index_type_handle type,
                                                         duckdb_v2_index_type_delete_callback_fn callback,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.delete_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_clear_callback(duckdb_v2_index_type_handle type,
                                                        duckdb_v2_index_type_clear_callback_fn callback,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.clear_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_size_callback(duckdb_v2_index_type_handle type,
                                                       duckdb_v2_index_type_size_callback_fn callback,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.size_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_add_strategy(duckdb_v2_index_type_handle type, DUCKDB_V2_INDEX_STRATEGY_KIND kind,
                                                  idx_t strategy_id, duckdb_v2_index_strategy_handle *out_strategy,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	DUCKDB_CHECK_ARG(out_strategy);
	*out_strategy = nullptr;
	return WithErrorHandler(err, [&]() {
		if (kind != DUCKDB_V2_INDEX_STRATEGY_KIND_FILTER) {
			throw duckdb::InvalidInputException("Unknown index strategy kind.");
		}
		auto strategy = duckdb::make_uniq<CV2IndexStrategy>();
		strategy->kind = kind;
		strategy->filter.strategy_id = strategy_id;
		*out_strategy = Convert(strategy.get());
		Convert(type)->strategies.push_back(std::move(strategy));
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_strategy_set_function_schema(duckdb_v2_index_strategy_handle strategy,
                                                             const char *schema, idx_t schema_length,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(strategy);
	DUCKDB_CHECK_STR_ARG(schema, schema_length);
	return WithErrorHandler(err, [&]() {
		auto name = ConvertIdentifierName(schema, schema_length);
		if (name.empty()) {
			throw duckdb::InvalidInputException("The function schema of a strategy cannot be empty.");
		}
		Convert(strategy)->filter.function_schema = duckdb::string(name);
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_strategy_set_function_name(duckdb_v2_index_strategy_handle strategy, const char *name,
                                                           idx_t name_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(strategy);
	DUCKDB_CHECK_STR_ARG(name, name_length);
	return WithErrorHandler(err, [&]() {
		auto function_name = ConvertIdentifierName(name, name_length);
		if (function_name.empty()) {
			throw duckdb::InvalidInputException("The function name of a strategy cannot be empty.");
		}
		Convert(strategy)->filter.function_name = duckdb::string(function_name);
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_strategy_set_key_argument(duckdb_v2_index_strategy_handle strategy, idx_t position,
                                                          duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(strategy);
	return WithErrorHandler(err, [&]() { Convert(strategy)->filter.key_argument = position; });
}

DUCKDB_V2_ERROR duckdb_v2_index_strategy_add_argument_type(duckdb_v2_index_strategy_handle strategy,
                                                           duckdb_v2_logical_type_handle type,
                                                           duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(strategy);
	return WithErrorHandler(err, [&]() {
		auto &argument_types = Convert(strategy)->filter.argument_types;
		if (!type) {
			// ANY stands for an argument of any type
			argument_types.push_back(duckdb::LogicalType::ANY);
			return;
		}
		auto argument_type = Convert(type);
		argument_types.push_back(*argument_type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_scan_init_callback(duckdb_v2_index_type_handle type,
                                                            duckdb_v2_index_type_scan_init_callback_fn callback,
                                                            duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.scan_init_cb = callback; });
}

DUCKDB_V2_ERROR duckdb_v2_index_type_set_scan_callback(duckdb_v2_index_type_handle type,
                                                       duckdb_v2_index_type_scan_callback_fn callback,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() { Convert(type)->info.scan_cb = callback; });
}

//----------------------------------------------------------------------------------------------------------------------
// Index info
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_index_info_get_user_data(duckdb_v2_index_info_handle info, void **data,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() { *data = Convert(info)->user_data; });
}

DUCKDB_V2_ERROR duckdb_v2_index_info_set_state(duckdb_v2_index_info_handle info, void *state,
                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	return WithErrorHandler(err, [&]() {
		auto &index_info = *Convert(info);
		if (!index_info.can_set_state) {
			throw duckdb::InvalidInputException("The state of an index can only be set by the create callback");
		}
		index_info.state = state;
		index_info.state_was_set = true;
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_state(duckdb_v2_index_info_handle info, void **state,
                                               duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(state);
	return WithErrorHandler(err, [&]() { *state = Convert(info)->state; });
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_index_name(duckdb_v2_index_info_handle info, const char **name,
                                                    idx_t *name_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(name);
	DUCKDB_CHECK_ARG(name_length);
	return WithErrorHandler(err, [&]() { SetStringOut(name, name_length, Convert(info)->name); });
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_key_count(duckdb_v2_index_info_handle info, idx_t *count,
                                                   duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(info)->key_types.size(); });
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_key_type(duckdb_v2_index_info_handle info, idx_t index,
                                                  duckdb_v2_logical_type_handle *type,
                                                  duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(type);
	*type = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &key_types = Convert(info)->key_types;
		if (index >= key_types.size()) {
			throw duckdb::InvalidInputException("Index out of bounds in duckdb_v2_index_info_get_key_type");
		}
		*type = Convert(duckdb::LogicalType(key_types[index]));
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_option_count(duckdb_v2_index_info_handle info, idx_t *count,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(info)->options.size(); });
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_option_name(duckdb_v2_index_info_handle info, idx_t index, const char **name,
                                                     idx_t *name_length, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(name);
	DUCKDB_CHECK_ARG(name_length);
	return WithErrorHandler(err, [&]() {
		auto &option = GetIndexOption(*Convert(info), index, "duckdb_v2_index_info_get_option_name");
		SetStringOut(name, name_length, std::string_view(option.first));
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_info_get_option_value(duckdb_v2_index_info_handle info, idx_t index,
                                                      duckdb_v2_value_handle *value, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(info);
	DUCKDB_CHECK_ARG(value);
	*value = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &option = GetIndexOption(*Convert(info), index, "duckdb_v2_index_info_get_option_value");
		*value = Convert(new duckdb::Value(option.second));
	});
}

//----------------------------------------------------------------------------------------------------------------------
// Scan keys
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_index_scan_keys_get_count(duckdb_v2_index_scan_keys_handle keys, idx_t *count,
                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(keys);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(keys)->scan_keys.size(); });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_keys_get_strategy(duckdb_v2_index_scan_keys_handle keys, idx_t index,
                                                       idx_t *strategy_id, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(keys);
	DUCKDB_CHECK_ARG(strategy_id);
	return WithErrorHandler(
	    err, [&]() { *strategy_id = GetScanKey(keys, index, "duckdb_v2_index_scan_keys_get_strategy").strategy_id; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_keys_get_key_index(duckdb_v2_index_scan_keys_handle keys, idx_t index,
                                                        idx_t *key_index, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(keys);
	DUCKDB_CHECK_ARG(key_index);
	return WithErrorHandler(
	    err, [&]() { *key_index = GetScanKey(keys, index, "duckdb_v2_index_scan_keys_get_key_index").key_index; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_keys_is_optional(duckdb_v2_index_scan_keys_handle keys, idx_t index,
                                                      bool *optional, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(keys);
	DUCKDB_CHECK_ARG(optional);
	return WithErrorHandler(
	    err, [&]() { *optional = GetScanKey(keys, index, "duckdb_v2_index_scan_keys_is_optional").optional; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_keys_get_argument_count(duckdb_v2_index_scan_keys_handle keys, idx_t index,
                                                             idx_t *count, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(keys);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() {
		*count = GetScanKey(keys, index, "duckdb_v2_index_scan_keys_get_argument_count").arguments.size();
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_keys_get_argument(duckdb_v2_index_scan_keys_handle keys, idx_t index,
                                                       idx_t argument_index, duckdb_v2_value_handle *value,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(keys);
	DUCKDB_CHECK_ARG(value);
	*value = nullptr;
	return WithErrorHandler(err, [&]() {
		auto &arguments = GetScanKey(keys, index, "duckdb_v2_index_scan_keys_get_argument").arguments;
		if (argument_index >= arguments.size()) {
			throw duckdb::InvalidInputException(
			    "Argument index out of bounds in duckdb_v2_index_scan_keys_get_argument");
		}
		*value = Convert(new duckdb::Value(arguments[argument_index]));
	});
}

//----------------------------------------------------------------------------------------------------------------------
// Scan init
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_index_scan_init_info_get_scan_keys(duckdb_v2_index_scan_init_info_handle init,
                                                             duckdb_v2_index_scan_keys_handle *keys,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(init);
	DUCKDB_CHECK_ARG(keys);
	*keys = nullptr;
	return WithErrorHandler(err, [&]() { *keys = Convert(&Convert(init)->scan_keys); });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_init_info_decline(duckdb_v2_index_scan_init_info_handle init,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(init);
	return WithErrorHandler(err, [&]() { Convert(init)->declined = true; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_init_info_get_table_row_count(duckdb_v2_index_scan_init_info_handle init,
                                                                   idx_t *count, duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(init);
	DUCKDB_CHECK_ARG(count);
	return WithErrorHandler(err, [&]() { *count = Convert(init)->table_rows; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_init_info_set_row_limit(duckdb_v2_index_scan_init_info_handle init, idx_t limit,
                                                             duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(init);
	return WithErrorHandler(err, [&]() { Convert(init)->row_limit = limit; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_init_info_set_scan_state(duckdb_v2_index_scan_init_info_handle init,
                                                              duckdb_v2_opaque *data,
                                                              duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(init);
	DUCKDB_CHECK_ARG(data);
	return WithErrorHandler(err, [&]() {
		Convert(init)->scan_state = duckdb::make_uniq<CV2IndexScanState>(CV2UserData(data->ptr, data->destroy));
	});
}

//----------------------------------------------------------------------------------------------------------------------
// Scan
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_index_scan_info_get_scan_state(duckdb_v2_index_scan_info_handle scan, void **state,
                                                         duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(scan);
	DUCKDB_CHECK_ARG(state);
	return WithErrorHandler(err, [&]() { *state = Convert(scan)->scan_state; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_info_get_row_ids(duckdb_v2_index_scan_info_handle scan,
                                                      duckdb_v2_vector_handle *row_ids,
                                                      duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(scan);
	DUCKDB_CHECK_ARG(row_ids);
	*row_ids = nullptr;
	return WithErrorHandler(err, [&]() { *row_ids = Convert(&Convert(scan)->row_ids); });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_info_get_capacity(duckdb_v2_index_scan_info_handle scan, idx_t *capacity,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(scan);
	DUCKDB_CHECK_ARG(capacity);
	return WithErrorHandler(err, [&]() { *capacity = STANDARD_VECTOR_SIZE; });
}

DUCKDB_V2_ERROR duckdb_v2_index_scan_info_set_count(duckdb_v2_index_scan_info_handle scan, idx_t count,
                                                    duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(scan);
	return WithErrorHandler(err, [&]() { Convert(scan)->count = count; });
}

//----------------------------------------------------------------------------------------------------------------------
// Register
//----------------------------------------------------------------------------------------------------------------------

DUCKDB_V2_ERROR duckdb_v2_instance_register_index_type(duckdb_v2_instance_handle instance,
                                                       duckdb_v2_index_type_handle type,
                                                       duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(instance);
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() {
		auto &db = *Convert(instance)->GetDatabase().instance;
		auto index_type = Convert(type)->Build(db);
		duckdb::DBConfig::GetConfig(db).GetIndexTypes().RegisterIndexType(index_type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_extension_register_index_type(duckdb_v2_extension_handle extension,
                                                        duckdb_v2_index_type_handle type,
                                                        duckdb_v2_error_info_handle *err) {
	DUCKDB_CHECK_ARG(extension);
	DUCKDB_CHECK_ARG(type);
	return WithErrorHandler(err, [&]() {
		auto &loader = GetExtensionLoader(extension);
		auto index_type = Convert(type)->Build(loader.GetDatabaseInstance());
		loader.RegisterIndexType(index_type);
	});
}

DUCKDB_V2_ERROR duckdb_v2_index_type_destroy(duckdb_v2_index_type_handle *type) {
	return WithErrorHandler(nullptr, [&]() {
		if (!type) {
			return;
		}
		if (*type) {
			delete Convert(*type);
			*type = nullptr;
		}
	});
}
