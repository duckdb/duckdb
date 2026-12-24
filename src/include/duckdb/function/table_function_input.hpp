//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table_function_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/function/table_function_decl.hpp"
#include "duckdb/execution/physical_operator_states.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/common/projection_index.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/common/enums/pipeline_execution_order.hpp"

namespace duckdb {

struct GlobalTableFunctionState {
public:
	// value returned from MaxThreads when as many threads as possible should be used
	constexpr static const int64_t MAX_THREADS = 999999999;

public:
	DUCKDB_API virtual ~GlobalTableFunctionState();

	virtual idx_t MaxThreads() const {
		return 1;
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct LocalTableFunctionState {
	DUCKDB_API virtual ~LocalTableFunctionState();

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct TableFunctionBindInput {
	TableFunctionBindInput(vector<Value> &inputs, named_argument_map_t &named_parameters,
	                       vector<LogicalType> &input_table_types, vector<Identifier> &input_table_names,
	                       optional_ptr<TableFunctionInfo> info, optional_ptr<Binder> binder,
	                       BoundTableFunction &table_function, const TableFunctionRef &ref,
	                       optional_ptr<unique_ptr<LogicalOperator>> input_plan = nullptr)
	    : inputs(inputs), named_parameters(named_parameters), input_table_types(input_table_types),
	      input_table_names(input_table_names), info(info), binder(binder), table_function(table_function), ref(ref),
	      input_plan(input_plan) {
	}

	vector<Value> &inputs;
	named_argument_map_t &named_parameters;
	vector<LogicalType> &input_table_types;
	vector<Identifier> &input_table_names;
	optional_ptr<TableFunctionInfo> info;
	optional_ptr<Binder> binder;
	BoundTableFunction &table_function;
	const TableFunctionRef &ref;
	optional_ptr<unique_ptr<LogicalOperator>> input_plan;
	//! (Optional) Set when a multi-file scan binds this function to read one of its files
	optional_ptr<const TableFunctionFileBindInput> multi_file_input;
	//! (Optional) The columns the caller wants the function to produce, e.g. the columns of the target of a COPY FROM
	optional_ptr<const vector<Identifier>> expected_names;
	optional_ptr<const vector<LogicalType>> expected_types;
};

struct TableFunctionInitInput {
	TableFunctionInitInput(optional_ptr<const FunctionData> bind_data_p, vector<column_t> column_ids_p,
	                       const vector<idx_t> &projection_ids_p, optional_ptr<TableFilterSet> filters_p,
	                       optional_ptr<SampleOptions> sample_options_p = nullptr,
	                       optional_ptr<const PhysicalOperator> op_p = nullptr)
	    : bind_data(bind_data_p), column_ids(std::move(column_ids_p)), projection_ids(projection_ids_p),
	      filters(filters_p), sample_options(sample_options_p), op(op_p) {
		for (auto &col_id : column_ids) {
			column_indexes.emplace_back(col_id);
		}
	}

	TableFunctionInitInput(optional_ptr<const FunctionData> bind_data_p, vector<ColumnIndex> column_indexes_p,
	                       const vector<idx_t> &projection_ids_p, optional_ptr<TableFilterSet> filters_p,
	                       optional_ptr<SampleOptions> sample_options_p = nullptr,
	                       optional_ptr<const PhysicalOperator> op_p = nullptr)
	    : bind_data(bind_data_p), column_indexes(std::move(column_indexes_p)), projection_ids(projection_ids_p),
	      filters(filters_p), sample_options(sample_options_p), op(op_p) {
		for (auto &col_id : column_indexes) {
			column_ids.emplace_back(col_id.GetPrimaryIndex());
		}
	}

	optional_ptr<const FunctionData> bind_data;
	vector<column_t> column_ids;
	vector<ColumnIndex> column_indexes;
	const vector<idx_t> projection_ids;
	optional_ptr<TableFilterSet> filters;
	optional_ptr<SampleOptions> sample_options;
	optional_ptr<const PhysicalOperator> op;
	//! (Optional) Set when a multi-file scan initializes this function to read one of its files
	optional_ptr<const TableFunctionFileInitInput> multi_file_input;
	//! Runtime pipeline requirements, supplied only when initializing the source's local state.
	PipelineExecutionOrder execution_order = PipelineExecutionOrder::ORDERED;
	idx_t max_threads = 1;
	//! (Optional) A hint that the plan needs at most this many rows from the scan. It counts the rows the function
	//! emits, summed over all of its threads, after the function has applied its own pushed-down filters.
	//! The function may use it to stop handing out new work once that many rows were emitted. Work that is already
	//! assigned must still complete, so that under preserved insertion order a LIMIT keeps the first rows.
	//! Ignoring the hint stays correct, a limit operator above the scan enforces the actual limit.
	//! Supplied when initializing the global state. A multi-file scan also passes it to the wrapped function's
	//! initialization when it reads one of its files.
	optional_idx row_limit;

	bool CanRemoveFilterColumns() const {
		if (projection_ids.empty()) {
			// No filter columns to remove.
			return false;
		}
		if (projection_ids.size() == column_ids.size()) {
			// Filter column is used in remainder of plan, so we cannot remove it.
			return false;
		}
		// Fewer columns need to be projected out than that we scan.
		return true;
	}
};

struct TableFunctionInput {
public:
	TableFunctionInput(optional_ptr<const FunctionData> bind_data_p,
	                   optional_ptr<LocalTableFunctionState> local_state_p,
	                   optional_ptr<GlobalTableFunctionState> global_state_p)
	    : bind_data(bind_data_p), local_state(local_state_p), global_state(global_state_p), async_result() {
	}

public:
	//! Handles a BLOCKED result per the execution mode, returns true when the function must return to yield
	DUCKDB_API bool HandleBlocked(AsyncResult &blocked_result);
	//! Like HandleBlocked, but a synchronous execution runs the tasks side by side instead of one after the other
	DUCKDB_API bool HandleBlocked(ClientContext &context, AsyncResult &blocked_result);

public:
	optional_ptr<const FunctionData> bind_data;
	optional_ptr<LocalTableFunctionState> local_state;
	optional_ptr<GlobalTableFunctionState> global_state;
	AsyncResult async_result {};
	AsyncResultsExecutionMode results_execution_mode {AsyncResultsExecutionMode::SYNCHRONOUS};
	//! Interrupt state of the calling task, so the function might park and wake-up by returning a taskless Blocked res
	optional_ptr<const InterruptState> interrupt_state;
};

struct TableFunctionPartitionInput {
	TableFunctionPartitionInput(optional_ptr<const FunctionData> bind_data_p, const vector<column_t> &partition_ids)
	    : bind_data(bind_data_p), partition_ids(partition_ids) {
	}

	optional_ptr<const FunctionData> bind_data;
	const vector<column_t> &partition_ids;
};

struct TableFunctionProjectionExpressionInput {
	LogicalGet &get;
	const Expression &expr;
	//! Position of pushed down column within get, usage: get.GetColumnIds()[column_index]
	ProjectionIndex column_index;
};

struct TableFunctionToStringInput {
	TableFunctionToStringInput(const BoundTableFunction &table_function_p, optional_ptr<const FunctionData> bind_data_p)
	    : table_function(table_function_p), bind_data(bind_data_p) {
	}
	const BoundTableFunction &table_function;
	optional_ptr<const FunctionData> bind_data;
};

struct TableFunctionGetPartitionInput {
public:
	TableFunctionGetPartitionInput(optional_ptr<const FunctionData> bind_data_p,
	                               optional_ptr<LocalTableFunctionState> local_state_p,
	                               optional_ptr<GlobalTableFunctionState> global_state_p,
	                               const OperatorPartitionInfo &partition_info_p)
	    : bind_data(bind_data_p), local_state(local_state_p), global_state(global_state_p),
	      partition_info(partition_info_p) {
	}

public:
	optional_ptr<const FunctionData> bind_data;
	optional_ptr<LocalTableFunctionState> local_state;
	optional_ptr<GlobalTableFunctionState> global_state;
	const OperatorPartitionInfo &partition_info;
};

struct TableFunctionGetStatisticsInput {
public:
	TableFunctionGetStatisticsInput(const FunctionData *bind_data, const ColumnIndex &column_index)
	    : bind_data(bind_data), column_index(column_index) {
	}

public:
	optional_ptr<const FunctionData> bind_data;
	ColumnIndex column_index;
};

struct GetPartitionStatsInput {
	GetPartitionStatsInput(const BoundTableFunction &table_function_p, optional_ptr<const FunctionData> bind_data_p)
	    : table_function(table_function_p), bind_data(bind_data_p) {
	}

	const BoundTableFunction &table_function;
	optional_ptr<const FunctionData> bind_data;
};

struct TableFunctionGetBindInfoInput {
public:
	TableFunctionGetBindInfoInput(ClientContext &context, optional_ptr<const FunctionData> bind_data_p)
	    : context(context), bind_data(bind_data_p) {
	}

public:
	ClientContext &context;
	optional_ptr<const FunctionData> bind_data;
};

struct TableFunctionGetMetricsInput {
public:
	TableFunctionGetMetricsInput(ClientContext &context, optional_ptr<const FunctionData> bind_data_p,
	                             optional_ptr<LocalTableFunctionState> local_state_p,
	                             optional_ptr<GlobalTableFunctionState> global_state_p, OperatorMetrics &metrics_p)
	    : context(context), bind_data(bind_data_p), local_state(local_state_p), global_state(global_state_p),
	      operator_metrics(metrics_p) {
	}

public:
	ClientContext &context;
	optional_ptr<const FunctionData> bind_data;
	optional_ptr<LocalTableFunctionState> local_state;
	optional_ptr<GlobalTableFunctionState> global_state;
	OperatorMetrics &operator_metrics;
};

enum class ScanType : uint8_t { TABLE, PARQUET, EXTERNAL };

struct BindInfo {
public:
	explicit BindInfo(ScanType type_p) : type(type_p) {};

	unordered_map<string, Value> options;
	ScanType type;

	//! An identifier attached to a result column of the bound call, or to a field nested inside one (addressed as in
	//! MultiFileColumnDefinition::ResolveChildPath) - e.g. a field id, by which a multi-file function wrapping the
	//! function maps the columns of its files onto one another
	struct ColumnIdentifier {
		idx_t column_index;
		vector<idx_t> child_path;
		Value identifier;
	};
	vector<ColumnIdentifier> column_identifiers;

	void InsertOption(const string &name, Value value) { // NOLINT: work-around bug in clang-tidy
		if (options.find(name) != options.end()) {
			throw InternalException("This option already exists");
		}
		options.emplace(name, std::move(value));
	}
	template <class T>
	T GetOption(const string &name) {
		if (options.find(name) == options.end()) {
			throw InternalException("This option does not exist");
		}
		return options[name].GetValue<T>();
	}
	template <class T>
	vector<T> GetOptionList(const string &name) {
		if (options.find(name) == options.end()) {
			throw InternalException("This option does not exist");
		}
		auto option = options[name];
		if (option.type().id() != LogicalTypeId::LIST) {
			throw InternalException("This option is not a list");
		}
		vector<T> result;
		auto list_children = ListValue::GetChildren(option);
		for (auto &child : list_children) {
			result.emplace_back(child.GetValue<T>());
		}
		return result;
	}
};

struct TableFunctionToSQLResult {
	unique_ptr<TableRef> source;
	string unsupported_reason;
};

} // namespace duckdb
