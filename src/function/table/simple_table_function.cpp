#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/function/table_function_input.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/function/table_function_input.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// RowAppender
//===--------------------------------------------------------------------===//
RowAppender::RowAppender(ClientContext &context, ColumnDataCollection &collection_p) : collection(collection_p) {
	chunk.Initialize(Allocator::Get(context), collection.Types());
}

RowAppender::~RowAppender() {
	Flush();
}

void RowAppender::Append(vector<Value> values) {
	auto &types = collection.Types();
	if (values.size() != types.size()) {
		throw InternalException("RowAppender::Append: %llu values for %llu columns", values.size(), types.size());
	}
	auto row = chunk.size();
	for (idx_t col = 0; col < values.size(); col++) {
		// Append grows the child vector by one, so chunk.size() follows the children
		chunk.data[col].Append(values[col].DefaultCastAs(types[col]));
	}
	chunk.CheckCardinality(row + 1);
	if (chunk.size() == STANDARD_VECTOR_SIZE) {
		Flush();
	}
}

void RowAppender::Flush() {
	if (chunk.size() == 0) {
		return;
	}
	collection.Append(chunk);
	chunk.Reset();
}

//===--------------------------------------------------------------------===//
// SimpleBindData
//===--------------------------------------------------------------------===//
SimpleBindData::~SimpleBindData() {
}

unique_ptr<FunctionData> SimpleBindData::Copy() const {
	return make_uniq<SimpleBindData>();
}

bool SimpleBindData::Equals(const FunctionData &other) const {
	return false;
}

//===--------------------------------------------------------------------===//
// SimpleTableFunction
//===--------------------------------------------------------------------===//
namespace {

struct SimpleTableFunctionInfo : public TableFunctionInfo {
	//! Fixed-column overload
	child_list_t<LogicalType> columns;
	SimpleTableFunction::simple_produce_t produce;
	//! Argument-taking overload
	SimpleTableFunction::simple_bind_t bind;
	SimpleTableFunction::simple_produce_bound_t produce_bound;
};

//! Carries what the scan needs from bind to init: the full column types and the user's bind-time state
struct SimpleFunctionData : public FunctionData {
	unique_ptr<SimpleBindData> user_data;
	vector<LogicalType> types;
	//! The function's info; the TableFunction in the plan keeps it alive
	optional_ptr<TableFunctionInfo> info;

	unique_ptr<FunctionData> Copy() const override {
		auto result = make_uniq<SimpleFunctionData>();
		result->user_data = unique_ptr_cast<FunctionData, SimpleBindData>(user_data->Copy());
		result->types = types;
		result->info = info;
		return std::move(result);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<SimpleFunctionData>();
		return types == other.types && user_data->Equals(*other.user_data);
	}
};

struct SimpleTableFunctionState : public GlobalTableFunctionState {
	explicit SimpleTableFunctionState(ClientContext &context, vector<LogicalType> types)
	    : collection(context, std::move(types)) {
	}

	ColumnDataCollection collection;
	ColumnDataScanState scan_state;
};

unique_ptr<FunctionData> SimpleTableFunctionBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &info = input.info->Cast<SimpleTableFunctionInfo>();
	auto result = make_uniq<SimpleFunctionData>();
	child_list_t<LogicalType> columns;
	if (info.bind) {
		result->user_data = info.bind(context, input, columns);
	} else {
		columns = info.columns;
	}
	for (auto &col : columns) {
		names.emplace_back(col.first);
		return_types.push_back(col.second);
	}
	if (!result->user_data) {
		result->user_data = make_uniq<SimpleBindData>();
	}
	result->types = return_types;
	result->info = input.info;
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> SimpleTableFunctionInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<SimpleFunctionData>();
	auto &info = bind_data.info->Cast<SimpleTableFunctionInfo>();

	auto result = make_uniq<SimpleTableFunctionState>(context, bind_data.types);
	{
		RowAppender rows(context, result->collection);
		if (info.produce_bound) {
			info.produce_bound(context, *bind_data.user_data, rows);
		} else {
			info.produce(context, rows);
		}
	}
	// scan only the requested columns, in the requested order
	vector<column_t> column_ids;
	for (auto &column_index : input.column_indexes) {
		column_ids.push_back(column_index.GetPrimaryIndex());
	}
	result->collection.InitializeScan(result->scan_state, std::move(column_ids));
	return std::move(result);
}

void SimpleTableFunctionScan(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SimpleTableFunctionState>();
	state.collection.Scan(state.scan_state, output);
}

TableFunction CreateInternal(const string &name, const vector<LogicalType> &arguments,
                             shared_ptr<SimpleTableFunctionInfo> info) {
	TableFunction function(Identifier(name), arguments, SimpleTableFunctionScan, SimpleTableFunctionBind,
	                       SimpleTableFunctionInit);
	function.projection_pushdown = true;
	function.function_info = std::move(info);
	return function;
}

} // namespace

TableFunction SimpleTableFunction::Create(const string &name, child_list_t<LogicalType> columns,
                                          simple_produce_t produce) {
	auto info = make_shared_ptr<SimpleTableFunctionInfo>();
	info->columns = std::move(columns);
	info->produce = std::move(produce);
	return CreateInternal(name, {}, std::move(info));
}

TableFunction SimpleTableFunction::Create(const string &name, const vector<LogicalType> &arguments,
                                          named_parameter_type_map_t named_parameters, simple_bind_t bind,
                                          simple_produce_bound_t produce) {
	auto info = make_shared_ptr<SimpleTableFunctionInfo>();
	info->bind = std::move(bind);
	info->produce_bound = std::move(produce);
	auto function = CreateInternal(name, arguments, std::move(info));
	if (!named_parameters.empty()) {
		function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &kwargs) {
			for (auto &parameter : named_parameters) {
				kwargs.Add(parameter.first, parameter.second);
			}
		});
	}
	return function;
}

} // namespace duckdb
