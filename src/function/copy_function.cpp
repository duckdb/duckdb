#include "duckdb/function/copy_function.hpp"

#include "duckdb/common/bind_helpers.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/function/table_function_input.hpp"

namespace duckdb {

CopyFunction::CopyFunction(const Identifier &name)
    : Function(name), plan(nullptr), copy_to_select(nullptr), copy_to_bind(nullptr), copy_options(nullptr),
      copy_to_initialize_local(nullptr), copy_to_initialize_global(nullptr), copy_to_get_written_statistics(nullptr),
      copy_to_sink(nullptr), copy_to_combine(nullptr), copy_to_finalize(nullptr), execution_mode(nullptr),
      initialize_operator(nullptr), plan_batch(nullptr), prepare_batch(nullptr), flush_batch(nullptr),
      file_size_bytes(nullptr), desired_batch_size(nullptr), serialize(nullptr), deserialize(nullptr),
      copy_from_bind(nullptr) {
}

optional<pair<Identifier, LogicalType>> GetCopyNamedParameter(const FunctionSignature &signature,
                                                              const Identifier &option) {
	auto index = signature.GetParameterIndexByName(option);
	if (index.IsValid()) {
		auto &param = signature.GetParameter(index.GetIndex());
		if (param.GetKind() != FunctionParameterKind::KEYWORD_ONLY) {
			return {};
		}
		return make_pair(param.GetName(), param.GetType());
	}
	auto option_schema = signature.GetTypedKwargs();
	auto declared = option_schema ? option_schema->Find(option) : nullptr;
	if (!declared) {
		return {};
	}
	return make_pair(declared->name, declared->type);
}

static Value CastCopyOptionList(ClientContext &context, const Identifier &option, const Value &value,
                                const LogicalType &type) {
	if (value.type() == type) {
		return value;
	}
	string error;
	auto result = value.TryCastAs(context, type, &error);
	if (!result) {
		throw BinderException("COPY parameter %s expects a value of type %s: %s", option, type.ToString(), error);
	}
	return std::move(*result);
}

Value CopyOptionToParameterValue(ClientContext &context, const Identifier &option, const vector<Value> &values,
                                 const LogicalType &type) {
	if (values.empty()) {
		// a bare option is a shorthand for setting a flag - only boolean parameters can be given like that
		if (type.id() == LogicalTypeId::ANY) {
			// an option that takes any value is given the empty list, so that it can report what it expected itself
			return ConvertVectorToValue(values);
		}
		if (type.id() != LogicalTypeId::BOOLEAN) {
			throw BinderException("COPY parameter %s expects a single argument", option);
		}
		return Value::BOOLEAN(true);
	}
	if (type.id() == LogicalTypeId::LIST) {
		// a list given as one value, e.g. [1, 2], is the list itself
		auto list = values.size() == 1 && values[0].type().id() == LogicalTypeId::LIST ? values[0]
		                                                                               : ConvertVectorToValue(values);
		return CastCopyOptionList(context, option, list, type);
	}
	if (type.id() == LogicalTypeId::ANY && values.size() > 1) {
		// an option that takes any value is given the list as-is, so that it can report what it expected itself
		return ConvertVectorToValue(values);
	}
	if (values.size() > 1) {
		throw BinderException("COPY parameter %s expects a single argument", option);
	}
	if (type.id() == LogicalTypeId::ANY || values[0].type() == type) {
		return values[0];
	}
	return values[0].CastAs(context, type);
}

unique_ptr<FunctionData> CopyFromTableFunctionBind(ClientContext &context, CopyFromFunctionBindInput &input,
                                                   vector<Identifier> &expected_names,
                                                   vector<LogicalType> &expected_types) {
	auto &function = input.tf;
	if (!function.bind) {
		throw InternalException("Table function %s cannot be used for COPY FROM - it has no bind", function.name);
	}
	// bind the call SQL would make: the path as the first argument, each option as a named argument
	auto path = function.GetSignature().GetParameter(0).GetType().id() == LogicalTypeId::ANY
	                ? OpenFileInfo(input.info.file_path).ToValue()
	                : Value(input.info.file_path);
	vector<unique_ptr<Expression>> positional_arguments;
	positional_arguments.push_back(make_uniq<BoundConstantExpression>(std::move(path)));
	vector<pair<Identifier, unique_ptr<Expression>>> named_arguments;
	for (auto &entry : input.info.options) {
		auto &values = entry.second;
		auto declared = GetCopyNamedParameter(function.GetSignature(), entry.first);
		Value value;
		if (declared && !values.empty()) {
			value = CopyOptionToParameterValue(context, entry.first, values, declared->second);
		} else {
			// a bare option means true - the binder matches the option to its parameter, or rejects it
			value = values.empty()       ? Value::BOOLEAN(true)
			        : values.size() == 1 ? values[0]
			                             : ConvertVectorToValue(values);
		}
		named_arguments.emplace_back(entry.first, make_uniq<BoundConstantExpression>(std::move(value)));
	}
	TableFunctionSet functions(function.name);
	functions.AddFunction(function);
	ErrorData error;
	FunctionBinder function_binder(context);
	auto resolved = function_binder.BindTableFunction(functions, positional_arguments, named_arguments, error);
	if (!resolved) {
		error.Throw();
	}
	auto &bound_function = resolved->function;
	auto &inputs = resolved->parameters;
	auto &named_parameters = resolved->named_parameters;
	bound_function.SetCallArguments(inputs, named_parameters);

	vector<LogicalType> input_table_types;
	vector<Identifier> input_table_names;
	TableFunctionRef empty_ref;
	TableFunctionBindInput bind_input(inputs, named_parameters, input_table_types, input_table_names,
	                                  bound_function.function_info.get(), nullptr, bound_function, empty_ref);
	bind_input.expected_names = &expected_names;
	bind_input.expected_types = &expected_types;
	vector<LogicalType> return_types;
	vector<Identifier> return_names;
	auto bind_data = bound_function.bind(context, bind_input, return_types, return_names);
	if (return_types.size() != expected_types.size()) {
		throw BinderException("COPY FROM function %s returned %llu columns, but the table expects %llu", function.name,
		                      return_types.size(), expected_types.size());
	}
	for (idx_t i = 0; i < return_types.size(); i++) {
		if (return_types[i] != expected_types[i]) {
			throw BinderException("COPY FROM function %s returned column %s of type %s, but the table "
			                      "expects %s of type %s",
			                      function.name, return_names[i], return_types[i].ToString(), expected_names[i],
			                      expected_types[i].ToString());
		}
	}
	// a deserialized plan binds the call again without the expected columns, so it cannot be verified
	bound_function.verify_serialization = false;
	auto call = make_uniq<CopyFromTableFunctionCall>();
	call->function = std::move(bound_function);
	call->parameters = std::move(inputs);
	call->named_parameters = std::move(named_parameters);
	input.call = std::move(call);
	return bind_data;
}

CopyBatch::CopyBatch() = default;
CopyBatch::CopyBatch(unique_ptr<ColumnDataCollection> collection_p) : collection(std::move(collection_p)) {
}
CopyBatch::CopyBatch(unique_ptr<ColumnDataCollection> collection_p, unique_ptr<CopyBatchPlan> plan_p)
    : collection(std::move(collection_p)), plan(std::move(plan_p)) {
}
CopyBatch::~CopyBatch() = default;
CopyBatch::CopyBatch(CopyBatch &&other) noexcept = default;
CopyBatch &CopyBatch::operator=(CopyBatch &&other) noexcept = default;

CopyOption::CopyOption() : type(LogicalType::ANY), mode(CopyOptionMode::READ_WRITE) {
}

CopyOption::CopyOption(LogicalType type_p, CopyOptionMode mode_p) : type(std::move(type_p)), mode(mode_p) {
}

bool CopyFunctionReturnsColumnTypes(CopyFunctionReturnType return_type) {
	switch (return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS_AND_COLUMN_TYPES:
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST_AND_COLUMN_TYPES:
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES:
		return true;
	default:
		return false;
	}
}

CopyFunctionReturnType GetCopyFunctionBaseReturnType(CopyFunctionReturnType return_type) {
	switch (return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS_AND_COLUMN_TYPES:
		return CopyFunctionReturnType::CHANGED_ROWS;
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST_AND_COLUMN_TYPES:
		return CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST;
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES:
		return CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
	default:
		return return_type;
	}
}

CopyFunctionReturnType GetCopyFunctionReturnTypeWithColumnTypes(CopyFunctionReturnType return_type) {
	switch (return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS:
		return CopyFunctionReturnType::CHANGED_ROWS_AND_COLUMN_TYPES;
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
		return CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST_AND_COLUMN_TYPES;
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS:
		return CopyFunctionReturnType::WRITTEN_FILE_STATISTICS_AND_COLUMN_TYPES;
	default:
		return return_type;
	}
}

vector<Identifier> GetCopyFunctionReturnNames(CopyFunctionReturnType return_type) {
	if (CopyFunctionReturnsColumnTypes(return_type)) {
		auto names = GetCopyFunctionReturnNames(GetCopyFunctionBaseReturnType(return_type));
		names.emplace_back("columns");
		return names;
	}
	switch (return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS:
		return {"Count"};
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
		return {"Count", "Files"};
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS:
		return {"filename",          "count",          "file_size_bytes", "footer_size_bytes",
		        "column_statistics", "partition_keys", "extra_info"};
	default:
		throw NotImplementedException("Unknown CopyFunctionReturnType");
	}
}

vector<LogicalType> GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType return_type) {
	if (CopyFunctionReturnsColumnTypes(return_type)) {
		auto types = GetCopyFunctionReturnLogicalTypes(GetCopyFunctionBaseReturnType(return_type));
		//! columns: the name and type of every copied column
		types.push_back(
		    LogicalType::LIST(LogicalType::STRUCT({{"name", LogicalType::VARCHAR}, {"type", LogicalType::TYPE()}})));
		return types;
	}
	switch (return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS:
		return {LogicalType::BIGINT};
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
		return {LogicalType::BIGINT, LogicalType::LIST(LogicalType::VARCHAR)};
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS:
		return {//! filename
		        LogicalType::VARCHAR,
		        //! count
		        LogicalType::UBIGINT,
		        //! file size bytes
		        LogicalType::UBIGINT,
		        //! footer size bytes
		        LogicalType::UBIGINT,
		        //! column_path (potentially nested) -> map(stats_type -> value)
		        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)),
		        //! partition key -> value
		        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
		        //! format-specific extra info (e.g. row_group_count)
		        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARIANT())};
	default:
		throw NotImplementedException("Unknown CopyFunctionReturnType");
	}
}

CopyFunctionBatchAnalyzer::CopyFunctionBatchAnalyzer(const idx_t &current_batch_size,
                                                     const idx_t &current_batch_size_bytes,
                                                     const optional_idx &batch_size,
                                                     const optional_idx &batch_size_bytes)
    : current_batch_size(current_batch_size), current_batch_size_bytes(current_batch_size_bytes),
      batch_size(batch_size), batch_size_bytes(batch_size_bytes) {
}

CopyFunctionBatchAnalyzer::CopyFunctionBatchAnalyzer(const ColumnDataCollection &batch, const optional_idx &batch_size,
                                                     const optional_idx &batch_size_bytes)
    : CopyFunctionBatchAnalyzer(batch.Count(), batch.SizeInBytes(), batch_size, batch_size_bytes) {
}

bool CopyFunctionBatchAnalyzer::AnyBatchQualifies() const {
	return !batch_size.IsValid() && !batch_size_bytes.IsValid();
}

bool CopyFunctionBatchAnalyzer::ExceedsBatchSize() const {
	return batch_size.IsValid() && current_batch_size >= batch_size.GetIndex();
}

bool CopyFunctionBatchAnalyzer::ExceedsBatchSizeBytes() const {
	return batch_size_bytes.IsValid() && current_batch_size_bytes >= batch_size_bytes.GetIndex();
}

bool CopyFunctionBatchAnalyzer::MeetsFlushCriteria() const {
	return AnyBatchQualifies() || ExceedsBatchSize() || ExceedsBatchSizeBytes();
}

int64_t CopyFunctionBatchAnalyzer::BatchSizeVectorDiff() const {
	if (!batch_size.IsValid()) {
		return -1000000;
	}
	const auto batch_size_diff = NumericCast<int64_t>(current_batch_size) - NumericCast<int64_t>(batch_size.GetIndex());
	return (batch_size_diff + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
}

int64_t CopyFunctionBatchAnalyzer::BatchSizeBytesVectorDiff() const {
	if (!batch_size_bytes.IsValid()) {
		return -1000000;
	}
	const auto size_bytes_diff =
	    NumericCast<int64_t>(current_batch_size_bytes) - NumericCast<int64_t>(batch_size_bytes.GetIndex());
	const auto bytes_per_tuple = NumericCast<int64_t>(current_batch_size_bytes / current_batch_size) + 1;
	return (size_bytes_diff / bytes_per_tuple + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
}

bool CopyFunctionBatchAnalyzer::IsAcceptable() const {
	if (AnyBatchQualifies()) {
		return true;
	}

	if (BatchSizeVectorDiff() == 0) {
		// Acceptable row count, require low or acceptable byte size
		return BatchSizeBytesVectorDiff() <= 0;
	}

	if (BatchSizeBytesVectorDiff() == 0) {
		// Acceptable byte size, require low or acceptable row count
		return BatchSizeVectorDiff() <= 0;
	}

	return false;
}

CopyFunctionFlushBatchReason CopyFunctionBatchAnalyzer::ToReason() const {
	if (AnyBatchQualifies() || ExceedsBatchSize()) {
		return CopyFunctionFlushBatchReason::BATCH_SIZE;
	}

	if (ExceedsBatchSizeBytes()) {
		return CopyFunctionFlushBatchReason::BATCH_SIZE_BYTES;
	}

	return CopyFunctionFlushBatchReason::FORCED_FLUSH;
}

} // namespace duckdb
