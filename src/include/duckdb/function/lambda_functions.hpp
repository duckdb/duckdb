//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/lambda_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/serializer/serialization_data.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/function.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/execution/expression_executor.hpp"

#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/struct_stats.hpp"

namespace duckdb {

//! Versions before v2.1.0 hold the lambda of a function in its bind data, and execute its body from there. While a
//! BoundFunctionExpression is (de)serialized, this carries that lambda between the expression, which owns it, and the
//! callbacks that (de)serialize the bind data of its function
struct LegacyLambda final : public SerializationData::CustomData {
public:
	explicit LegacyLambda(SerializationData &data_p, optional_ptr<const BoundLambdaExpression> serialized_p = nullptr)
	    : serialized(serialized_p), data(data_p) {
		data.SetCustom(*this);
	}
	~LegacyLambda() override { // NOLINT(bugprone-exception-escape): only throws if the stack invariant is broken
		data.UnsetCustom<LegacyLambda>();
	}
	LegacyLambda(const LegacyLambda &) = delete;
	LegacyLambda &operator=(const LegacyLambda &) = delete;

	static string GetType() {
		return "legacy_lambda";
	}
	//! The legacy lambda of the function expression that is being (de)serialized
	static LegacyLambda &Get(SerializationData &data) {
		return data.GetCustom<LegacyLambda>();
	}

public:
	//! The lambda of the function that is being serialized, for its serialize callback to write into the bind data
	optional_ptr<const BoundLambdaExpression> serialized;
	//! The BoundLambdaExpression that the deserialize callback of the function read from the bind data, if any
	unique_ptr<Expression> deserialized;

private:
	SerializationData &data;
};

//! Versions before v2.1.0 refer to the parameters and captures of a lambda by their position in the input chunk of its
//! body, which depends on the number of parameters. This carries that number while a lambda body is serialized
struct LegacyLambdaBody final : public SerializationData::CustomData {
public:
	LegacyLambdaBody(SerializationData &data_p, idx_t parameter_count_p)
	    : parameter_count(parameter_count_p), data(data_p) {
		data.SetCustom(*this);
	}
	~LegacyLambdaBody() override { // NOLINT(bugprone-exception-escape): only throws if the stack invariant is broken
		data.UnsetCustom<LegacyLambdaBody>();
	}
	LegacyLambdaBody(const LegacyLambdaBody &) = delete;
	LegacyLambdaBody &operator=(const LegacyLambdaBody &) = delete;

	static string GetType() {
		return "legacy_lambda_body";
	}
	//! The innermost lambda body that is being serialized
	static LegacyLambdaBody &Get(SerializationData &data) {
		return data.GetCustom<LegacyLambdaBody>();
	}

public:
	//! The number of parameters of the lambda
	const idx_t parameter_count;

private:
	SerializationData &data;
};

//! The bind data of list_transform, list_filter and list_reduce. The lambda is a child of the function, not part of
//! the bind data. All virtual functions are defined inline, so that every translation unit that uses this class emits
//! its vtable - it is constructed both in core and in the core_functions extension
struct ListLambdaBindData final : public FunctionData {
public:
	explicit ListLambdaBindData(const LogicalType &return_type, const bool has_index = false,
	                            const bool has_initial = false)
	    : return_type(return_type), has_index(has_index), has_initial(has_initial) {};

	//! Return type of the scalar function
	LogicalType return_type;
	//! True, if the last parameter in a lambda parameter list represents the index of the current list element
	bool has_index;
	bool has_initial;

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ListLambdaBindData>(*this);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<ListLambdaBindData>();
		return return_type == other.return_type && has_index == other.has_index && has_initial == other.has_initial;
	}

	//! Serializes a lambda function's bind data
	static void Serialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
	                      const BoundScalarFunction &function);
	//! Deserializes a lambda function's bind data
	static unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundScalarFunction &function);
	//! Like Deserialize, for list_reduce, whose lambda also takes the accumulator
	static unique_ptr<FunctionData> DeserializeReduce(Deserializer &deserializer, BoundScalarFunction &function);
};

class LambdaFunctions {
public:
	//! The argument index of the lambda in the list functions that take one
	static constexpr idx_t LIST_LAMBDA_INDEX = 1;

	//! Returns the lambda among the arguments of a function, or nullptr if there is none
	static optional_ptr<const BoundLambdaExpression> GetLambda(const vector<unique_ptr<Expression>> &arguments) {
		for (auto &argument : arguments) {
			if (argument->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
				return argument->Cast<BoundLambdaExpression>();
			}
		}
		return nullptr;
	}
	static optional_ptr<const BoundLambdaExpression> GetLambda(const const_expression_list_t &arguments) {
		for (auto &argument : arguments) {
			if (argument.get().GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
				return argument.get().Cast<BoundLambdaExpression>();
			}
		}
		return nullptr;
	}
	//! Whether a list function is called with a NULL list. It then returns NULL without running its lambda
	static bool IsNullList(const BoundScalarFunction &function) {
		auto &arguments = function.GetArguments();
		return !arguments.empty() && arguments[0].id() == LogicalTypeId::SQLNULL;
	}
	//! Returns the lambda whose body a function executes. Returns nullptr if there is none: the function takes no
	//! lambda, or it is a list function over a NULL list
	static optional_ptr<const BoundLambdaExpression> GetLambda(const BoundFunctionExpression &expr) {
		auto &function = expr.Function();
		if (!function.HasBindLambdaCallback() || IsNullList(function)) {
			return nullptr;
		}
		return GetLambda(expr.GetChildren());
	}

	//! Returns the captures of a lambda: the entries of the TUPLE that its argument slot holds
	static vector<Vector> &GetCaptures(Vector &lambda_slot) {
		D_ASSERT(lambda_slot.GetType().id() == LogicalTypeId::TUPLE);
		if (lambda_slot.GetVectorType() != VectorType::FLAT_VECTOR &&
		    lambda_slot.GetVectorType() != VectorType::CONSTANT_VECTOR) {
			lambda_slot.Flatten();
		}
		return StructVector::GetEntries(lambda_slot);
	}

	//! Returns the statistics of the argument slot of a lambda: a TUPLE of the statistics of its captures, of which
	//! missing entries are unknown. Returns nullptr for a lambda without captures
	static unique_ptr<BaseStatistics> CreateCaptureStats(const BoundLambdaExpression &lambda,
	                                                     vector<unique_ptr<BaseStatistics>> capture_stats) {
		D_ASSERT(capture_stats.size() == lambda.Captures().size());
		if (capture_stats.empty()) {
			return nullptr;
		}
		auto result = StructStats::CreateUnknown(lambda.GetCaptureType());
		for (idx_t i = 0; i < capture_stats.size(); i++) {
			StructStats::SetChildStats(result, i, std::move(capture_stats[i]));
		}
		return result.ToUnique();
	}

	//! Returns the statistics of the captures of a lambda: the entries of the TUPLE statistics of its argument slot.
	//! Empty if the slot holds no such statistics, which leaves the statistics of the captures unknown
	static vector<unique_ptr<BaseStatistics>> GetCaptureStats(const BaseStatistics &lambda_slot_stats) {
		vector<unique_ptr<BaseStatistics>> capture_stats;
		if (lambda_slot_stats.GetType().id() != LogicalTypeId::TUPLE) {
			return capture_stats;
		}
		const auto capture_count = StructType::GetChildCount(lambda_slot_stats.GetType());
		for (idx_t i = 0; i < capture_count; i++) {
			capture_stats.push_back(StructStats::GetChildStats(lambda_slot_stats, i).ToUnique());
		}
		return capture_stats;
	}

	//! Returns the list child type
	static LogicalType DetermineListChildType(const LogicalType &child_type);

	//! Returns the parameter type for binary lambdas
	static LogicalType BindBinaryChildren(const vector<LogicalType> &function_child_types, const idx_t parameter_idx);

	//! Checks for NULL list parameter and prepared statements and adds bound cast expression
	static unique_ptr<FunctionData> ListLambdaPrepareBind(vector<unique_ptr<Expression>> &arguments,
	                                                      ClientContext &context, BoundScalarFunction &bound_function);

	//! Returns the ListLambdaBindData, the lambda expression stays a child of the function
	static unique_ptr<FunctionData> ListLambdaBind(ClientContext &, BoundScalarFunction &bound_function,
	                                               vector<unique_ptr<Expression>> &arguments,
	                                               const bool has_index = false);

	//! Propagates the list element and capture statistics into the lambda body
	static unique_ptr<BaseStatistics> ListLambdaStats(ClientContext &context, FunctionStatisticsInput &input);
	//! Like ListLambdaStats, for list_reduce, whose lambda body also receives the accumulator
	static unique_ptr<BaseStatistics> ListReduceStats(ClientContext &context, FunctionStatisticsInput &input);

	//! Internally executes list_transform
	static void ListTransformFunction(DataChunk &args, ExpressionState &state, Vector &result);
	//! Internally executes list_filter
	static void ListFilterFunction(DataChunk &args, ExpressionState &state, Vector &result);
	//! Internally executes list_reduce
	static void ListReduceFunction(DataChunk &args, ExpressionState &state, Vector &result);

public:
	//! Lambda expressions can only be executed on one STANDARD_VECTOR_SIZE list child elements at a time, so for
	//! list_transform and list_filter we need to prepare the input vectors for the lambda expression.  In list_reduce
	//! the input size can never exceed row_count so it doesn't need ColumnInfo.
	struct ColumnInfo {
		explicit ColumnInfo(Vector &vector) : vector(vector), sel(SelectionVector(STANDARD_VECTOR_SIZE)) {};

		//! The original vector taken from args
		reference<Vector> vector;
		//! The selection vector to slice the original vector
		SelectionVector sel;
		//! The unified vector format of the original vector
		UnifiedVectorFormat format;
	};

	//! LambdaInfo sets up and stores the information needed by all lambda functions
	struct LambdaInfo {
		explicit LambdaInfo(DataChunk &args, ExpressionState &state, Vector &result, bool &result_is_null)
		    : result(result), row_count(args.size()), is_all_constant(args.AllConstant()) {
			Vector &list_column = args.data[0];

			result.SetVectorType(VectorType::FLAT_VECTOR);
			result_validity = &FlatVector::ValidityMutable(result);

			if (list_column.GetType().id() == LogicalTypeId::SQLNULL) {
				ConstantVector::SetNull(result, count_t(row_count));
				result_is_null = true;
				return;
			}

			// get the lambda expression
			auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
			auto &bind_info = func_expr.BindInfo()->Cast<ListLambdaBindData>();
			lambda = GetLambda(func_expr);
			if (!lambda) {
				throw InternalException("Function %s is missing its lambda", func_expr.Function().GetName());
			}
			lambda_expr = lambda->LambdaExpr().get();
			is_volatile = lambda_expr->IsVolatile();
			has_index = bind_info.has_index;
			has_initial = bind_info.has_initial;

			// get the list column entries
			list_column.ToUnifiedFormat(list_column_format);
			list_entries = UnifiedVectorFormat::GetData<list_entry_t>(list_column_format);
			child_vector = &ListVector::GetChildMutable(list_column);

			// get the lambda column data for all other input vectors
			column_infos = LambdaFunctions::GetColumnInfo(args, LIST_LAMBDA_INDEX);
		};

		const list_entry_t *list_entries;
		UnifiedVectorFormat list_column_format;
		optional_ptr<Vector> child_vector;
		Vector &result;
		optional_ptr<ValidityMask> result_validity;
		vector<ColumnInfo> column_infos;
		//! The lambda, which the executor of the body is created from
		optional_ptr<const BoundLambdaExpression> lambda;
		//! The body of the lambda
		optional_ptr<const Expression> lambda_expr;

		const idx_t row_count;
		bool has_index;
		bool has_initial;
		bool is_volatile;
		const bool is_all_constant;
	};

	//! Returns the columns that the lambda expression reads besides its parameters: the arguments that follow the
	//! list, and then the captures
	static vector<ColumnInfo> GetColumnInfo(DataChunk &args, const idx_t lambda_idx);
	static vector<reference<ColumnInfo>> GetMutableColumnInfo(vector<ColumnInfo> &data);
};

} // namespace duckdb
