//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/lambda_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/cow_ptr.hpp"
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

struct LambdaFunctionData : public FunctionData {
	DUCKDB_API virtual optional_ptr<const Expression> GetLambdaExpression() const = 0;
	//! Rebuilds the BoundLambdaExpression child from the bind data. Plans serialized before the lambda was
	//! kept in the children do not contain it, so it has to be recovered when they are deserialized.
	//! Returns nullptr if this bind data carries no lambda (e.g. a NULL list argument).
	DUCKDB_API virtual unique_ptr<Expression> RecoverLambdaChild() const = 0;
	//! Replaces the lambda expression that the function executes, e.g. by one that statistics rewrote
	DUCKDB_API virtual void SetLambdaExpression(unique_ptr<Expression> lambda_expr) = 0;
};

struct ListLambdaBindData final : public LambdaFunctionData {
public:
	ListLambdaBindData(const LogicalType &return_type, unique_ptr<Expression> lambda_expr, const bool has_index = false,
	                   const bool has_initial = false)
	    : return_type(return_type), lambda_expr(std::move(lambda_expr)), has_index(has_index),
	      has_initial(has_initial) {};

	//! Return type of the scalar function
	LogicalType return_type;
	//! Execution body, shared by copies of the bind data and copied on write
	cow_ptr<Expression> lambda_expr;
	//! True, if the last parameter in a lambda parameter list represents the index of the current list element
	bool has_index;
	bool has_initial;

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ListLambdaBindData>(*this);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<ListLambdaBindData>();
		return (lambda_expr.shares_with(other.lambda_expr) ||
		        (lambda_expr && other.lambda_expr && lambda_expr->Equals(*other.lambda_expr))) &&
		       return_type == other.return_type && has_index == other.has_index && has_initial == other.has_initial;
	}

	//! Serializes a lambda function's bind data
	static void Serialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
	                      const BoundScalarFunction &function);
	//! Deserializes a lambda function's bind data
	static unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundScalarFunction &);

	optional_ptr<const Expression> GetLambdaExpression() const override {
		return lambda_expr.get();
	}

	void SetLambdaExpression(unique_ptr<Expression> lambda_expr_p) override {
		lambda_expr = std::move(lambda_expr_p);
	}

	//! Defined inline so that this class keeps emitting its vtable in every translation unit that uses it -
	//! it is constructed both in core and in the core_functions extension
	unique_ptr<Expression> RecoverLambdaChild() const override {
		if (!lambda_expr) {
			return nullptr;
		}
		// the parameter count is only read while binding, so recovering it approximately is good enough here
		const idx_t parameter_count = has_index ? 2 : 1;
		return make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, lambda_expr->Copy(),
		                                        parameter_count);
	}
};

class LambdaFunctions {
public:
	//! The argument index of the lambda in the list functions that take one
	static constexpr idx_t LIST_LAMBDA_INDEX = 1;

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

	//! Returns the ListLambdaBindData containing the lambda expression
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
			lambda_expr = bind_info.lambda_expr;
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
