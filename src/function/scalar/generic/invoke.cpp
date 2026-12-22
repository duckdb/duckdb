#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/function/scalar/generic_functions.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

namespace duckdb {

namespace {

static void PropagateLambdaProperties(BoundScalarFunction &function, const Expression &lambda_expr) {
	if (lambda_expr.IsVolatile()) {
		function.SetVolatile();
	}
	if (lambda_expr.CanThrow()) {
		function.SetFallible();
	}
}

//! Versions before v2.1.0 read the lambda from the bind data, later versions only from the children of the function
void LambdaInvokeSerialize(Serializer &serializer, const optional_ptr<const FunctionData>,
                           const BoundScalarFunction &) {
	if (serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		return;
	}
	optional_ptr<const Expression> lambda = LegacyLambda::Get(serializer.GetSerializationData()).serialized.get();
	serializer.WritePropertyWithDefault<optional_ptr<const Expression>>(101, "lambda_expr", lambda);
}

unique_ptr<FunctionData> LambdaInvokeDeserialize(Deserializer &deserializer, BoundScalarFunction &function) {
	auto legacy_lambda = deserializer.ReadPropertyWithExplicitDefault<unique_ptr<Expression>>(101, "lambda_expr",
	                                                                                          unique_ptr<Expression>());
	optional_ptr<const BoundLambdaExpression> lambda;
	if (legacy_lambda) {
		// written for a version before v2.1.0: this holds the body to execute, which belongs to the lambda child
		lambda = legacy_lambda->Cast<BoundLambdaExpression>();
		LegacyLambda::Get(deserializer.GetSerializationData()).deserialized = std::move(legacy_lambda);
	} else {
		lambda = LambdaFunctions::GetLambda(deserializer.Get<const const_expression_list_t &>());
	}
	if (lambda) {
		PropagateLambdaProperties(function, *lambda->LambdaExpr());
	}
	return nullptr;
}

struct LambdaInvokeState final : public FunctionLocalState {
	unique_ptr<ExpressionExecutor> executor;
	DataChunk input_chunk;
	idx_t parameter_count;

	LambdaInvokeState(unique_ptr<ExpressionExecutor> executor_p, const vector<LogicalType> &input_types,
	                  const idx_t parameter_count_p)
	    : executor(std::move(executor_p)), parameter_count(parameter_count_p) {
		input_chunk.InitializeEmpty(input_types);
	}

	static unique_ptr<FunctionLocalState> Init(ExpressionState &state, const BoundFunctionExpression &expr,
	                                           optional_ptr<const FunctionData> bind_data) {
		auto lambda = LambdaFunctions::GetLambda(expr);
		if (!lambda) {
			throw InternalException("Invoke function is missing its bound lambda expression");
		}
		auto &bound_lambda_expr = *lambda;
		const auto parameter_count = bound_lambda_expr.ParameterCount();
		D_ASSERT(expr.GetChildren().size() == parameter_count + 1);

		// children[0] is the lambda itself, the parameters follow it. The lambda body refers to its
		// parameters in reverse order, so the input chunk lists them reversed, followed by the captures
		vector<LogicalType> input_types;
		for (idx_t i = 0; i < parameter_count; i++) {
			input_types.push_back(expr.GetChildren()[parameter_count - i]->GetReturnType());
		}
		for (auto &capture : bound_lambda_expr.Captures()) {
			input_types.push_back(capture->GetReturnType());
		}

		auto executor = make_uniq<ExpressionExecutor>(state.GetContext(), *bound_lambda_expr.LambdaExpr());
		return make_uniq<LambdaInvokeState>(std::move(executor), input_types, parameter_count);
	}
};

void LambdaInvokeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<LambdaInvokeState>();
	for (idx_t i = 0; i < lstate.parameter_count; i++) {
		lstate.input_chunk.data[i].Reference(args.data[lstate.parameter_count - i]);
	}
	idx_t input_idx = lstate.parameter_count;
	for (auto &capture : LambdaFunctions::GetCaptures(args.data[0])) {
		lstate.input_chunk.data[input_idx++].Reference(capture);
	}
	lstate.input_chunk.SetChildCardinality(args.size());
	lstate.executor->ExecuteExpression(lstate.input_chunk, result);
}

unique_ptr<FunctionData> LambdaInvokeBind(BindScalarFunctionInput &input) {
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	// the list column and the bound lambda expression
	if (arguments[0]->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
		throw BinderException("Invalid lambda expression passed to 'invoke' function.");
	}

	auto &bound_lambda_expr = arguments[0]->Cast<BoundLambdaExpression>();
	if (bound_lambda_expr.ParameterCount() != arguments.size() - 1) {
		throw BinderException("The number of lambda parameters does not match the number of arguments passed to the "
		                      "'invoke' function, expected %d, got %d.",
		                      bound_lambda_expr.ParameterCount(), arguments.size() - 1);
	}

	bound_function.SetReturnType(bound_lambda_expr.LambdaExpr()->GetReturnType());
	PropagateLambdaProperties(bound_function, *bound_lambda_expr.LambdaExpr());
	// the lambda stays a child of the function, which executes its body
	return nullptr;
}

//! The statistics of an invoke are those of the body of its lambda
unique_ptr<BaseStatistics> LambdaInvokeStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &children = input.expr.GetChildren();
	// the lambda body refers to its parameters in reverse order
	vector<unique_ptr<BaseStatistics>> arg_stats;
	for (idx_t i = children.size() - 1; i > 0; i--) {
		arg_stats.push_back(input.child_stats[i].ToUnique());
	}
	auto capture_stats = LambdaFunctions::GetCaptureStats(input.child_stats[0]);
	auto body_stats = input.TryPropagateLambdaStats(context, 0, std::move(arg_stats), std::move(capture_stats));
	if (input.expr.IsVolatile()) {
		// statistics can let the optimizer skip the call, which must not remove its side effects
		return nullptr;
	}
	return body_stats;
}

LogicalType LambdaInvokeBindParameters(ClientContext &context, const vector<LogicalType> &function_child_types,
                                       const idx_t parameter_idx, optional_ptr<BindLambdaContext> bind_lambda_context) {
	// The first parameter is always the lambda
	auto child_idx = parameter_idx + 1;
	if (child_idx >= function_child_types.size()) {
		throw BinderException("The number of lambda parameters does not match the number of arguments passed to the "
		                      "'invoke' function, expected at least %d, got %d.",
		                      parameter_idx + 1, function_child_types.size() - 1);
	}
	return function_child_types[child_idx];
}

} // namespace

ScalarFunction InvokeFun::GetFunction() {
	ScalarFunction fun("invoke", {}, LogicalType::ANY, LambdaInvokeFunction);
	fun.GetSignature().AddParameter("lambda", LogicalType::LAMBDA).AddParameter("arg1", LogicalType::ANY);
	fun.SetBindCallback(LambdaInvokeBind);
	fun.GetSignature().AddArgs("args", LogicalType::ANY);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetBindLambdaCallback(LambdaInvokeBindParameters);
	fun.SetStatisticsCallback(LambdaInvokeStats);
	fun.SetInitStateCallback(LambdaInvokeState::Init);
	fun.SetSerializeCallback(LambdaInvokeSerialize);
	fun.SetDeserializeCallback(LambdaInvokeDeserialize);
	// the lambda expression that is executed for every row can throw
	fun.SetFallible();
	return fun;
}

} // namespace duckdb
