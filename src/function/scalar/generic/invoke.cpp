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

struct LambdaInvokeData final : public LambdaFunctionData {
	cow_ptr<Expression> lambda_expr;

	explicit LambdaInvokeData(unique_ptr<Expression> lambda_expr_p) : lambda_expr(std::move(lambda_expr_p)) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<LambdaInvokeData>(*this);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<LambdaInvokeData>();
		return lambda_expr.shares_with(other.lambda_expr) ||
		       (lambda_expr && other.lambda_expr && lambda_expr->Equals(*other.lambda_expr));
	}

	//! Serializes a lambda function's bind data
	static void Serialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
	                      const BoundScalarFunction &function) {
		auto &bind_data = bind_data_p->Cast<LambdaInvokeData>();
		serializer.WritePropertyWithDefault<optional_ptr<const Expression>>(101, "lambda_expr", bind_data.lambda_expr);
	}

	//! Deserializes a lambda function's bind data
	static unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundScalarFunction &function) {
		auto lambda_expr = deserializer.ReadPropertyWithExplicitDefault<unique_ptr<Expression>>(
		    101, "lambda_expr", unique_ptr<Expression>());
		if (lambda_expr) {
			auto &bound_lambda_expr = lambda_expr->Cast<BoundLambdaExpression>();
			PropagateLambdaProperties(function, *bound_lambda_expr.LambdaExpr());
		}
		return make_uniq<LambdaInvokeData>(std::move(lambda_expr));
	}

	unique_ptr<Expression> RecoverLambdaChild() const override {
		if (!lambda_expr) {
			return nullptr;
		}
		auto result = lambda_expr->Copy();
		result->Cast<BoundLambdaExpression>().CapturesMutable().clear();
		return result;
	}

	optional_ptr<const Expression> GetLambdaExpression() const override {
		if (!lambda_expr) {
			return nullptr;
		}
		auto &bound_lambda_expr = lambda_expr->Cast<BoundLambdaExpression>();
		return bound_lambda_expr.LambdaExpr().get();
	}

	void SetLambdaExpression(unique_ptr<Expression> lambda_expr_p) override {
		lambda_expr.write().Cast<BoundLambdaExpression>().LambdaExprMutable() = std::move(lambda_expr_p);
	}
};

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
		auto &bdata = bind_data->Cast<LambdaInvokeData>();
		if (!bdata.lambda_expr) {
			throw InternalException("Invoke function is missing its bound lambda expression");
		}
		auto &bound_lambda_expr = bdata.lambda_expr->Cast<BoundLambdaExpression>();
		const auto parameter_count = bound_lambda_expr.ParameterCount();
		D_ASSERT(expr.GetChildren().size() == parameter_count + 1);

		// children[0] is the lambda itself, the parameters follow it. The lambda body refers to its
		// parameters in reverse order, so the input chunk lists them reversed, followed by the captures
		vector<LogicalType> input_types;
		for (idx_t i = 0; i < parameter_count; i++) {
			input_types.push_back(expr.GetChildren()[parameter_count - i]->GetReturnType());
		}
		for (auto &capture : expr.GetChildren()[0]->Cast<BoundLambdaExpression>().Captures()) {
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

	// the captures stay with the lambda in the children, the bind data only holds the body
	auto lambda_copy = bound_lambda_expr.Copy();
	lambda_copy->Cast<BoundLambdaExpression>().CapturesMutable().clear();
	return make_uniq<LambdaInvokeData>(std::move(lambda_copy));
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
	fun.SetSerializeCallback(LambdaInvokeData::Serialize);
	fun.SetDeserializeCallback(LambdaInvokeData::Deserialize);
	// the lambda expression that is executed for every row can throw
	fun.SetFallible();
	return fun;
}

} // namespace duckdb
