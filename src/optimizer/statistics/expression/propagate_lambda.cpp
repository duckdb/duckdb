#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

namespace duckdb {

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundLambdaExpression &lambda,
                                                                     unique_ptr<Expression> &expr_ptr) {
	// the argument slot of a lambda holds its captures as a TUPLE, and so do its statistics
	vector<unique_ptr<BaseStatistics>> capture_stats;
	for (auto &capture : lambda.CapturesMutable()) {
		capture_stats.push_back(PropagateExpression(capture));
	}
	return LambdaFunctions::CreateCaptureStats(lambda, std::move(capture_stats));
}

unique_ptr<BaseStatistics>
FunctionStatisticsInput::TryPropagateLambdaStats(ClientContext &context, idx_t lambda_arg_idx,
                                                 vector<unique_ptr<BaseStatistics>> arg_stats,
                                                 vector<unique_ptr<BaseStatistics>> capture_stats) {
	auto &children = expr.GetChildrenMutable();
	if (lambda_arg_idx >= children.size() ||
	    children[lambda_arg_idx]->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
		return nullptr;
	}
	auto &lambda = children[lambda_arg_idx]->Cast<BoundLambdaExpression>();
	D_ASSERT(capture_stats.empty() || capture_stats.size() == lambda.Captures().size());
	// the input of the lambda body is the arguments of the lambda followed by its captures
	auto &body_input_stats = arg_stats;
	for (auto &stats : capture_stats) {
		body_input_stats.push_back(std::move(stats));
	}
	// the body can run more than once per row, so cardinality-dependent statistics no longer hold
	for (auto &stats : body_input_stats) {
		if (stats) {
			stats->ResetAdditiveStatistics();
		}
	}
	if (propagator) {
		optional_ptr<const Expression> executed_body;
		if (bind_data && expr.Function().HasBindLambdaCallback()) {
			executed_body = bind_data->Cast<LambdaFunctionData>().GetLambdaExpression();
		}
		D_ASSERT(!executed_body || Expression::Equals(*lambda.LambdaExpr(), *executed_body));
		auto result = propagator->PropagateLambdaStatistics(lambda.LambdaExprMutable(), body_input_stats);
		if (executed_body) {
			// the function executes its own copy of the body, which the propagation can have rewritten
			auto rewritten_body = lambda.LambdaExpr()->Copy();
			ExpressionFilter::CopyVerificationStats(*lambda.LambdaExpr(), *rewritten_body);
			bind_data.write().Cast<LambdaFunctionData>().SetLambdaExpression(std::move(rewritten_body));
		}
		return result;
	}
	// another caller, whose statistics need not hold for every row: derive those of the body without rewriting it
	vector<optional_ptr<const BaseStatistics>> borrowed_stats;
	for (auto &stats : body_input_stats) {
		borrowed_stats.push_back(stats.get());
	}
	return ExpressionFilter::TryGetExpressionStatistics(context, *lambda.LambdaExpr(), borrowed_stats);
}

} // namespace duckdb
