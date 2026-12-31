#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_lambdaref_expression.hpp"

namespace duckdb {

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundLambdaRefExpression &ref,
                                                                     unique_ptr<Expression> &expr_ptr) {
	// the parameters and captures of a lambda only carry statistics within PropagateLambdaStatistics
	if (!lambda_ref_stats) {
		return nullptr;
	}
	auto &ref_stats = *lambda_ref_stats;
	auto index = ref.InputIndex(lambda_parameter_count);
	if (index >= ref_stats.size() || !ref_stats[index]) {
		return nullptr;
	}
	// statistics of another type describe a different input of the lambda body
	D_ASSERT(ref_stats[index]->GetType() == ref.GetReturnType());
	return ref_stats[index]->ToUnique();
}

unique_ptr<BaseStatistics>
StatisticsPropagator::PropagateLambdaStatistics(BoundLambdaExpression &lambda,
                                                const vector<unique_ptr<BaseStatistics>> &lambda_ref_stats_p) {
	// save and restore the reference statistics, so that nested lambdas are handled
	auto saved_ref_stats = lambda_ref_stats;
	auto saved_parameter_count = lambda_parameter_count;
	lambda_ref_stats = &lambda_ref_stats_p;
	lambda_parameter_count = lambda.ParameterCount();
	auto result = PropagateExpression(lambda.LambdaExprMutable());
	lambda_ref_stats = saved_ref_stats;
	lambda_parameter_count = saved_parameter_count;
	return result;
}

} // namespace duckdb
