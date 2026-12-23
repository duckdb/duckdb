#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"

namespace duckdb {

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundCaseExpression &bound_case,
                                                                     bool probe_fallible) {
	auto propagate = [&](unique_ptr<Expression> &child) {
		return probe_fallible ? PropagateFallibilityProbe(child) : PropagateExpression(child);
	};
	if (bound_case.Operand()) {
		propagate(bound_case.OperandMutable());
	}
	auto result_stats = propagate(bound_case.ElseMutable());
	for (auto &case_check : bound_case.CaseChecksMutable()) {
		propagate(case_check.when_expr);
		auto then_stats = propagate(case_check.then_expr);
		if (!then_stats) {
			result_stats.reset();
		} else if (result_stats) {
			result_stats->Merge(*then_stats);
		}
	}
	return result_stats;
}

} // namespace duckdb
