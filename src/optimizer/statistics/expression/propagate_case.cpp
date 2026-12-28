#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"

namespace duckdb {

unique_ptr<BaseStatistics> StatisticsPropagator::PropagateExpression(BoundCaseExpression &bound_case,
                                                                     unique_ptr<Expression> &expr_ptr) {
	// propagate in all the children
	bool case_can_throw = false;
	if (bound_case.Operand()) {
		PropagateExpression(bound_case.OperandMutable());
		case_can_throw |= expr_can_throw;
	}
	auto result_stats = PropagateExpression(bound_case.ElseMutable());
	case_can_throw |= expr_can_throw;
	for (auto &case_check : bound_case.CaseChecksMutable()) {
		PropagateExpression(case_check.when_expr);
		case_can_throw |= expr_can_throw;
		auto then_stats = PropagateExpression(case_check.then_expr);
		case_can_throw |= expr_can_throw;
		if (!then_stats) {
			result_stats.reset();
		} else if (result_stats) {
			result_stats->Merge(*then_stats);
		}
	}
	expr_can_throw = case_can_throw;
	return result_stats;
}

} // namespace duckdb
