#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"

namespace duckdb {

static bool ReferencesOnlyProbe(const Expression &expr, idx_t probe_width) {
	bool has_probe = false;
	bool has_build = false;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(expr, [&](const BoundReferenceExpression &ref) {
		has_probe |= ref.Index() < probe_width;
		has_build |= ref.Index() >= probe_width;
	});
	return has_probe && !has_build;
}

// Match only an ordered guard and a fallible equality on the same probe input.
static vector<JoinCondition> TryGuardedHashConditions(LogicalFilter &filter) {
	auto &product = *filter.children[0];
	if (product.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT || filter.expressions.size() != 2) {
		return {};
	}
	auto &guard = filter.expressions[0];
	auto &equality = filter.expressions[1];
	if (equality->GetExpressionType() != ExpressionType::COMPARE_EQUAL || !guard->CanThrow() || guard->IsVolatile() ||
	    equality->IsVolatile() || ExpressionBarrier::Contains(*guard) || ExpressionBarrier::Contains(*equality)) {
		return {};
	}
	auto &comparison = equality->Cast<BoundFunctionExpression>();
	auto &lhs = BoundComparisonExpression::LeftMutable(comparison);
	auto &rhs = BoundComparisonExpression::RightMutable(comparison);
	const bool column_on_left = lhs->GetExpressionClass() == ExpressionClass::BOUND_REF;
	auto &key = column_on_left ? rhs : lhs;
	auto &column = column_on_left ? lhs : rhs;
	const auto width = product.children[0]->types.size();
	if (!key->CanThrow() || column->GetExpressionClass() != ExpressionClass::BOUND_REF ||
	    !ReferencesOnlyProbe(*guard, width) || !ReferencesOnlyProbe(*key, width)) {
		return {};
	}
	auto &ref = column->Cast<BoundReferenceExpression>();
	if (ref.Index() < width) {
		return {};
	}

	auto build_key = ref.WithIndex(ref.Index() - width);
	auto null_key = make_uniq<BoundConstantExpression>(Value(key->GetReturnType()));
	auto probe_key = make_uniq<BoundCaseExpression>(std::move(guard), std::move(key), std::move(null_key));

	// Retain NULL build rows so that only an empty product skips the probe. Never match NULL keys.
	auto valid = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN,
	                                                build_key->Copy());
	vector<JoinCondition> conditions;
	conditions.emplace_back(std::move(probe_key), std::move(build_key), ExpressionType::COMPARE_NOT_DISTINCT_FROM);
	conditions.emplace_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), std::move(valid),
	                        ExpressionType::COMPARE_EQUAL);
	filter.expressions.clear();
	return conditions;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalFilter &op) {
	D_ASSERT(op.children.size() == 1);
	auto &child = *op.children[0];
	// Choose the build side after optimization so an empty build always skips the guarded key.
	auto create_child = [&]() -> PhysicalOperator & {
		auto conditions = TryGuardedHashConditions(op);
		if (conditions.empty()) {
			return CreatePlanRecursive(child);
		}
		auto &probe = CreatePlanRecursive(*child.children[0]);
		auto &build = CreatePlanRecursive(*child.children[1]);
		return Make<PhysicalHashJoin>(child, probe, build, std::move(conditions), JoinType::INNER,
		                              op.estimated_cardinality);
	};
	reference<PhysicalOperator> plan = create_child();
	for (idx_t i = 0; i < op.expressions.size(); i++) {
		if (ExpressionFilter::IsOptionalExpression(*op.expressions[i])) {
			op.expressions.erase_at(i--);
		}
	}
	if (!op.expressions.empty()) {
		// create a filter if there is anything to filter
		auto &filter = Make<PhysicalFilter>(plan.get().GetTypes(), std::move(op.expressions), op.estimated_cardinality);
		filter.children.push_back(plan);
		plan = filter;
	}
	if (op.HasProjectionMap()) {
		// there is a projection map, generate a physical projection
		vector<unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < op.projection_map.size(); i++) {
			select_list.push_back(make_uniq<BoundReferenceExpression>(op.types[i], op.projection_map[i]));
		}
		auto &proj = Make<PhysicalProjection>(op.types, std::move(select_list), op.estimated_cardinality);
		proj.children.push_back(plan);
		plan = proj;
	}
	return plan;
}

} // namespace duckdb
