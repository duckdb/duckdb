#include "duckdb/execution/operator/join/physical_positional_join.hpp"
#include "duckdb/execution/operator/scan/physical_positional_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/operator/logical_positional_join.hpp"

namespace duckdb {

// A singleton TRUE preserves the input's cardinality and column order.
static bool IsPositionalPresenceMarker(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_UNNEST || op.expressions.size() != 1) {
		return false;
	}
	const auto &input = *op.expressions[0]->Cast<BoundUnnestExpression>().Child();
	if (input.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
	    input.GetReturnType() != LogicalType::LIST(LogicalType::BOOLEAN)) {
		return false;
	}
	const auto &value = input.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull()) {
		return false;
	}
	const auto &elements = ListValue::GetChildren(value);
	return elements.size() == 1 && !elements[0].IsNull() && elements[0].GetValue<bool>();
}

static bool IsPositionalScanInput(const PhysicalOperator &op) {
	return op.type == PhysicalOperatorType::TABLE_SCAN || op.type == PhysicalOperatorType::POSITIONAL_SCAN;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalPositionalJoin &op) {
	D_ASSERT(op.children.size() == 2);
	const auto left_marker = IsPositionalPresenceMarker(*op.children[0]);
	const auto right_marker = IsPositionalPresenceMarker(*op.children[1]);

	auto &left = CreatePlanRecursive(*op.children[0]);
	auto &right = CreatePlanRecursive(*op.children[1]);
	D_ASSERT(!left_marker || (left.type == PhysicalOperatorType::UNNEST && left.children.size() == 1));
	D_ASSERT(!right_marker || (right.type == PhysicalOperatorType::UNNEST && right.children.size() == 1));
	auto &left_scan = left_marker ? left.children[0].get() : left;
	auto &right_scan = right_marker ? right.children[0].get() : right;
	if (IsPositionalScanInput(left_scan) && IsPositionalScanInput(right_scan)) {
		return Make<PhysicalPositionalScan>(op.types, left_scan, right_scan, left_marker, right_marker);
	}
	return Make<PhysicalPositionalJoin>(op.types, left, right, op.estimated_cardinality);
}

} // namespace duckdb
