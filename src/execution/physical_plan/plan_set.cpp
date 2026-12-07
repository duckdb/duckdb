#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_set.hpp"
#include "duckdb/execution/operator/helper/physical_set.hpp"
#include "duckdb/execution/operator/helper/physical_set_variable.hpp"

namespace duckdb {

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalSet &op) {
	// Set a config setting.
	if (op.children.empty()) {
		return Make<PhysicalSet>(op.name, op.value, op.scope, op.estimated_cardinality);
	}

	// Set a variable to a value the plan already holds as a constant: assign the constant itself, instead of
	// projecting it into a chunk only to read it back out of the chunk.
	auto &child = *op.children[0];
	if (child.type == LogicalOperatorType::LOGICAL_PROJECTION && child.expressions.size() == 1 &&
	    child.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN &&
	    child.expressions[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		auto &type = child.expressions[0]->GetReturnType();
		// A non-NULL VARCHAR that is read back out of a chunk has no collation, a NULL keeps the type of the chunk. A
		// constant of a collated VARCHAR type keeps going through the chunk, so that the variable holds the same
		// value either way. This only preserves that asymmetry of Vector::GetValue: once a VARCHAR read out of a
		// vector keeps its collation, such a constant can be assigned like any other.
		if (type.id() != LogicalTypeId::VARCHAR || StringType::GetCollation(type).empty()) {
			return Make<PhysicalSetVariable>(op.name, std::move(child.expressions[0]), op.estimated_cardinality);
		}
	}

	// Set a variable.
	auto &plan = CreatePlanRecursive(*op.children[0]);
	auto &set_variable = Make<PhysicalSetVariable>(op.name, op.estimated_cardinality);
	set_variable.children.push_back(plan);
	return set_variable;
}

} // namespace duckdb
