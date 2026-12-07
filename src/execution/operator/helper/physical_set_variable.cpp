#include "duckdb/execution/operator/helper/physical_set_variable.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

PhysicalSetVariable::PhysicalSetVariable(PhysicalPlan &physical_plan, const Identifier &name_p,
                                         idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::SET_VARIABLE, {LogicalType::BOOLEAN},
                       estimated_cardinality),
      name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())) {
}

PhysicalSetVariable::PhysicalSetVariable(PhysicalPlan &physical_plan, const Identifier &name_p,
                                         unique_ptr<Expression> constant_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::SET_VARIABLE, {LogicalType::BOOLEAN},
                       estimated_cardinality),
      name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())), constant(std::move(constant_p)) {
}

InsertionOrderPreservingMap<string> PhysicalSetVariable::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	if (!IsSink()) {
		// what a projection shows of the expression: its alias, or without one the constant as SQL
		if (constant->HasAlias()) {
			result["Value"] = constant->GetAlias().GetIdentifierName();
		} else {
			result["Value"] = constant->ToString();
		}
	}
	return result;
}

SourceResultType PhysicalSetVariable::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                      OperatorSourceInput &input) const {
	if (!IsSink()) {
		auto &value = constant->Cast<BoundConstantExpression>().GetValue();
		ClientConfig::GetConfig(context.client).SetUserVariable(name, value);
	}
	return SourceResultType::FINISHED;
}

class SetVariableGlobalState : public GlobalSinkState {
public:
	SetVariableGlobalState() {
	}

	bool is_set = false;
};

unique_ptr<GlobalSinkState> PhysicalSetVariable::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<SetVariableGlobalState>();
}

SinkResultType PhysicalSetVariable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<SetVariableGlobalState>();
	if (chunk.size() != 1 || gstate.is_set) {
		throw InvalidInputException("PhysicalSetVariable can only handle a single value");
	}
	auto &config = ClientConfig::GetConfig(context.client);
	config.SetUserVariable(name, chunk.GetValue(0, 0));
	gstate.is_set = true;
	return SinkResultType::NEED_MORE_INPUT;
}

} // namespace duckdb
