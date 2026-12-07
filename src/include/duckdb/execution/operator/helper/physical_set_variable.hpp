//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/helper/physical_set_variable.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {

//! PhysicalSetVariable represents a SET of a variable (e.g. SET VARIABLE a = 42): to the one row of its child, or,
//! without a child, to a constant of the plan
class PhysicalSetVariable : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::SET_VARIABLE;

public:
	PhysicalSetVariable(PhysicalPlan &physical_plan, const Identifier &name_p, idx_t estimated_cardinality);
	//! Set the variable to a constant of the plan: the operator gets no child
	PhysicalSetVariable(PhysicalPlan &physical_plan, const Identifier &name_p, unique_ptr<Expression> constant_p,
	                    idx_t estimated_cardinality);

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	InsertionOrderPreservingMap<string> ParamsToString() const override;

public:
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;

	bool IsSink() const override {
		return !children.empty();
	}

public:
	String name;
	//! The constant to set, when there is no child to produce the value
	unique_ptr<Expression> constant;
};

} // namespace duckdb
