//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/physical_streaming_window.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"

namespace duckdb {
class StreamingWindowState;

//! PhysicalStreamingWindow implements streaming window functions (i.e. with an empty OVER clause)
class PhysicalStreamingWindow : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::STREAMING_WINDOW;

	static bool IsStreamingFunction(ClientContext &context, BoundWindowExpression &wexpr);

public:
	PhysicalStreamingWindow(PhysicalPlan &physical_plan, ClientContext &context, vector<LogicalType> types,
	                        vector<unique_ptr<Expression>> select_list, idx_t estimated_cardinality,
	                        optional_idx partition_limit = optional_idx());

	//! The projection list of the WINDOW statement
	vector<unique_ptr<Expression>> select_list;
	//! The partition size limit (if any)
	optional_idx partition_limit;
	//! Whether rows are held back for a function that looks ahead
	bool buffering = false;
	//! Whether every thread streams its chunks with its own state
	bool parallel = false;

public:
	PipelineSourceConsumption GetSourceConsumption() const override;

	unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;

	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;

	OperatorFinalizeResultType FinalExecute(ExecutionContext &context, DataChunk &chunk, GlobalOperatorState &gstate,
	                                        OperatorState &state) const final;

	bool RequiresFinalExecute() const final {
		return buffering;
	}

	bool ParallelOperator() const override {
		return parallel;
	}

	OrderPreservationType OperatorOrder() const override {
		return parallel ? OrderPreservationType::INSERTION_ORDER : OrderPreservationType::FIXED_ORDER;
	}

	InsertionOrderPreservingMap<string> ParamsToString() const override;

private:
	//! The state of the calling thread
	StreamingWindowState &GetState(GlobalOperatorState &gstate, OperatorState &lstate) const;
	void ExecuteFunctions(ExecutionContext &context, DataChunk &chunk, DataChunk &delayed,
	                      StreamingWindowState &state) const;
	void ExecuteInput(ExecutionContext &context, DataChunk &delayed, DataChunk &input, DataChunk &chunk,
	                  StreamingWindowState &state) const;
	void ExecuteDelayed(ExecutionContext &context, DataChunk &delayed, DataChunk &input, DataChunk &chunk,
	                    StreamingWindowState &state) const;
	void ExecuteShifted(ExecutionContext &context, DataChunk &delayed, DataChunk &input, DataChunk &chunk,
	                    StreamingWindowState &state) const;
};

} // namespace duckdb
