#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"

namespace duckdb {

unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(const BoundLambdaExpression &expr,
                                                                ExpressionExecutorState &root) {
	auto result = make_uniq<ExpressionState>(expr, root);
	for (auto &capture : expr.Captures()) {
		result->AddChild(*capture);
	}
	result->Finalize();
	return result;
}

void ExpressionExecutor::Execute(const BoundLambdaExpression &expr, ExpressionState *state, const SelectionVector *sel,
                                 idx_t count, Vector &result) {
	// a lambda has no value of its own - the function it is passed to executes its body.
	// its argument slot holds the captures the body refers to, as a TUPLE
	D_ASSERT(result.GetType() == expr.GetCaptureType());
	auto &captures = expr.Captures();
	if (captures.empty()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		ConstantVector::SetNull(result, false);
		return;
	}
	auto &capture_chunk = state->intermediate_chunk;
	capture_chunk.Reset();
	bool all_constant = true;
	for (idx_t i = 0; i < captures.size(); i++) {
		Execute(*captures[i], state->child_states[i].get(), sel, count, capture_chunk.data[i]);
		all_constant = all_constant && capture_chunk.data[i].GetVectorType() == VectorType::CONSTANT_VECTOR;
	}
	// a capture that references another vector inherits its size, which can differ from the count
	capture_chunk.SetChildCardinality(count);
	auto &entries = StructVector::GetEntries(result);
	for (idx_t i = 0; i < captures.size(); i++) {
		entries[i].Reference(capture_chunk.data[i]);
	}
	// set only the type and size of the tuple itself, its entries reference the vectors of the captures
	result.BufferMutable().SetVectorTypeOnly(all_constant ? VectorType::CONSTANT_VECTOR : VectorType::FLAT_VECTOR);
	result.BufferMutable().SetVectorSizeOnly(count);
}

} // namespace duckdb
