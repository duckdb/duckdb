#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_lambdaref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(const BoundReferenceExpression &expr,
                                                                ExpressionExecutorState &root) {
	auto result = make_uniq<ExpressionState>(expr, root);
	result->Finalize();
	return result;
}

void ExpressionExecutor::Execute(const BoundReferenceExpression &expr, ExpressionState *state,
                                 const SelectionVector *sel, idx_t count, Vector &result) {
	D_ASSERT(expr.Index() != DConstants::INVALID_INDEX);
	D_ASSERT(expr.Index() < chunk->ColumnCount());

	if (sel) {
		result.Slice(chunk->data[expr.Index()], *sel, count);
	} else {
		result.Reference(chunk->data[expr.Index()]);
	}
}

unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(const BoundLambdaRefExpression &expr,
                                                                ExpressionExecutorState &root) {
	auto result = make_uniq<ExpressionState>(expr, root);
	result->Finalize();
	return result;
}

void ExpressionExecutor::Execute(const BoundLambdaRefExpression &expr, ExpressionState *state,
                                 const SelectionVector *sel, idx_t count, Vector &result) {
	if (!lambda_parameter_count.IsValid()) {
		throw InternalException("Reference to a lambda %s outside of the body of a lambda",
		                        expr.IsParameter() ? "parameter" : "capture");
	}
	// the function that executes the lambda provides its parameters and captures in the chunk
	const auto index = expr.InputIndex(lambda_parameter_count.GetIndex());
	D_ASSERT(index < chunk->ColumnCount());

	if (sel) {
		result.Slice(chunk->data[index], *sel, count);
	} else {
		result.Reference(chunk->data[index]);
	}
}

} // namespace duckdb
