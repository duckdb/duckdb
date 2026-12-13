#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

static bool IsSingleRowInput(const PhysicalExpressionScan &op) {
	return !op.children.empty() && op.children[0].get().type == PhysicalOperatorType::DUMMY_SCAN;
}

class ExpressionScanState : public OperatorState {
public:
	explicit ExpressionScanState(Allocator &allocator, const PhysicalExpressionScan &op) : expression_index(0) {
		D_ASSERT(!op.expressions.empty());
		const idx_t temp_capacity = IsSingleRowInput(op) ? 1 : STANDARD_VECTOR_SIZE;
		temp_chunk.Initialize(allocator, op.GetTypes(), temp_capacity);
	}

	//! The current position in the scan
	idx_t expression_index;
	//! Temporary chunk for evaluating expressions
	DataChunk temp_chunk;

public:
	bool SupportsReuse() const override {
		return true;
	}

	void Reset() override {
		expression_index = 0;
		temp_chunk.Reset();
	}
};

void PhysicalExpressionScan::InitializeOutputChunk(Allocator &allocator, DataChunk &chunk) const {
	D_ASSERT(!expressions.empty());
	const idx_t capacity =
	    IsSingleRowInput(*this) ? MinValue<idx_t>(expressions.size(), STANDARD_VECTOR_SIZE) : STANDARD_VECTOR_SIZE;
	chunk.Initialize(allocator, types, capacity);
}

unique_ptr<OperatorState> PhysicalExpressionScan::GetOperatorState(ExecutionContext &context) const {
	return make_uniq<ExpressionScanState>(Allocator::Get(context.client), *this);
}

OperatorResultType PhysicalExpressionScan::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                   GlobalOperatorState &gstate, OperatorState &state_p) const {
	auto &state = state_p.Cast<ExpressionScanState>();
	const idx_t capacity = chunk.GetCapacity();
	D_ASSERT(!expressions.empty());
	if (input.size() > state.temp_chunk.GetCapacity() || input.size() > capacity) {
		throw InternalException(
		    "PhysicalExpressionScan input size (%llu) exceeds temporary (%llu) or output (%llu) chunk capacity",
		    input.size(), state.temp_chunk.GetCapacity(), capacity);
	}

	for (; chunk.size() + input.size() <= capacity && state.expression_index < expressions.size();
	     state.expression_index++) {
		state.temp_chunk.Reset();
		EvaluateExpression(context.client, state.expression_index, &input, chunk, state.temp_chunk);
	}
	if (state.expression_index < expressions.size()) {
		return OperatorResultType::HAVE_MORE_OUTPUT;
	} else {
		state.expression_index = 0;
		return OperatorResultType::NEED_MORE_INPUT;
	}
}

void PhysicalExpressionScan::EvaluateExpression(ClientContext &context, idx_t expression_idx,
                                                optional_ptr<DataChunk> child_chunk, DataChunk &result,
                                                DataChunk &temp_chunk) const {
	ExpressionExecutor executor(context, expressions[expression_idx]);
	if (child_chunk) {
		child_chunk->Verify(context.db);
		executor.Execute(*child_chunk, temp_chunk);
	} else {
		executor.Execute(temp_chunk);
	}
	// Need to append because "executor" might be holding state (e.g., strings), which go out of scope here
	result.Append(temp_chunk);
}

bool PhysicalExpressionScan::IsFoldable() const {
	for (auto &expr_list : expressions) {
		for (auto &expr : expr_list) {
			if (!expr->IsFoldable()) {
				return false;
			}
		}
	}
	return true;
}

} // namespace duckdb
