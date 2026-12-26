#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/parallel/thread_context.hpp"

namespace duckdb {

static bool IsSingleRowInput(const PhysicalExpressionScan &op) {
	return !op.children.empty() && op.children[0].get().type == PhysicalOperatorType::DUMMY_SCAN;
}

static bool HasVolatileExpression(const vector<unique_ptr<Expression>> &exprs) {
	for (auto &expr : exprs) {
		if (expr->IsVolatile()) {
			return true;
		}
	}
	return false;
}

static void LoadExpressions(ExpressionExecutor &executor, const vector<unique_ptr<Expression>> &exprs) {
	executor.ClearExpressions();
	for (auto &expr : exprs) {
		executor.AddExpression(*expr);
	}
}

static void ExecuteLoadedExpressions(ExpressionExecutor &executor, optional_ptr<DataChunk> child_chunk,
                                     DataChunk &result, DataChunk &temp_chunk) {
	temp_chunk.Reset();
	if (child_chunk) {
		child_chunk->Verify(executor.GetContext().GetDatabase());
		executor.Execute(*child_chunk, temp_chunk);
	} else {
		executor.Execute(temp_chunk);
	}
	// Need to append because "executor" might be holding state (e.g., strings), which may be cleared on the next row
	result.Append(temp_chunk);
}

class ExpressionScanState : public OperatorState {
public:
	explicit ExpressionScanState(ClientContext &context, const PhysicalExpressionScan &op)
	    : expression_index(0), executor(context) {
		D_ASSERT(!op.expressions.empty());
		const idx_t temp_capacity = IsSingleRowInput(op) ? 1 : STANDARD_VECTOR_SIZE;
		temp_chunk.Initialize(Allocator::Get(context), op.GetTypes(), temp_capacity);
	}

	//! The current position in the scan
	idx_t expression_index;
	//! The expression index currently loaded in the executor
	optional_idx loaded_expression_index;
	//! Reusable expression executor
	ExpressionExecutor executor;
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
	return make_uniq<ExpressionScanState>(context.client, *this);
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
		const auto &row_exprs = expressions[state.expression_index];
		const bool is_volatile = HasVolatileExpression(row_exprs);
		if (is_volatile || !state.loaded_expression_index.IsValid() ||
		    state.loaded_expression_index.GetIndex() != state.expression_index) {
			state.loaded_expression_index.SetInvalid();
			LoadExpressions(state.executor, row_exprs);
			if (!is_volatile) {
				state.loaded_expression_index = state.expression_index;
			}
		}
		ExecuteLoadedExpressions(state.executor, &input, chunk, state.temp_chunk);
	}
	if (state.expression_index < expressions.size()) {
		return OperatorResultType::HAVE_MORE_OUTPUT;
	} else {
		state.expression_index = 0;
		return OperatorResultType::NEED_MORE_INPUT;
	}
}

void PhysicalExpressionScan::EvaluateExpression(ExpressionExecutor &executor, idx_t expression_idx,
                                                optional_ptr<DataChunk> child_chunk, DataChunk &result,
                                                DataChunk &temp_chunk) const {
	LoadExpressions(executor, expressions[expression_idx]);
	ExecuteLoadedExpressions(executor, child_chunk, result, temp_chunk);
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
