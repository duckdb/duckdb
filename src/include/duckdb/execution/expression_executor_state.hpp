//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/expression_executor_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/function/function.hpp"

namespace duckdb {

class Expression;
class BoundFunctionExpression;
class ExpressionExecutor;
struct ExpressionExecutorState;
struct FunctionLocalState;

struct ExpressionState {
	ExpressionState(const Expression &expr, ExpressionExecutorState &root);
	virtual ~ExpressionState() {
	}

	const Expression &expr;
	ExpressionExecutorState &root;
	vector<unique_ptr<ExpressionState>> child_states;
	vector<LogicalType> types;
	DataChunk intermediate_chunk;
	vector<bool> initialize;
	//! Whether the expression is foldable: a successful non-empty execution then yields a constant vector
	bool is_foldable;

public:
	void AddChild(const Expression &child_expr);
	void Finalize();
	Allocator &GetAllocator();
	DUCKDB_API Context &GetContext();
	bool HasClientContext();
	//! The client context - throws if the expression is executed without a client context
	DUCKDB_API ClientContext &GetClientContext();

	void Verify(ExpressionExecutorState &root);

	//! Reset any cached dictionary expression states in this expression state and its children
	virtual void ResetDictionaryStates();

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct ExecuteFunctionState : public ExpressionState {
public:
	ExecuteFunctionState(const Expression &expr, ExpressionExecutorState &root);
	~ExecuteFunctionState() override;

public:
	static optional_ptr<FunctionLocalState> GetFunctionState(ExpressionState &state) {
		return state.Cast<ExecuteFunctionState>().local_state.get();
	}

	//! Evaluate the function over a storage dictionary once and cache the result per dictionary id
	bool TryExecuteDictionaryExpression(const BoundFunctionExpression &expr, DataChunk &args, ExpressionState &state,
	                                    Vector &result);
	//! Run a value-only kernel over all entries when the inputs share a dense dictionary selection.
	//! The kernel must be defined and may not fail for any input value, including filtered-out rows.
	using dense_kernel_t = void (*)(const Vector &, optional_ptr<const Vector>, Vector &, idx_t);
	DUCKDB_API static bool TryExecuteDenseFunction(const DataChunk &args, ExpressionState &state, Vector &result,
	                                               dense_kernel_t kernel);

	void ResetDictionaryStates() override;

public:
	unique_ptr<FunctionLocalState> local_state;
	//! Execution error of the state initialization, thrown on execution so that a surrounding TRY can handle it
	ErrorData init_error;
	//! The buffers of all-constant arguments, which can be shared with the input and have to get their size back
	vector<buffer_ptr<VectorBuffer>> constant_argument_buffers;

private:
	//! The column index of the "unary" input column that may be a dictionary vector
	//! Only valid when the expression is eligible for the dictionary expression optimization
	//! This is the case when the input is "practically unary", i.e., only one non-const input column
	optional_idx input_col_idx;
	//! Vector holding the expression executed on the entire dictionary
	buffer_ptr<DictionaryEntry> output_dictionary;
	//! ID of the input dictionary Vector
	string current_input_dictionary_id;
	//! Reused result dictionary of the dense evaluation
	buffer_ptr<DictionaryEntry> dense_output_dictionary;
};

struct ExpressionExecutorState {
	ExpressionExecutorState();

	unique_ptr<ExpressionState> root_state;
	ExpressionExecutor *executor = nullptr;
	//! True while initializing the states below a TRY
	bool inside_try = false;
	//! Saved operand while executing the checks of a native simple CASE.
	optional_ptr<Vector> case_operand;

	void Verify();
};

} // namespace duckdb
