//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/window_function_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/window_function_decl.hpp"
#include "duckdb/execution/physical_operator_states.hpp"

namespace duckdb {

//! The state of a streaming function that is shared by all threads
class WindowExecutorStreamingGlobalState : public GlobalSourceState {};

//! The thread-local state of a streaming function
class WindowExecutorStreamingState : public LocalSourceState {
public:
	//! The constant offset
	int64_t offset = 0;
};

class BindWindowFunctionInput : public BindFunctionInput {
public:
	using OptionalOrderTypes = optional_ptr<vector<LogicalType>>;

	// Defined out-of-line: converting to the BindFunctionInput base requires the complete BoundWindowFunction.
	BindWindowFunctionInput(ClientContext &context_p, BoundWindowFunction &bound_function_p,
	                        vector<unique_ptr<Expression>> &arguments_p, OptionalOrderTypes order_types_p = nullptr,
	                        OptionalOrderTypes arg_order_types_p = nullptr, optional_ptr<Binder> binder_p = nullptr);

	BoundWindowFunction &GetBoundFunction() const {
		return bound_function;
	}
	bool HasOrders() const {
		return order_types.get();
	}
	const vector<LogicalType> &GetOrderTypes() const {
		return *order_types;
	}
	bool HasArgumentOrders() const {
		return arg_order_types.get();
	}
	const vector<LogicalType> &GetArgumentOrderTypes() const {
		return *arg_order_types;
	}

private:
	BoundWindowFunction &bound_function;
	//! The types of the window's ORDER BY expressions (if provided by the binder)
	OptionalOrderTypes order_types;
	//! The types of the function's argument ORDER BY expressions (if provided by the binder)
	OptionalOrderTypes arg_order_types;
};

} // namespace duckdb
