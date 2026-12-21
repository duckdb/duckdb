//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/aggregate_function_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression.hpp"
#include "duckdb/function/aggregate_function_decl.hpp"
#include "duckdb/function/aggregate_state.hpp"
#include "duckdb/function/aggregate_state_layout.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/common/enums/collation_type.hpp"

namespace duckdb {

//! A half-open range of frame boundary values _relative to the current row_
//! This is why they are signed values.
struct FrameDelta {
	FrameDelta() : begin(0), end(0) {};
	FrameDelta(int64_t begin, int64_t end) : begin(begin), end(end) {};
	int64_t begin = 0;
	int64_t end = 0;
};

//! The half-open ranges of frame boundary values relative to the current row
using FrameStats = array<FrameDelta, 2>;

//! The partition data for custom window functions
//! Note that if the inputs is nullptr then the column count is 0,
//! but the row count will still be valid
class ColumnDataCollection;
struct WindowPartitionInput {
	WindowPartitionInput(ExecutionContext &context, const ColumnDataCollection *inputs, const idx_t count,
	                     const vector<column_t> &column_ids, const vector<bool> &all_valid,
	                     const ValidityMask &filter_mask, const FrameStats &stats, InterruptState &interrupt_state)
	    : context(context), inputs(inputs), count(count), column_ids(column_ids), all_valid(all_valid),
	      filter_mask(filter_mask), stats(stats), interrupt_state(interrupt_state) {
	}
	ExecutionContext &context;
	const ColumnDataCollection *inputs;
	const idx_t count;
	const vector<column_t> column_ids;
	const vector<bool> &all_valid;
	const ValidityMask &filter_mask;
	const FrameStats stats;
	InterruptState &interrupt_state;
};

class BindAggregateFunctionInput : public BindFunctionInput {
public:
	// Defined out-of-line: converting to the BindFunctionInput base requires the complete BoundAggregateFunction.
	BindAggregateFunctionInput(ClientContext &context_p, BoundAggregateFunction &bound_function_p,
	                           vector<unique_ptr<Expression>> &arguments_p, optional_ptr<Binder> binder_p = nullptr,
	                           optional_ptr<const DecimalWidthLimit> decimal_width_limit_p = nullptr,
	                           bool arguments_collated_p = false);

	BoundAggregateFunction &GetBoundFunction() const {
		return bound_function;
	}
	//! The collations to push into the arguments: arguments bound before do not get the default collation again
	CollationType GetCollationType() const {
		return arguments_collated ? CollationType::EXPLICIT_COLLATIONS : CollationType::ALL_COLLATIONS;
	}
	//! Pushes the collation of the ordering key that becomes argument "argument_index" and records it if it pushed one
	DUCKDB_API bool PushKeyCollation(unique_ptr<Expression> &key, idx_t argument_index);
	//! Records the collation of an ordering key without pushing it
	DUCKDB_API void RecordKeyCollation(const LogicalType &key_type, idx_t argument_index);

private:
	BoundAggregateFunction &bound_function;
	bool arguments_collated;
};

class FunctionExpression;

struct AggregateFunctionUnbindInput {
	AggregateFunctionUnbindInput(const BoundAggregateExpression &expression_p,
	                             vector<unique_ptr<ParsedExpression>> children_p);
	~AggregateFunctionUnbindInput();

	const BoundAggregateExpression &expression;
	vector<unique_ptr<ParsedExpression>> children;
};

//! Input to the import_aggregate_state callback: deserializes the input_vec.size() exported states from input_vec into
//! dest_buffer (state i at offset i * layout.total_state_size).
struct AggregateImportInputData {
	AggregateImportInputData(const AggregateStateLayout &layout, const Vector &input_vec, data_ptr_t dest_buffer,
	                         ArenaAllocator &allocator, optional_ptr<const FunctionData> bind_data)
	    : layout(layout), input_vec(input_vec), dest_buffer(dest_buffer), allocator(allocator), bind_data(bind_data) {
	}

	const AggregateStateLayout &layout;
	const Vector &input_vec;
	data_ptr_t dest_buffer;
	ArenaAllocator &allocator;
	optional_ptr<const FunctionData> bind_data;
};

} // namespace duckdb
