//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/generic_common.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/scalar_function_decl.hpp"
#include "duckdb/function/function_set_base.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"

namespace duckdb {
class BoundAggregateFunction;
class BoundAggregateExpression;
class BoundFunctionExpression;
struct AggregateStateLayout;
struct AggregateStateSerializer;
struct SortedAggregateStateOrder;

struct ConstantOrNull {
	static bool IsConstantOrNull(BoundFunctionExpression &expr, const Value &val);
};

struct ExportAggregateFunctionBindData : public FunctionData {
	unique_ptr<BoundAggregateExpression> aggregate;
	explicit ExportAggregateFunctionBindData(unique_ptr<Expression> aggregate_p);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

struct ExportAggregateFunction {
	static unique_ptr<BoundAggregateExpression> Bind(unique_ptr<BoundAggregateExpression> child_aggregate);
	static void SetStateExport(BoundAggregateExpression &aggregate, LogicalType state_layout);
	//! The type of the value that StateToSQL writes a state of the given type with
	static LogicalType GetStateStorageType(const LogicalType &state_type);
	static unique_ptr<ParsedExpression> StateToSQL(const LogicalType &type, unique_ptr<ParsedExpression> value);
	//! Whether the states are of the same aggregate, signature and layout, apart from collations
	static bool HaveSameSignature(const LogicalType &left, const LogicalType &right);
	//! The type of the state that holds both states combined, false if they cannot be combined
	static bool TryCombineStateTypes(const LogicalType &left, const LogicalType &right, LogicalType &result);
	//! The per-key (column, modifiers) of the AGGREGATE_STATE type of an ordered aggregate
	static void GetSortedStateOrders(const LogicalType &state_type, vector<SortedAggregateStateOrder> &orders);
	//! The serializer of the aggregate whose states a bound combine_aggr accumulates. Returns nullptr for any other
	//! function
	static unique_ptr<AggregateStateSerializer>
	TryGetCombinedStateSerializer(const BoundAggregateFunction &function, optional_ptr<const FunctionData> bind_data);
};

} // namespace duckdb
