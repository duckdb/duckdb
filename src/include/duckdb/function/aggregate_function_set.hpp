//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/aggregate_function_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/function_set_base.hpp"
#include "duckdb/function/aggregate_function_decl.hpp"

namespace duckdb {

class AggregateFunctionSet : public FunctionSet<AggregateFunction> {
public:
	DUCKDB_API explicit AggregateFunctionSet();
	DUCKDB_API explicit AggregateFunctionSet(Identifier name);
	DUCKDB_API explicit AggregateFunctionSet(AggregateFunction fun);

	DUCKDB_API shared_ptr<const AggregateFunction> GetFunctionByArguments(ClientContext &context,
	                                                                      const vector<LogicalType> &arguments);
};

} // namespace duckdb
