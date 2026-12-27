//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table_function_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/function_set_base.hpp"
#include "duckdb/function/table_function_decl.hpp"

namespace duckdb {

class TableFunctionSet : public FunctionSet<TableFunction> {
public:
	DUCKDB_API explicit TableFunctionSet(Identifier name);
	DUCKDB_API explicit TableFunctionSet(TableFunction fun);

	DUCKDB_API shared_ptr<const TableFunction> GetFunctionByArguments(ClientContext &context,
	                                                                  const vector<LogicalType> &arguments);
};

} // namespace duckdb
