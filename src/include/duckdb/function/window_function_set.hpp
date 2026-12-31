//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/window_function_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/function_set_base.hpp"
#include "duckdb/function/window_function_decl.hpp"

namespace duckdb {

class WindowFunctionSet : public FunctionSet<WindowFunction> {
public:
	DUCKDB_API explicit WindowFunctionSet();
	DUCKDB_API explicit WindowFunctionSet(Identifier name);
	DUCKDB_API explicit WindowFunctionSet(WindowFunction fun);

	DUCKDB_API shared_ptr<const WindowFunction> GetFunctionByArguments(ClientContext &context,
	                                                                   const vector<LogicalType> &arguments);
};

} // namespace duckdb
