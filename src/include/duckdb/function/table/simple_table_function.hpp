//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/simple_table_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function_input.hpp"
#include "duckdb/common/named_parameter_map.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/function/table_function_decl.hpp"

#include <functional>

namespace duckdb {

class ColumnDataCollection;

//! Appends one row at a time to the result of a SimpleTableFunction; NULL via Value()
class RowAppender {
public:
	RowAppender(ClientContext &context, ColumnDataCollection &collection);
	~RowAppender();

	//! Append one row; the values are cast to the declared column types
	DUCKDB_API void Append(vector<Value> values);
	template <class... ARGS>
	void Append(ARGS &&...args) {
		Append(vector<Value> {Value(std::forward<ARGS>(args))...});
	}

	void Flush();

private:
	ColumnDataCollection &collection;
	DataChunk chunk;
};

//! Bind-time state of the argument-taking SimpleTableFunction overload; subclass it to carry state to produce
struct SimpleBindData : public FunctionData {
	DUCKDB_API ~SimpleBindData() override;

	DUCKDB_API unique_ptr<FunctionData> Copy() const override;
	DUCKDB_API bool Equals(const FunctionData &other) const override;
};

//! Builds table functions whose whole result is materialized once per scan: declare the columns, append the rows,
//! and the helper handles binding, chunking and projection pushdown. Not for large or streaming results, parallel
//! scans, or functions that must react to filters - those use the full TableFunction API.
struct SimpleTableFunction {
	using simple_produce_t = std::function<void(ClientContext &context, RowAppender &rows)>;
	using simple_bind_t = std::function<unique_ptr<SimpleBindData>(
	    ClientContext &context, TableFunctionBindInput &input, child_list_t<LogicalType> &columns)>;
	using simple_produce_bound_t =
	    std::function<void(ClientContext &context, const SimpleBindData &bind_data, RowAppender &rows)>;

	//! Fixed columns, no arguments: the common system-function case
	DUCKDB_API static TableFunction Create(const string &name, child_list_t<LogicalType> columns,
	                                       simple_produce_t produce);
	//! Arguments and named parameters: `bind` returns the columns (and may keep state for `produce`)
	DUCKDB_API static TableFunction Create(const string &name, const vector<LogicalType> &arguments,
	                                       named_parameter_type_map_t named_parameters, simple_bind_t bind,
	                                       simple_produce_bound_t produce);
};

} // namespace duckdb
