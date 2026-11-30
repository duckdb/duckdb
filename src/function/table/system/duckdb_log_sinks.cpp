#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckDBLogSinksFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(SimpleTableFunction::Create(
	    "duckdb_log_sinks", {{"name", LogicalType::VARCHAR}, {"registered_by", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &sink : LogManager::Get(context).GetLogSinks()) {
			    rows.Append(sink.name, sink.registered_by.empty() ? Value() : Value(sink.registered_by));
		    }
	    }));
}

} // namespace duckdb
