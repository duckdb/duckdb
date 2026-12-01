#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckDBLogSinkTypesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(SimpleTableFunction::Create(
	    "duckdb_log_sink_types", {{"name", LogicalType::VARCHAR}, {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &sink : LogManager::Get(context).GetLogSinkTypes()) {
			    rows.Append(sink.name, sink.extension_name.empty() ? Value() : Value(sink.extension_name));
		    }
	    }));
}

} // namespace duckdb
