#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckDBLogSinkTypesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_log_sink_types",
	    {{"name", LogicalType::VARCHAR}, {"internal", LogicalType::BOOLEAN}, {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &sink : LogManager::Get(context).GetLogSinkTypes()) {
			    rows.Append(sink.name, Value::BOOLEAN(sink.internal),
			                sink.extension_name.empty() ? Value() : Value(sink.extension_name));
		    }
	    });
	// another connection can register a log sink between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
