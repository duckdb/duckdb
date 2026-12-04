#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckDBLogTypesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_log_types",
	    {{"name", LogicalType::VARCHAR},
	     {"level", LogicalType::VARCHAR},
	     {"is_structured", LogicalType::BOOLEAN},
	     {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &type : LogManager::Get(context).GetLogTypes()) {
			    rows.Append(type.name, EnumUtil::ToString(type.level), Value::BOOLEAN(type.is_structured),
			                type.extension_name.empty() ? Value() : Value(type.extension_name));
		    }
	    });
	// another connection can register a log type between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
