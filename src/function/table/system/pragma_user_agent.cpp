#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

void PragmaUserAgent::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(SimpleTableFunction::Create(
	    "pragma_user_agent", {{"user_agent", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) { rows.Append(DBConfig::GetConfig(context).UserAgent()); }));
}

} // namespace duckdb
