#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

void DuckDBConnectionCountFun::RegisterFunction(BuiltinFunctions &set) {
	auto connection_count_fun = SimpleTableFunction::Create(
	    "duckdb_connection_count", {{"count", LogicalType::UBIGINT}}, [](ClientContext &context, RowAppender &rows) {
		    rows.Append(Value::UBIGINT(context.db->GetConnectionManager().GetConnectionCount()));
	    });
	// reads the live connection registry
	connection_count_fun.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(connection_count_fun));
}

} // namespace duckdb
