#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/database_manager.hpp"

namespace duckdb {

void DuckDBApproxDatabaseCountFun::RegisterFunction(BuiltinFunctions &set) {
	auto approx_count_fun = SimpleTableFunction::Create(
	    "duckdb_approx_database_count", {{"approx_count", LogicalType::UBIGINT}},
	    [](ClientContext &context, RowAppender &rows) {
		    rows.Append(Value::UBIGINT(DatabaseManager::Get(context).ApproxDatabaseCount()));
	    });
	// reads an approximate live count of the attached databases
	approx_count_fun.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(approx_count_fun));
}

} // namespace duckdb
