#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

void DuckDBIndexTypesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_index_types",
	    {{"name", LogicalType::VARCHAR}, {"internal", LogicalType::BOOLEAN}, {"registered_by", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &type : DBConfig::GetConfig(context).GetIndexTypes().GetIndexTypes()) {
			    rows.Append(type.name, Value::BOOLEAN(type.internal),
			                type.registered_by.empty() ? Value() : Value(type.registered_by));
		    }
	    });
	// another connection can register an index type between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
