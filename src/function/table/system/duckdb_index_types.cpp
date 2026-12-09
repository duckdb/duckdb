#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

void DuckDBIndexTypesFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_index_types",
	    {{"name", LogicalType::VARCHAR}, {"internal", LogicalType::BOOLEAN}, {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &type : DBConfig::GetConfig(context).GetIndexTypes().GetIndexTypes()) {
			    rows.Append(type.name, Value::BOOLEAN(type.internal),
			                type.extension_name.empty() ? Value() : Value(type.extension_name));
		    }
	    });
	// another connection can register an index type between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
