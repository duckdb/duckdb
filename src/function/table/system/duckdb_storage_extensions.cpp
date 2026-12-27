#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension_callback_manager.hpp"

namespace duckdb {

void DuckDBStorageExtensionsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_storage_extensions",
	    {{"name", LogicalType::VARCHAR},
	     {"has_attach", LogicalType::BOOLEAN},
	     {"has_transaction_manager", LogicalType::BOOLEAN},
	     {"internal", LogicalType::BOOLEAN},
	     {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    for (auto &entry : ExtensionCallbackManager::Get(context).GetStorageExtensions()) {
			    rows.Append(entry.name, Value::BOOLEAN(entry.has_attach),
			                Value::BOOLEAN(entry.has_create_transaction_manager), Value::BOOLEAN(entry.internal),
			                entry.extension_name.empty() ? Value() : Value(entry.extension_name));
		    }
	    });
	// another connection can register a storage extension between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
