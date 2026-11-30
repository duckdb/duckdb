#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/storage/storage_extension.hpp"

namespace duckdb {

void DuckDBStorageExtensionsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_storage_extensions",
	    {{"name", LogicalType::VARCHAR},
	     {"has_attach", LogicalType::BOOLEAN},
	     {"has_transaction_manager", LogicalType::BOOLEAN},
	     {"internal", LogicalType::BOOLEAN},
	     {"registered_by", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    auto storage_extensions = ExtensionCallbackManager::Get(context).StorageExtensions();
		    vector<string> names;
		    for (auto &entry : storage_extensions) {
			    if (entry.second) {
				    names.push_back(entry.first);
			    }
		    }
		    std::sort(names.begin(), names.end());
		    for (auto &name : names) {
			    auto &extension = *storage_extensions[name];
			    rows.Append(name, Value::BOOLEAN(extension.attach != nullptr),
			                Value::BOOLEAN(extension.create_transaction_manager != nullptr),
			                Value::BOOLEAN(extension.internal),
			                extension.registered_by.empty() ? Value() : Value(extension.registered_by));
		    }
	    });
	// another connection can register a storage extension between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
