#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckDBFileSystemsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_file_systems",
	    {{"name", LogicalType::VARCHAR}, {"internal", LogicalType::BOOLEAN}, {"registered_by", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    auto file_systems = VirtualFileSystem::Get(context).ListRegisteredSubSystems();
		    std::sort(file_systems.begin(), file_systems.end(),
		              [](const RegisteredFileSystem &a, const RegisteredFileSystem &b) { return a.name < b.name; });
		    for (auto &fs : file_systems) {
			    rows.Append(fs.name, Value::BOOLEAN(fs.internal),
			                fs.registered_by.empty() ? Value() : Value(fs.registered_by));
		    }
	    });
	// another connection can register a file system between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
