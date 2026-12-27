#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

void DuckDBReplacementScansFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_replacement_scans",
	    {{"position", LogicalType::BIGINT},
	     {"name", LogicalType::VARCHAR},
	     {"internal", LogicalType::BOOLEAN},
	     {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    auto scans = DBConfig::GetConfig(context).replacement_scans.Snapshot();
		    for (idx_t position = 0; position < scans.size(); position++) {
			    auto &scan = *scans[position];
			    rows.Append(Value::BIGINT(NumericCast<int64_t>(position)),
			                scan.name.empty() ? Value() : Value(scan.name), Value::BOOLEAN(scan.internal),
			                scan.extension_name.empty() ? Value() : Value(scan.extension_name));
		    }
	    });
	// another connection can register a replacement scan between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
