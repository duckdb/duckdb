#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckDBCastsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = SimpleTableFunction::Create(
	    "duckdb_casts",
	    {{"source_type", LogicalType::VARCHAR},
	     {"target_type", LogicalType::VARCHAR},
	     {"implicit_cost", LogicalType::BIGINT},
	     {"has_bind_function", LogicalType::BOOLEAN},
	     {"internal", LogicalType::BOOLEAN},
	     {"extension_name", LogicalType::VARCHAR}},
	    [](ClientContext &context, RowAppender &rows) {
		    auto casts = CastFunctionSet::Get(context).GetRegisteredCasts();
		    std::sort(casts.begin(), casts.end(), [](const RegisteredCastInfo &a, const RegisteredCastInfo &b) {
			    auto a_source = a.source.ToString();
			    auto b_source = b.source.ToString();
			    if (a_source != b_source) {
				    return a_source < b_source;
			    }
			    return a.target.ToString() < b.target.ToString();
		    });
		    for (auto &cast : casts) {
			    rows.Append(cast.source.ToString(), cast.target.ToString(), Value::BIGINT(cast.implicit_cast_cost),
			                Value::BOOLEAN(cast.has_bind_function), Value::BOOLEAN(cast.internal),
			                cast.extension_name.empty() ? Value() : Value(cast.extension_name));
		    }
	    });
	// another connection can register a cast between two scans
	function.stability = FunctionStability::VOLATILE;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
