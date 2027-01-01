#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/function/scalar/system_functions.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"

namespace duckdb {

namespace {

void CurrentQueryIdFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto context = state.GetContext().TryGetClientContext();
	if (!context || !context->transaction.HasActiveTransaction()) {
		ConstantVector::SetNull(result, count_t(args.size()));
		return;
	}
	result.Reference(Value::UBIGINT(context->transaction.GetActiveQuery()), count_t(args.size()));
}

} // namespace

ScalarFunction CurrentQueryId::GetFunction() {
	ScalarFunction current_query_id({}, LogicalType::UBIGINT, CurrentQueryIdFunction);
	current_query_id.SetVolatile();
	return current_query_id;
}

} // namespace duckdb
