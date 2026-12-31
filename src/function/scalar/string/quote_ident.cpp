#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/scalar/string_functions.hpp"
#include "duckdb/parser/keyword_helper.hpp"

namespace duckdb {

namespace {

struct QuoteIdentOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, StringHeap &heap) {
		auto str = input.GetString();
		// like PostgreSQL, keep plain lowercase names and unreserved keywords unquoted
		if (!KeywordHelper::RequiresQuotesForPrinting(str, false, false)) {
			return heap.AddString(input);
		}
		return heap.AddString(KeywordHelper::WriteQuotedAndEscaped(str, '"'));
	}
};

void QuoteIdentFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::ExecuteString<string_t, string_t, QuoteIdentOperator>(args.data[0], result);
}

} // namespace

ScalarFunction QuoteIdentFun::GetFunction() {
	ScalarFunction fun("quote_ident", {}, LogicalType::VARCHAR, QuoteIdentFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
