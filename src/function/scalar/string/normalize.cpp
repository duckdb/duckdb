#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/function/scalar/string_functions.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

namespace {

template <auto Normalize>
struct NormalizeOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, StringHeap &heap) {
		auto input_data = input.GetData();
		auto input_length = input.GetSize();
		if (IsAscii(input_data, input_length)) {
			return input;
		}
		auto normalized_str = Normalize(input_data, input_length);
		if (!normalized_str) {
			// invalid UTF-8
			return input;
		}
		auto result_str = heap.AddString(normalized_str);
		free(normalized_str);
		return result_str;
	}
};

void NFCNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<Utf8Proc::NFCNormalize>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

void NFDNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<Utf8Proc::NFDNormalize>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

void NFKCNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<Utf8Proc::NFKCNormalize>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

void NFKDNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<Utf8Proc::NFKDNormalize>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

} // namespace

ScalarFunction NFCNormalizeFun::GetFunction() {
	ScalarFunction fun("nfc_normalize", {}, LogicalType::VARCHAR, NFCNormalizeFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFDNormalizeFun::GetFunction() {
	ScalarFunction fun("nfd_normalize", {}, LogicalType::VARCHAR, NFDNormalizeFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFKCNormalizeFun::GetFunction() {
	ScalarFunction fun("nfkc_normalize", {}, LogicalType::VARCHAR, NFKCNormalizeFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFKDNormalizeFun::GetFunction() {
	ScalarFunction fun("nfkd_normalize", {}, LogicalType::VARCHAR, NFKDNormalizeFunction);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
