#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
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
		char *normalized;
		auto normalized_size = Normalize(input_data, input_length, &normalized);
		if (normalized_size < 0 || !normalized) {
			return input;
		}
		auto result_str = heap.AddString(normalized, UnsafeNumericCast<idx_t>(normalized_size));
		free(normalized);
		return result_str;
	}
};

template <auto Normalize>
void NormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<Normalize>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

} // namespace

ScalarFunction StripAccentsFun::GetFunction() {
	ScalarFunction fun("strip_accents", {}, LogicalType::VARCHAR,
	                   NormalizeFunction<Utf8Proc::Normalize<NormalizationForm::STRIP_ACCENTS>>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFCNormalizeFun::GetFunction() {
	ScalarFunction fun("nfc_normalize", {}, LogicalType::VARCHAR,
	                   NormalizeFunction<Utf8Proc::Normalize<NormalizationForm::NFC>>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFDNormalizeFun::GetFunction() {
	ScalarFunction fun("nfd_normalize", {}, LogicalType::VARCHAR,
	                   NormalizeFunction<Utf8Proc::Normalize<NormalizationForm::NFD>>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFKCNormalizeFun::GetFunction() {
	ScalarFunction fun("nfkc_normalize", {}, LogicalType::VARCHAR,
	                   NormalizeFunction<Utf8Proc::Normalize<NormalizationForm::NFKC>>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

ScalarFunction NFKDNormalizeFun::GetFunction() {
	ScalarFunction fun("nfkd_normalize", {}, LogicalType::VARCHAR,
	                   NormalizeFunction<Utf8Proc::Normalize<NormalizationForm::NFKD>>);
	fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
