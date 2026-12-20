#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/function/scalar/string_functions.hpp"
#include "simdutf.h"

namespace duckdb {

namespace {

struct NFCForm {
	static bool Check(const char *input, size_t size, size_t &output_bound) {
		return simdutf::normalize_utf8_to_nfc_check(input, size, &output_bound);
	}
	static size_t Normalize(const char *input, size_t size, char *output) {
		return simdutf::normalize_utf8_to_nfc(input, size, output);
	}
};

struct NFDForm {
	static bool Check(const char *input, size_t size, size_t &output_bound) {
		return simdutf::normalize_utf8_to_nfd_check(input, size, &output_bound);
	}
	static size_t Normalize(const char *input, size_t size, char *output) {
		return simdutf::normalize_utf8_to_nfd(input, size, output);
	}
};

struct NFKCForm {
	static bool Check(const char *input, size_t size, size_t &output_bound) {
		return simdutf::normalize_utf8_to_nfkc_check(input, size, &output_bound);
	}
	static size_t Normalize(const char *input, size_t size, char *output) {
		return simdutf::normalize_utf8_to_nfkc(input, size, output);
	}
};

struct NFKDForm {
	static bool Check(const char *input, size_t size, size_t &output_bound) {
		return simdutf::normalize_utf8_to_nfkd_check(input, size, &output_bound);
	}
	static size_t Normalize(const char *input, size_t size, char *output) {
		return simdutf::normalize_utf8_to_nfkd(input, size, output);
	}
};

template <typename Normalizer>
struct NormalizeOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, StringHeap &heap) {
		auto input_data = input.GetData();
		const auto size = input.GetSize();
		// If it's ASCII, skip it because ASCII does not change under any normalization form. It is undefined to
		// normalize invalid UTF-8, so we should also just skip in that case.
		if (size == 0 || simdutf::validate_ascii(input_data, size) || !simdutf::validate_utf8(input_data, size)) {
			return input;
		}
		size_t output_bound = 0;
		// We can do a quick check to determine if we don't need to normalize anything
		if (Normalizer::Check(input_data, size, output_bound)) {
			return input;
		}
		auto output = heap.EmptyString(output_bound);
		const auto output_size = Normalizer::Normalize(input_data, size, output.GetDataWriteable());
		output.SetSizeAndFinalize(output_size, output_bound);
		return output;
	}
};

void NFCNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<NFCForm>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

void NFDNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<NFDForm>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

void NFKDNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<NFKDForm>>(args.data[0], result);
	StringVector::AddHeapReference(result, args.data[0]);
}

void NFKCNormalizeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() == 1);

	UnaryExecutor::ExecuteString<string_t, string_t, NormalizeOperator<NFKCForm>>(args.data[0], result);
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
