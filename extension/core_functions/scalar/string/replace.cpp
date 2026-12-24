#include "duckdb/common/vector/string_vector.hpp"
#include "core_functions/scalar/string_functions.hpp"

#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/function/scalar/string_common.hpp"

#include <cstring>

namespace duckdb {

static string_t ReplaceScalarFunction(const string_t &haystack, const string_t &needle, const string_t &replacement,
                                      vector<char> &buffer, StringHeap &heap, bool &references_input_heap) {
	const auto prefix_size = needle.Empty() ? DConstants::INVALID_INDEX : FindStrInStr(haystack, needle);
	if (prefix_size == DConstants::INVALID_INDEX) {
		references_input_heap |= !haystack.IsInlined();
		return haystack;
	}

	// A single match needs no scratch space. Buffer only the gaps and replacements after the first match.
	const auto first_end = prefix_size + needle.GetSize();
	auto suffix = haystack.GetData() + first_end;
	auto suffix_size = haystack.GetSize() - first_end;
	buffer.clear();
	while (suffix_size >= needle.GetSize()) {
		auto match = FindStrInStr(const_uchar_ptr_cast(suffix), suffix_size, const_uchar_ptr_cast(needle.GetData()),
		                          needle.GetSize());
		if (match == DConstants::INVALID_INDEX) {
			break;
		}
		buffer.insert(buffer.end(), suffix, suffix + match);
		buffer.insert(buffer.end(), replacement.GetData(), replacement.GetData() + replacement.GetSize());
		suffix += match + needle.GetSize();
		suffix_size -= match + needle.GetSize();
	}

	auto result = heap.EmptyString(prefix_size + replacement.GetSize() + buffer.size() + suffix_size);
	auto target = result.GetDataWriteable();
	memcpy(target, haystack.GetData(), prefix_size);
	target += prefix_size;
	memcpy(target, replacement.GetData(), replacement.GetSize());
	target += replacement.GetSize();
	if (!buffer.empty()) {
		memcpy(target, buffer.data(), buffer.size());
		target += buffer.size();
	}
	if (suffix_size > 0) {
		memcpy(target, suffix, suffix_size);
	}
	result.Finalize();
	return result;
}

static void ReplaceFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &haystack_vector = args.data[0];
	const auto &needle_vector = args.data[1];
	const auto &replacement_vector = args.data[2];

	vector<char> buffer;
	bool references_input_heap = false;
	auto &heap = StringVector::GetStringHeap(result);
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    haystack_vector, needle_vector, replacement_vector, result,
	    [&](string_t input, string_t needle, string_t replacement) {
		    return ReplaceScalarFunction(input, needle, replacement, buffer, heap, references_input_heap);
	    });
	if (references_input_heap) {
		StringVector::AddHeapReference(result, haystack_vector);
	}
}

ScalarFunction ReplaceFun::GetFunction() {
	ScalarFunction fun({}, LogicalType::VARCHAR, ReplaceFunction);
	fun.GetSignature()
	    .AddParameter("string", LogicalType::VARCHAR)
	    .AddParameter("source", LogicalType::VARCHAR)
	    .AddParameter("target", LogicalType::VARCHAR);
	return fun;
}

} // namespace duckdb
