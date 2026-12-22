#include "core_functions/scalar/string_functions.hpp"
#include "core_functions/scalar/string_characters.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"

#include <bitset>

namespace duckdb {

namespace {
using AsciiSet = std::bitset<128>;
using CodepointSet = unordered_set<int32_t>;

// Reject empty strings only when both arguments are non-NULL.
void CheckJaccardArguments(const string_t &left, const string_t &right) {
	if (left.GetSize() == 0 || right.GetSize() == 0) {
		throw InvalidInputException("Jaccard Function: An argument too short!");
	}
}

// Each ASCII character has its own bit.
AsciiSet BuildAsciiSet(const string_t &text) {
	AsciiSet characters;
	auto data = text.GetData();
	for (idx_t i = 0; i < text.GetSize(); i++) {
		characters.set(static_cast<unsigned char>(data[i]));
	}
	return characters;
}

// Decode UTF-8 before collecting distinct characters.
CodepointSet BuildCodepointSet(const string_t &text) {
	auto codepoints = GetStringCharacters(text);
	return CodepointSet(codepoints.begin(), codepoints.end());
}

// Count the shared and total distinct characters with bitwise operations.
double JaccardIndex(const AsciiSet &left, const AsciiSet &right) {
	const auto intersection_size = (left & right).count();
	const auto union_size = (left | right).count();
	return static_cast<double>(intersection_size) / static_cast<double>(union_size);
}

// Compute the union size from the overlap without building a third set.
double JaccardIndex(const CodepointSet &left, const CodepointSet &right) {
	idx_t intersection_size = 0;
	for (auto codepoint : left) {
		intersection_size += right.count(codepoint);
	}
	const auto union_size = left.size() + right.size() - intersection_size;
	return static_cast<double>(intersection_size) / static_cast<double>(union_size);
}

// Compare one pair of strings using the same representation for both.
double JaccardSimilarity(const string_t &left, const string_t &right) {
	CheckJaccardArguments(left, right);
	if (StringIsAscii(left) && StringIsAscii(right)) {
		return JaccardIndex(BuildAsciiSet(left), BuildAsciiSet(right));
	}
	return JaccardIndex(BuildCodepointSet(left), BuildCodepointSet(right));
}

// Reuse the constant's character sets across all rows in this chunk.
void JaccardWithConstant(const Vector &constant, const Vector &values, Vector &result) {
	if (ConstantVector::IsNull(constant)) {
		ConstantVector::SetNull(result, count_t(values.size()));
		return;
	}

	const auto &constant_text = ConstantVector::GetData<string_t>(constant)[0];
	optional<AsciiSet> constant_ascii;
	if (StringIsAscii(constant_text)) {
		constant_ascii = BuildAsciiSet(constant_text);
	}

	// Even an ASCII constant needs a code point set when compared with a non-ASCII row.
	optional<CodepointSet> constant_codepoints;
	UnaryExecutor::Execute<string_t, double>(values, result, [&](const string_t &value) {
		CheckJaccardArguments(value, constant_text);
		if (constant_ascii && StringIsAscii(value)) {
			return JaccardIndex(BuildAsciiSet(value), *constant_ascii);
		}

		if (!constant_codepoints) {
			constant_codepoints = BuildCodepointSet(constant_text);
		}
		return JaccardIndex(BuildCodepointSet(value), *constant_codepoints);
	});
}

// Jaccard is symmetric, so either argument can be the constant.
void JaccardFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &left = args.data[0];
	const auto &right = args.data[1];
	const bool left_constant = left.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const bool right_constant = right.GetVectorType() == VectorType::CONSTANT_VECTOR;

	if (left_constant && !right_constant) {
		JaccardWithConstant(left, right, result);
	} else if (right_constant && !left_constant) {
		JaccardWithConstant(right, left, result);
	} else {
		BinaryExecutor::Execute<string_t, string_t, double>(left, right, result, JaccardSimilarity);
	}
}
} // namespace

ScalarFunction JaccardFun::GetFunction() {
	ScalarFunction function({}, LogicalType::DOUBLE, JaccardFunction);
	function.GetSignature().AddParameter("s1", LogicalType::VARCHAR).AddParameter("s2", LogicalType::VARCHAR);
	// throws if one of the strings is empty
	function.SetFallible();
	return function;
}

} // namespace duckdb
