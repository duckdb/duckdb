#include "core_functions/scalar/string_functions.hpp"
#include "core_functions/scalar/string_characters.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"

#include <bitset>
#include <limits>

namespace duckdb {

namespace {
using AsciiSet = std::bitset<std::numeric_limits<unsigned char>::max() + 1>;
using CharacterSet = unordered_set<int32_t>;

AsciiSet GetAsciiSet(const string_t &str) {
	AsciiSet result;
	auto data = str.GetData();
	for (idx_t pos = 0; pos < str.GetSize(); pos++) {
		result.set(static_cast<unsigned char>(data[pos]));
	}
	return result;
}

CharacterSet GetCharacterSet(const string_t &str) {
	auto chars = GetStringCharacters(str);
	return CharacterSet(chars.begin(), chars.end());
}

void CheckJaccardArguments(const string_t &str, const string_t &txt) {
	if (str.GetSize() == 0 || txt.GetSize() == 0) {
		throw InvalidInputException("Jaccard Function: An argument too short!");
	}
}

double JaccardSimilarity(const AsciiSet &left, const AsciiSet &right) {
	return static_cast<double>((left & right).count()) / static_cast<double>((left | right).count());
}

double JaccardSimilarity(const CharacterSet &left, const CharacterSet &right) {
	idx_t size_intersect = 0;
	for (auto &character : left) {
		size_intersect += right.count(character);
	}
	auto size_union = left.size() + right.size() - size_intersect;
	return static_cast<double>(size_intersect) / static_cast<double>(size_union);
}
} // namespace

static void JaccardFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &left = args.data[0];
	const auto &right = args.data[1];
	const bool left_constant = left.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const bool right_constant = right.GetVectorType() == VectorType::CONSTANT_VECTOR;
	if (left_constant == right_constant) {
		BinaryExecutor::Execute<string_t, string_t, double>(left, right, result, [](string_t str, string_t txt) {
			CheckJaccardArguments(str, txt);
			if (StringIsAscii(str) && StringIsAscii(txt)) {
				return JaccardSimilarity(GetAsciiSet(str), GetAsciiSet(txt));
			}
			return JaccardSimilarity(GetCharacterSet(str), GetCharacterSet(txt));
		});
		return;
	}

	const auto &constant = left_constant ? left : right;
	const auto &other = left_constant ? right : left;
	if (ConstantVector::IsNull(constant)) {
		ConstantVector::SetNull(result, count_t(args.size()));
		return;
	}

	const auto &fixed = ConstantVector::GetData<string_t>(constant)[0];
	const bool fixed_ascii = StringIsAscii(fixed);
	// A chunk may need both representations of an ASCII constant.
	optional<AsciiSet> ascii_set;
	optional<CharacterSet> character_set;
	UnaryExecutor::Execute<string_t, double>(other, result, [&](string_t str) {
		CheckJaccardArguments(str, fixed);
		if (fixed_ascii && StringIsAscii(str)) {
			if (!ascii_set) {
				ascii_set = GetAsciiSet(fixed);
			}
			return JaccardSimilarity(GetAsciiSet(str), *ascii_set);
		}
		if (!character_set) {
			character_set = GetCharacterSet(fixed);
		}
		return JaccardSimilarity(GetCharacterSet(str), *character_set);
	});
}

ScalarFunction JaccardFun::GetFunction() {
	ScalarFunction function({}, LogicalType::DOUBLE, JaccardFunction);
	function.GetSignature().AddParameter("s1", LogicalType::VARCHAR).AddParameter("s2", LogicalType::VARCHAR);
	// throws if one of the strings is empty
	function.SetFallible();
	return function;
}

} // namespace duckdb
