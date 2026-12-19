#include "duckdb/function/scalar/string_functions.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/keyword_helper.hpp"

namespace duckdb {

namespace {

bool RequiresQuoteIdent(const string &text) {
	if (text.empty()) {
		return true;
	}
	// After a qualification dot, an underscore followed by a digit can begin a decimal literal.
	if (text.size() > 1 && text[0] == '_' && StringUtil::CharacterIsDigit(text[1])) {
		return true;
	}
	for (idx_t i = 0; i < text.size(); i++) {
		const auto ch = text[i];
		if ((ch >= 'a' && ch <= 'z') || ch == '_') {
			continue;
		}
		if (i > 0 && StringUtil::CharacterIsDigit(ch)) {
			continue;
		}
		return true;
	}
	const auto category = KeywordHelper::KeywordCategoryType(text);
	return category != KeywordCategory::KEYWORD_NONE && category != KeywordCategory::KEYWORD_UNRESERVED;
}

struct QuoteIdentOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, StringHeap &heap) {
		auto str = input.GetString();
		if (!RequiresQuoteIdent(str)) {
			return heap.AddString(str);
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
