#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/common/exception/parser_exception.hpp"
#include "duckdb/common/to_string.hpp"

namespace duckdb {

bool ParserTokenizerBehavior::IsEmptyQuotedIdentifier(const string &sql, idx_t start, idx_t end, TokenType type) {
	if (type != TokenType::IDENTIFIER || end != start + 2) {
		return false;
	}
	return (sql[start] == '"' && sql[start + 1] == '"') || (sql[start] == '`' && sql[start + 1] == '`');
}

ParserTokenizerBehavior::ParserTokenizerBehavior(const string &sql) : TokenizerBehavior(sql) {
}

//! What to add to the error for a quote that is never closed: where it is, and what it usually is
static string UnterminatedQuoteHint(const string &sql, idx_t position, bool is_string) {
	if (sql.find("```") != string::npos) {
		// the backticks of a markdown code fence are read as the quotes of an identifier
		return "\nThis looks like a markdown code fence (```): remove the fence lines and send only the SQL";
	}
	if (position >= sql.size()) {
		return string();
	}
	idx_t line = 1;
	idx_t line_start = 0;
	for (idx_t i = 0; i < position; i++) {
		if (sql[i] == '\n') {
			line++;
			line_start = i + 1;
		}
	}
	auto where = " at line " + to_string(line) + ", column " + to_string(position - line_start + 1);
	if (is_string) {
		return "\nThe string that starts with the single quote (')" + where +
		       " is unterminated. An apostrophe inside a string is written twice ('')";
	}
	return "\nThe quoted name that starts with the quote (" + string(1, sql[position]) + ")" + where +
	       " is unterminated. If the quote is a stray character (left over from JSON or from a string in a program), "
	       "remove it";
}

void ParserTokenizerBehavior::PushToken(idx_t start, idx_t end, TokenType type, bool unterminated) {
	if (type == TokenType::COMMENT && unterminated) {
		auto comment = sql.substr(start, end - start);
		throw ParserException::SyntaxError(sql, "unterminated /* comment at or near \"" + comment + "\"",
		                                   optional_idx(start));
	}
	if (IsEmptyQuotedIdentifier(sql, start, end, type)) {
		string hint;
		if (sql.compare(start, 3, "```") == 0) {
			hint = "\nThis looks like a markdown code fence (```): remove the fence lines and send only the SQL";
		}
		throw ParserException::SyntaxError(sql, "zero-length delimited identifier" + hint, optional_idx(start));
	}
	TokenizerBehavior::PushToken(start, end, type, unterminated);
}

void ParserTokenizerBehavior::PushWordToken(idx_t start, idx_t end, TokenType type, const GrammarLiteralTable &table,
                                            LiteralInfo info) {
	// a word is neither a comment nor a quoted identifier, so none of the PushToken checks apply
	D_ASSERT(start < end && (type == TokenType::KEYWORD || type == TokenType::IDENTIFIER));
	EmplaceToken(start, end, type).SetLiteralInfo(table, info);
}

void ParserTokenizerBehavior::OnStatementEnd(idx_t pos) {
	// Always emit ';' as a TERMINATOR token so the grammar can consume it.
	// Statement boundaries are determined by the PEG grammar (Program rule), not the tokenizer.
	tokens.emplace_back(";", pos, TokenType::TERMINATOR);
}

void ParserTokenizerBehavior::OnLastToken(const Tokenizer &tokenizer, TokenizeState state, string last_word,
                                          idx_t last_pos) {
	switch (state) {
	case TokenizeState::STRING_LITERAL:
		throw ParserException::SyntaxError(
		    sql, "unterminated string literal" + UnterminatedQuoteHint(sql, last_pos, true), optional_idx(last_pos));
	case TokenizeState::QUOTED_IDENTIFIER:
		throw ParserException::SyntaxError(
		    sql, "unterminated quoted identifier" + UnterminatedQuoteHint(sql, last_pos, false),
		    optional_idx(last_pos));
	default:
		break;
	}
	TokenizerBehavior::OnLastToken(tokenizer, state, std::move(last_word), last_pos);
}

} // namespace duckdb
