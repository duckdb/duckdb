//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/peg/syntax_error.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/exception/parser_exception.hpp"
#include "duckdb/parser/parser_options.hpp"

namespace duckdb {
class TokenIterator;
struct CompiledGrammar;

//! What a syntax error says about its hint in the extra info of the ParserException
struct SyntaxErrorInfo {
	//! What the hint proposes to write, as a JSON array of statement texts: the failing statement, repaired, one per
	//! alternative, in the order the hint names them. Each has been parsed with the grammar of the connection before
	//! the hint was worded; a hint that only describes the error has none. A query text can hold several statements:
	//! a suggested statement stands for the failing one only, without what is in front of it, its semicolon and what
	//! follows (FAILING_STATEMENT_OFFSET and FAILING_STATEMENT_LENGTH say which part of the query text it replaces).
	static constexpr const char *SUGGESTED_STATEMENTS = "suggested_statements";
	//! Where the failing statement is in the query text, in bytes: from its first token up to its semicolon or the end
	//! of the text, a comment behind its last token included. Replacing that range by a suggested statement gives the
	//! query text with the statement repaired. Both are present whenever SUGGESTED_STATEMENTS is.
	static constexpr const char *FAILING_STATEMENT_OFFSET = "failing_statement_offset";
	static constexpr const char *FAILING_STATEMENT_LENGTH = "failing_statement_length";
	//! How far the suggested statements were checked: "parse"
	static constexpr const char *SUGGESTION_VERIFIED = "suggestion_verified";
	//! Why a repair was found but not suggested
	static constexpr const char *SUGGESTION_SUPPRESSED = "suggestion_suppressed";
	//! The recovery rule that gave the hint
	static constexpr const char *RECOVERY_RULE = "recovery_rule";
	//! The grammar extensions that are loaded but not active and accept the failing statement as it is written, as a
	//! JSON array of names: with one of them activated the statement matches the grammar. The hint and what it
	//! suggests are the ones the statement gets without them.
	static constexpr const char *INACTIVE_GRAMMAR_EXTENSIONS = "inactive_grammar_extensions";
};

//! Where the pattern of a recovery rule matches the tokens of a statement (see PEGSyntaxError::MatchRecoveryRules).
//! Tokens are counted from the first token of the statement.
struct RecoveryRuleMatch {
	//! The rule, as an index of RecoveryGrammar::rules
	idx_t rule;
	//! The first token of the match: of the context of the rule, or of its offending span if it has no context
	idx_t start;
	//! The tokens of the offending span: [span_start, span_end)
	idx_t span_start;
	idx_t span_end;
};

//! Builds the ParserException for a statement the PEG matcher rejected.
class PEGSyntaxError {
public:
	//! `failure_index` is the furthest token the matcher reached for the statement at `statement_start`.
	static ParserException Create(const TokenIterator &tokens, idx_t statement_start, idx_t failure_index,
	                              const CompiledGrammar &grammar, const ParserOptions &options);
	//! For tests of the recovery rules: every place where the pattern of a recovery rule matches the statement at
	//! `statement_start`, found by the search a syntax error runs, for every token the parser could have failed on
	//! instead of one. A syntax error considers the matches whose offending span contains the failing token (any
	//! match of a rule that is anchored to the start of the statement), and reports the best of them. This is how a
	//! test asserts that no rule matches inside a statement that parses; no statement that is parsed gets here.
	static vector<RecoveryRuleMatch> MatchRecoveryRules(const TokenIterator &tokens, idx_t statement_start,
	                                                    const CompiledGrammar &grammar, const ParserOptions &options);
};

} // namespace duckdb
