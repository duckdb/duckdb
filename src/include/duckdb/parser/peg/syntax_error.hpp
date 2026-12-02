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
	//! What the hint proposes to write, as a JSON array of query texts: the text that was sent with the failing
	//! statement repaired, one per alternative, in the order the hint names them. Each has been parsed with the grammar
	//! of the connection before the hint was worded; a hint that only describes the error has none.
	static constexpr const char *SUGGESTED_STATEMENTS = "suggested_statements";
	//! How far the suggested statements were checked: "parse"
	static constexpr const char *SUGGESTION_VERIFIED = "suggestion_verified";
	//! Why a repair was found but not suggested
	static constexpr const char *SUGGESTION_SUPPRESSED = "suggestion_suppressed";
	//! The recovery rule that gave the hint
	static constexpr const char *RECOVERY_RULE = "recovery_rule";
};

//! Builds the ParserException for a statement the PEG matcher rejected.
class PEGSyntaxError {
public:
	//! `failure_index` is the furthest token the matcher reached for the statement at `statement_start`.
	static ParserException Create(const TokenIterator &tokens, idx_t statement_start, idx_t failure_index,
	                              const CompiledGrammar &grammar, const ParserOptions &options);
};

} // namespace duckdb
