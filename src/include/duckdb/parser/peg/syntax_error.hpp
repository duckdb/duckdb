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

//! A repair of a syntax error that the parser cannot judge on its own, attached to the ParserException as extra info.
//! The client context confirms it against the catalog and settles the final message (see ConfirmSyntaxRepair in
//! parse_iterator.cpp); the keys never reach the user.
struct SyntaxRepair {
	static constexpr const char *KIND = "syntax_repair";
	static constexpr const char *QUOTE_IDENTIFIER = "quote_identifier";
	//! The names that were quoted, comma separated
	static constexpr const char *NAMES = "syntax_repair_names";
	//! Other keywords of the statement that would also parse as quoted names, comma separated: if one of them is a
	//! column of a referenced table too, the repair is ambiguous and is not suggested
	static constexpr const char *OTHER_KEYWORDS = "syntax_repair_other_keywords";
	//! The text of the repaired statement
	static constexpr const char *STATEMENT = "syntax_repair_statement";
	//! What the hint proposes to write, as a JSON array of query texts: the text that was sent with the failing
	//! statement repaired, one per alternative, in the order the hint names them. Each has been parsed with the grammar
	//! of the connection before the hint was worded; a hint that only describes the error has none. These two keys
	//! reach the user.
	static constexpr const char *SUGGESTED_STATEMENTS = "suggested_statements";
	//! How far the suggested statements were checked: "parse"
	static constexpr const char *SUGGESTION_VERIFIED = "suggestion_verified";
	//! Why a repair was found but not suggested
	static constexpr const char *SUGGESTION_SUPPRESSED = "suggestion_suppressed";
	//! The suggested statements of the error to report when the repair is not confirmed
	static constexpr const char *FALLBACK_SUGGESTED_STATEMENTS = "syntax_repair_fallback_suggested_statements";
	//! The error to report when the repair is not confirmed
	static constexpr const char *FALLBACK_MESSAGE = "syntax_repair_fallback_message";
	static constexpr const char *FALLBACK_OFFSET = "syntax_repair_fallback_offset";
	static constexpr const char *FALLBACK_LENGTH = "syntax_repair_fallback_length";
};

//! Builds the ParserException for a statement the PEG matcher rejected.
class PEGSyntaxError {
public:
	//! `failure_index` is the furthest token the matcher reached for the statement at `statement_start`.
	static ParserException Create(const TokenIterator &tokens, idx_t statement_start, idx_t failure_index,
	                              const CompiledGrammar &grammar, const ParserOptions &options);
};

} // namespace duckdb
