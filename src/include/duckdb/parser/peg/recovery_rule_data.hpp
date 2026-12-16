#pragma once

#include "duckdb/common/typedefs.hpp"

namespace duckdb {

// The built-in recovery rules as data (see "Recovery Rules" in src/parser/peg/README.md).
// scripts/parser/inline_grammar.py parses and checks the rules of grammar/recovery/*.gram and writes them in these
// parts into inlined_recovery_grammar.hpp: nothing here is parsed again, except the PEG expressions of a pattern, which
// are compiled by the PEG parser like the rules of the grammar. What a rule has a varying number of (elements,
// literals, replacements) is a range of a table that all rules share.

//! `count` entries of a table, from `begin`
struct RecoveryRuleRange {
	uint16_t begin;
	uint16_t count;
};

//! A piece of a message or of a replacement: the text, followed by what the `element`-th element of the pattern
//! matched (which {name} in the rule refers to; 0: followed by nothing)
struct RecoveryTextPiece {
	const char *text;
	uint16_t element;
};

//! What a rule proposes to write: `-> "text"` replaces the offending span, `->* "text"` the whole match (context
//! and span), in both cases up to the & of the span if it has one. An empty text removes what it replaces.
struct RecoveryReplacementData {
	bool whole_match;
	//! Pieces of INLINED_RECOVERY_TEXT_PIECES
	RecoveryRuleRange text;
};

struct RecoveryRuleData {
	const char *name;
	//! Only applies when no rule that is not a fallback does
	bool fallback;
	//! The pattern starts with ^: it only matches at the start of the statement
	bool at_statement_start;
	//! The first element is a literal or a choice of literals: it matches exactly one token
	bool starts_with_token;
	//! The first element of the offending span
	uint16_t span_begin;
	//! The element behind the last one that a replacement replaces: the elements from here on (behind & in the rule)
	//! belong to the span, have to match and stay as they are. The number of elements for a rule without &.
	uint16_t replace_end;
	//! The elements of the pattern, context and span, which are matched one after the other (PEG expressions of
	//! INLINED_RECOVERY_ELEMENTS)
	RecoveryRuleRange elements;
	//! Groups of literals (of INLINED_RECOVERY_LITERAL_GROUPS): the pattern only matches a statement that has one
	//! literal of each group among its tokens
	RecoveryRuleRange required_literals;
	//! The literals the pattern starts with (of INLINED_RECOVERY_LITERALS), if it starts with literals and is not
	//! anchored to the start of the statement
	RecoveryRuleRange first_literals;
	//! Pieces of INLINED_RECOVERY_TEXT_PIECES
	RecoveryRuleRange message;
	//! Entries of INLINED_RECOVERY_REPLACEMENTS, alternatives in the order they are shown
	RecoveryRuleRange replacements;
};

//! A rule that recovery rules can refer to: `name <- definition`
struct RecoveryHelperRuleData {
	const char *name;
	const char *definition;
};

} // namespace duckdb
