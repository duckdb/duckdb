#pragma once

#include "duckdb/common/pair.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/parser/grammar_change.hpp"
#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/peg/parsed_grammar.hpp"

namespace duckdb {

class ClientContext;
class DialectExtension;
class GrammarExtension;
class PassthroughDialect;

using compiled_rules_map_t = case_insensitive_map_t<unique_ptr<CompiledGrammarRule>>;

//! What a recovery rule proposes to write: `-> "text"` replaces the offending span, `->* "text"` the whole match
//! (context and span), and `+> "text"` adds text at the end of the statement. An empty text removes what it replaces.
struct RecoveryReplacement {
	bool whole_match = false;
	string text;
	bool has_append = false;
	string append;
};

//! A compiled recovery rule (see ParsedGrammar::AddRecoveryRule)
struct RecoveryRule {
	string name;
	//! The message, with {n} standing for the text matched by the n-th element of the pattern
	string message;
	//! The elements of the pattern, matched one after the other. A rule without placeholders in its message has at
	//! most two: the context and the span.
	vector<reference<const Matcher>> elements;
	//! The first element of the offending span
	idx_t span_begin = 0;
	//! The pattern starts with ^: it only matches at the start of the statement
	bool at_statement_start = false;
	//! Only applies when no rule that is not a fallback does
	bool fallback = false;
	//! The elements of the pattern that are a literal or a choice of literals: the rule can only match a statement
	//! that has one literal of each group among its tokens, which rules most rules out without matching anything
	vector<vector<string>> required_literals;
	//! The replacements the rule proposes, alternatives in the order they are shown. A rule without one only
	//! describes the mistake.
	vector<RecoveryReplacement> replacements;
};

struct CompiledGrammar;

//! The grammar that holds the matchers of the recovery rules. It is never used to parse statements.
struct RecoveryGrammar {
	shared_ptr<CompiledGrammar> grammar;
	//! In order of declaration
	vector<RecoveryRule> rules;
	//! Rules whose pattern starts with a literal, by that literal: only these are tried at a token
	case_insensitive_map_t<vector<idx_t>> rules_by_first_literal;
	//! Rules that only match at the start of the statement
	vector<idx_t> statement_start_rules;
	//! The remaining rules, tried at every token
	vector<idx_t> unindexed_rules;
};

//! What a syntax error needs to know about the clauses of the grammar (see CompiledGrammar::IsClauseKeyword)
struct GrammarClauses {
	//! Clause keywords, with the first tokens of the statements they are a clause of
	case_insensitive_map_t<case_insensitive_set_t> clause_keywords;
	//! The same for what a pair of brackets encloses
	case_insensitive_map_t<case_insensitive_set_t> bracket_clause_keywords;
	//! The literals a statement can start with
	case_insensitive_set_t statement_starts;
	//! The keywords of expressions outside of brackets
	case_insensitive_set_t expression_keywords;
};

struct CompiledGrammar {
public:
	CompiledGrammar(MatcherAllocator &&allocator, unique_ptr<PEGKeywordHelper> &&keyword_helper,
	                unique_ptr<Tokenizer> &&tokenizer, compiled_rules_map_t &&rules, const Matcher &program_matcher,
	                const Matcher &top_level_statement_matcher);
	static shared_ptr<CompiledGrammar> Create(const vector<reference<GrammarExtension>> &grammar_extensions);

public:
	const Matcher &ProgramMatcher() const {
		return program_matcher;
	}
	const Matcher &TopLevelStatementMatcher() const {
		return top_level_statement_matcher;
	}
	const PEGKeywordHelper &GetKeywordHelper() const {
		return *keyword_helper;
	}
	const Tokenizer &GetTokenizer() const {
		return *tokenizer;
	}
	optional_ptr<const CompiledGrammarRule> GetRule(const string &rule_name) const;
	optional_ptr<const CompiledGrammarRule> GetRule(PEGRuleId rule_id) const;
	//! The recovery rules of this grammar, compiled on first use: only a statement that failed to parse gets here.
	//! Returns nullptr if the grammar has no recovery rules.
	optional_ptr<const RecoveryGrammar> GetRecoveryGrammar() const;
	//! Whether `keyword` starts a clause of a statement that begins with `scope_start`, or with `in_brackets` of what a
	//! pair of brackets encloses (a subquery, a window definition) that begins with it: the keyword is the first
	//! literal of a rule that is an optional element of a sequence in that part of the grammar (WhereClause? in
	//! SimpleSelect). What belongs to an expression or to one of several repeated items is not a clause.
	//! Derived from the rules of the grammar the first time a statement fails to parse, so clauses added by grammar
	//! extensions are included and a session without syntax errors pays nothing.
	bool IsClauseKeyword(const string &keyword, const string &scope_start, bool in_brackets) const;
	//! Whether a statement of this grammar can start with the keyword or punctuation `text`
	bool IsStatementStart(const string &text) const;
	//! Whether the rules of an expression use the keyword outside of brackets (AND, BETWEEN, IS, CASE, ...)
	bool IsExpressionKeyword(const string &keyword) const;
	//! Why the recovery rules could not be compiled, if they could not (empty otherwise)
	const string &RecoveryGrammarError() const {
		return recovery_error;
	}

public:
	static shared_ptr<CompiledGrammar> Get(ClientContext &context);
	//! Get the shared, lazily compiled base DuckDB grammar.
	static shared_ptr<CompiledGrammar> DefaultGrammar();
	//! Compile the base DuckDB grammar.
	static shared_ptr<CompiledGrammar> Create();
	//! Get the (cached) grammar for the selected extensions without changing the client configuration.
	static shared_ptr<CompiledGrammar> Create(const ClientContext &context, const vector<string> &active_extensions);
	//! Get the (cached) grammar for the given extension selection, without changing the client
	//! configuration (the base grammar when the selection is empty).
	static shared_ptr<CompiledGrammar> ComposeSessionGrammar(ClientContext &context,
	                                                         const vector<string> &extension_names);

private:
	//! Compiles the grammar. `matcher_names` are rules whose matchers are returned in `named_matchers`.
	static shared_ptr<CompiledGrammar> Compile(ParsedGrammar &grammar, const vector<string> &matcher_names,
	                                           vector<reference<const Matcher>> &named_matchers);

private:
	MatcherAllocator allocator;
	unique_ptr<PEGKeywordHelper> keyword_helper;
	unique_ptr<Tokenizer> tokenizer;
	case_insensitive_map_t<unique_ptr<CompiledGrammarRule>> rules;
	//! Rules indexed by PEGRuleId; built-in slots stay empty when the grammar does not define the rule
	vector<optional_ptr<const CompiledGrammarRule>> rules_by_id;
	const Matcher &program_matcher;
	const Matcher &top_level_statement_matcher;
	const GrammarClauses &GetClauses() const;
	mutable unique_ptr<GrammarClauses> clauses;
	//! The changes this grammar was created with on top of the built-in grammar, to rebuild it with recovery rules
	vector<GrammarChange> grammar_changes;
	bool has_recovery_rules = false;
	mutable mutex recovery_lock;
	mutable bool recovery_initialized = false;
	mutable unique_ptr<RecoveryGrammar> recovery_grammar;
	mutable string recovery_error;
};

//! Per-database holder for the compiled base grammar and the grammars compiled for active grammar extensions.
struct ParserCache {
public:
	ParserCache();
	~ParserCache();

	//! The maximum number of grammars compiled for grammar extensions that are kept
	static constexpr idx_t MAX_CACHED_EXTENSION_MATCHERS = 16;

	shared_ptr<CompiledGrammar> GetMatcher();
	//! The grammar compiled for the given grammar extensions, in order - shared by all connections that use them
	shared_ptr<CompiledGrammar> GetMatcher(const ClientContext &context, const vector<string> &active_extensions);
	//! The grammar that forwards statements instead of interpreting them, used while CONNECT-ed
	shared_ptr<CompiledGrammar> GetPassthroughMatcher(const ClientContext &context);

private:
	std::mutex mutex;
	shared_ptr<CompiledGrammar> matcher;
	std::mutex extension_mutex;
	//! The compiled grammars with the names of their grammar extensions in order, from least to most recently used
	vector<pair<vector<string>, shared_ptr<CompiledGrammar>>> extension_matchers;
	std::mutex passthrough_mutex;
	unique_ptr<PassthroughDialect> passthrough_dialect;
};

} // namespace duckdb
