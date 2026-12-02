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
//! (context and span), and `+> "text"` adds a clause at the end of the query the match is in. An empty text removes
//! what it replaces.
struct RecoveryReplacement {
	bool whole_match = false;
	string text;
	bool has_append = false;
	string append;
};

//! The tokens an element of a recovery rule can start with, as far as they are known: the element then matches at
//! least one token, which is of one of the token classes or one of the literals (a bitset over the literal ids of
//! RecoveryGrammar::LiteralId). A statement without such a token cannot match the rule.
struct RecoveryElementStart {
	//! The end of the input, as a token class next to those of MatcherTokenClass
	static constexpr uint8_t END_OF_INPUT = 128;

	bool known = false;
	uint8_t class_mask = 0;
	vector<uint64_t> literals;
};

//! A recovery rule (see ParsedGrammar::AddRecoveryRule): what the search for a rule needs to know before it matches
//! anything. The matchers of the rule are built when a statement needs them (see RecoveryGrammar::GetMatchers).
struct RecoveryRule {
	string name;
	//! The message, with {n} standing for the text matched by the n-th element of the pattern
	string message;
	//! The elements of the pattern as they are written, matched one after the other. A rule without placeholders in
	//! its message has at most two: the context and the span.
	vector<string> elements;
	//! The first element of the offending span
	idx_t span_begin = 0;
	//! The first element is a literal or a choice of literals: it matches exactly one token
	bool starts_with_token = false;
	//! The pattern starts with ^: it only matches at the start of the statement
	bool at_statement_start = false;
	//! Only applies when no rule that is not a fallback does
	bool fallback = false;
	//! The elements of the pattern that are a literal or a choice of literals, as literal ids (see
	//! RecoveryGrammar::LiteralId): the rule can only match a statement that has one literal of each group among its
	//! tokens, which rules most rules out without matching anything
	vector<vector<uint16_t>> required_literals;
	//! The literals the pattern starts with, as literal ids, if it starts with literals and is not anchored to the
	//! start of the statement: the rule is only tried at these tokens
	vector<uint16_t> first_literals;
	//! The replacements the rule proposes, alternatives in the order they are shown. A rule without one only
	//! describes the mistake.
	vector<RecoveryReplacement> replacements;
};

//! The matchers of a recovery rule: one per element of its pattern, with the tokens each can start with
struct RecoveryRuleMatchers {
	vector<reference<const Matcher>> elements;
	vector<RecoveryElementStart> element_starts;
};

struct CompiledGrammar;
class RecoveryMatcherBuilder;

//! The recovery rules of a grammar. They are never used to parse statements.
//! The first statement that fails to parse only gets the rules indexed by the literals they need. The matchers of a
//! rule are built the first time a statement has those literals, on top of the matchers of the grammar: an element
//! that refers to a rule of the grammar uses the matcher statements are parsed with, which is not changed.
struct RecoveryGrammar {
	RecoveryGrammar();
	~RecoveryGrammar();

	//! In order of declaration
	vector<RecoveryRule> rules;
	//! Rules by a literal their pattern cannot match without (by literal id): a rule is filed under the literals of
	//! one of its groups of required literals, and a statement that has none of them does not consider the rule
	vector<vector<idx_t>> rules_by_required_literal;
	//! Rules whose pattern names no literal it cannot match without: every statement considers them
	vector<idx_t> rules_without_required_literal;
	//! Rules that only match at the start of the statement
	vector<idx_t> statement_start_rules;
	//! Rules whose pattern starts with neither: tried at every token their first element can start with
	vector<idx_t> unindexed_rules;

	//! The id of a literal of the grammar or of the recovery rules, 0 for any other text. The literals of the
	//! recovery rules are not literals of the grammar (they must not become keywords): they are numbered behind them.
	uint16_t LiteralId(const string &text) const {
		auto literal_id = grammar_literals->Lookup(text).LiteralId();
		if (literal_id) {
			return literal_id;
		}
		literal_id = rule_literals->Lookup(text).LiteralId();
		return literal_id ? UnsafeNumericCast<uint16_t>(literal_id + grammar_literal_count) : 0;
	}
	//! One more than the largest literal id
	idx_t LiteralCount() const {
		return literal_count;
	}
	//! The matchers of a rule, built the first time they are asked for. Returns nullptr for a rule that does not
	//! compile (see CompiledGrammar::RecoveryGrammarError).
	optional_ptr<const RecoveryRuleMatchers> GetMatchers(idx_t rule_index) const;

private:
	friend struct CompiledGrammar;
	//! The grammar the rules belong to
	optional_ptr<const CompiledGrammar> grammar;
	optional_ptr<const GrammarLiteralTable> grammar_literals;
	idx_t grammar_literal_count = 0;
	idx_t literal_count = 0;
	//! The literals of the recovery rules that the grammar does not have
	unique_ptr<GrammarLiteralTable> rule_literals;
	//! The helper rules the recovery rules can refer to
	vector<string> helper_rules;
	//! Guards what follows
	mutable mutex lock;
	//! Per rule: its matchers, once built
	mutable vector<unique_ptr<RecoveryRuleMatchers>> matchers;
	mutable vector<bool> attempted;
	//! Builds matchers that refer to the matchers of the grammar, and - for the rules that need more than that - one
	//! that has the rules of the grammar
	mutable unique_ptr<RecoveryMatcherBuilder> builder;
	mutable bool builder_failed = false;
	mutable unique_ptr<RecoveryMatcherBuilder> grammar_builder;
	mutable vector<unique_ptr<RecoveryMatcherBuilder>> retired_builders;
	//! Why rules did not compile
	mutable string error;
};

//! What a syntax error needs to know about the clauses of the grammar (see CompiledGrammar::IsClauseKeyword)
struct GrammarClauses {
	//! Per first token of a statement: the keywords that start a clause of the statements that begin with it. Found
	//! for a first token when a statement that begins with it asks.
	case_insensitive_map_t<case_insensitive_set_t> clause_keywords;
	//! The same for what a pair of brackets encloses
	case_insensitive_map_t<case_insensitive_set_t> bracket_clause_keywords;
	//! Whether the statement starts and the expression keywords are known
	bool initialized = false;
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
	//! The recovery rules of this grammar, indexed on first use: only a statement that failed to parse gets here.
	//! Returns nullptr if the grammar has no recovery rules, or if they cannot be read.
	optional_ptr<const RecoveryGrammar> GetRecoveryGrammar() const;
	//! Builds the matchers of all recovery rules, which are otherwise built as statements need them. Returns whether
	//! every rule compiled.
	bool CompileRecoveryRules() const;
	//! Whether `keyword` starts a clause of a statement that begins with `scope_start`, or with `in_brackets` of what a
	//! pair of brackets encloses (a subquery, a window definition) that begins with it: the keyword is the first
	//! literal of a rule that is an optional element of a sequence in that part of the grammar (WhereClause? in
	//! SimpleSelect). What belongs to an expression or to one of several repeated items is not a clause.
	//! Derived from the rules of the grammar the first time a failing statement asks about a scope that begins with
	//! `scope_start`, so clauses added by grammar extensions are included and a session without syntax errors pays
	//! nothing.
	bool IsClauseKeyword(const string &keyword, const string &scope_start, bool in_brackets) const;
	//! Whether a statement of this grammar can start with the keyword or punctuation `text`
	bool IsStatementStart(const string &text) const;
	//! Whether the rules of an expression use the keyword outside of brackets (AND, BETWEEN, IS, CASE, ...)
	bool IsExpressionKeyword(const string &keyword) const;
	//! Why recovery rules could not be read or compiled, if any could not (empty otherwise)
	string RecoveryGrammarError() const;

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
	friend struct RecoveryGrammar;
	//! What is known about the clauses, with the clause keywords of the scopes that begin with `scope_start` if one is
	//! given. Called with recovery_lock held.
	const GrammarClauses &GetClauses(optional_ptr<const string> scope_start = nullptr) const;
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
