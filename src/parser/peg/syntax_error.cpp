#include "duckdb/parser/peg/syntax_error.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/token_iterator.hpp"
#include "duckdb/main/context.hpp"

#include <algorithm>
#include <utility>

namespace duckdb {

namespace {

//! What the grammar accepts at a token position, gathered through the autocomplete suggestion walk.
struct ExpectedTokens {
	//! Literal keywords and punctuation, as spelled in the grammar.
	vector<string> keywords;
	//! Human-readable descriptions of non-literal alternatives (e.g. "a table name").
	vector<string> categories;
	//! Labels of whole sub-grammars that were accepted (e.g. "an expression").
	vector<string> labels;
	//! Keyword categories the identifier positions here accept, as IdentifierMatcher sees them.
	keyword_categories_t identifier_mask;

	bool AcceptsIdentifiers() const {
		return !categories.empty() || !labels.empty();
	}
	bool HasKeyword(const string &keyword) const {
		return std::find(keywords.begin(), keywords.end(), keyword) != keywords.end();
	}
};

bool IsEndOfInput(const MatcherToken &token) {
	return token.type == TokenType::END_OF_INPUT || token.type == TokenType::END_OF_INPUT_AUTOCOMPLETE;
}

//! An unquoted word token, i.e. a keyword or a plain identifier - the only tokens that can be misspelled keywords.
bool IsWordToken(const MatcherToken &token) {
	switch (token.type) {
	case TokenType::STRING_LITERAL:
	case TokenType::NUMBER_LITERAL:
	case TokenType::OPERATOR:
	case TokenType::COMMENT:
	case TokenType::TERMINATOR:
	case TokenType::TOKEN_ERROR:
	case TokenType::END_OF_INPUT:
	case TokenType::END_OF_INPUT_AUTOCOMPLETE:
		return false;
	default:
		break;
	}
	if (token.text.empty()) {
		return false;
	}
	return StringUtil::CharacterIsAlpha(token.text[0]) || token.text[0] == '_';
}

bool IsWordKeyword(const string &keyword) {
	if (keyword.empty()) {
		return false;
	}
	for (auto c : keyword) {
		if (!StringUtil::CharacterIsAlpha(c) && c != '_') {
			return false;
		}
	}
	return true;
}

const char *CategoryDescription(SuggestionState type) {
	switch (type) {
	case SuggestionState::SUGGEST_CATALOG_NAME:
		return "a catalog name";
	case SuggestionState::SUGGEST_SCHEMA_NAME:
		return "a schema name";
	case SuggestionState::SUGGEST_TABLE_NAME:
		return "a table name";
	case SuggestionState::SUGGEST_TYPE_NAME:
		return "a type name";
	case SuggestionState::SUGGEST_COLUMN_NAME:
		return "a column name";
	case SuggestionState::SUGGEST_FILE_NAME:
		return "a file name";
	case SuggestionState::SUGGEST_DIRECTORY:
		return "a directory";
	case SuggestionState::SUGGEST_VARIABLE:
	case SuggestionState::SUGGEST_BARE_LABEL:
		return "an identifier";
	case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
		return "a function name";
	case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
		return "a table function name";
	case SuggestionState::SUGGEST_PRAGMA_NAME:
		return "a pragma name";
	case SuggestionState::SUGGEST_SETTING_NAME:
		return "a setting name";
	default:
		return nullptr;
	}
}

//! Run the grammar over `statement_tokens`; `furthest` receives the highest token index reached.
//! With `suggestions`, the autocomplete cursor at the end of the tokens collects them.
//! The parse tree is built and discarded: RECOGNIZE_ONLY mode backtracks several times more on nested input.
bool Recognize(vector<MatcherToken> &statement_tokens, const CompiledGrammar &grammar, const ParserOptions &options,
               idx_t &furthest, optional_ptr<vector<MatcherSuggestion>> suggestions = nullptr,
               bool expand_labels = false) {
	vector<MatcherSuggestion> unused_suggestions;
	ParseResultAllocator parse_result_allocator;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	ArenaAllocator packrat_allocator(Allocator::DefaultAllocator());
	ParserPackratCache packrat_cache(packrat_allocator);
	furthest = 0;
	MatchContext match_context(suggestions ? *suggestions : unused_suggestions, parse_result_allocator,
	                           process_allocator, furthest, MatchMode::BUILD_PARSE_RESULT, options.identifier_case_mode,
	                           &packrat_cache);
	match_context.memoizable_suggestions = suggestions != nullptr;
	match_context.expand_labels = expand_labels;
	TokenIterator token_iterator(statement_tokens);
	MatchState state(token_iterator, match_context);
	return grammar.TopLevelStatementMatcher().MatchParseResult(state).IsSuccess();
}

enum class EditKind { INSERT, REPLACE, DELETE };

//! Copy the statement's tokens with one token inserted before, replaced at, or deleted from `index`.
vector<MatcherToken> EditedStatement(const TokenIterator &tokens, idx_t statement_start, idx_t index, EditKind kind,
                                     const string &text = string()) {
	vector<MatcherToken> result;
	result.reserve(tokens.Size() - statement_start + 1);
	for (idx_t i = statement_start; i < tokens.Size(); i++) {
		if (i == index) {
			if (kind != EditKind::DELETE) {
				auto type = IsWordKeyword(text) ? TokenType::KEYWORD : TokenType::OPERATOR;
				result.emplace_back(text, tokens.GetToken(i).offset, type);
			}
			if (kind != EditKind::INSERT) {
				continue;
			}
		}
		result.push_back(tokens.GetToken(i));
	}
	return result;
}

//! Whether the statement parses after the edit.
bool EditRepairs(const TokenIterator &tokens, idx_t statement_start, idx_t index, EditKind kind,
                 const CompiledGrammar &grammar, const ParserOptions &options, const string &text = string()) {
	auto repaired = EditedStatement(tokens, statement_start, index, kind, text);
	idx_t furthest;
	return Recognize(repaired, grammar, options, furthest);
}

//! Re-run the grammar on the statement prefix with an autocomplete cursor at `position` to collect what fits there.
//! With `expand_labels` the keywords inside labelled rules are collected as well, for correction candidates.
ExpectedTokens ComputeExpectedTokens(const TokenIterator &tokens, idx_t statement_start, idx_t position,
                                     const CompiledGrammar &grammar, const ParserOptions &options,
                                     bool expand_labels = false) {
	vector<MatcherToken> prefix;
	prefix.reserve(position - statement_start + 1);
	for (idx_t i = statement_start; i < position; i++) {
		prefix.push_back(tokens.GetToken(i));
	}
	prefix.emplace_back("", tokens.GetToken(position).offset, TokenType::END_OF_INPUT_AUTOCOMPLETE);

	vector<MatcherSuggestion> suggestions;
	idx_t furthest;
	Recognize(prefix, grammar, options, furthest, &suggestions, expand_labels);

	ExpectedTokens result;
	case_insensitive_set_t seen_keywords;
	auto add_unique = [](vector<string> &list, const string &entry) {
		if (std::find(list.begin(), list.end(), entry) == list.end()) {
			list.push_back(entry);
		}
	};
	auto &keyword_helper = grammar.GetKeywordHelper();
	for (auto &suggestion : suggestions) {
		if (suggestion.type != SuggestionState::SUGGEST_KEYWORD) {
			result.identifier_mask |= keyword_helper.GetIdentifierMask(suggestion.type);
		}
		if (suggestion.label) {
			add_unique(result.labels, *suggestion.label);
			if (suggestion.type != SuggestionState::SUGGEST_KEYWORD) {
				continue;
			}
		}
		if (suggestion.type == SuggestionState::SUGGEST_KEYWORD) {
			auto &keyword = suggestion.keyword.candidate;
			if (keyword.empty() || !seen_keywords.insert(keyword).second) {
				continue;
			}
			result.keywords.push_back(keyword);
			continue;
		}
		auto description = CategoryDescription(suggestion.type);
		if (description) {
			add_unique(result.categories, description);
		}
	}
	std::sort(result.keywords.begin(), result.keywords.end());
	return result;
}

//! A keyword the identifier positions here accept as an identifier is no alternative worth naming.
bool IsRedundantKeyword(const string &keyword, const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper) {
	return IsWordKeyword(keyword) && keyword_helper.LookupKeyword(keyword).HasAnyFlags(expected.identifier_mask);
}

//! Expected keywords that `token_text` could be a misspelling of, closest first.
vector<string> SimilarKeywords(const string &token_text, const ExpectedTokens &expected,
                               const PEGKeywordHelper &keyword_helper) {
	if (token_text.size() < 2) {
		return {};
	}
	// short words tolerate a single edit, longer ones two
	const idx_t max_distance = token_text.size() <= 4 ? 1 : 2;
	vector<std::pair<idx_t, string>> scored;
	for (auto &keyword : expected.keywords) {
		if (!IsWordKeyword(keyword) || keyword.size() < 2 || IsRedundantKeyword(keyword, expected, keyword_helper)) {
			continue;
		}
		auto distance = StringUtil::DamerauLevenshteinDistance(token_text, keyword);
		if (distance <= max_distance) {
			scored.emplace_back(distance, keyword);
		}
	}
	std::sort(scored.begin(), scored.end());
	vector<string> result;
	for (auto &entry : scored) {
		result.push_back(entry.second);
	}
	return result;
}

//! Does replacing the token at `index` with `replacement` let the parser get past the original failure?
bool SubstitutionAdvances(const TokenIterator &tokens, idx_t statement_start, idx_t index, const string &replacement,
                          idx_t error_index, const CompiledGrammar &grammar, const ParserOptions &options) {
	auto repaired = EditedStatement(tokens, statement_start, index, EditKind::REPLACE, replacement);
	idx_t furthest;
	if (Recognize(repaired, grammar, options, furthest)) {
		return true;
	}
	if (grammar.GetKeywordHelper().IsKeyword(tokens.GetToken(index).text)) {
		// one keyword turned into another is a weak guess (SELECT a end FROM t -> AND): it has to parse
		return false;
	}
	// the parser must get past the token that originally failed
	return statement_start + furthest > error_index;
}

//! "Did you mean" hint for the token at `index`, verified by re-parsing with the correction in place.
string KeywordCorrectionHint(const TokenIterator &tokens, idx_t statement_start, idx_t index, idx_t error_index,
                             const ExpectedTokens &expected, const CompiledGrammar &grammar,
                             const ParserOptions &options) {
	static constexpr idx_t MAX_CANDIDATES = 3;
	vector<string> candidates;
	if (expected.labels.empty()) {
		candidates = SimilarKeywords(tokens.GetToken(index).text, expected, grammar.GetKeywordHelper());
	} else {
		// keywords that start a labelled rule (CASE, CAST, ...) are hidden behind the label - collect them too
		auto expanded = ComputeExpectedTokens(tokens, statement_start, index, grammar, options, true);
		candidates = SimilarKeywords(tokens.GetToken(index).text, expanded, grammar.GetKeywordHelper());
	}
	for (idx_t i = 0; i < MinValue<idx_t>(candidates.size(), MAX_CANDIDATES); i++) {
		if (SubstitutionAdvances(tokens, statement_start, index, candidates[i], error_index, grammar, options)) {
			return "Did you mean \"" + candidates[i] + "\"?";
		}
	}
	return string();
}

//! A token whose insertion repairs the statement, and the index it belongs before.
struct MissingToken {
	string text;
	idx_t index = 0;
};

//! The missing token at the failure point, if one can be named with confidence.
//! `previous_expected` describes the position one token earlier, where a comma may also be missing.
optional_idx FindMissingToken(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                              const ExpectedTokens &expected, const ExpectedTokens &previous_expected,
                              const CompiledGrammar &grammar, const ParserOptions &options, MissingToken &result) {
	// each candidate costs one parse of the statement
	static constexpr idx_t MAX_REPAIR_CANDIDATES = 32;
	// A forgotten comma or closing bracket is by far the most common cause, and the grammar usually also accepts
	// an operator keyword there (AND, OR, LIKE) that is rarely what was meant - so punctuation is tried first.
	const char *punctuations[] = {",", ")", "]", "}"};
	for (auto punctuation : punctuations) {
		if (expected.AcceptsIdentifiers() && punctuation != punctuations[0]) {
			// where an identifier would also fit, only a comma is a safe guess
			break;
		}
		if (expected.HasKeyword(punctuation) &&
		    EditRepairs(tokens, statement_start, error_index, EditKind::INSERT, grammar, options, punctuation)) {
			result = {punctuation, error_index};
			return result.index;
		}
	}
	// a comma may be missing one token earlier, when the previous word was taken as an alias
	if (error_index > statement_start) {
		auto &previous = tokens.GetToken(error_index - 1);
		if (IsWordToken(previous) && !grammar.GetKeywordHelper().IsKeyword(previous.text) &&
		    previous_expected.HasKeyword(",") &&
		    EditRepairs(tokens, statement_start, error_index - 1, EditKind::INSERT, grammar, options, ",")) {
			result = {",", error_index - 1};
			return result.index;
		}
	}
	if (expected.AcceptsIdentifiers()) {
		// a missing identifier cannot be guessed, and a keyword that happens to parse (LIMIT ALL) is rarely meant
		return optional_idx();
	}
	vector<string> candidates;
	for (auto &keyword : expected.keywords) {
		if (IsWordKeyword(keyword)) {
			candidates.push_back(keyword);
		}
	}
	if (candidates.empty() || candidates.size() > MAX_REPAIR_CANDIDATES) {
		return optional_idx();
	}
	vector<string> repairs;
	for (auto &candidate : candidates) {
		if (repairs.size() > 1) {
			// only a unique keyword repair is reported
			break;
		}
		if (EditRepairs(tokens, statement_start, error_index, EditKind::INSERT, grammar, options, candidate)) {
			repairs.push_back(candidate);
		}
	}
	if (repairs.size() != 1) {
		return optional_idx();
	}
	result = {repairs[0], error_index};
	return result.index;
}

//! Keywords and punctuation can be stray; literals and identifiers are content, a terminator is where input ends.
//! Opening brackets are excluded: nesting repeats them legitimately, and a missing closer is reported instead.
bool IsDroppable(const MatcherToken &token, const PEGKeywordHelper &keyword_helper) {
	if (token.type == TokenType::OPERATOR) {
		return token.text != "(" && token.text != "[" && token.text != "{";
	}
	return IsWordToken(token) && keyword_helper.IsKeyword(token.text);
}

bool RepeatsPredecessor(const TokenIterator &tokens, idx_t statement_start, idx_t index) {
	return index > statement_start &&
	       StringUtil::CIEquals(tokens.GetToken(index - 1).text, tokens.GetToken(index).text);
}

//! A plain word followed by "(", as in "COUNT COUNT(*)": a doubled function name rather than a column and an alias.
bool IsRepeatedFunctionName(const TokenIterator &tokens, idx_t index) {
	if (!IsWordToken(tokens.GetToken(index))) {
		return false;
	}
	if (index + 1 >= tokens.Size()) {
		return false;
	}
	return tokens.GetToken(index + 1).text == "(";
}

//! Whether the token at `index` repeats its predecessor ("WHERE WHERE", "AS AS", ",,") and dropping it repairs.
bool IsRepeatedToken(const TokenIterator &tokens, idx_t statement_start, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options) {
	if (!RepeatsPredecessor(tokens, statement_start, index)) {
		return false;
	}
	if (!IsDroppable(tokens.GetToken(index), grammar.GetKeywordHelper()) && !IsRepeatedFunctionName(tokens, index)) {
		return false;
	}
	return EditRepairs(tokens, statement_start, index, EditKind::DELETE, grammar, options);
}

//! A repeated token whose removal makes the statement parse: the failing token, or the token right before it when
//! the repeat was still consumed. Repeats are a safer guess than any insertion.
optional_idx FindRepeatedToken(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                               const CompiledGrammar &grammar, const ParserOptions &options) {
	if (IsRepeatedToken(tokens, statement_start, error_index, grammar, options)) {
		return error_index;
	}
	if (error_index == statement_start) {
		return optional_idx();
	}
	if (IsRepeatedToken(tokens, statement_start, error_index - 1, grammar, options)) {
		return error_index - 1;
	}
	return optional_idx();
}

//! Whether the failing token is stray where only literal tokens fit, and its removal makes the statement parse.
//! Where an identifier or expression fits, the failure usually means something is missing, not that a token is extra.
bool IsStrayToken(const TokenIterator &tokens, idx_t statement_start, idx_t error_index, const ExpectedTokens &expected,
                  const CompiledGrammar &grammar, const ParserOptions &options) {
	if (expected.AcceptsIdentifiers()) {
		return false;
	}
	if (!IsDroppable(tokens.GetToken(error_index), grammar.GetKeywordHelper())) {
		return false;
	}
	return EditRepairs(tokens, statement_start, error_index, EditKind::DELETE, grammar, options);
}

string DescribeExpected(const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper) {
	// long lists (e.g. every operator that can follow an expression) tell the user nothing
	static constexpr idx_t MAX_EXPECTED = 8;
	vector<string> items;
	for (auto &keyword : expected.keywords) {
		if (IsRedundantKeyword(keyword, expected, keyword_helper)) {
			continue;
		}
		items.push_back("\"" + keyword + "\"");
	}
	for (auto &label : expected.labels) {
		items.push_back(label);
	}
	for (auto &category : expected.categories) {
		items.push_back(category);
	}
	if (items.size() > MAX_EXPECTED) {
		// too many literal alternatives - only a sub-grammar label summarises the position well enough
		if (expected.labels.empty() || expected.labels.size() + expected.categories.size() > MAX_EXPECTED) {
			return string();
		}
		items = expected.labels;
		items.insert(items.end(), expected.categories.begin(), expected.categories.end());
	}
	if (items.empty()) {
		return string();
	}
	if (items.size() == 1) {
		return "Expected " + items[0];
	}
	return "Expected one of: " + StringUtil::Join(items, ", ");
}

//===--------------------------------------------------------------------===//
// Token-level repairs: the statement is edited as a sequence of tokens and parsed again
//===--------------------------------------------------------------------===//
//! The tokens of the statement that starts at `statement_start` (and whatever follows it)
vector<MatcherToken> StatementTokens(const TokenIterator &tokens, idx_t statement_start) {
	vector<MatcherToken> result;
	result.reserve(tokens.Size() - statement_start);
	for (idx_t i = statement_start; i < tokens.Size(); i++) {
		result.push_back(tokens.GetToken(i));
	}
	return result;
}

bool IsKeywordToken(const MatcherToken &token, const PEGKeywordHelper &keyword_helper) {
	return IsWordToken(token) && keyword_helper.IsKeyword(token.text);
}

//! Keywords that make the statement parse once they are written as quoted identifiers.
//! `error_index` and the returned indexes are relative to `statement`.
//! The candidates are the failing token and the one before it (a keyword that starts a clause is consumed first and
//! the parser fails one token later: SELECT order, x). A candidate that makes the statement parse wins; one that only
//! moves the failure further is followed up (SELECT order, group FROM t needs two), up to MAX_QUOTED_KEYWORDS deep.
//! The hint is only given if the result parses fully.
bool FindKeywordsToQuote(const vector<MatcherToken> &statement, idx_t error_index, const CompiledGrammar &grammar,
                         const ParserOptions &options, vector<idx_t> &quoted) {
	static constexpr idx_t MAX_QUOTED_KEYWORDS = 4;
	auto &keyword_helper = grammar.GetKeywordHelper();
	struct Advance {
		idx_t candidate;
		idx_t furthest;
		vector<MatcherToken> tokens;
	};
	vector<Advance> advances;
	for (idx_t back = 0; back < 2 && back <= error_index; back++) {
		idx_t candidate = error_index - back;
		if (candidate >= statement.size() || !IsKeywordToken(statement[candidate], keyword_helper)) {
			continue;
		}
		if (back > 0 && error_index < statement.size() &&
		    (statement[error_index].type == TokenType::TERMINATOR || IsEndOfInput(statement[error_index]))) {
			// the keyword was consumed as a keyword and the statement ends right after it: it is incomplete
			continue;
		}
		auto attempt = statement;
		attempt[candidate] =
		    MatcherToken("\"" + statement[candidate].text + "\"", statement[candidate].offset, TokenType::IDENTIFIER);
		idx_t furthest;
		bool parses = Recognize(attempt, grammar, options, furthest);
		if (!parses && furthest <= error_index) {
			continue;
		}
		// If the quoted name would only be an alias (it still parses with AS in front of it), the clause the
		// keyword starts is more likely incomplete or misplaced: FROM t WHERE; / FROM t WITH (NOLOCK)
		auto alias_attempt = attempt;
		alias_attempt.insert(alias_attempt.begin() + NumericCast<int64_t>(candidate),
		                     MatcherToken("AS", statement[candidate].offset, TokenType::KEYWORD));
		idx_t alias_furthest;
		if (Recognize(alias_attempt, grammar, options, alias_furthest) || alias_furthest > furthest) {
			continue;
		}
		if (parses) {
			quoted.push_back(candidate);
			return true;
		}
		advances.push_back({candidate, furthest, std::move(attempt)});
	}
	if (quoted.size() + 1 >= MAX_QUOTED_KEYWORDS) {
		return false;
	}
	for (auto &advance : advances) {
		quoted.push_back(advance.candidate);
		if (FindKeywordsToQuote(advance.tokens, advance.furthest, grammar, options, quoted)) {
			return true;
		}
		quoted.pop_back();
	}
	return false;
}

string QuoteKeywordsHint(const vector<MatcherToken> &statement, const vector<idx_t> &quoted) {
	vector<string> names;
	vector<string> quoted_names;
	for (auto index : quoted) {
		auto name = StringUtil::Upper(statement[index].text);
		if (std::find(names.begin(), names.end(), name) != names.end()) {
			continue;
		}
		names.push_back(name);
		quoted_names.push_back("\"" + statement[index].text + "\"");
	}
	if (names.size() == 1) {
		return names[0] + " is a keyword. To use it as a name, quote it: " + quoted_names[0];
	}
	return StringUtil::Join(names, ", ") +
	       " are keywords. To use them as names, quote them: " + StringUtil::Join(quoted_names, ", ");
}

//! The innermost bracket group around `index`: [first token inside, closing bracket or end of the statement)
void EnclosingGroup(const vector<MatcherToken> &statement, idx_t index, idx_t &group_start, idx_t &group_end) {
	vector<idx_t> openers;
	for (idx_t i = 0; i < index; i++) {
		auto &token = statement[i];
		if (token.type != TokenType::OPERATOR) {
			continue;
		}
		if (token.text == "(" || token.text == "[" || token.text == "{") {
			openers.push_back(i);
		} else if ((token.text == ")" || token.text == "]" || token.text == "}") && !openers.empty()) {
			openers.pop_back();
		}
	}
	group_start = openers.empty() ? 0 : openers.back() + 1;
	idx_t depth = 0;
	for (group_end = index; group_end < statement.size(); group_end++) {
		auto &token = statement[group_end];
		if (token.type == TokenType::TERMINATOR || IsEndOfInput(token)) {
			break;
		}
		if (token.type != TokenType::OPERATOR) {
			continue;
		}
		if (token.text == "(" || token.text == "[" || token.text == "{") {
			depth++;
		} else if (token.text == ")" || token.text == "]" || token.text == "}") {
			if (depth == 0) {
				break;
			}
			depth--;
		}
	}
}

//! Keyword tokens in [from, to) that are not nested in brackets opened inside that range: where clauses can start
vector<idx_t> ClauseBoundaries(const vector<MatcherToken> &statement, idx_t from, idx_t to,
                               const PEGKeywordHelper &keyword_helper) {
	vector<idx_t> result;
	idx_t depth = 0;
	for (idx_t i = from; i < to; i++) {
		auto &token = statement[i];
		if (token.type == TokenType::OPERATOR) {
			if (token.text == "(" || token.text == "[" || token.text == "{") {
				depth++;
			} else if ((token.text == ")" || token.text == "]" || token.text == "}") && depth > 0) {
				depth--;
			}
			continue;
		}
		if (depth == 0 && IsKeywordToken(token, keyword_helper)) {
			result.push_back(i);
		}
	}
	return result;
}

//! The statement with the tokens [span_start, span_end) moved in front of the token at `target`
vector<MatcherToken> MoveSpan(const vector<MatcherToken> &statement, idx_t span_start, idx_t span_end, idx_t target) {
	vector<MatcherToken> result;
	result.reserve(statement.size());
	for (idx_t i = 0; i < statement.size(); i++) {
		if (i == target) {
			for (idx_t k = span_start; k < span_end; k++) {
				result.push_back(statement[k]);
			}
		}
		if (i >= span_start && i < span_end) {
			continue;
		}
		result.push_back(statement[i]);
	}
	return result;
}

//! The clause keyword(s) at `index`, for display: GROUP BY, ORDER BY, WHERE, ...
string ClauseName(const vector<MatcherToken> &statement, idx_t index) {
	auto result = StringUtil::Upper(statement[index].text);
	if (index + 1 < statement.size() && StringUtil::CIEquals(statement[index + 1].text, "BY")) {
		result += " BY";
	}
	return result;
}

//! A clause that is valid in this statement, just not at this position: the failing keyword and the tokens after it
//! are moved to an earlier clause boundary (or to the end of the statement), and the move is reported when the
//! result parses. Nothing here knows about SQL clauses - the grammar decides which order is valid.
string MisplacedClauseHint(const vector<MatcherToken> &statement, idx_t error_index, const CompiledGrammar &grammar,
                           const ParserOptions &options) {
	static constexpr idx_t MAX_TARGETS = 8;
	static constexpr idx_t MAX_SPAN_ENDS = 3;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (error_index >= statement.size() || !IsKeywordToken(statement[error_index], keyword_helper)) {
		return string();
	}
	idx_t group_start, group_end;
	EnclosingGroup(statement, error_index, group_start, group_end);
	auto targets = ClauseBoundaries(statement, group_start, error_index, keyword_helper);
	std::reverse(targets.begin(), targets.end());
	if (targets.size() > MAX_TARGETS) {
		targets.resize(MAX_TARGETS);
	}
	// the misplaced clause runs to the end of the group, or to one of the next keywords
	vector<idx_t> span_ends {group_end};
	auto later = ClauseBoundaries(statement, error_index + 1, group_end, keyword_helper);
	for (idx_t i = 0; i < later.size() && i < MAX_SPAN_ENDS; i++) {
		span_ends.push_back(later[i]);
	}
	idx_t furthest;
	// move the clause earlier
	for (auto span_end : span_ends) {
		for (auto target : targets) {
			auto repaired = MoveSpan(statement, error_index, span_end, target);
			if (!Recognize(repaired, grammar, options, furthest)) {
				continue;
			}
			// the keyword the clause was moved in front of must still be a keyword there, not a name that happens
			// to fit after the moved clause (SELECT count(*) OVER FROM t -> FROM t OVER, with OVER as an alias)
			idx_t moved_target = target + (span_end - error_index);
			repaired[moved_target] =
			    MatcherToken("\"" + statement[target].text + "\"", statement[target].offset, TokenType::IDENTIFIER);
			if (Recognize(repaired, grammar, options, furthest)) {
				continue;
			}
			return ClauseName(statement, error_index) + " must come before " + ClauseName(statement, target);
		}
	}
	// move the clause to the end of the group
	for (idx_t i = 1; i < span_ends.size(); i++) {
		auto repaired = MoveSpan(statement, error_index, span_ends[i], group_end);
		if (Recognize(repaired, grammar, options, furthest)) {
			return ClauseName(statement, error_index) + " must come after " + ClauseName(statement, span_ends[i]);
		}
	}
	return string();
}

//! A word that is two words run together (GROUPBY, LEFTJOIN): split after a leading keyword, when that parses
string SplitWordHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options) {
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index >= statement.size() || !IsWordToken(statement[index]) ||
	    keyword_helper.IsKeyword(statement[index].text)) {
		return string();
	}
	auto &text = statement[index].text;
	for (idx_t split = 2; split + 2 <= text.size(); split++) {
		auto left = text.substr(0, split);
		auto right = text.substr(split);
		// both halves have to be keywords: a keyword followed by a name is more often a misspelled keyword
		// (ORDR is not OR DR)
		if (!keyword_helper.IsKeyword(left) || !IsWordKeyword(left) || !keyword_helper.IsKeyword(right)) {
			continue;
		}
		auto attempt = statement;
		attempt[index] = MatcherToken(left, statement[index].offset, TokenType::KEYWORD);
		attempt.insert(attempt.begin() + NumericCast<int64_t>(index) + 1,
		               MatcherToken(right, statement[index].offset + split,
		                            keyword_helper.IsKeyword(right) ? TokenType::KEYWORD : TokenType::IDENTIFIER));
		idx_t furthest;
		if (Recognize(attempt, grammar, options, furthest)) {
			return "Did you mean \"" + left + " " + right + "\"?";
		}
	}
	return string();
}

//! Two operator tokens that form one operator when written together (> =, < >, : :), when that parses
string MergeOperatorsHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                          const ParserOptions &options) {
	if (index == 0 || index >= statement.size()) {
		return string();
	}
	auto &left = statement[index - 1];
	auto &right = statement[index];
	if (left.type != TokenType::OPERATOR || right.type != TokenType::OPERATOR) {
		return string();
	}
	auto merged = left.text + right.text;
	if (grammar.GetKeywordHelper().LookupKeyword(merged).LiteralId() == 0) {
		// not an operator the grammar spells out
		return string();
	}
	auto attempt = statement;
	attempt[index - 1] = MatcherToken(merged, left.offset, TokenType::OPERATOR);
	attempt.erase(attempt.begin() + NumericCast<int64_t>(index));
	idx_t furthest;
	if (Recognize(attempt, grammar, options, furthest)) {
		return "Did you mean \"" + merged + "\"?";
	}
	return string();
}

//! A keyword where the grammar wants a different keyword (GROUP WITH x, INSERT TO t, JOIN t2 WHERE ...): each
//! expected keyword is put in its place, and a substitution is reported if it is the only one that parses.
//! The words need not look alike - this is one edit at the token level.
string KeywordSubstitutionHint(const vector<MatcherToken> &statement, idx_t error_index, const ExpectedTokens &expected,
                               const CompiledGrammar &grammar, const ParserOptions &options) {
	// with many alternatives (after a complete expression, say) some keyword always fits and it is rarely the one
	// that was meant
	static constexpr idx_t MAX_SUBSTITUTIONS = 8;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (error_index >= statement.size() || !IsKeywordToken(statement[error_index], keyword_helper)) {
		return string();
	}
	vector<string> candidates;
	for (auto &keyword : expected.keywords) {
		if (IsWordKeyword(keyword) && !StringUtil::CIEquals(keyword, statement[error_index].text)) {
			candidates.push_back(keyword);
		}
	}
	if (candidates.empty() || candidates.size() > MAX_SUBSTITUTIONS) {
		return string();
	}
	vector<string> repairs;
	for (auto &candidate : candidates) {
		auto attempt = statement;
		attempt[error_index] = MatcherToken(candidate, statement[error_index].offset, TokenType::KEYWORD);
		idx_t furthest;
		if (Recognize(attempt, grammar, options, furthest)) {
			repairs.push_back(candidate);
			if (repairs.size() > 1) {
				return string();
			}
		}
	}
	if (repairs.size() != 1) {
		return string();
	}
	if (candidates.size() == 1 && !expected.AcceptsIdentifiers() && error_index > 0 &&
	    IsKeywordToken(statement[error_index - 1], keyword_helper)) {
		// the grammar accepts exactly one token here: the most certain case
		return "Did you mean \"" + StringUtil::Upper(statement[error_index - 1].text) + " " + repairs[0] + "\"?";
	}
	return "Did you mean \"" + repairs[0] + "\" instead of \"" + statement[error_index].text + "\"?";
}

//! A hint for the syntax error and the tokens it is about.
struct SyntaxHint {
	SyntaxHint(string text_p, idx_t index_p) : text(std::move(text_p)), index(index_p), last_index(index_p) {
	}

	string text;
	//! The token the error is reported at, and the last token of the reported range
	idx_t index;
	idx_t last_index;
	//! For the keyword quoting hint: the keywords to quote
	vector<idx_t> quoted;
	//! The recovery rule that provided the hint, if one did
	string recovery_rule;
};

SyntaxHint UnexpectedHint(const TokenIterator &tokens, idx_t index) {
	return {"Unexpected \"" + tokens.GetToken(index).text + "\"", index};
}

//! Match `matcher` at `position` of `tokens`; on success `position` is advanced past the match
bool MatchAt(const Matcher &matcher, const TokenIterator &tokens, idx_t &position, MatchContext &match_context) {
	TokenIterator token_iterator(tokens);
	token_iterator.SetPosition(position);
	MatchState state(token_iterator, match_context);
	// most positions are ruled out by the first tokens the matcher accepts
	if (!matcher.first_set.MightMatch(state) || !matcher.MatchParseResult(state).IsSuccess()) {
		return false;
	}
	position = state.token_iterator.Position();
	return true;
}

//! The text of the tokens [first, last) as it was written
string TokenRangeText(const vector<MatcherToken> &statement, idx_t first, idx_t last,
                      optional_ptr<const string> source) {
	if (first >= last) {
		return string();
	}
	auto &first_token = statement[first];
	auto &last_token = statement[last - 1];
	idx_t end = last_token.offset + last_token.length;
	if (source && end <= source->size() && first_token.offset <= end) {
		return source->substr(first_token.offset, end - first_token.offset);
	}
	vector<string> texts;
	for (idx_t i = first; i < last; i++) {
		texts.push_back(statement[i].text);
	}
	return StringUtil::Join(texts, " ");
}

//! A recovery rule that applies to the failure, and what its elements matched
struct RecoveryMatch {
	optional_idx rule;
	idx_t start = 0;
	idx_t span_start = 0;
	idx_t span_end = 0;
	//! Token range per element of the rule
	vector<std::pair<idx_t, idx_t>> elements;
};

//! The recovery rules of the grammar (see ParsedGrammar::AddRecoveryRule). A rule applies if its offending span
//! contains the token the parser failed on. Of the rules that apply, the one that matches the most tokens wins (it
//! knows the most about the mistake), then the one declared first. Regular rules are consulted before the generic
//! repairs, fallback rules (`fallback_rules`) after them.
bool FindRecoveryRule(vector<MatcherToken> statement, idx_t error_index, const CompiledGrammar &grammar,
                      const ParserOptions &options, SyntaxHint &result, idx_t statement_start,
                      optional_ptr<const string> source, bool fallback_rules) {
	auto recovery = grammar.GetRecoveryGrammar();
	if (!recovery) {
		return false;
	}
	// a new root iterator: the literal info cached on the tokens belongs to the grammar the statement was parsed with
	TokenIterator tokens(statement);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_result_allocator;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	ArenaAllocator packrat_allocator(Allocator::DefaultAllocator());
	ParserPackratCache packrat_cache(packrat_allocator);
	idx_t furthest = 0;
	MatchContext match_context(suggestions, parse_result_allocator, process_allocator, furthest,
	                           MatchMode::BUILD_PARSE_RESULT, options.identifier_case_mode, &packrat_cache);
	RecoveryMatch best;
	auto try_rule = [&](idx_t rule_index, idx_t start) {
		auto &rule = recovery->rules[rule_index];
		if (rule.fallback != fallback_rules) {
			return;
		}
		RecoveryMatch match;
		match.start = start;
		idx_t position = start;
		for (idx_t i = 0; i < rule.elements.size(); i++) {
			if (i == rule.span_begin) {
				if (position > error_index) {
					return;
				}
				match.span_start = position;
			}
			idx_t element_start = position;
			if (position >= statement.size() || !MatchAt(rule.elements[i].get(), tokens, position, match_context)) {
				return;
			}
			match.elements.emplace_back(element_start, position);
		}
		match.span_end = position;
		// The span has to contain the token the parser failed on. A rule that is anchored to the start of the
		// statement is exempt: it recognises the statement by how it begins, wherever the parser gave up later.
		if (match.span_end <= error_index && !rule.at_statement_start) {
			return;
		}
		if (best.rule.IsValid()) {
			idx_t length = match.span_end - match.start;
			idx_t best_length = best.span_end - best.start;
			if (length < best_length || (length == best_length && best.rule.GetIndex() < rule_index)) {
				return;
			}
		}
		match.rule = rule_index;
		best = std::move(match);
	};
	for (idx_t start = error_index + 1; start-- > 0;) {
		// the candidates at this token, in declaration order
		vector<idx_t> candidates = recovery->unindexed_rules;
		auto entry = recovery->rules_by_first_literal.find(statement[start].text);
		if (entry != recovery->rules_by_first_literal.end()) {
			candidates.insert(candidates.end(), entry->second.begin(), entry->second.end());
		}
		if (start == 0) {
			candidates.insert(candidates.end(), recovery->statement_start_rules.begin(),
			                  recovery->statement_start_rules.end());
		}
		std::sort(candidates.begin(), candidates.end());
		for (auto rule_index : candidates) {
			try_rule(rule_index, start);
		}
	}
	if (!best.rule.IsValid()) {
		return false;
	}
	auto &rule = recovery->rules[best.rule.GetIndex()];
	// {n} in the message is what the n-th element of the pattern matched
	string message;
	for (idx_t i = 0; i < rule.message.size(); i++) {
		auto close = rule.message[i] == '{' ? rule.message.find('}', i) : string::npos;
		if (close == string::npos) {
			message += rule.message[i];
			continue;
		}
		auto number = rule.message.substr(i + 1, close - i - 1);
		idx_t element = 0;
		bool is_number = !number.empty() && number.size() <= 3;
		for (idx_t k = 0; is_number && k < number.size(); k++) {
			is_number = StringUtil::CharacterIsDigit(number[k]);
			if (is_number) {
				element = element * 10 + NumericCast<idx_t>(number[k] - '0');
			}
		}
		if (!is_number || element == 0 || element > best.elements.size()) {
			message += rule.message[i];
			continue;
		}
		auto &range = best.elements[element - 1];
		message += TokenRangeText(statement, range.first, range.second, source);
		i = close;
	}
	result = SyntaxHint(message, statement_start + best.span_start);
	result.last_index = statement_start + best.span_end - 1;
	result.recovery_rule = rule.name;
	return true;
}

//! The most specific hint for the failure at `error_index`, tried from the most to the least confident kind.
SyntaxHint FindHint(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                    const CompiledGrammar &grammar, const ParserOptions &options, bool allow_quoting = true) {
	// Without the quoting hint only the most certain repairs are tried: the statement has a keyword where a name
	// would fit, so moving or replacing keywords around it is guesswork.
	const bool conservative = !allow_quoting;
	// token-level repairs work on a copy of the statement's tokens, indexed from its start
	auto statement = StatementTokens(tokens, statement_start);
	const idx_t relative_error = error_index - statement_start;
	auto &error_token = tokens.GetToken(error_index);
	const bool at_end = IsEndOfInput(error_token);
	// a word written twice is the one repair that cannot change what the statement means: it comes first
	// (repeated punctuation waits, since two operator tokens can also be one operator written apart)
	if (!at_end) {
		auto repeated = FindRepeatedToken(tokens, statement_start, error_index, grammar, options);
		if (repeated.IsValid() && IsWordToken(tokens.GetToken(repeated.GetIndex()))) {
			return UnexpectedHint(tokens, repeated.GetIndex());
		}
	}
	// a recovery rule of the grammar knows this mistake: its message beats any other repair
	// (without the quoting hint this is the second pass over the statement, and no rule applied in the first)
	SyntaxHint recovery_hint(string(), error_index);
	if (allow_quoting && FindRecoveryRule(statement, relative_error, grammar, options, recovery_hint, statement_start,
	                                      tokens.Source(), false)) {
		return recovery_hint;
	}
	auto expected = ComputeExpectedTokens(tokens, statement_start, error_index, grammar, options);
	vector<idx_t> quoted;
	if (allow_quoting && FindKeywordsToQuote(statement, relative_error, grammar, options, quoted)) {
		auto first = *std::min_element(quoted.begin(), quoted.end());
		SyntaxHint hint(QuoteKeywordsHint(statement, quoted), statement_start + first);
		for (auto index : quoted) {
			hint.quoted.push_back(statement_start + index);
		}
		return hint;
	}
	// lexer-level repairs: two words run together, one operator written as two. They only respell what was
	// written, so they come before corrections that replace a word (ISNOT -> IS NOT, not NOT)
	for (idx_t back = 0; back < 2 && back <= relative_error; back++) {
		auto split = SplitWordHint(statement, relative_error - back, grammar, options);
		if (!split.empty()) {
			return {split, error_index - back};
		}
	}
	for (idx_t ahead = 0; ahead < 2; ahead++) {
		auto merged = MergeOperatorsHint(statement, relative_error + ahead, grammar, options);
		if (!merged.empty()) {
			return {merged, error_index + ahead - 1};
		}
	}

	if (!at_end && IsWordToken(error_token)) {
		auto correction =
		    KeywordCorrectionHint(tokens, statement_start, error_index, error_index, expected, grammar, options);
		if (!correction.empty()) {
			return {correction, error_index};
		}
	}

	// a misspelled keyword or a missing comma often hides one token earlier, in a word taken as an alias
	const bool previous_is_word = error_index > statement_start && IsWordToken(tokens.GetToken(error_index - 1)) &&
	                              !grammar.GetKeywordHelper().IsKeyword(tokens.GetToken(error_index - 1).text);
	ExpectedTokens previous_expected;
	if (previous_is_word) {
		previous_expected = ComputeExpectedTokens(tokens, statement_start, error_index - 1, grammar, options);
		auto correction = KeywordCorrectionHint(tokens, statement_start, error_index - 1, error_index,
		                                        previous_expected, grammar, options);
		if (!correction.empty()) {
			return {correction, error_index - 1};
		}
	}

	if (!at_end) {
		auto repeated = FindRepeatedToken(tokens, statement_start, error_index, grammar, options);
		if (repeated.IsValid()) {
			return UnexpectedHint(tokens, repeated.GetIndex());
		}
	}

	MissingToken missing;
	if (FindMissingToken(tokens, statement_start, error_index, expected, previous_expected, grammar, options, missing)
	        .IsValid()) {
		return {"Missing \"" + missing.text + "\"", missing.index};
	}

	if (!at_end && IsStrayToken(tokens, statement_start, error_index, expected, grammar, options)) {
		return UnexpectedHint(tokens, error_index);
	}

	if (!at_end && !conservative) {
		// a clause in the wrong position
		auto misplaced = MisplacedClauseHint(statement, relative_error, grammar, options);
		if (!misplaced.empty()) {
			return {misplaced, error_index};
		}
		// a different keyword was meant
		auto substitution = KeywordSubstitutionHint(statement, relative_error, expected, grammar, options);
		if (!substitution.empty()) {
			return {substitution, error_index};
		}
	}

	// the general recovery rules, for failures that no repair explains
	if (allow_quoting && FindRecoveryRule(statement, relative_error, grammar, options, recovery_hint, statement_start,
	                                      tokens.Source(), true)) {
		return recovery_hint;
	}

	return {DescribeExpected(expected, grammar.GetKeywordHelper()), error_index};
}

struct SyntaxErrorMessage {
	string message;
	QueryLocation location;
};

SyntaxErrorMessage BuildMessage(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                                const SyntaxHint &hint) {
	bool at_end = IsEndOfInput(tokens.GetToken(error_index));
	idx_t report_index = error_index;
	if (hint.index != error_index) {
		// the hint is about another token, so the error is reported there and not at the end of the input
		report_index = hint.index;
		at_end = false;
	}
	SyntaxErrorMessage result;
	if (at_end) {
		result.message = "syntax error at end of input";
		// the end-of-input sentinel has no text to underline
		if (report_index > statement_start) {
			report_index--;
		}
	} else {
		result.message = "syntax error at or near \"" + tokens.GetToken(report_index).text + "\"";
	}
	if (!hint.text.empty()) {
		result.message += "\n" + hint.text;
	}
	auto &location_token = tokens.GetToken(report_index);
	idx_t length = location_token.length;
	if (hint.last_index > report_index && hint.last_index < tokens.Size()) {
		auto &last_token = tokens.GetToken(hint.last_index);
		length = last_token.offset + last_token.length - location_token.offset;
	}
	result.location = QueryLocation(location_token.offset, length);
	return result;
}

//! The text of the statement with the given tokens written as quoted identifiers
string QuotedStatementText(const TokenIterator &tokens, idx_t statement_start, const vector<idx_t> &quoted) {
	auto source = tokens.Source();
	if (!source) {
		return string();
	}
	idx_t statement_end = statement_start;
	while (statement_end < tokens.Size() && tokens.GetToken(statement_end).type != TokenType::TERMINATOR &&
	       !IsEndOfInput(tokens.GetToken(statement_end))) {
		statement_end++;
	}
	string result;
	idx_t offset = tokens.GetToken(statement_start).offset;
	for (idx_t i = statement_start; i < statement_end; i++) {
		auto &token = tokens.GetToken(i);
		if (std::find(quoted.begin(), quoted.end(), i) == quoted.end()) {
			continue;
		}
		result += source->substr(offset, token.offset - offset);
		result += "\"" + token.text + "\"";
		offset = token.offset + token.length;
	}
	idx_t end_offset = statement_end < tokens.Size() ? tokens.GetToken(statement_end).offset : source->size();
	end_offset = MinValue<idx_t>(end_offset, source->size());
	if (end_offset > offset) {
		result += source->substr(offset, end_offset - offset);
	}
	return result;
}

} // namespace

ParserException PEGSyntaxError::Create(const TokenIterator &tokens, idx_t statement_start, idx_t failure_index,
                                       const CompiledGrammar &grammar, const ParserOptions &options) {
	// hints re-parse the statement several times - skip them for huge statements
	static constexpr idx_t MAX_HINT_TOKENS = 5000;
	D_ASSERT(tokens.Size() > 0);
	idx_t error_index = MinValue<idx_t>(failure_index, tokens.Size() - 1);
	error_index = MaxValue(error_index, statement_start);
	const bool compute_hints = tokens.Size() - statement_start <= MAX_HINT_TOKENS;

	SyntaxHint hint(string(), error_index);
	if (compute_hints) {
		hint = FindHint(tokens, statement_start, error_index, grammar, options);
	}
	auto error = BuildMessage(tokens, statement_start, error_index, hint);
	if (!hint.quoted.empty() && !options.confirm_syntax_repairs) {
		// nobody confirms the repair: quoting is not suggested, since it may not be what the statement means
		hint = FindHint(tokens, statement_start, error_index, grammar, options, false);
		error = BuildMessage(tokens, statement_start, error_index, hint);
	}
	auto extra_info = Exception::InitializeExtraInfo("SYNTAX_ERROR", error.location);
	if (!hint.recovery_rule.empty()) {
		extra_info["recovery_rule"] = hint.recovery_rule;
	}
	if (!hint.quoted.empty()) {
		// Whether quoting is what the statement needs depends on what the names refer to, which only the catalog
		// knows. The repair is attached to the error for the client context to confirm (see ConfirmSyntaxRepair),
		// together with the error to report if it does not hold up.
		auto repaired = QuotedStatementText(tokens, statement_start, hint.quoted);
		if (!repaired.empty()) {
			auto fallback_hint = FindHint(tokens, statement_start, error_index, grammar, options, false);
			auto fallback = BuildMessage(tokens, statement_start, error_index, fallback_hint);
			vector<string> names;
			for (auto index : hint.quoted) {
				names.push_back(tokens.GetToken(index).text);
			}
			extra_info[SyntaxRepair::KIND] = SyntaxRepair::QUOTE_IDENTIFIER;
			extra_info[SyntaxRepair::NAMES] = StringUtil::Join(names, ",");
			extra_info[SyntaxRepair::STATEMENT] = repaired;
			extra_info[SyntaxRepair::FALLBACK_MESSAGE] = fallback.message;
			extra_info[SyntaxRepair::FALLBACK_OFFSET] = to_string(fallback.location.offset);
			extra_info[SyntaxRepair::FALLBACK_LENGTH] = to_string(fallback.location.length);
		}
	}
	return ParserException(extra_info, error.message);
}

} // namespace duckdb
