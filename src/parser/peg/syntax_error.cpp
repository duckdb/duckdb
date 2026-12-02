#include "duckdb/parser/peg/syntax_error.hpp"

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/token_iterator.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/copy_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/common/exception.hpp"
#include "utf8proc.hpp"
#include "utf8proc_wrapper.hpp"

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

//! Expected keywords that `token_text` could be a misspelling of, closest first, with their edit distance.
vector<std::pair<idx_t, string>> SimilarKeywords(const string &token_text, const ExpectedTokens &expected,
                                                 const PEGKeywordHelper &keyword_helper) {
	if (token_text.size() < 2) {
		return {};
	}
	// Short words tolerate a single edit, longer ones two. A five letter word that is two edits away has to start
	// with the same letter: otherwise a name is as close to a keyword as a misspelling of it (sales - FALSE).
	const idx_t max_distance = token_text.size() <= 4 ? 1 : 2;
	vector<std::pair<idx_t, string>> scored;
	for (auto &keyword : expected.keywords) {
		if (!IsWordKeyword(keyword) || keyword.size() < 2 || IsRedundantKeyword(keyword, expected, keyword_helper)) {
			continue;
		}
		auto distance = StringUtil::DamerauLevenshteinDistance(StringUtil::Upper(token_text), keyword);
		if (distance > max_distance && token_text.size() >= 3 && keyword.size() > token_text.size() &&
		    StringUtil::CIEquals(keyword.substr(0, token_text.size()), token_text)) {
			// the start of a keyword: it was cut off (EXIS - EXISTS)
			distance = max_distance;
		}
		if (distance == 2 && token_text.size() <= 5 &&
		    StringUtil::CharacterToUpper(token_text[0]) != StringUtil::CharacterToUpper(keyword[0])) {
			continue;
		}
		if (distance <= max_distance) {
			scored.emplace_back(distance, keyword);
		}
	}
	std::sort(scored.begin(), scored.end());
	return scored;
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
	static constexpr idx_t MAX_CANDIDATES = 4;
	vector<std::pair<idx_t, string>> candidates;
	if (expected.labels.empty()) {
		candidates = SimilarKeywords(tokens.GetToken(index).text, expected, grammar.GetKeywordHelper());
	} else {
		// keywords that start a labelled rule (CASE, CAST, ...) are hidden behind the label - collect them too
		auto expanded = ComputeExpectedTokens(tokens, statement_start, index, grammar, options, true);
		candidates = SimilarKeywords(tokens.GetToken(index).text, expanded, grammar.GetKeywordHelper());
	}
	// Every keyword that is as close as the closest one that fits is a correction: if there are several (DSC is one
	// letter from both ASC and DESC), they mean different things and the choice is left to the user.
	vector<string> corrections;
	idx_t best_distance = 0;
	for (idx_t i = 0; i < MinValue<idx_t>(candidates.size(), MAX_CANDIDATES); i++) {
		if (!corrections.empty() && candidates[i].first > best_distance) {
			break;
		}
		if (SubstitutionAdvances(tokens, statement_start, index, candidates[i].second, error_index, grammar, options)) {
			best_distance = candidates[i].first;
			corrections.push_back(candidates[i].second);
		}
	}
	if (corrections.empty()) {
		return string();
	}
	if (corrections.size() == 1) {
		return "Did you mean \"" + corrections[0] + "\"?";
	}
	if (grammar.GetKeywordHelper().IsKeyword(tokens.GetToken(index).text)) {
		// the word is a keyword itself: it is not misspelled, the mistake is elsewhere
		return string();
	}
	string list;
	for (idx_t i = 0; i < corrections.size(); i++) {
		list += (i == 0 ? "" : i + 1 == corrections.size() ? " and " : ", ") + ("\"" + corrections[i] + "\"");
	}
	return "\"" + tokens.GetToken(index).text + "\" is not a keyword here; " + list + " are spelled alike";
}

string DescribeExpected(const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper);

bool IsOpeningBracket(const MatcherToken &token) {
	return token.type == TokenType::OPERATOR && (token.text == "(" || token.text == "[" || token.text == "{");
}

bool IsClosingBracket(const MatcherToken &token) {
	return token.type == TokenType::OPERATOR && (token.text == ")" || token.text == "]" || token.text == "}");
}

const char *BracketName(const string &bracket) {
	if (bracket == "(" || bracket == ")") {
		return "parenthesis";
	}
	if (bracket == "[" || bracket == "]") {
		return "bracket";
	}
	return "brace";
}

//! " at line 2, column 7" for a token, if the query text is known
string TokenPosition(const TokenIterator &tokens, idx_t index) {
	auto source = tokens.Source();
	auto offset = tokens.GetToken(index).offset;
	if (!source || offset > source->size()) {
		return string();
	}
	idx_t line = 1;
	idx_t line_start = 0;
	for (idx_t i = 0; i < offset; i++) {
		if ((*source)[i] == '\n') {
			line++;
			line_start = i + 1;
		}
	}
	return " at line " + to_string(line) + ", column " + to_string(offset - line_start + 1);
}

//! The innermost bracket that is open at `index`, if any
optional_idx UnclosedBracket(const TokenIterator &tokens, idx_t statement_start, idx_t index) {
	vector<idx_t> openers;
	for (idx_t i = statement_start; i < index; i++) {
		auto &token = tokens.GetToken(i);
		if (IsOpeningBracket(token)) {
			openers.push_back(i);
		} else if (IsClosingBracket(token) && !openers.empty()) {
			openers.pop_back();
		}
	}
	return openers.empty() ? optional_idx() : optional_idx(openers.back());
}

//! "the "(" at line 1, column 8 is not closed", if a bracket is open at `index`
string UnclosedBracketText(const TokenIterator &tokens, idx_t statement_start, idx_t index) {
	auto opener = UnclosedBracket(tokens, statement_start, index);
	if (!opener.IsValid()) {
		return string();
	}
	return "the \"" + tokens.GetToken(opener.GetIndex()).text + "\"" + TokenPosition(tokens, opener.GetIndex()) +
	       " is not closed";
}

//! The hint for a closing bracket that is missing at `error_index`. Where the bracket closes decides what the
//! statement means, and usually more than one position parses - so unless this is the only one, the hint names the
//! bracket that is open instead of a place to close it. At the end of the input the statement is incomplete (see
//! IncompleteStatementHint): closing the bracket there would run whatever part of it was written.
string MissingBracketHint(const TokenIterator &tokens, idx_t statement_start, idx_t error_index, const string &closer,
                          const CompiledGrammar &grammar, const ParserOptions &options) {
	static constexpr idx_t MAX_POSITIONS = 12;
	if (IsEndOfInput(tokens.GetToken(error_index))) {
		return string();
	}
	auto opener = UnclosedBracket(tokens, statement_start, error_index);
	bool only_position = true;
	if (opener.IsValid()) {
		idx_t first = opener.GetIndex() + 2;
		if (error_index > MAX_POSITIONS) {
			first = MaxValue<idx_t>(first, error_index - MAX_POSITIONS);
		}
		for (idx_t position = first; position < error_index && only_position; position++) {
			only_position = !EditRepairs(tokens, statement_start, position, EditKind::INSERT, grammar, options, closer);
		}
	}
	if (only_position) {
		return "Missing \"" + closer + "\"";
	}
	auto unclosed = UnclosedBracketText(tokens, statement_start, error_index);
	unclosed[0] = 'T';
	return unclosed + ": a closing " + BracketName(closer) + " \"" + closer + "\" is missing";
}

//! The hint at the end of the input: the statement is incomplete, here is what could follow and which bracket is
//! still open. Nothing is suggested that would make the part that was written run on its own.
string IncompleteStatementHint(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                               const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper) {
	string result = "The statement is incomplete";
	auto description = DescribeExpected(expected, keyword_helper);
	if (!description.empty()) {
		result += ". " + description;
	}
	auto unclosed = UnclosedBracketText(tokens, statement_start, error_index);
	if (!unclosed.empty()) {
		unclosed[0] = 'T';
		result += ". " + unclosed;
	}
	return result;
}

//! Whether the token before `error_index` was read as an alias: the statement gets as far with AS in front of it
bool PreviousIsAlias(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                     const CompiledGrammar &grammar, const ParserOptions &options) {
	if (error_index <= statement_start + 1) {
		return false;
	}
	auto &previous = tokens.GetToken(error_index - 1);
	if (previous.type == TokenType::OPERATOR || previous.type == TokenType::STRING_LITERAL ||
	    previous.type == TokenType::NUMBER_LITERAL) {
		return false;
	}
	auto attempt = EditedStatement(tokens, statement_start, error_index - 1, EditKind::INSERT, "AS");
	idx_t furthest;
	Recognize(attempt, grammar, options, furthest);
	// one token was inserted, so the failing token is one position further
	return furthest >= error_index - statement_start + 1;
}

//! The hint for a token that is missing at the failure point (or at the returned index), if one can be named with
//! confidence.
std::pair<string, idx_t> MissingTokenHint(const TokenIterator &tokens, idx_t statement_start, idx_t error_index,
                                          const ExpectedTokens &expected, const CompiledGrammar &grammar,
                                          const ParserOptions &options) {
	// each candidate costs one parse of the statement
	static constexpr idx_t MAX_REPAIR_CANDIDATES = 32;
	auto &error_token = tokens.GetToken(error_index);
	// A forgotten comma or closing bracket is by far the most common cause, and the grammar usually also accepts
	// an operator keyword there (AND, OR, LIKE) that is rarely what was meant - so punctuation is tried first.
	// A comma separates two items: it is only missing in front of something that starts one, and not after a word
	// that was read as an alias (SELECT a b c - is b a column or an alias?)
	const bool starts_item = !IsEndOfInput(error_token) && error_token.type != TokenType::TERMINATOR &&
	                         (error_token.type != TokenType::OPERATOR || IsOpeningBracket(error_token));
	// (unless the failing word is followed by "(" or ".": it starts a function call or a qualified name, a new item)
	bool starts_new_item = false;
	if (error_index + 1 < tokens.Size()) {
		auto &next = tokens.GetToken(error_index + 1);
		starts_new_item =
		    IsWordToken(error_token) && next.type == TokenType::OPERATOR && (next.text == "(" || next.text == ".");
	}
	if (starts_item && expected.HasKeyword(",") &&
	    EditRepairs(tokens, statement_start, error_index, EditKind::INSERT, grammar, options, ",") &&
	    (starts_new_item || !PreviousIsAlias(tokens, statement_start, error_index, grammar, options))) {
		return {"Missing \",\"", error_index};
	}
	// A word that was read as an alias and is followed by an operator is not one: it starts the next item
	// (SELECT a count(*), SELECT t.a t.b, SELECT a x::INTEGER), and the comma is missing in front of it
	if (error_index > statement_start + 1 && error_token.type == TokenType::OPERATOR && error_token.text != "," &&
	    !IsClosingBracket(error_token)) {
		auto &previous = tokens.GetToken(error_index - 1);
		if ((IsWordToken(previous) || previous.type == TokenType::IDENTIFIER) &&
		    !grammar.GetKeywordHelper().IsKeyword(previous.text) &&
		    EditRepairs(tokens, statement_start, error_index - 1, EditKind::INSERT, grammar, options, ",")) {
			return {"Missing \",\"", error_index - 1};
		}
	}
	if (expected.AcceptsIdentifiers()) {
		// a missing identifier cannot be guessed, and a keyword that happens to parse (LIMIT ALL) is rarely meant;
		// where an identifier would also fit, a closing bracket is not a safe guess either
		return {string(), error_index};
	}
	for (auto closer : {")", "]", "}"}) {
		if (expected.HasKeyword(closer) &&
		    EditRepairs(tokens, statement_start, error_index, EditKind::INSERT, grammar, options, closer)) {
			return {MissingBracketHint(tokens, statement_start, error_index, closer, grammar, options), error_index};
		}
	}
	vector<string> candidates;
	for (auto &keyword : expected.keywords) {
		if (IsWordKeyword(keyword)) {
			candidates.push_back(keyword);
		}
	}
	if (candidates.empty() || candidates.size() > MAX_REPAIR_CANDIDATES) {
		return {string(), error_index};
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
		return {string(), error_index};
	}
	return {"Missing \"" + repairs[0] + "\"", error_index};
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

//! Whether the token is a value or an operator in an expression: SELECT <token>, SELECT 1 <token> 1,
//! SELECT <token> 1 or SELECT 1 <token> parses. Punctuation and the keywords that structure a statement do not.
bool CarriesMeaning(const MatcherToken &token, const CompiledGrammar &grammar, const ParserOptions &options) {
	if (token.type == TokenType::OPERATOR && (token.text == "," || token.text == "." || IsClosingBracket(token))) {
		return false;
	}
	MatcherToken select("SELECT", token.offset, TokenType::KEYWORD);
	MatcherToken one("1", token.offset, TokenType::NUMBER_LITERAL);
	MatcherToken end("", token.offset, TokenType::END_OF_INPUT);
	vector<vector<MatcherToken>> probes;
	probes.push_back({select, token, end});
	probes.push_back({select, one, token, one, end});
	probes.push_back({select, token, one, end});
	if (token.type == TokenType::OPERATOR) {
		probes.push_back({select, one, token, end});
	}
	for (auto &probe : probes) {
		idx_t furthest;
		if (Recognize(probe, grammar, options, furthest)) {
			return true;
		}
	}
	return false;
}

//! Whether the failing token is stray where only literal tokens fit, and its removal makes the statement parse.
//! Where an identifier or expression fits, the failure usually means something is missing, not that a token is extra.
bool IsStrayToken(const TokenIterator &tokens, idx_t statement_start, idx_t error_index, const ExpectedTokens &expected,
                  const CompiledGrammar &grammar, const ParserOptions &options) {
	// with more alternatives than this, some keyword always fits in place of the token
	static constexpr idx_t MAX_ALTERNATIVES = 32;
	if (expected.AcceptsIdentifiers()) {
		return false;
	}
	auto &token = tokens.GetToken(error_index);
	if (!IsDroppable(token, grammar.GetKeywordHelper())) {
		return false;
	}
	if (!EditRepairs(tokens, statement_start, error_index, EditKind::DELETE, grammar, options)) {
		return false;
	}
	// Removing the token must not be a guess about what the statement means. A token that is a value or an operator
	// on its own (NULL, %, !) is part of an expression that is incomplete: x NULL is more likely x IS NULL than x.
	// A keyword only matters that way inside an expression, where the grammar accepts a comparison (IF NOT EXISTS
	// has a stray NOT).
	const bool in_expression = expected.HasKeyword("=");
	if ((token.type == TokenType::OPERATOR || in_expression) && CarriesMeaning(token, grammar, options)) {
		return false;
	}
	// And if a keyword the grammar expects fits in its place, it may stand for that keyword (UNION BOTH).
	if (IsWordToken(token)) {
		vector<string> alternatives;
		for (auto &keyword : expected.keywords) {
			if (IsWordKeyword(keyword) && !StringUtil::CIEquals(keyword, token.text)) {
				alternatives.push_back(keyword);
			}
		}
		if (alternatives.size() <= MAX_ALTERNATIVES) {
			for (auto &keyword : alternatives) {
				if (EditRepairs(tokens, statement_start, error_index, EditKind::REPLACE, grammar, options, keyword)) {
					return false;
				}
			}
		}
	}
	return true;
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

MatcherToken QuotedIdentifierToken(const MatcherToken &token) {
	return MatcherToken("\"" + token.text + "\"", token.offset, TokenType::IDENTIFIER);
}

//! The statement with the tokens at `quoted` written as quoted identifiers
vector<MatcherToken> QuotedStatement(const vector<MatcherToken> &statement, const vector<idx_t> &quoted) {
	auto result = statement;
	for (auto index : quoted) {
		result[index] = QuotedIdentifierToken(statement[index]);
	}
	return result;
}

//! Whether a quoted keyword occurs elsewhere in the statement where it parses both as the keyword and as a quoted
//! name (SELECT array[1], len(array) FROM t: array[1] is a list, or the first element of the column). Quoting only
//! `quoted` may then leave a statement that runs and means something else, and the parser cannot tell which
//! occurrences are names.
bool HasAmbiguousOccurrences(const vector<MatcherToken> &statement, const vector<idx_t> &quoted,
                             const CompiledGrammar &grammar, const ParserOptions &options) {
	static constexpr idx_t MAX_OCCURRENCES = 16;
	auto &keyword_helper = grammar.GetKeywordHelper();
	auto repaired = QuotedStatement(statement, quoted);
	idx_t attempts = 0;
	for (idx_t i = 0; i < statement.size() && attempts < MAX_OCCURRENCES; i++) {
		if (!IsKeywordToken(statement[i], keyword_helper) ||
		    std::find(quoted.begin(), quoted.end(), i) != quoted.end()) {
			continue;
		}
		bool same_name = false;
		for (auto index : quoted) {
			same_name = same_name || StringUtil::CIEquals(statement[index].text, statement[i].text);
		}
		if (!same_name) {
			continue;
		}
		attempts++;
		auto attempt = repaired;
		attempt[i] = QuotedIdentifierToken(statement[i]);
		idx_t furthest;
		if (Recognize(attempt, grammar, options, furthest)) {
			return true;
		}
	}
	return false;
}

//! Other keywords of the statement that would also parse as quoted names once the statement is repaired. If one of
//! them is a name as well, quoting only `quoted` gives a statement that runs and means something else
//! (WHERE NOT not AND null IS NULL with columns "not" and "null") - only the catalog can tell.
vector<string> OtherQuotableKeywords(const vector<MatcherToken> &statement, const vector<idx_t> &quoted,
                                     const CompiledGrammar &grammar, const ParserOptions &options) {
	static constexpr idx_t MAX_KEYWORDS = 24;
	auto &keyword_helper = grammar.GetKeywordHelper();
	auto column_mask = keyword_helper.GetIdentifierMask(SuggestionState::SUGGEST_COLUMN_NAME);
	auto repaired = QuotedStatement(statement, quoted);
	vector<string> result;
	idx_t attempts = 0;
	for (idx_t i = 0; i < statement.size() && attempts < MAX_KEYWORDS; i++) {
		if (!IsKeywordToken(statement[i], keyword_helper) ||
		    std::find(quoted.begin(), quoted.end(), i) != quoted.end()) {
			continue;
		}
		if (keyword_helper.LookupKeyword(statement[i].text).HasAnyFlags(column_mask)) {
			// a keyword that is a valid column name is read as a name already: quoting it changes nothing
			continue;
		}
		bool known = false;
		for (auto &name : result) {
			known = known || StringUtil::CIEquals(name, statement[i].text);
		}
		for (auto index : quoted) {
			known = known || StringUtil::CIEquals(statement[index].text, statement[i].text);
		}
		if (known) {
			continue;
		}
		// only a keyword that is a value on its own (NULL, TRUE) reads as an operand where a name would
		vector<MatcherToken> probe {MatcherToken("SELECT", statement[i].offset, TokenType::KEYWORD), statement[i],
		                            MatcherToken("", statement[i].offset, TokenType::END_OF_INPUT)};
		idx_t furthest;
		if (!Recognize(probe, grammar, options, furthest)) {
			continue;
		}
		attempts++;
		auto attempt = repaired;
		attempt[i] = QuotedIdentifierToken(statement[i]);
		if (Recognize(attempt, grammar, options, furthest)) {
			result.push_back(statement[i].text);
		}
	}
	return result;
}

string QuoteKeywordsHint(const vector<MatcherToken> &statement, const vector<idx_t> &quoted, bool ambiguous) {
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
	if (ambiguous) {
		// which occurrences are names is not for the parser to say
		return StringUtil::Join(names, ", ") + (names.size() == 1 ? " is a keyword" : " are keywords") +
		       ". Wherever a name is meant, it must be quoted: " + StringUtil::Join(quoted_names, ", ");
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

//! An edit of the statement: the tokens [first, last) are replaced by `text` (first == last inserts in front of the
//! token, an empty text removes). With `append` the text is added behind the token in front of `first` instead, so
//! that a comment between the two tokens stays behind the text; a `first` past the statement adds it behind the last
//! token of the statement. Token indexes are absolute. An edit is placed by the tokens around it, never by the text
//! between them: text that is added cannot end up inside a comment.
struct TokenEdit {
	idx_t first;
	idx_t last;
	string text;
	bool append;
};

string TokenRangeText(const vector<MatcherToken> &statement, idx_t first, idx_t last,
                      optional_ptr<const string> source);

//! The clause keyword(s) at `index`, for display: GROUP BY, ORDER BY, WHERE, ...
string ClauseName(const vector<MatcherToken> &statement, idx_t index) {
	auto result = StringUtil::Upper(statement[index].text);
	if (index + 1 < statement.size() && StringUtil::CIEquals(statement[index + 1].text, "BY")) {
		result += " BY";
	}
	return result;
}

//! Whether another query starts in (from, to) of the statement, outside of brackets: the tokens from a keyword that a
//! statement can start with up to `to` are a query of their own (UNION ALL SELECT ...). The grammar is asked: they are
//! one if `repaired`, the statement with a clause moved, still parses with these tokens in parentheses; `shift` is
//! where a token of that range ended up in `repaired`. A clause that was written behind such a query is not moved to
//! the query in front of it, or the other way around.
bool StartsQueryBetween(const vector<MatcherToken> &statement, idx_t from, idx_t to,
                        const vector<MatcherToken> &repaired, int64_t shift, const CompiledGrammar &grammar,
                        const ParserOptions &options) {
	auto &keyword_helper = grammar.GetKeywordHelper();
	idx_t depth = 0;
	for (idx_t i = from + 1; i < to && i < statement.size(); i++) {
		auto &token = statement[i];
		if (token.type == TokenType::OPERATOR) {
			if (token.text == "(" || token.text == "[" || token.text == "{") {
				depth++;
			} else if ((token.text == ")" || token.text == "]" || token.text == "}") && depth > 0) {
				depth--;
			}
			continue;
		}
		// a query that follows another one follows a keyword (UNION, ALL, EXCEPT, ...)
		if (depth > 0 || !IsWordToken(token) || !IsKeywordToken(statement[i - 1], keyword_helper) ||
		    !grammar.IsStatementStart(token.text)) {
			continue;
		}
		const idx_t open = NumericCast<idx_t>(NumericCast<int64_t>(i) + shift);
		const idx_t close = NumericCast<idx_t>(NumericCast<int64_t>(to) + shift);
		if (open >= close || close > repaired.size()) {
			continue;
		}
		vector<MatcherToken> probe;
		probe.reserve(repaired.size() + 2);
		for (idx_t k = 0; k < repaired.size(); k++) {
			if (k == open) {
				probe.emplace_back("(", repaired[k].offset, TokenType::OPERATOR);
			}
			if (k == close) {
				probe.emplace_back(")", repaired[k].offset, TokenType::OPERATOR);
			}
			probe.push_back(repaired[k]);
		}
		idx_t furthest;
		if (Recognize(probe, grammar, options, furthest)) {
			return true;
		}
	}
	return false;
}

//! A clause that is valid in this statement, just not at this position: the failing keyword and the tokens after it
//! are moved to an earlier clause boundary (or to the end of the statement), and the move is reported when the
//! result parses. Nothing here knows about SQL clauses - the grammar decides what a clause is and which order is
//! valid.
string MisplacedClauseHint(const vector<MatcherToken> &statement, idx_t error_index, const CompiledGrammar &grammar,
                           const ParserOptions &options, optional_ptr<const string> source, vector<TokenEdit> &edits) {
	static constexpr idx_t MAX_TARGETS = 8;
	static constexpr idx_t MAX_SPAN_ENDS = 3;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (error_index >= statement.size() || !IsKeywordToken(statement[error_index], keyword_helper)) {
		return string();
	}
	idx_t group_start, group_end;
	EnclosingGroup(statement, error_index, group_start, group_end);
	// Only a clause can be in the wrong position: the keyword has to start a clause of the statement (or subquery)
	// it is in, which the grammar knows. An operator or a modifier that fits somewhere else (AND, LIKE, AS, DESC)
	// would be moved into a different expression.
	if (group_start >= statement.size() ||
	    !grammar.IsClauseKeyword(statement[error_index].text, statement[group_start].text, group_start > 0)) {
		return string();
	}
	auto targets = ClauseBoundaries(statement, group_start, error_index, keyword_helper);
	std::reverse(targets.begin(), targets.end());
	if (targets.size() > MAX_TARGETS) {
		targets.resize(MAX_TARGETS);
	}
	// the misplaced clause runs to the end of the group, or to one of the next keywords
	vector<idx_t> span_ends {group_end};
	// a clause ends where the next clause starts: a keyword of its expression (the AND of its condition) is no
	// boundary, or only a part of the clause would be moved
	auto later = ClauseBoundaries(statement, error_index + 1, group_end, keyword_helper);
	for (idx_t i = 0; i < later.size() && span_ends.size() <= MAX_SPAN_ENDS; i++) {
		if (grammar.IsClauseKeyword(statement[later[i]].text, statement[group_start].text, group_start > 0) ||
		    !grammar.IsExpressionKeyword(statement[later[i]].text)) {
			span_ends.push_back(later[i]);
		}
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
			// the clause stays in its query: between its new and its old place no other query starts (the next branch
			// of a set operation, the query of an INSERT), or it would be moved into a query it was not written in
			if (StartsQueryBetween(statement, target, error_index, MoveSpan(statement, error_index, span_end, target),
			                       NumericCast<int64_t>(span_end - error_index), grammar, options)) {
				continue;
			}
			edits.push_back({error_index, span_end, string(), false});
			edits.push_back({target, target, TokenRangeText(statement, error_index, span_end, source), false});
			return ClauseName(statement, error_index) + " must come before " + ClauseName(statement, target);
		}
	}
	// move the clause to the end of the group
	for (idx_t i = 1; i < span_ends.size(); i++) {
		auto repaired = MoveSpan(statement, error_index, span_ends[i], group_end);
		if (Recognize(repaired, grammar, options, furthest) &&
		    !StartsQueryBetween(statement, span_ends[i] - 1, group_end, repaired,
		                        -NumericCast<int64_t>(span_ends[i] - error_index), grammar, options)) {
			edits.push_back({error_index, span_ends[i], string(), false});
			edits.push_back(
			    {group_end, group_end, TokenRangeText(statement, error_index, span_ends[i], source), false});
			return ClauseName(statement, error_index) + " must come after " + ClauseName(statement, span_ends[i]);
		}
	}
	return string();
}

//! A word that is two words run together, split after a leading keyword when that parses.
//! With `respelling_only` only splits that are evident from the spelling are made, and they are tried before any
//! correction: two keywords (GROUPBY, LEFTJOIN, ISNOT), a keyword and a number (BETWEEN6), a keyword and a name
//! written in the other case (FROMlineitem). Any other keyword followed by a name is tried after the corrections,
//! since it is more often a misspelled keyword (ORDR is not OR DR). `expected` is what the grammar accepts at the
//! word: a short keyword is then only split off if it is one of few alternatives there, since many names start
//! with the letters of one (order_id is not OR der_id).
string SplitWordHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options, bool respelling_only,
                     optional_ptr<const ExpectedTokens> expected = nullptr) {
	static constexpr idx_t MAX_SPLITS = 4;
	static constexpr idx_t SHORT_KEYWORD = 3;
	static constexpr idx_t MAX_SHORT_KEYWORD_ALTERNATIVES = 8;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index >= statement.size() || !IsWordToken(statement[index]) ||
	    keyword_helper.IsKeyword(statement[index].text)) {
		return string();
	}
	auto &text = statement[index].text;
	idx_t attempts = 0;
	// the longest keyword first: ORDERkey is ORDER key, not OR DERkey
	for (idx_t split = text.size() - 1; split >= 2 && attempts < MAX_SPLITS; split--) {
		auto left = text.substr(0, split);
		auto right = text.substr(split);
		if (!keyword_helper.IsKeyword(left) || !IsWordKeyword(left)) {
			continue;
		}
		auto right_type = TokenType::KEYWORD;
		if (!keyword_helper.IsKeyword(right)) {
			bool is_number = true;
			for (auto c : right) {
				is_number = is_number && StringUtil::CharacterIsDigit(c);
			}
			// the keyword is written in one case and the name starts in the other: FROMlineitem, ANDdt
			bool left_upper = true, left_lower = true;
			for (auto c : left) {
				left_upper = left_upper && (c >= 'A' && c <= 'Z');
				left_lower = left_lower && (c >= 'a' && c <= 'z');
			}
			const bool case_boundary = (left_upper && (right[0] >= 'a' && right[0] <= 'z')) ||
			                           (left_lower && (right[0] >= 'A' && right[0] <= 'Z'));
			if (respelling_only && !is_number && !case_boundary) {
				continue;
			}
			right_type = is_number ? TokenType::NUMBER_LITERAL : TokenType::IDENTIFIER;
			if (!is_number && (StringUtil::CharacterIsDigit(right[0]) || right.size() < 2)) {
				continue;
			}
			if (left.size() <= SHORT_KEYWORD && !is_number && !case_boundary) {
				if (!expected || !expected->HasKeyword(StringUtil::Upper(left))) {
					continue;
				}
				idx_t alternatives = 0;
				for (auto &keyword : expected->keywords) {
					alternatives += IsWordKeyword(keyword) ? 1 : 0;
				}
				if (alternatives > MAX_SHORT_KEYWORD_ALTERNATIVES) {
					continue;
				}
			}
		}
		attempts++;
		auto attempt = statement;
		attempt[index] = MatcherToken(left, statement[index].offset, TokenType::KEYWORD);
		attempt.insert(attempt.begin() + NumericCast<int64_t>(index) + 1,
		               MatcherToken(right, statement[index].offset + split, right_type));
		idx_t furthest;
		if (Recognize(attempt, grammar, options, furthest)) {
			return "Did you mean \"" + left + " " + right + "\"?";
		}
	}
	return string();
}

//! A keyword written as two words (GR OUP BY, SELE CT): the two words at `index` are joined when that gives a
//! keyword and the statement parses with it
string JoinWordsHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options) {
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index + 1 >= statement.size() || !IsWordToken(statement[index]) || !IsWordToken(statement[index + 1])) {
		return string();
	}
	auto &left = statement[index];
	auto &right = statement[index + 1];
	if (left.offset + left.length == right.offset) {
		// not separated by a space
		return string();
	}
	auto joined = left.text + right.text;
	if (!keyword_helper.IsKeyword(joined) || !IsWordKeyword(joined) || joined.size() < 4) {
		return string();
	}
	auto attempt = statement;
	attempt[index] = MatcherToken(joined, left.offset, TokenType::KEYWORD);
	attempt.erase(attempt.begin() + NumericCast<int64_t>(index) + 1);
	idx_t furthest;
	if (!Recognize(attempt, grammar, options, furthest)) {
		return string();
	}
	return "Did you mean \"" + StringUtil::Upper(joined) + "\"?";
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
	if (!Recognize(attempt, grammar, options, furthest)) {
		return string();
	}
	if (left.text == right.text) {
		// the same operator twice (> >): it may also have been typed once too often, which means something else
		auto single = statement;
		single.erase(single.begin() + NumericCast<int64_t>(index));
		if (Recognize(single, grammar, options, furthest)) {
			return "Either \"" + left.text + "\" or \"" + merged + "\" fits here";
		}
	}
	return "Did you mean \"" + merged + "\"?";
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

//! A token that starts with a typographic character: a curly quote, a dash or a mathematical operator that a word
//! processor or a language model wrote in place of the plain character. Letters and digits of any script are names.
string TypographicCharacterHint(const MatcherToken &token) {
	if (token.type == TokenType::OPERATOR && token.text == "\\") {
		// not typographic, but just as foreign to SQL: what a program leaves when it escapes a string twice
		return "A backslash is not SQL: remove it. Quotes and line breaks are not escaped with a backslash (a single "
		       "quote inside a string is written twice: ''), and client commands such as \\d or \\g are not SQL "
		       "either";
	}
	if (token.text.empty() || token.type == TokenType::STRING_LITERAL || token.type == TokenType::COMMENT ||
	    token.text[0] == '"' || token.text[0] == '`') {
		return string();
	}
	// an invisible character inside a word: a line separator, a zero-width space, a byte order mark
	for (idx_t position = 0; position < token.text.size();) {
		if (static_cast<unsigned char>(token.text[position]) < 0x80) {
			position++;
			continue;
		}
		int length = 0;
		auto character = Utf8Proc::UTF8ToCodepoint(token.text.c_str() + position, length, token.text.size() - position);
		if (character < 0 || length <= 0) {
			break;
		}
		const char *kind = nullptr;
		switch (utf8proc_category(character)) {
		case UTF8PROC_CATEGORY_ZL:
			kind = "a line separator";
			break;
		case UTF8PROC_CATEGORY_ZP:
			kind = "a paragraph separator";
			break;
		case UTF8PROC_CATEGORY_CF:
			kind = "a formatting character such as a zero-width space or a byte order mark";
			break;
		case UTF8PROC_CATEGORY_ZS:
			kind = "a space that is not the ASCII space";
			break;
		default:
			break;
		}
		if (kind) {
			return "There is an invisible character here (U+" +
			       StringUtil::Upper(StringUtil::Format("%04x", character)) + ", " + kind +
			       "): replace it with a plain space or line break";
		}
		position += NumericCast<idx_t>(length);
	}
	if (static_cast<unsigned char>(token.text[0]) < 0x80) {
		return string();
	}
	int size = 0;
	auto codepoint = Utf8Proc::UTF8ToCodepoint(token.text.c_str(), size, token.text.size());
	if (codepoint < 0 || size <= 0) {
		return string();
	}
	string plain;
	switch (utf8proc_category(codepoint)) {
	case UTF8PROC_CATEGORY_PI:
	case UTF8PROC_CATEGORY_PF:
		plain = "a typographic (curly) quote: write a straight single quote (') around strings and a straight double "
		        "quote (\") around names";
		break;
	case UTF8PROC_CATEGORY_PD:
		plain = "a typographic dash: write the ASCII minus sign (-)";
		break;
	case UTF8PROC_CATEGORY_SM:
		plain = "a mathematical symbol outside ASCII: write the operator in ASCII (- for minus, <> for not equal, "
		        "<= and >=, * and /)";
		break;
	case UTF8PROC_CATEGORY_PS:
	case UTF8PROC_CATEGORY_PE:
	case UTF8PROC_CATEGORY_PO:
		plain = "punctuation outside ASCII: write the plain ASCII character";
		break;
	default:
		return string();
	}
	return "\"" + token.text.substr(0, NumericCast<idx_t>(size)) + "\" is " + plain;
}

//! A word that the grammar does not know and that is not quoted: neither a keyword nor a word that some rule matches
//! literally (MEASURES and PATTERN in MATCH_RECOGNIZE)
bool IsPlainWord(const MatcherToken &token, const PEGKeywordHelper &keyword_helper) {
	return IsWordToken(token) && !keyword_helper.IsKeyword(token.text) && !keyword_helper.IsGrammarWord(token.text);
}

//! The statement does not begin with anything a statement can begin with, and fails right there. If exactly one
//! of the keywords that start a statement makes it parse, that keyword is missing (a AS (...) SELECT ... lacks WITH).
//! Otherwise it is text or a label in front of the query ("Sure! Here is the query: SELECT ...", "Action: SELECT").
string NotAStatementHint(const vector<MatcherToken> &statement, idx_t error_index, const CompiledGrammar &grammar,
                         const ParserOptions &options, const ExpectedTokens &statement_starts) {
	static constexpr idx_t MAX_FAILURE_DISTANCE = 3;
	static constexpr idx_t MAX_KEYWORDS = 64;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (statement.empty() || error_index > MAX_FAILURE_DISTANCE || !IsWordToken(statement[0]) ||
	    grammar.IsStatementStart(statement[0].text)) {
		return string();
	}
	// a word that can be a name: reserved keywords have their own messages (a statement cannot start with WHERE)
	auto name_mask = keyword_helper.GetIdentifierMask(SuggestionState::SUGGEST_VARIABLE);
	if (keyword_helper.IsKeyword(statement[0].text) &&
	    !keyword_helper.LookupKeyword(statement[0].text).HasAnyFlags(name_mask)) {
		return string();
	}
	vector<string> repairs;
	idx_t attempts = 0;
	for (auto &keyword : statement_starts.keywords) {
		if (!IsWordKeyword(keyword) || attempts++ >= MAX_KEYWORDS || repairs.size() > 1) {
			continue;
		}
		auto attempt = statement;
		attempt.insert(attempt.begin(), MatcherToken(keyword, statement[0].offset, TokenType::KEYWORD));
		idx_t furthest;
		if (Recognize(attempt, grammar, options, furthest)) {
			repairs.push_back(keyword);
		}
	}
	if (repairs.size() == 1) {
		return "Missing \"" + repairs[0] + "\"";
	}
	return "\"" + statement[0].text +
	       "\" does not start a SQL statement. If this is prose or a label in front of the query, remove it: only "
	       "SQL can be run";
}

//! Three or more plain words in a row around the failure: SQL has no such sequence (a name is followed by at most
//! an alias), so this is prose around the query or a list without its commas. Returns the range of the words.
bool FindWordRun(const vector<MatcherToken> &statement, idx_t error_index, const PEGKeywordHelper &keyword_helper,
                 idx_t &run_start, idx_t &run_end) {
	static constexpr idx_t MIN_WORDS = 3;
	static constexpr idx_t MAX_SHOWN_WORDS = 6;
	// the run the failing token is part of, or the one that starts right after it
	idx_t anchor = error_index;
	if (anchor < statement.size() && !IsPlainWord(statement[anchor], keyword_helper)) {
		anchor++;
	}
	if (anchor >= statement.size() || !IsPlainWord(statement[anchor], keyword_helper)) {
		return false;
	}
	run_start = anchor;
	while (run_start > 0 && IsPlainWord(statement[run_start - 1], keyword_helper)) {
		run_start--;
	}
	run_end = anchor;
	while (run_end < statement.size() && IsPlainWord(statement[run_end], keyword_helper)) {
		run_end++;
	}
	if (run_end - run_start < MIN_WORDS) {
		return false;
	}
	run_end = MinValue<idx_t>(run_end, run_start + MAX_SHOWN_WORDS);
	return true;
}

//! The text between the first pair of double quotes: what a Did you mean "X"? or Missing "X" hint names
string NamedText(const string &hint) {
	auto open = hint.find('"');
	auto close = open == string::npos ? string::npos : hint.find('"', open + 1);
	return close == string::npos ? string() : hint.substr(open + 1, close - open - 1);
}

//! A clause that a repair adds at the end of the query it is about (LIMIT in place of TOP)
struct QueryClause {
	bool present = false;
	//! The first token of the query (absolute index)
	idx_t query_start = 0;
	string text;
};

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
	//! The repairs the hint proposes: alternatives, each a list of edits. A hint without repairs describes the error.
	//! What a hint says to write is only shown after the repaired statement parsed (see VerifyHint).
	vector<vector<TokenEdit>> repairs;
	//! For a recovery rule: how each repair is worded (write X, remove Y); the text is then only the prose
	vector<string> repair_phrases;
	//! The text to show if no repair parses, for a hint that reads as a repair (empty: no hint)
	string description;
	//! The repaired statements that parsed, in the order of the repairs
	vector<string> suggested_statements;
	//! Per repair: the clause it adds at the end of a query, if it adds one. Where that is, is settled when the repair
	//! is verified (see PlaceQueryClause); the edits of the repair are then those of its span only.
	vector<QueryClause> query_clauses;
	//! Why repairs were not shown, if they were not
	string suppressed;
	//! The keyword at which the one repair of the hint adds, replaces or removes a token: the repair is only shown if
	//! the statement has no other reading there (see ResolveKeywordChoice)
	optional_idx keyword_choice;

	SyntaxHint &Replace(idx_t first, idx_t last, string replacement) {
		repairs.push_back({TokenEdit {first, last, std::move(replacement), false}});
		return *this;
	}
};

//! The hint for a token whose removal repairs the statement
SyntaxHint UnexpectedHint(const TokenIterator &tokens, idx_t statement_start, idx_t index) {
	auto &token = tokens.GetToken(index);
	if (IsClosingBracket(token) && !UnclosedBracket(tokens, statement_start, index).IsValid()) {
		// removing it is one repair; the bracket it was meant to close may be what is missing
		string opener = token.text == ")" ? "(" : token.text == "]" ? "[" : "{";
		return {"This closing " + string(BracketName(token.text)) + " \"" + token.text + "\" has no opening \"" +
		            opener + "\" before it",
		        index};
	}
	SyntaxHint hint("Unexpected \"" + token.text + "\"", index);
	hint.Replace(index, index + 1, string());
	return hint;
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

//! Where the tokens of a statement occur last: per literal of a grammar and per token class. Answers "what is the last
//! position a matcher can start at" from its FIRST set, without running the matcher.
struct LastTokenPositions {
	static constexpr int32_t NOWHERE = -1;
	static constexpr idx_t CLASS_COUNT = 8;

	LastTokenPositions() {
		for (idx_t i = 0; i < CLASS_COUNT; i++) {
			classes[i] = NOWHERE;
		}
	}

	void Record(uint8_t token_class, idx_t literal_id, int32_t position) {
		for (uint32_t bits = token_class; bits; bits &= bits - 1) {
			classes[CountZeros<uint32_t>::Trailing(bits)] = position;
		}
		if (!literal_id) {
			return;
		}
		if (literal_id >= literals.size()) {
			literals.resize(literal_id + 1, NOWHERE);
		}
		literals[literal_id] = position;
	}

	int32_t Literal(idx_t literal_id) const {
		return literal_id < literals.size() ? literals[literal_id] : NOWHERE;
	}

	//! The last position of a token an element can start with
	int32_t Last(const RecoveryElementStart &first_set) const {
		int32_t last = NOWHERE;
		for (uint32_t bits = first_set.class_mask; bits; bits &= bits - 1) {
			last = MaxValue(last, classes[CountZeros<uint32_t>::Trailing(bits)]);
		}
		// (literals that do not occur in the statement have no entry)
		auto words = MinValue<idx_t>(first_set.literals.size(), (literals.size() + 63) / 64);
		for (idx_t word = 0; word < words; word++) {
			for (auto bits = first_set.literals[word]; bits; bits &= bits - 1) {
				last = MaxValue(last, Literal(word * 64 + CountZeros<uint64_t>::Trailing(bits)));
			}
		}
		return last;
	}

	int32_t classes[CLASS_COUNT];
	vector<int32_t> literals;
};

//! The search for the recovery rule of the grammar that applies to a failure (see ParsedGrammar::AddRecoveryRule).
//! A rule applies if its offending span contains the token the parser failed on. Of the rules that apply, the one
//! that matches the most tokens wins (it knows the most about the mistake), then the one declared first. Regular
//! rules are consulted before the generic repairs, fallback rules after them; each kind is only searched when the
//! hint cascade gets to it.
//!
//! Matching a rule can cost as much as parsing the statement (a rule can start with Statement), and a failing
//! statement must not pay for rules that have nothing to do with it. So no matcher runs, and none is built, before
//! the tokens of the statement have ruled out what they can:
//! * A rule is only considered if the statement has a literal its pattern cannot match without (rules are filed
//!   under one such literal, see RecoveryGrammar::rules_by_required_literal), and it is dropped unless every literal
//!   it requires occurs. Only then are its matchers built, once per grammar.
//! * The rule gets the last token it can start at, from where the tokens it needs occur: the literals the pattern
//!   requires, and for each element of the pattern a token that element can start with (its FIRST set), behind the
//!   elements in front of it.
//! * It is then tried at the tokens its pattern can start with, up to that last token.
//! Most failures run no matcher at all, and the copy of the statement that matching needs is only made for one that
//! does. These are necessary conditions for a match, so they never change which rule is found.
class RecoveryRuleSearch {
public:
	RecoveryRuleSearch(const vector<MatcherToken> &statement_p, idx_t error_index_p, const CompiledGrammar &grammar_p,
	                   const ParserOptions &options_p, idx_t statement_start_p, optional_ptr<const string> source_p)
	    : statement(statement_p), error_index(error_index_p), grammar(grammar_p), options(options_p),
	      statement_start(statement_start_p), source(source_p) {
	}

	//! The best regular or fallback rule that applies, as a hint. Returns false if none does.
	bool Find(bool fallback, SyntaxHint &result) {
		if (!Initialize()) {
			return false;
		}
		// In which order rules and tokens are tried does not matter: of two matches the longer one wins, then the
		// rule declared first, then the one that starts first, and no two matches tie in all three.
		RecoveryMatch best;
		for (auto rule_index : considered) {
			auto &rule = recovery->rules[rule_index];
			if (rule.fallback != fallback) {
				continue;
			}
			auto last_start = LastStart(rule);
			if (last_start < 0) {
				continue;
			}
			// the statement has the literals the rule needs: its matchers are built, if they are not yet
			auto rule_matchers = recovery->GetMatchers(rule_index);
			if (!rule_matchers) {
				continue;
			}
			last_start = LastStart(rule, *rule_matchers, last_start);
			if (last_start < 0) {
				continue;
			}
			if (rule.at_statement_start) {
				TryRule(rule_index, *rule_matchers, 0, best);
			} else if (rule.first_literals.empty()) {
				// a pattern that starts with a rule reference is tried at every token that rule can start with
				for (auto start = last_start; start >= 0; start--) {
					TryRule(rule_index, *rule_matchers, NumericCast<idx_t>(start), best);
				}
			} else {
				// the tokens that are a literal the pattern starts with
				for (auto literal_id : rule.first_literals) {
					for (auto start = up_to_error.Literal(literal_id); start >= 0;
					     start = previous_occurrence[NumericCast<idx_t>(start)]) {
						if (start <= last_start) {
							TryRule(rule_index, *rule_matchers, NumericCast<idx_t>(start), best);
						}
					}
				}
			}
		}
		return BuildHint(best, result);
	}

private:
	//! What matching needs: a copy of the tokens (a matcher can change the type of a token it matches), and the arenas
	//! and the packrat cache that all rules share
	struct Matching {
		Matching(const vector<MatcherToken> &statement, IdentifierCaseMode identifier_case_mode)
		    : tokens(statement), iterator(tokens), process_allocator(Allocator::DefaultAllocator()),
		      packrat_allocator(Allocator::DefaultAllocator()), packrat_cache(packrat_allocator),
		      context(suggestions, parse_result_allocator, process_allocator, furthest, MatchMode::BUILD_PARSE_RESULT,
		              identifier_case_mode, &packrat_cache) {
		}

		vector<MatcherToken> tokens;
		TokenIterator iterator;
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator parse_result_allocator;
		ArenaAllocator process_allocator;
		ArenaAllocator packrat_allocator;
		ParserPackratCache packrat_cache;
		idx_t furthest = 0;
		MatchContext context;
	};

	bool Initialize() {
		if (initialized) {
			return recovery != nullptr;
		}
		initialized = true;
		recovery = grammar.GetRecoveryGrammar();
		if (!recovery) {
			return false;
		}
		// One pass over the tokens: which literal of the grammar or of the recovery rules each is, where each
		// literal and token class occurs last (in the statement, and up to the token the parser failed on), and
		// which rules have a literal they need
		auto &rules_by_literal = recovery->rules_by_required_literal;
		anywhere.literals.assign(recovery->LiteralCount(), LastTokenPositions::NOWHERE);
		up_to_error.literals.assign(recovery->LiteralCount(), LastTokenPositions::NOWHERE);
		literal_ids.reserve(statement.size());
		previous_occurrence.reserve(statement.size());
		for (idx_t i = 0; i < statement.size(); i++) {
			auto literal_id = recovery->LiteralId(statement[i].text);
			auto position = NumericCast<int32_t>(i);
			literal_ids.push_back(literal_id);
			auto previous = anywhere.Literal(literal_id);
			previous_occurrence.push_back(previous);
			if (literal_id && previous < 0 && literal_id < rules_by_literal.size()) {
				// the first occurrence of the literal
				considered.insert(considered.end(), rules_by_literal[literal_id].begin(),
				                  rules_by_literal[literal_id].end());
			}
			auto token_class = TokenClass(statement[i]);
			anywhere.Record(token_class, literal_id, position);
			if (i <= error_index) {
				up_to_error.Record(token_class, literal_id, position);
			}
		}
		considered.insert(considered.end(), recovery->rules_without_required_literal.begin(),
		                  recovery->rules_without_required_literal.end());
		// (a rule is filed under each literal of a group)
		std::sort(considered.begin(), considered.end());
		considered.erase(std::unique(considered.begin(), considered.end()), considered.end());
		return true;
	}

	//! The last token the rule can start at (negative: nowhere in this statement), going by the literals its pattern
	//! cannot match without. A necessary condition only.
	int32_t LastStart(const RecoveryRule &rule) const {
		// a rule starts at or before the failing token
		auto last_start = NumericCast<int32_t>(error_index);
		// every literal the pattern cannot match without occurs at or behind the start
		for (auto &group : rule.required_literals) {
			int32_t last = LastTokenPositions::NOWHERE;
			for (auto literal_id : group) {
				last = MaxValue(last, anywhere.Literal(literal_id));
			}
			if (last < 0) {
				return LastTokenPositions::NOWHERE;
			}
			last_start = MinValue(last_start, last);
		}
		if (rule.first_literals.empty()) {
			return last_start;
		}
		// and it starts with one of the literals its pattern starts with
		int32_t last = LastTokenPositions::NOWHERE;
		for (auto literal_id : rule.first_literals) {
			last = MaxValue(last, up_to_error.Literal(literal_id));
		}
		return MinValue(last_start, last);
	}

	//! The same, going by the tokens that the elements of the pattern can start with as well
	int32_t LastStart(const RecoveryRule &rule, const RecoveryRuleMatchers &rule_matchers, int32_t last_start) const {
		// Every element starts with a token of its FIRST set, behind the elements in front of it - which take at
		// least one token each, unless they can match nothing. The offending span starts at or before the failing
		// token.
		int32_t tokens_before = 0;
		for (idx_t i = 0; i < rule_matchers.element_starts.size(); i++) {
			auto &first_set = rule_matchers.element_starts[i];
			const bool has_first_tokens = first_set.known;
			const bool up_to_failure = i == 0 || i == rule.span_begin;
			int32_t last;
			if (has_first_tokens) {
				last = (up_to_failure ? up_to_error : anywhere).Last(first_set);
			} else {
				last = NumericCast<int32_t>(up_to_failure ? error_index : statement.size() - 1);
			}
			last_start = MinValue(last_start, last - tokens_before);
			if (last_start < 0) {
				return LastTokenPositions::NOWHERE;
			}
			if (has_first_tokens) {
				tokens_before++;
			}
		}
		return last_start;
	}

	//! The classes of a token: those the matchers know, and the end of the input
	static uint8_t TokenClass(const MatcherToken &token) {
		return token.type == TokenType::END_OF_INPUT ? RecoveryElementStart::END_OF_INPUT : token.token_class;
	}

	//! Whether the element can start with the token at `position`
	bool CanStartWith(const RecoveryElementStart &first_set, idx_t position) const {
		if (!first_set.known || (TokenClass(statement[position]) & first_set.class_mask)) {
			return true;
		}
		idx_t literal_id = literal_ids[position];
		auto word = literal_id / 64;
		return literal_id && word < first_set.literals.size() && ((first_set.literals[word] >> (literal_id % 64)) & 1);
	}

	Matching &GetMatching() {
		if (!matching) {
			matching = make_uniq<Matching>(statement, options.identifier_case_mode);
		}
		return *matching;
	}

	void TryRule(idx_t rule_index, const RecoveryRuleMatchers &rule_matchers, idx_t start, RecoveryMatch &best) {
		auto &rule = recovery->rules[rule_index];
		if (!CanStartWith(rule_matchers.element_starts[0], start)) {
			return;
		}
		// an element that is one token is followed by the next element right behind it
		if (rule.starts_with_token && rule_matchers.element_starts.size() > 1 && start + 1 < statement.size() &&
		    !CanStartWith(rule_matchers.element_starts[1], start + 1)) {
			return;
		}
		auto &match_state = GetMatching();
		RecoveryMatch match;
		match.start = start;
		idx_t position = start;
		for (idx_t i = 0; i < rule_matchers.elements.size(); i++) {
			if (i == rule.span_begin) {
				if (position > error_index) {
					return;
				}
				match.span_start = position;
			}
			idx_t element_start = position;
			if (position >= statement.size() ||
			    !MatchAt(rule_matchers.elements[i].get(), match_state.iterator, position, match_state.context)) {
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
			// the longest match wins, then the rule declared first, then the match that starts first
			idx_t length = match.span_end - match.start;
			idx_t best_length = best.span_end - best.start;
			if (length != best_length) {
				if (length < best_length) {
					return;
				}
			} else if (best.rule.GetIndex() != rule_index) {
				if (best.rule.GetIndex() < rule_index) {
					return;
				}
			} else if (best.start < match.start) {
				return;
			}
		}
		match.rule = rule_index;
		best = std::move(match);
	}

	//! {n} in a text of the rule is what the n-th element of the pattern matched
	string Expand(const string &text, const RecoveryMatch &best) const {
		string expanded;
		for (idx_t i = 0; i < text.size(); i++) {
			auto close = text[i] == '{' ? text.find('}', i) : string::npos;
			if (close == string::npos) {
				expanded += text[i];
				continue;
			}
			auto number = text.substr(i + 1, close - i - 1);
			idx_t element = 0;
			bool is_number = !number.empty() && number.size() <= 3;
			for (idx_t k = 0; is_number && k < number.size(); k++) {
				is_number = StringUtil::CharacterIsDigit(number[k]);
				if (is_number) {
					element = element * 10 + NumericCast<idx_t>(number[k] - '0');
				}
			}
			if (!is_number || element == 0 || element > best.elements.size()) {
				expanded += text[i];
				continue;
			}
			auto &range = best.elements[element - 1];
			// an element that matched the end of the statement did not match text to write: the semicolon stays
			// where it is
			idx_t last = range.second;
			while (last > range.first && last <= statement.size() &&
			       statement[last - 1].type == TokenType::TERMINATOR) {
				last--;
			}
			expanded += TokenRangeText(statement, range.first, last, source);
			i = close;
		}
		return expanded;
	}

	bool BuildHint(const RecoveryMatch &best, SyntaxHint &result) const {
		if (!best.rule.IsValid()) {
			return false;
		}
		auto &rule = recovery->rules[best.rule.GetIndex()];
		result = SyntaxHint(Expand(rule.message, best), statement_start + best.span_start);
		result.last_index = statement_start + best.span_end - 1;
		// What the rule proposes to write is not part of its message: the replacements become edits of the statement,
		// and each is only shown once the statement it gives has parsed.
		for (auto &replacement : rule.replacements) {
			idx_t first = replacement.whole_match ? best.start : best.span_start;
			auto text = Expand(replacement.text, best);
			// an element that matched nothing leaves a space behind
			StringUtil::Trim(text);
			vector<TokenEdit> edits;
			edits.push_back({statement_start + first, statement_start + best.span_end, text, false});
			string phrase;
			if (!text.empty()) {
				phrase = "write " + text;
			}
			if (text.empty()) {
				phrase = "remove " + TokenRangeText(statement, first, best.span_end, source);
			}
			QueryClause clause;
			if (replacement.has_append) {
				// the clause belongs at the end of the query that the match starts: the gate finds out where that is
				clause.present = true;
				clause.query_start = statement_start + best.start;
				clause.text = Expand(replacement.append, best);
			}
			result.query_clauses.push_back(std::move(clause));
			result.repairs.push_back(std::move(edits));
			result.repair_phrases.push_back(std::move(phrase));
		}
		result.recovery_rule = rule.name;
		return true;
	}

private:
	const vector<MatcherToken> &statement;
	const idx_t error_index;
	const CompiledGrammar &grammar;
	const ParserOptions &options;
	const idx_t statement_start;
	optional_ptr<const string> source;

	bool initialized = false;
	optional_ptr<const RecoveryGrammar> recovery;
	//! Per token: which literal of the grammar or of the recovery rules it is (see RecoveryGrammar::LiteralId)
	vector<uint16_t> literal_ids;
	//! Per token: the token before it that is the same literal
	vector<int32_t> previous_occurrence;
	LastTokenPositions anywhere;
	LastTokenPositions up_to_error;
	//! The rules that have a literal they need in the statement (and those that need none)
	vector<idx_t> considered;
	unique_ptr<Matching> matching;
};

//! A keyword correction. A misspelled word is corrected if the parser gets past it, so the statement may have
//! further errors: the correction is only worded as a repair (Did you mean "X"?) if the corrected statement parses,
//! and as a description of this error otherwise.
SyntaxHint CorrectionHint(const string &correction, idx_t index, const TokenIterator &tokens) {
	SyntaxHint hint(correction, index);
	if (StringUtil::StartsWith(correction, "Did you mean")) {
		auto keyword = NamedText(correction);
		hint.Replace(index, index + 1, keyword);
		hint.description =
		    "\"" + tokens.GetToken(index).text + "\" is not a keyword here, expected \"" + keyword + "\"";
	}
	return hint;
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
			return UnexpectedHint(tokens, statement_start, repeated.GetIndex());
		}
	}
	// a recovery rule of the grammar knows this mistake: its message beats any other repair
	// (without the quoting hint this is the second pass over the statement, and no rule applied in the first)
	RecoveryRuleSearch recovery_rules(statement, relative_error, grammar, options, statement_start, tokens.Source());
	SyntaxHint recovery_hint(string(), error_index);
	if (allow_quoting && recovery_rules.Find(false, recovery_hint)) {
		return recovery_hint;
	}
	// a character that only looks like the one SQL uses
	for (idx_t back = 0; back < 2 && back <= relative_error && !at_end; back++) {
		auto typographic = TypographicCharacterHint(tokens.GetToken(error_index - back));
		if (!typographic.empty()) {
			return {typographic, error_index - back};
		}
	}
	auto expected = ComputeExpectedTokens(tokens, statement_start, error_index, grammar, options);
	vector<idx_t> quoted;
	if (allow_quoting && FindKeywordsToQuote(statement, relative_error, grammar, options, quoted)) {
		auto first = *std::min_element(quoted.begin(), quoted.end());
		bool ambiguous = HasAmbiguousOccurrences(statement, quoted, grammar, options);
		SyntaxHint hint(QuoteKeywordsHint(statement, quoted, ambiguous), statement_start + first);
		vector<TokenEdit> edits;
		for (auto index : quoted) {
			hint.quoted.push_back(statement_start + index);
			edits.push_back(
			    {statement_start + index, statement_start + index + 1, "\"" + statement[index].text + "\"", false});
		}
		if (!ambiguous) {
			hint.repairs.push_back(std::move(edits));
		}
		return hint;
	}
	// lexer-level repairs: two words run together, one operator written as two. They only respell what was
	// written, so they come before corrections that replace a word (ISNOT -> IS NOT, not NOT)
	for (idx_t back = 0; back < 2 && back <= relative_error; back++) {
		auto split = SplitWordHint(statement, relative_error - back, grammar, options, true);
		if (!split.empty()) {
			return SyntaxHint(split, error_index - back)
			    .Replace(error_index - back, error_index - back + 1, NamedText(split));
		}
	}
	for (idx_t back = 0; back < 3 && back <= relative_error; back++) {
		auto joined = JoinWordsHint(statement, relative_error - back, grammar, options);
		if (!joined.empty()) {
			SyntaxHint hint(joined, error_index - back);
			hint.last_index = error_index - back + 1;
			hint.Replace(error_index - back, error_index - back + 2, NamedText(joined));
			return hint;
		}
	}
	for (idx_t ahead = 0; ahead < 2; ahead++) {
		auto merged = MergeOperatorsHint(statement, relative_error + ahead, grammar, options);
		if (!merged.empty()) {
			SyntaxHint hint(merged, error_index + ahead - 1);
			if (StringUtil::StartsWith(merged, "Did you mean")) {
				hint.Replace(error_index + ahead - 1, error_index + ahead + 1, NamedText(merged));
			}
			return hint;
		}
	}

	if (!at_end && IsWordToken(error_token)) {
		auto correction =
		    KeywordCorrectionHint(tokens, statement_start, error_index, error_index, expected, grammar, options);
		if (!correction.empty()) {
			return CorrectionHint(correction, error_index, tokens);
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
			return CorrectionHint(correction, error_index - 1, tokens);
		}
	}

	// a keyword run together with the name or number after it
	if (!at_end) {
		auto split = SplitWordHint(statement, relative_error, grammar, options, false, &expected);
		if (!split.empty()) {
			return SyntaxHint(split, error_index).Replace(error_index, error_index + 1, NamedText(split));
		}
		if (previous_is_word) {
			split = SplitWordHint(statement, relative_error - 1, grammar, options, false, &previous_expected);
			if (!split.empty()) {
				return SyntaxHint(split, error_index - 1).Replace(error_index - 1, error_index, NamedText(split));
			}
		}
	}

	if (!at_end) {
		auto repeated = FindRepeatedToken(tokens, statement_start, error_index, grammar, options);
		if (repeated.IsValid()) {
			return UnexpectedHint(tokens, statement_start, repeated.GetIndex());
		}
	}

	auto missing = MissingTokenHint(tokens, statement_start, error_index, expected, grammar, options);
	if (!missing.first.empty()) {
		SyntaxHint hint(missing.first, missing.second);
		if (StringUtil::StartsWith(missing.first, "Missing \"")) {
			hint.Replace(missing.second, missing.second, NamedText(missing.first));
			hint.keyword_choice = missing.second;
		}
		return hint;
	}

	if (!at_end && IsStrayToken(tokens, statement_start, error_index, expected, grammar, options)) {
		auto hint = UnexpectedHint(tokens, statement_start, error_index);
		hint.keyword_choice = error_index;
		return hint;
	}

	if (!at_end && !conservative) {
		// a clause in the wrong position
		vector<TokenEdit> move;
		auto misplaced = MisplacedClauseHint(statement, relative_error, grammar, options, tokens.Source(), move);
		if (!misplaced.empty()) {
			SyntaxHint hint(misplaced, error_index);
			for (auto &edit : move) {
				edit.first += statement_start;
				edit.last += statement_start;
			}
			hint.repairs.push_back(std::move(move));
			return hint;
		}
		// a different keyword was meant
		auto substitution = KeywordSubstitutionHint(statement, relative_error, expected, grammar, options);
		if (!substitution.empty()) {
			SyntaxHint hint(substitution, error_index);
			if (substitution.find(" instead of ") != string::npos) {
				hint.Replace(error_index, error_index + 1, NamedText(substitution));
			} else {
				// Did you mean "GROUP BY"?: the keyword before and the one that was meant
				hint.Replace(error_index - 1, error_index + 1, NamedText(substitution));
			}
			hint.keyword_choice = error_index;
			return hint;
		}
	}

	// text in front of the statement, or a statement without the keyword it starts with
	// (cheap checks first: the keywords a statement can start with are only collected for a statement that fails
	// within its first tokens and does not start with one of them)
	if (!at_end && !conservative && relative_error <= 3 && IsWordToken(statement[0]) &&
	    !grammar.IsStatementStart(statement[0].text)) {
		auto statement_starts = relative_error == 0
		                            ? expected
		                            : ComputeExpectedTokens(tokens, statement_start, statement_start, grammar, options);
		auto not_a_statement = NotAStatementHint(statement, relative_error, grammar, options, statement_starts);
		if (!not_a_statement.empty()) {
			SyntaxHint hint(not_a_statement, statement_start);
			if (StringUtil::StartsWith(not_a_statement, "Missing \"")) {
				hint.Replace(statement_start, statement_start, NamedText(not_a_statement));
			}
			return hint;
		}
	}

	// the general recovery rules, for failures that no repair explains: they are only searched here, since most
	// failures are explained before
	if (allow_quoting && recovery_rules.Find(true, recovery_hint)) {
		return recovery_hint;
	}

	if (at_end) {
		return {IncompleteStatementHint(tokens, statement_start, error_index, expected, grammar.GetKeywordHelper()),
		        error_index};
	}
	idx_t run_start, run_end;
	if (FindWordRun(statement, relative_error, grammar.GetKeywordHelper(), run_start, run_end)) {
		SyntaxHint hint("\"" + TokenRangeText(statement, run_start, run_end, tokens.Source()) +
		                    "\": several names in a row are not SQL. If they are items of a list, separate them "
		                    "with commas; if this is prose around the query, remove it",
		                statement_start + run_start);
		hint.last_index = statement_start + run_end - 1;
		return hint;
	}
	return {DescribeExpected(expected, grammar.GetKeywordHelper()), error_index};
}

//! The text with characters that cannot be seen written as <U+XXXX>
string VisibleText(const string &text) {
	string result;
	for (idx_t position = 0; position < text.size();) {
		if (static_cast<unsigned char>(text[position]) < 0x80) {
			result += text[position++];
			continue;
		}
		int length = 0;
		auto character = Utf8Proc::UTF8ToCodepoint(text.c_str() + position, length, text.size() - position);
		if (character < 0 || length <= 0) {
			result += text.substr(position);
			break;
		}
		switch (utf8proc_category(character)) {
		case UTF8PROC_CATEGORY_ZL:
		case UTF8PROC_CATEGORY_ZP:
		case UTF8PROC_CATEGORY_CF:
		case UTF8PROC_CATEGORY_ZS:
			result += "<U+" + StringUtil::Upper(StringUtil::Format("%04x", character)) + ">";
			break;
		default:
			result += text.substr(position, NumericCast<idx_t>(length));
			break;
		}
		position += NumericCast<idx_t>(length);
	}
	return result;
}

//! The token behind the last token of the statement at `statement_start`: its terminator, or the end of the input
idx_t StatementEnd(const TokenIterator &tokens, idx_t statement_start) {
	idx_t statement_end = statement_start;
	while (statement_end < tokens.Size() && tokens.GetToken(statement_end).type != TokenType::TERMINATOR &&
	       !IsEndOfInput(tokens.GetToken(statement_end))) {
		statement_end++;
	}
	return statement_end;
}

//! A statement with edits applied
struct EditedText {
	//! The text of the statement; empty if the edits cannot be applied
	string text;
	//! The offset in the text behind the last edit that replaces something
	idx_t edited_until = 0;
	//! What the query text has in front of the statement and behind it
	string prefix;
	string suffix;
	//! The edits in the order of the text, with the tokens each one stands for: [first, last) of the statement
	vector<TokenEdit> applied;
	idx_t statement_end = 0;
};

//! Applies the edits to the text of the statement. Every edit is placed by the tokens around it: a replacement covers
//! the text from the first to the last token it replaces, an insertion goes right in front of a token, and text that
//! is added behind a token goes right behind it - in front of a comment that follows the token, never inside one.
EditedText ApplyEdits(const TokenIterator &tokens, idx_t statement_start, const vector<TokenEdit> &edits) {
	EditedText edited;
	auto source = tokens.Source();
	if (!source) {
		return edited;
	}
	const idx_t statement_end = StatementEnd(tokens, statement_start);
	edited.statement_end = statement_end;
	const idx_t begin = MinValue<idx_t>(tokens.GetToken(statement_start).offset, source->size());
	idx_t end = statement_end < tokens.Size() ? tokens.GetToken(statement_end).offset : source->size();
	end = MaxValue<idx_t>(MinValue<idx_t>(end, source->size()), begin);
	while (end > begin && StringUtil::CharacterIsSpace((*source)[end - 1])) {
		end--;
	}
	struct ByteEdit {
		idx_t start;
		idx_t end;
		string text;
		bool append;
		idx_t first;
		idx_t last;
	};
	vector<ByteEdit> byte_edits;
	for (auto &edit : edits) {
		ByteEdit byte_edit;
		const idx_t first = MinValue<idx_t>(edit.first, statement_end);
		if (first >= tokens.Size()) {
			return edited;
		}
		if ((edit.append || edit.first >= statement_end) && first > statement_start) {
			// behind the token in front of it: whatever follows that token, a comment included, stays behind the text
			auto &previous = tokens.GetToken(first - 1);
			idx_t offset = previous.offset + previous.length;
			byte_edit = {offset, offset, " " + edit.text, true, first, first};
		} else if (edit.first == edit.last || edit.first >= statement_end) {
			auto offset = tokens.GetToken(first).offset;
			byte_edit = {offset, offset, edit.text + " ", false, first, first};
		} else {
			auto &last = tokens.GetToken(MinValue<idx_t>(edit.last, statement_end) - 1);
			byte_edit = {tokens.GetToken(edit.first).offset,       last.offset + last.length, edit.text, false, first,
			             MinValue<idx_t>(edit.last, statement_end)};
			const bool after_space =
			    byte_edit.start == begin || StringUtil::CharacterIsSpace((*source)[byte_edit.start - 1]);
			if (edit.text.empty() && after_space) {
				// what is removed takes the space after it along, unless that space separates its neighbours
				while (byte_edit.end < end && StringUtil::CharacterIsSpace((*source)[byte_edit.end])) {
					byte_edit.end++;
				}
			}
		}
		if (byte_edit.start < begin || byte_edit.end > end || byte_edit.start > byte_edit.end) {
			return edited;
		}
		byte_edits.push_back(std::move(byte_edit));
	}
	std::stable_sort(byte_edits.begin(), byte_edits.end(),
	                 [](const ByteEdit &a, const ByteEdit &b) { return a.start < b.start; });
	// Two words must not run together where a replacement meets the text around it, and two characters must not
	// become the start of a comment (- and -, / and *)
	auto is_word = [](char c) {
		return StringUtil::CharacterIsAlphaNumeric(c) || c == '_' || c == '"' || c == '\'';
	};
	auto joins = [&](char left, char right) {
		return (is_word(left) && is_word(right)) || (left == '-' && right == '-') || (left == '/' && right == '*');
	};
	string result;
	idx_t position = begin;
	for (auto &edit : byte_edits) {
		if (edit.start < position) {
			// overlapping edits
			return edited;
		}
		result += source->substr(position, edit.start - position);
		if (edit.text.empty()) {
			if (!result.empty() && edit.end < end && joins(result.back(), (*source)[edit.end])) {
				// what was removed kept its neighbours apart
				result += " ";
			}
		} else {
			if (!result.empty() && joins(result.back(), edit.text.front())) {
				result += " ";
			}
			result += edit.text;
			if (edit.end < end && joins(edit.text.back(), (*source)[edit.end])) {
				result += " ";
			}
		}
		if (!edit.append) {
			// what is added at the end of a query can clash with anything in it: only an edit that replaces or
			// inserts in place marks where the replacement itself ends
			edited.edited_until = result.size();
		}
		position = edit.end;
		edited.applied.push_back({edit.first, edit.last, std::move(edit.text), edit.append});
	}
	result += source->substr(position, end - position);
	edited.prefix = source->substr(0, begin);
	edited.suffix = source->substr(end);
	edited.text = std::move(result);
	return edited;
}

//! A keyword or a name, quoted or not, whatever a matcher has found it to name
bool IsNameOrKeyword(TokenType type) {
	switch (type) {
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
		return true;
	}
}

//! Whether the tokens of the edited text are the tokens of the statement with each edit's tokens in place of the ones
//! it replaces - what the edits mean. They are not if text that was added is read as part of a comment or a string,
//! or if an edit made two tokens into one: the edited text would then parse as something the edit never said.
bool EditedTokensMatch(const TokenIterator &edited_tokens, const TokenIterator &tokens, idx_t statement_start,
                       const EditedText &edited, const CompiledGrammar &grammar) {
	idx_t position = 0;
	auto matches = [&](const MatcherToken &expected) {
		if (position >= edited_tokens.Size()) {
			return false;
		}
		auto &token = edited_tokens.GetToken(position++);
		// the same text, written the same way (a quoted name is not the keyword), and the same kind of token: a
		// matcher refines the type of a word it has read (a function name, a table name), the tokenizer does not
		if (token.text != expected.text || token.length != expected.length) {
			return false;
		}
		return token.type == expected.type || (IsNameOrKeyword(token.type) && IsNameOrKeyword(expected.type));
	};
	idx_t index = statement_start;
	for (auto &edit : edited.applied) {
		for (; index < edit.first; index++) {
			if (!matches(tokens.GetToken(index))) {
				return false;
			}
		}
		if (!edit.text.empty()) {
			ParserTokenizerBehavior behavior(edit.text);
			grammar.GetTokenizer().TokenizeInput(behavior);
			TokenIterator edit_tokens(behavior);
			for (idx_t i = 0; i < edit_tokens.Size() && !IsEndOfInput(edit_tokens.GetToken(i)); i++) {
				if (!matches(edit_tokens.GetToken(i))) {
					return false;
				}
			}
		}
		index = MaxValue<idx_t>(index, edit.last);
	}
	for (; index < edited.statement_end; index++) {
		if (!matches(tokens.GetToken(index))) {
			return false;
		}
	}
	// the statement ends where it did
	if (position >= edited_tokens.Size()) {
		return true;
	}
	auto &next = edited_tokens.GetToken(position);
	return next.type == TokenType::TERMINATOR || IsEndOfInput(next);
}

enum class ParseOutcome { PARSES, FAILS_IN_EDIT, FAILS_LATER };

//! Parses the edited statement and the query text behind it the way the parser does - tokenizer, grammar and
//! transformer of this connection - and tells whether the statement parses as what the edits mean. A failure behind
//! the last edit is an error the edit is not about. With `parsed` the statement is returned.
ParseOutcome ParseSuggestion(const EditedText &edited, const TokenIterator &tokens, idx_t statement_start,
                             const CompiledGrammar &grammar, const ParserOptions &options,
                             optional_ptr<unique_ptr<SQLStatement>> parsed = nullptr) {
	if (edited.text.empty()) {
		return ParseOutcome::FAILS_IN_EDIT;
	}
	auto sql = edited.text + edited.suffix;
	try {
		ParserTokenizerBehavior behavior(sql);
		grammar.GetTokenizer().TokenizeInput(behavior);
		TokenIterator token_iterator(behavior);
		if (!token_iterator.Current()) {
			return ParseOutcome::FAILS_IN_EDIT;
		}
		if (!EditedTokensMatch(token_iterator, tokens, statement_start, edited, grammar)) {
			return ParseOutcome::FAILS_IN_EDIT;
		}
		auto parser_options = options;
		optional_idx failure_index;
		auto statement =
		    PEGTransformerFactory::TransformTopLevelStatement(token_iterator, parser_options, grammar, failure_index);
		if (failure_index.IsValid() || !statement) {
			idx_t failure_offset = sql.size();
			if (failure_index.IsValid() && failure_index.GetIndex() < token_iterator.Size()) {
				failure_offset = token_iterator.GetToken(failure_index.GetIndex()).offset;
			}
			return failure_offset >= edited.edited_until ? ParseOutcome::FAILS_LATER : ParseOutcome::FAILS_IN_EDIT;
		}
		// the statements that follow it in the query text have to parse as well
		while (token_iterator.Current() && !IsEndOfInput(*token_iterator.Current())) {
			if (token_iterator.Current()->type == TokenType::TERMINATOR) {
				token_iterator.Advance(1);
				continue;
			}
			optional_idx next_failure;
			auto next = PEGTransformerFactory::TransformTopLevelStatement(token_iterator, parser_options, grammar,
			                                                              next_failure);
			if (next_failure.IsValid() || !next) {
				return ParseOutcome::FAILS_LATER;
			}
		}
		if (parsed) {
			*parsed = std::move(statement);
		}
		return ParseOutcome::PARSES;
	} catch (std::exception &) { // NOLINT
		// an error of the tokenizer or the transformer: it has no position to compare
		return ParseOutcome::FAILS_LATER;
	}
}

//! A repair that adds, replaces or removes one token at a keyword is one reading of the statement. If the statement
//! also parses without that keyword, or without the keyword in front of it, and means something else then, the
//! repair is not the only reading (FULL LEFT JOIN: FULL OUTER JOIN, FULL JOIN or LEFT JOIN; ASC DESC; NULLS FIRST
//! LAST): the hint then says what does not go together and suggests nothing. Two readings that parse to the same
//! statement are one (CREATE TEMP TEMPORARY TABLE).
void ResolveKeywordChoice(SyntaxHint &hint, const TokenIterator &tokens, idx_t statement_start,
                          const CompiledGrammar &grammar, const ParserOptions &options) {
	if (!hint.keyword_choice.IsValid() || hint.repairs.size() != 1 || hint.repairs[0].size() != 1) {
		return;
	}
	const idx_t index = hint.keyword_choice.GetIndex();
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index >= tokens.Size() || !IsKeywordToken(tokens.GetToken(index), keyword_helper)) {
		return;
	}
	idx_t unprintable = 0;
	auto meaning = [&](const vector<TokenEdit> &edits, string &result) {
		unique_ptr<SQLStatement> parsed;
		auto outcome = ParseSuggestion(ApplyEdits(tokens, statement_start, edits), tokens, statement_start, grammar,
		                               options, &parsed);
		if (outcome != ParseOutcome::PARSES || !parsed) {
			return false;
		}
		try {
			result = parsed->ToString();
		} catch (std::exception &) { // NOLINT
			// a statement that cannot be written back is like no other
			result = "?" + to_string(unprintable++);
		}
		return true;
	};
	auto &repair = hint.repairs[0][0];
	string suggested;
	if (!meaning(hint.repairs[0], suggested)) {
		// the gate withholds it
		return;
	}
	auto &keyword = tokens.GetToken(index);
	const bool removes_keyword = repair.text.empty() && repair.first == index && repair.last == index + 1;
	string other;
	const bool without_keyword =
	    !removes_keyword && meaning({TokenEdit {index, index + 1, string(), false}}, other) && other != suggested;
	bool without_previous = false;
	if (index > statement_start && IsKeywordToken(tokens.GetToken(index - 1), keyword_helper) &&
	    !StringUtil::CIEquals(tokens.GetToken(index - 1).text, keyword.text)) {
		without_previous = meaning({TokenEdit {index - 1, index, string(), false}}, other) && other != suggested;
	}
	if (!without_keyword && !without_previous) {
		return;
	}
	const bool inserts = repair.first == repair.last;
	if (inserts && !(without_keyword && without_previous)) {
		// A token that is missing between two words is the common case (CREATE REPLACE lacks OR), and a keyword is
		// often a name (a, key). Only two keywords of which either one can go are a choice (NULLS FIRST LAST).
		return;
	}
	if (without_previous) {
		hint.text = StringUtil::Upper(tokens.GetToken(index - 1).text) + " and " + StringUtil::Upper(keyword.text) +
		            " cannot be combined here: use only one of them";
	} else {
		hint.text = "Unexpected \"" + keyword.text + "\": remove it, or write \"" + repair.text + "\" in its place";
	}
	hint.repairs.clear();
	hint.description.clear();
	hint.suppressed = "the statement has more than one repair";
}

//! The queries of a parsed statement, in a fixed order: the statement's own query first, then the queries nested in
//! it. Bounded like every walk over a statement the user sent.
class StatementQueries {
public:
	static constexpr idx_t MAX_VISITS = 100000;
	static constexpr idx_t MAX_DEPTH = 1000;

	vector<reference<QueryNode>> nodes;
	//! The statement is too large or nested too deep, or is not one whose queries are known
	bool unknown = false;

	//! The query of a statement that has one: a SELECT, an INSERT, CREATE TABLE AS, CREATE VIEW, COPY, and EXPLAIN
	//! of one of them
	static optional_ptr<QueryNode> Root(SQLStatement &statement) {
		switch (statement.type) {
		case StatementType::SELECT_STATEMENT:
			return statement.Cast<SelectStatement>().node.get();
		case StatementType::INSERT_STATEMENT:
			return statement.Cast<InsertStatement>().node.get();
		case StatementType::CREATE_STATEMENT: {
			auto &info = *statement.Cast<CreateStatement>().info;
			if (info.type == CatalogType::TABLE_ENTRY && info.Cast<CreateTableInfo>().query) {
				return info.Cast<CreateTableInfo>().query->node.get();
			}
			if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().query) {
				return info.Cast<CreateViewInfo>().query->node.get();
			}
			return nullptr;
		}
		case StatementType::COPY_STATEMENT:
			return statement.Cast<CopyStatement>().info->select_statement.get();
		case StatementType::EXPLAIN_STATEMENT: {
			auto &inner = statement.Cast<ExplainStatement>().stmt;
			return inner && inner->type != StatementType::EXPLAIN_STATEMENT ? Root(*inner) : nullptr;
		}
		default:
			return nullptr;
		}
	}

	explicit StatementQueries(SQLStatement &statement) {
		auto root = Root(statement);
		if (!root) {
			unknown = true;
			return;
		}
		try {
			VisitNode(*root);
		} catch (std::exception &) { // NOLINT
			// a part of the statement that cannot be walked
			unknown = true;
		}
	}

private:
	bool Enter() {
		if (unknown || visits >= MAX_VISITS || depth >= MAX_DEPTH) {
			unknown = true;
			return false;
		}
		visits++;
		depth++;
		return true;
	}

	void VisitExpression(ParsedExpression &expr) {
		if (!Enter()) {
			return;
		}
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				VisitNode(*subquery.Subquery()->node);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { VisitExpression(child); });
		depth--;
	}

	void VisitTableRef(TableRef &ref) {
		if (!Enter()) {
			return;
		}
		auto visit_expression = [&](unique_ptr<ParsedExpression> &child) {
			if (child) {
				VisitExpression(*child);
			}
		};
		switch (ref.type) {
		case TableReferenceType::JOIN: {
			auto &join = ref.Cast<JoinRef>();
			if (join.left) {
				VisitTableRef(*join.left);
			}
			if (join.right) {
				VisitTableRef(*join.right);
			}
			visit_expression(join.condition);
			break;
		}
		case TableReferenceType::SUBQUERY: {
			auto &subquery = ref.Cast<SubqueryRef>();
			if (subquery.subquery && subquery.subquery->node) {
				VisitNode(*subquery.subquery->node);
			}
			break;
		}
		default:
			ParsedExpressionIterator::EnumerateTableRefChildren(ref, visit_expression);
			break;
		}
		depth--;
	}

	void VisitNode(QueryNode &node) {
		if (!Enter()) {
			return;
		}
		nodes.push_back(node);
		auto visit_expression = [&](unique_ptr<ParsedExpression> &child) {
			if (child) {
				VisitExpression(*child);
			}
		};
		for (auto &cte : node.cte_map.map) {
			if (cte.second->query_node) {
				VisitNode(*cte.second->query_node);
			}
		}
		switch (node.type) {
		case QueryNodeType::SELECT_NODE: {
			auto &select = node.Cast<SelectNode>();
			for (auto &expr : select.select_list) {
				visit_expression(expr);
			}
			if (select.from_table) {
				VisitTableRef(*select.from_table);
			}
			visit_expression(select.where_clause);
			for (auto &expr : select.groups.group_expressions) {
				visit_expression(expr);
			}
			visit_expression(select.having);
			visit_expression(select.qualify);
			break;
		}
		case QueryNodeType::SET_OPERATION_NODE:
			for (auto &child : node.Cast<SetOperationNode>().children) {
				if (child) {
					VisitNode(*child);
				}
			}
			break;
		case QueryNodeType::RECURSIVE_CTE_NODE: {
			auto &recursive = node.Cast<RecursiveCTENode>();
			if (recursive.left) {
				VisitNode(*recursive.left);
			}
			if (recursive.right) {
				VisitNode(*recursive.right);
			}
			break;
		}
		case QueryNodeType::INSERT_QUERY_NODE: {
			auto &insert = node.Cast<InsertQueryNode>();
			if (insert.select_statement && insert.select_statement->node) {
				VisitNode(*insert.select_statement->node);
			}
			break;
		}
		default:
			// the queries inside other kinds of statements are not listed
			break;
		}
		ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, visit_expression);
		depth--;
	}

private:
	idx_t visits = 0;
	idx_t depth = 0;
};

//! The first select list item of a query is the column `marker`
bool StartsWithMarker(QueryNode &node, const string &marker) {
	if (node.type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &select_list = node.Cast<SelectNode>().select_list;
	if (select_list.empty() || select_list[0]->GetExpressionClass() != ExpressionClass::COLUMN_REF ||
	    select_list[0]->HasAlias()) {
		return false;
	}
	auto &names = select_list[0]->Cast<ColumnRefExpression>().ColumnNames();
	return names.size() == 1 && names[0].GetIdentifierName() == marker;
}

//! Places the clause a repair adds to a query (`+>` of a recovery rule: LIMIT in place of TOP) and verifies where it
//! ends up. The query is the one whose select list starts at the span of the rule. Where its text ends is not guessed:
//! the clause is tried at the end of the statement or of the brackets the query is in, and then with the query in
//! parentheses, ending in front of each keyword that follows it. A place counts only if the statement that the parser
//! builds from it is the statement without the span, with one more result modifier at the end of exactly that query,
//! which the parser is asked for by parsing the statement once more with a marker column at the start of the select
//! list. Otherwise - a TOP in a branch of a set operation whose ORDER BY belongs to the whole set operation - nothing
//! is suggested. On success `edits` and `phrase` are the repair; else `another_error` tells whether the statement
//! does not parse even without the clause.
bool PlaceQueryClause(const QueryClause &clause, const vector<TokenEdit> &span_edits, const string &span_phrase,
                      const TokenIterator &tokens, idx_t statement_start, const CompiledGrammar &grammar,
                      const ParserOptions &options, vector<TokenEdit> &edits, string &phrase, bool &another_error) {
	static constexpr idx_t MAX_MARKER_ATTEMPTS = 4;
	static constexpr idx_t MAX_QUERY_ENDS = 8;
	another_error = false;
	auto source = tokens.Source();
	const idx_t statement_end = StatementEnd(tokens, statement_start);
	if (!source || span_edits.size() != 1 || clause.query_start >= statement_end) {
		return false;
	}
	// a name the statement does not have
	string marker = "syntax_repair_marker";
	for (idx_t attempt = 0; StringUtil::Contains(StringUtil::Lower(*source), marker); attempt++) {
		if (attempt >= MAX_MARKER_ATTEMPTS) {
			return false;
		}
		marker += "_" + to_string(source->size() + attempt);
	}
	// the statement without the span, and with the marker at the start of the select list
	auto marked_edits = span_edits;
	marked_edits[0].text = marker + ", " + marked_edits[0].text;
	unique_ptr<SQLStatement> marked;
	auto marked_outcome = ParseSuggestion(ApplyEdits(tokens, statement_start, marked_edits), tokens, statement_start,
	                                      grammar, options, &marked);
	if (marked_outcome != ParseOutcome::PARSES || !marked) {
		another_error = marked_outcome == ParseOutcome::FAILS_LATER;
		return false;
	}
	StatementQueries marked_queries(*marked);
	optional_idx query;
	for (idx_t i = 0; i < marked_queries.nodes.size() && !marked_queries.unknown; i++) {
		if (!StartsWithMarker(marked_queries.nodes[i].get(), marker)) {
			continue;
		}
		if (query.IsValid()) {
			return false;
		}
		query = i;
	}
	if (marked_queries.unknown || !query.IsValid()) {
		return false;
	}
	auto &marked_select = marked_queries.nodes[query.GetIndex()].get().Cast<SelectNode>();
	marked_select.select_list.erase(marked_select.select_list.begin());
	const idx_t modifier_count = marked_select.modifiers.size();
	auto marked_root = StatementQueries::Root(*marked);

	// where the brackets end that the query is in, and the keywords that follow the span inside them
	idx_t group_end = clause.query_start;
	vector<idx_t> query_ends;
	idx_t depth = 0;
	for (; group_end < statement_end; group_end++) {
		auto &token = tokens.GetToken(group_end);
		if (token.type == TokenType::OPERATOR) {
			if (token.text == "(" || token.text == "[" || token.text == "{") {
				depth++;
			} else if (token.text == ")" || token.text == "]" || token.text == "}") {
				if (depth == 0) {
					break;
				}
				depth--;
			}
			continue;
		}
		if (depth == 0 && group_end >= span_edits[0].last && query_ends.size() < MAX_QUERY_ENDS &&
		    IsKeywordToken(token, grammar.GetKeywordHelper())) {
			query_ends.push_back(group_end);
		}
	}
	query_ends.push_back(group_end);
	auto &query_token = tokens.GetToken(clause.query_start);
	auto query_keyword = source->substr(query_token.offset, query_token.length);
	for (idx_t candidate = 0; candidate <= query_ends.size(); candidate++) {
		// First without parentheses, at the end of the brackets. If the statement does not even parse with the clause
		// there, it has another error (a LIMIT of its own): parentheses would only hide it.
		const bool parentheses = candidate > 0;
		const idx_t query_end = parentheses ? query_ends[candidate - 1] : group_end;
		vector<TokenEdit> candidate_edits;
		if (parentheses) {
			candidate_edits.push_back({clause.query_start, clause.query_start + 1, "(" + query_keyword, false});
		}
		candidate_edits.push_back(span_edits[0]);
		candidate_edits.push_back({query_end, query_end, parentheses ? clause.text + ")" : clause.text, true});
		unique_ptr<SQLStatement> repaired;
		auto outcome = ParseSuggestion(ApplyEdits(tokens, statement_start, candidate_edits), tokens, statement_start,
		                               grammar, options, &repaired);
		if (outcome != ParseOutcome::PARSES && !parentheses) {
			another_error = true;
			return false;
		}
		if (outcome != ParseOutcome::PARSES || !repaired || repaired->type != marked->type) {
			continue;
		}
		StatementQueries repaired_queries(*repaired);
		if (repaired_queries.unknown || repaired_queries.nodes.size() != marked_queries.nodes.size()) {
			continue;
		}
		auto &repaired_query = repaired_queries.nodes[query.GetIndex()].get();
		if (repaired_query.type != QueryNodeType::SELECT_NODE ||
		    repaired_query.modifiers.size() != modifier_count + 1) {
			continue;
		}
		// without the modifier that was added, it is the statement without the span
		repaired_query.modifiers.pop_back();
		auto repaired_root = StatementQueries::Root(*repaired);
		if (!marked_root || !repaired_root || !marked_root->Equals(repaired_root.get())) {
			continue;
		}
		edits = std::move(candidate_edits);
		if (parentheses) {
			phrase = span_phrase + ", put the query in parentheses and write " + clause.text + " at its end";
		} else {
			phrase = span_phrase + (span_edits[0].text.empty() ? " and write " : ", and ") + clause.text +
			         (group_end == statement_end ? " at the end of the statement" : " at the end of the query");
		}
		return true;
	}
	return false;
}

//! The gate every concrete suggestion passes: each repair of the hint is applied to the text of the statement and
//! the result is parsed. Only repairs that parse are shown and reported as suggested statements. If none does, the
//! hint falls back to its description of the error, which names nothing to write.
void VerifyHint(SyntaxHint &hint, const TokenIterator &tokens, idx_t statement_start, const CompiledGrammar &grammar,
                const ParserOptions &options) {
	ResolveKeywordChoice(hint, tokens, statement_start, grammar, options);
	if (hint.repairs.empty()) {
		return;
	}
	vector<string> phrases;
	bool invalid = false;
	bool unplaced = false;
	for (idx_t i = 0; i < hint.repairs.size(); i++) {
		string phrase = i < hint.repair_phrases.size() ? hint.repair_phrases[i] : string();
		if (i < hint.query_clauses.size() && hint.query_clauses[i].present) {
			// a clause for the end of a query: where that is, the parser has to confirm
			vector<TokenEdit> placed;
			string placed_phrase;
			bool another_error = false;
			if (!PlaceQueryClause(hint.query_clauses[i], hint.repairs[i], phrase, tokens, statement_start, grammar,
			                      options, placed, placed_phrase, another_error)) {
				unplaced = unplaced || !another_error;
				continue;
			}
			hint.repairs[i] = std::move(placed);
			phrase = std::move(placed_phrase);
		}
		auto edited = ApplyEdits(tokens, statement_start, hint.repairs[i]);
		// The suggestion is the whole query text with the statement repaired, so that it can replace what was sent.
		// The statements in front of this one have parsed already; the repaired one and what follows are checked.
		auto outcome = ParseSuggestion(edited, tokens, statement_start, grammar, options);
		auto repaired = edited.prefix + edited.text + edited.suffix;
		if (outcome == ParseOutcome::PARSES) {
			if (std::find(hint.suggested_statements.begin(), hint.suggested_statements.end(), repaired) ==
			    hint.suggested_statements.end()) {
				hint.suggested_statements.push_back(std::move(repaired));
				if (i < hint.repair_phrases.size()) {
					phrases.push_back(std::move(phrase));
				}
			}
			continue;
		}
		invalid = invalid || outcome == ParseOutcome::FAILS_IN_EDIT;
	}
	const bool is_rule = !hint.recovery_rule.empty();
	if (!hint.suggested_statements.empty()) {
		if (is_rule) {
			string list;
			for (idx_t i = 0; i < phrases.size(); i++) {
				list += i == 0 ? phrases[i] : " (or " + phrases[i] + ")";
			}
			hint.text += ", " + list;
		}
		return;
	}
	// A repair that does not parse is never shown, in any build: the rule or the repair may be wrong for this one
	// statement (an extension can register rules, and deleting the only token of a statement leaves nothing to
	// parse), and that must not become a different error for the user. The tests of the built-in rules assert that
	// none of their replacements is suppressed this way.
	hint.suppressed = invalid    ? "the suggestion does not parse"
	                  : unplaced ? "the end of the query could not be determined"
	                             : "the statement has another error";
	if (!is_rule) {
		// a generic repair reads as a fix: without one that parses, only its description is left
		hint.text = hint.description;
	}
	hint.repairs.clear();
}

//! A JSON array of strings
string ToJSONArray(const vector<string> &values) {
	string result = "[";
	for (idx_t i = 0; i < values.size(); i++) {
		result += i == 0 ? "\"" : ", \"";
		for (auto c : values[i]) {
			switch (c) {
			case '"':
				result += "\\\"";
				break;
			case '\\':
				result += "\\\\";
				break;
			case '\n':
				result += "\\n";
				break;
			case '\r':
				result += "\\r";
				break;
			case '\t':
				result += "\\t";
				break;
			default:
				if (static_cast<unsigned char>(c) < 0x20) {
					result += StringUtil::Format("\\u%04x", static_cast<int>(c));
				} else {
					result += c;
				}
			}
		}
		result += "\"";
	}
	return result + "]";
}

void AddSuggestions(unordered_map<string, string> &extra_info, const SyntaxHint &hint, const char *statements_key) {
	if (!hint.suggested_statements.empty()) {
		extra_info[statements_key] = ToJSONArray(hint.suggested_statements);
	}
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
		result.message = "syntax error at or near \"" + VisibleText(tokens.GetToken(report_index).text) + "\"";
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
		VerifyHint(hint, tokens, statement_start, grammar, options);
	}
	auto error = BuildMessage(tokens, statement_start, error_index, hint);
	if (!hint.quoted.empty() && !options.confirm_syntax_repairs) {
		// nobody confirms the repair: quoting is not suggested, since it may not be what the statement means
		hint = FindHint(tokens, statement_start, error_index, grammar, options, false);
		VerifyHint(hint, tokens, statement_start, grammar, options);
		error = BuildMessage(tokens, statement_start, error_index, hint);
	}
	auto extra_info = Exception::InitializeExtraInfo("SYNTAX_ERROR", error.location);
	if (!hint.recovery_rule.empty()) {
		extra_info["recovery_rule"] = hint.recovery_rule;
	}
	// what the hint proposes, as full statements that parsed: for tools and agents to apply
	AddSuggestions(extra_info, hint, SyntaxRepair::SUGGESTED_STATEMENTS);
	if (!hint.suggested_statements.empty()) {
		extra_info[SyntaxRepair::SUGGESTION_VERIFIED] = "parse";
	} else if (!hint.suppressed.empty()) {
		extra_info[SyntaxRepair::SUGGESTION_SUPPRESSED] = hint.suppressed;
	}
	if (!hint.quoted.empty()) {
		// Whether quoting is what the statement needs depends on what the names refer to, which only the catalog
		// knows. The repair is attached to the error for the client context to confirm (see ConfirmSyntaxRepair),
		// together with the error to report if it does not hold up.
		auto repaired = QuotedStatementText(tokens, statement_start, hint.quoted);
		if (!repaired.empty()) {
			auto fallback_hint = FindHint(tokens, statement_start, error_index, grammar, options, false);
			VerifyHint(fallback_hint, tokens, statement_start, grammar, options);
			auto fallback = BuildMessage(tokens, statement_start, error_index, fallback_hint);
			AddSuggestions(extra_info, fallback_hint, SyntaxRepair::FALLBACK_SUGGESTED_STATEMENTS);
			vector<string> names;
			for (auto index : hint.quoted) {
				names.push_back(tokens.GetToken(index).text);
			}
			extra_info[SyntaxRepair::KIND] = SyntaxRepair::QUOTE_IDENTIFIER;
			extra_info[SyntaxRepair::NAMES] = StringUtil::Join(names, ",");
			vector<idx_t> relative_quoted;
			for (auto index : hint.quoted) {
				relative_quoted.push_back(index - statement_start);
			}
			extra_info[SyntaxRepair::OTHER_KEYWORDS] = StringUtil::Join(
			    OtherQuotableKeywords(StatementTokens(tokens, statement_start), relative_quoted, grammar, options),
			    ",");
			extra_info[SyntaxRepair::STATEMENT] = repaired;
			extra_info[SyntaxRepair::FALLBACK_MESSAGE] = fallback.message;
			extra_info[SyntaxRepair::FALLBACK_OFFSET] = to_string(fallback.location.offset);
			extra_info[SyntaxRepair::FALLBACK_LENGTH] = to_string(fallback.location.length);
		}
	}
	return ParserException(extra_info, error.message);
}

} // namespace duckdb
