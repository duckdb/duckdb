#include "duckdb/parser/peg/syntax_error.hpp"

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/token_iterator.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/parser/grammar_extension.hpp"
#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/error_data.hpp"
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

//! What a repair does to the tokens of the statement
enum class RepairKind : uint8_t {
	//! no repair was found
	NONE,
	//! nothing is edited: `text` describes the error
	DESCRIPTION,
	//! `text` is missing in front of the token `first`
	INSERT,
	//! the tokens [first, last) are `text` written differently: run together, written apart
	RESPELL,
	//! the word at `first` is a misspelling of the keyword `text`
	CORRECT,
	//! the token at `first` is not expected
	REMOVE,
	//! the clause [first, last) belongs in front of the token `target`
	MOVE
};

//! What a finder returns: the kind of repair, the tokens it is about and the text it puts in their place. The edit
//! that is applied to the statement is this data. How the hint reads is decided from it in one place (RepairHint);
//! nothing is ever read back from the wording of a hint.
struct Repair {
	RepairKind kind = RepairKind::NONE;
	idx_t first = 0;
	idx_t last = 0;
	string text;
	idx_t target = 0;
	//! Whether the repair is suggested. It is if it is the only repair of its kind that makes the statement parse and
	//! none of the checks of this file finds a way for it to change what the statement means; a repair that is one
	//! reading among several only describes the error.
	bool concrete = true;
	//! The tokens the error is reported at, where that is not the token `first`
	optional_idx report_first;
	optional_idx report_last;

	bool Found() const {
		return kind != RepairKind::NONE;
	}
	static Repair Describe(string description, idx_t index) {
		return Edit(RepairKind::DESCRIPTION, index, index + 1, std::move(description));
	}
	static Repair Edit(RepairKind kind, idx_t first, idx_t last, string text) {
		Repair repair;
		repair.kind = kind;
		repair.first = first;
		repair.last = last;
		repair.text = std::move(text);
		return repair;
	}
};

//! Copy the statement's tokens with one token inserted before, replaced at, or deleted from `index`.
vector<MatcherToken> EditedStatement(const TokenIterator &tokens, idx_t index, EditKind kind,
                                     const string &text = string()) {
	vector<MatcherToken> result;
	result.reserve(tokens.Size() + 1);
	for (idx_t i = 0; i < tokens.Size(); i++) {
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
bool EditRepairs(const TokenIterator &tokens, idx_t index, EditKind kind, const CompiledGrammar &grammar,
                 const ParserOptions &options, const string &text = string()) {
	auto repaired = EditedStatement(tokens, index, kind, text);
	idx_t furthest;
	return Recognize(repaired, grammar, options, furthest);
}

//! Re-run the grammar on the statement prefix with an autocomplete cursor at `position` to collect what fits there.
//! With `expand_labels` the keywords inside labelled rules are collected as well, for correction candidates.
ExpectedTokens ComputeExpectedTokens(const TokenIterator &tokens, idx_t position, const CompiledGrammar &grammar,
                                     const ParserOptions &options, bool expand_labels = false) {
	vector<MatcherToken> prefix;
	prefix.reserve(position + 1);
	for (idx_t i = 0; i < position; i++) {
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

//! Whether a name at this position may be spelled like the keyword: the identifier positions here accept it as an
//! identifier. The grammar still expects the keyword there, and with the keyword the statement goes on differently
//! than with a name (OVER (PARTITION BY ...) and OVER (w ...)), so it stays an alternative: it is corrected to and
//! listed. What follows from it is only that a word found there is more likely a name than that keyword misspelled.
bool KeywordMayBeName(const string &keyword, const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper) {
	return IsWordKeyword(keyword) && keyword_helper.LookupKeyword(keyword).HasAnyFlags(expected.identifier_mask);
}

//! Expected keywords that `token_text` could be a misspelling of, closest first, with their edit distance.
//! `names_too`: with the keywords that a name here may be spelled like (see KeywordMayBeName).
vector<std::pair<idx_t, string>> SimilarKeywords(const string &token_text, const ExpectedTokens &expected,
                                                 const PEGKeywordHelper &keyword_helper, bool names_too) {
	if (token_text.size() < 2) {
		return {};
	}
	// Short words tolerate a single edit, longer ones two. A five letter word that is two edits away has to start
	// with the same letter: otherwise a name is as close to a keyword as a misspelling of it (sales - FALSE).
	const idx_t max_distance = token_text.size() <= 4 ? 1 : 2;
	vector<std::pair<idx_t, string>> scored;
	auto word = StringUtil::Upper(token_text);
	for (auto &keyword : expected.keywords) {
		if (!IsWordKeyword(keyword) || (!names_too && KeywordMayBeName(keyword, expected, keyword_helper))) {
			continue;
		}
		// the distance is at least the difference in length
		if (MaxValue(word.size(), keyword.size()) - MinValue(word.size(), keyword.size()) > max_distance) {
			continue;
		}
		if (keyword.size() == 2) {
			// A keyword of two letters is one edit away from any word that ends with it or shares a letter with it:
			// the word only counts as the keyword misspelled if it starts like the keyword or is the keyword with
			// its letters swapped (AAS, SA - but XOR is not OR).
			const bool swapped = word.size() == 2 && word[0] == keyword[1] && word[1] == keyword[0];
			if (word[0] != keyword[0] && !swapped) {
				continue;
			}
		}
		auto distance = StringUtil::DamerauLevenshteinDistance(word, keyword);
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

//! The keyword that the word at `index` is a misspelling of. A correction is only named if the word is not a keyword
//! itself and exactly one of the expected keywords that are spelled like it makes the statement parse. A keyword is a
//! word that was written on purpose (FOR, SYMMETRIC, LIKE): the mistake is elsewhere, and replacing it by another
//! keyword gives a statement that says something else. If several keywords fit, they are listed and none is
//! suggested; if none makes the statement parse, nothing is said about the spelling.
Repair KeywordCorrectionHint(const TokenIterator &tokens, idx_t index, const ExpectedTokens &expected,
                             const CompiledGrammar &grammar, const ParserOptions &options) {
	// Each candidate costs one parse of the statement. With more candidates than this, whether the correction is the
	// only one is not known, and none is named.
	static constexpr idx_t MAX_CANDIDATES = 8;
	auto &word = tokens.GetToken(index).text;
	// (a word with a digit in it is no keyword misspelled: no keyword has one, and correcting LIMIT10 to LIMIT would
	// drop the number)
	if (grammar.GetKeywordHelper().IsKeyword(word) || !IsWordKeyword(word)) {
		return Repair();
	}
	// keywords that start a labelled rule (CASE, CAST, ...) are hidden behind the label - collect them too
	auto expanded =
	    expected.labels.empty() ? ExpectedTokens() : ComputeExpectedTokens(tokens, index, grammar, options, true);
	auto &accepted = expected.labels.empty() ? expected : expanded;
	// (with the keywords that a name here may be spelled like: OVER (PARTITON BY a) has a window called PARTITON or
	// PARTITION misspelled, and only the keyword makes the statement parse)
	auto candidates = SimilarKeywords(word, accepted, grammar.GetKeywordHelper(), true);
	if (candidates.size() > MAX_CANDIDATES) {
		return Repair();
	}
	// Every keyword within the distance that makes the statement parse is a correction: if there are several (DSC is
	// one letter from both ASC and DESC), they mean different things and the choice is left to the user.
	// A keyword that takes the statement to its end without making it parse is no correction, but it is what an
	// incomplete statement was about to say (WHERE x = 1 ORDR): if it is the only one, it is named as a spelling.
	// That is not said of a keyword a name may be spelled like: nothing but the spelling speaks for the keyword then,
	// and a word where a name fits is a name (o_comment is not COMMENT misspelled).
	vector<string> corrections;
	vector<string> continuations;
	for (auto &candidate : candidates) {
		auto corrected = EditedStatement(tokens, index, EditKind::REPLACE, candidate.second);
		idx_t furthest;
		if (Recognize(corrected, grammar, options, furthest)) {
			corrections.push_back(candidate.second);
			continue;
		}
		auto &stop = corrected[MinValue<idx_t>(furthest, corrected.size() - 1)];
		if ((IsEndOfInput(stop) || stop.type == TokenType::TERMINATOR) &&
		    !KeywordMayBeName(candidate.second, accepted, grammar.GetKeywordHelper())) {
			continuations.push_back(candidate.second);
		}
	}
	if (corrections.empty()) {
		if (continuations.size() != 1) {
			return Repair();
		}
		return Repair::Describe("\"" + word + "\" is not a keyword here; \"" + continuations[0] + "\" is spelled alike",
		                        index);
	}
	auto &correction = corrections[0];
	if (corrections.size() == 1 && word.size() == correction.size() &&
	    !StringUtil::CIEquals(word.substr(0, 1), correction.substr(0, 1)) &&
	    StringUtil::CIEquals(word.substr(1), correction.substr(1))) {
		// The word differs from the keyword in its first letter only. The first letter of a word is the one that is
		// least often wrong: if another keyword that is accepted here starts with the letter that was written, is
		// two edits away and makes the statement parse as well, it may be the one that was meant (NULLS FAST: LAST
		// is one letter away, FIRST starts with the F), and both are listed.
		idx_t tried = 0;
		for (auto &keyword : accepted.keywords) {
			if (!IsWordKeyword(keyword) || !StringUtil::CIEquals(keyword.substr(0, 1), word.substr(0, 1))) {
				continue;
			}
			if (StringUtil::DamerauLevenshteinDistance(StringUtil::Upper(word), keyword) > 2) {
				continue;
			}
			if (++tried > MAX_CANDIDATES) {
				return Repair();
			}
			idx_t furthest;
			auto corrected = EditedStatement(tokens, index, EditKind::REPLACE, keyword);
			if (Recognize(corrected, grammar, options, furthest)) {
				corrections.push_back(keyword);
			}
		}
	}
	if (corrections.size() == 1) {
		return Repair::Edit(RepairKind::CORRECT, index, index + 1, corrections[0]);
	}
	string list;
	for (idx_t i = 0; i < corrections.size(); i++) {
		list += (i == 0 ? "" : i + 1 == corrections.size() ? " and " : ", ") + ("\"" + corrections[i] + "\"");
	}
	return Repair::Describe("\"" + word + "\" is not a keyword here; " + list + " are spelled alike", index);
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

//! " at line 2, column 7" for a token, if the query text is known. Lines and columns are counted the way the line
//! under an error message is rendered (QueryErrorContext::Format): a line ends with a line feed or a carriage return
//! that no line feed follows, and a column is a character as it is displayed (a grapheme cluster), not a byte.
string TokenPosition(const TokenIterator &tokens, idx_t index) {
	auto source = tokens.Source();
	auto offset = tokens.GetToken(index).offset;
	if (!source || offset > source->size()) {
		return string();
	}
	auto &text = *source;
	idx_t line = 1;
	idx_t line_start = 0;
	for (idx_t i = 0; i < offset; i++) {
		if (text[i] == '\n' || (text[i] == '\r' && (i + 1 >= offset || text[i + 1] != '\n'))) {
			line++;
			line_start = i + 1;
		}
	}
	idx_t column = 1;
	auto line_text = text.c_str() + line_start;
	const idx_t line_length = offset - line_start;
	if (Utf8Proc::IsValid(line_text, line_length)) {
		for (idx_t position = 0; position < line_length;) {
			position = Utf8Proc::NextGraphemeCluster(line_text, line_length, position);
			column++;
		}
	} else {
		column += line_length;
	}
	return " at line " + to_string(line) + ", column " + to_string(column);
}

//! The innermost bracket that is open at `index`, if any
optional_idx UnclosedBracket(const TokenIterator &tokens, idx_t index) {
	vector<idx_t> openers;
	for (idx_t i = 0; i < index; i++) {
		auto &token = tokens.GetToken(i);
		if (IsOpeningBracket(token)) {
			openers.push_back(i);
		} else if (IsClosingBracket(token) && !openers.empty()) {
			openers.pop_back();
		}
	}
	return openers.empty() ? optional_idx() : optional_idx(openers.back());
}

//! Whether the token at `index` is a closing bracket that no bracket before it opens
bool ClosesNoBracket(const TokenIterator &tokens, idx_t index) {
	return IsClosingBracket(tokens.GetToken(index)) && !UnclosedBracket(tokens, index).IsValid();
}

//! "The "(" at line 1, column 8 is not closed", if a bracket is open at `index`
string UnclosedBracketText(const TokenIterator &tokens, idx_t index) {
	auto opener = UnclosedBracket(tokens, index);
	if (!opener.IsValid()) {
		return string();
	}
	return "The \"" + tokens.GetToken(opener.GetIndex()).text + "\"" + TokenPosition(tokens, opener.GetIndex()) +
	       " is not closed";
}

//! The hint for a closing bracket that is missing at `error_index`. Where the bracket closes decides what the
//! statement means, and usually more than one position parses - so unless this is the only one, the hint names the
//! bracket that is open instead of a place to close it. At the end of the input and at the semicolon the statement is
//! incomplete (see IncompleteStatementHint): closing the bracket there would run whatever part of it was written.
Repair MissingBracketHint(const TokenIterator &tokens, idx_t error_index, const string &closer,
                          const CompiledGrammar &grammar, const ParserOptions &options) {
	// Each position costs one parse of the statement. If the bracket can be closed in more places than this, whether
	// one of them parses as well is not known, and the open bracket is named instead of a place.
	static constexpr idx_t MAX_POSITIONS = 64;
	auto &error_token = tokens.GetToken(error_index);
	auto opener = UnclosedBracket(tokens, error_index);
	if (IsEndOfInput(error_token) || !opener.IsValid()) {
		return Repair();
	}
	bool only_position = error_token.type != TokenType::TERMINATOR;
	// The places the bracket can be closed in: behind every token up to the failing one. That includes the inside of
	// a bracket of the same kind that is closed in between - closed there, the bracket that follows closes the open
	// one: (a AND (b OR c AND d) e. Inside a closed bracket of another kind nothing can parse.
	idx_t positions = 0;
	idx_t other_kind_depth = 0;
	vector<bool> nested_is_other_kind;
	for (idx_t position = opener.GetIndex() + 1; position < error_index && only_position; position++) {
		auto &token = tokens.GetToken(position);
		if (IsOpeningBracket(token)) {
			const bool other_kind = token.text != tokens.GetToken(opener.GetIndex()).text;
			nested_is_other_kind.push_back(other_kind);
			other_kind_depth += other_kind ? 1 : 0;
		} else if (IsClosingBracket(token) && !nested_is_other_kind.empty()) {
			other_kind_depth -= nested_is_other_kind.back() ? 1 : 0;
			nested_is_other_kind.pop_back();
		}
		if (other_kind_depth > 0 || position + 1 >= error_index) {
			continue;
		}
		if (++positions > MAX_POSITIONS) {
			only_position = false;
			break;
		}
		only_position = !EditRepairs(tokens, position + 1, EditKind::INSERT, grammar, options, closer);
	}
	if (only_position) {
		return Repair::Edit(RepairKind::INSERT, error_index, error_index, closer);
	}
	return Repair::Describe(UnclosedBracketText(tokens, error_index) + ": a closing " + BracketName(closer) + " \"" +
	                            closer + "\" is missing",
	                        error_index);
}

//! The hint at the end of the input: the statement is incomplete, here is what could follow and which bracket is
//! still open. Nothing is suggested that would make the part that was written run on its own.
string IncompleteStatementHint(const TokenIterator &tokens, idx_t error_index, const ExpectedTokens &expected,
                               const PEGKeywordHelper &keyword_helper) {
	string result = "The statement is incomplete";
	auto description = DescribeExpected(expected, keyword_helper);
	if (!description.empty()) {
		result += ". " + description;
	}
	auto unclosed = UnclosedBracketText(tokens, error_index);
	if (!unclosed.empty()) {
		result += ". " + unclosed;
	}
	return result;
}

//! Whether the token before `error_index` was read as an alias: the statement gets as far with AS in front of it
bool PreviousIsAlias(const TokenIterator &tokens, idx_t error_index, const CompiledGrammar &grammar,
                     const ParserOptions &options) {
	if (error_index <= 1) {
		return false;
	}
	auto &previous = tokens.GetToken(error_index - 1);
	if (previous.type == TokenType::OPERATOR || previous.type == TokenType::STRING_LITERAL ||
	    previous.type == TokenType::NUMBER_LITERAL) {
		return false;
	}
	auto attempt = EditedStatement(tokens, error_index - 1, EditKind::INSERT, "AS");
	idx_t furthest;
	Recognize(attempt, grammar, options, furthest);
	// one token was inserted, so the failing token is one position further
	return furthest >= error_index + 1;
}

//! Whether the statement also parses with another single-token repair at the failing token than the insertion of
//! `inserted` in front of it: another token inserted, the failing token removed or replaced by a keyword that fits,
//! or the word in front of it - which was read as a name - removed or replaced by a keyword that fits there (DELETE
//! FROM t OUTPUT x: USING is missing, or stands where OUTPUT is), or the keyword in front of a missing keyword removed
//! (CREATE OR TABLE). The insertion is then one reading of the statement among several.
bool OtherRepairParses(const TokenIterator &tokens, idx_t error_index, const string &inserted,
                       const ExpectedTokens &expected, const CompiledGrammar &grammar, const ParserOptions &options) {
	// Each candidate costs one parse of the statement. With more candidates than this the answer is not known, which
	// counts as yes: the insertion is then described and not suggested.
	static constexpr idx_t MAX_ALTERNATIVE_REPAIRS = 96;
	if (expected.keywords.size() > MAX_ALTERNATIVE_REPAIRS) {
		return true;
	}
	for (auto &literal : expected.keywords) {
		// (a semicolon ends the statement: what is left of it is not this statement repaired)
		if (literal == inserted || literal == ";") {
			continue;
		}
		if (EditRepairs(tokens, error_index, EditKind::INSERT, grammar, options, literal)) {
			return true;
		}
	}
	auto &keyword_helper = grammar.GetKeywordHelper();
	auto &error_token = tokens.GetToken(error_index);
	if (!IsEndOfInput(error_token) && error_token.type != TokenType::TERMINATOR) {
		if (EditRepairs(tokens, error_index, EditKind::DELETE, grammar, options)) {
			return true;
		}
		// (a keyword that cannot be a name is not a word that was written for another keyword: see
		// KeywordCorrectionHint. One that can be a name may be the keyword of another dialect: INT IDENTITY(1, 1))
		auto name_mask = keyword_helper.GetIdentifierMask(SuggestionState::SUGGEST_VARIABLE);
		const bool reserved = keyword_helper.IsKeyword(error_token.text) &&
		                      !keyword_helper.LookupKeyword(error_token.text).HasAnyFlags(name_mask);
		if (IsWordToken(error_token) && !reserved) {
			for (auto &keyword : expected.keywords) {
				if (IsWordKeyword(keyword) &&
				    EditRepairs(tokens, error_index, EditKind::REPLACE, grammar, options, keyword)) {
					return true;
				}
			}
		}
	}
	if (error_index == 0) {
		return false;
	}
	auto &previous = tokens.GetToken(error_index - 1);
	if (!IsWordToken(previous)) {
		return false;
	}
	if (keyword_helper.IsKeyword(previous.text)) {
		// A keyword that is missing between two keywords completes what the first one started. If the statement
		// parses without the first one as well, and the failing keyword is the same keyword there - the statement
		// does not parse with it written as a name -, that keyword may be what is extra: CREATE OR TABLE t is
		// CREATE OR REPLACE TABLE t, which replaces a table, or CREATE TABLE t, which does not. (With a name behind
		// the gap - ORDER a, GROUP a - the other reading would turn that name into something else, an alias: it is
		// not counted.)
		if (!IsWordKeyword(inserted) || !IsWordToken(error_token) || !keyword_helper.IsKeyword(error_token.text)) {
			return false;
		}
		auto without = EditedStatement(tokens, error_index - 1, EditKind::DELETE);
		idx_t furthest;
		if (!Recognize(without, grammar, options, furthest)) {
			return false;
		}
		without[error_index - 1] =
		    MatcherToken("\"" + error_token.text + "\"", error_token.offset, TokenType::IDENTIFIER);
		return !Recognize(without, grammar, options, furthest);
	}
	if (EditRepairs(tokens, error_index - 1, EditKind::DELETE, grammar, options)) {
		return true;
	}
	auto previous_expected = ComputeExpectedTokens(tokens, error_index - 1, grammar, options);
	if (previous_expected.keywords.size() > MAX_ALTERNATIVE_REPAIRS) {
		return true;
	}
	for (auto &keyword : previous_expected.keywords) {
		if (IsWordKeyword(keyword) &&
		    EditRepairs(tokens, error_index - 1, EditKind::REPLACE, grammar, options, keyword)) {
			return true;
		}
	}
	return false;
}

//! The token that is missing in front of the failing token: a comma, a closing bracket, or the one keyword that makes
//! the statement parse there. It is suggested if it is the only single-token repair at the failing token that makes
//! the statement parse (see OtherRepairParses); otherwise it is named and no statement is suggested.
Repair MissingTokenHint(const TokenIterator &tokens, idx_t error_index, const ExpectedTokens &expected,
                        const CompiledGrammar &grammar, const ParserOptions &options) {
	// Each candidate costs one parse of the statement. With more keywords than this none is tried, and no keyword is
	// named as missing.
	static constexpr idx_t MAX_REPAIR_CANDIDATES = 32;
	auto &error_token = tokens.GetToken(error_index);
	if (IsEndOfInput(error_token)) {
		// the statement is incomplete (see IncompleteStatementHint)
		return Repair();
	}
	// A statement that fails at its semicolon was cut off there, like one that fails at the end of the input: a token
	// added in front of the semicolon would make the part that was written run on its own. Only an open bracket is
	// named.
	const bool cut_off = error_token.type == TokenType::TERMINATOR;
	// A forgotten comma or closing bracket is by far the most common cause, and the grammar usually also accepts
	// an operator keyword there (AND, OR, LIKE) that is rarely what was meant - so punctuation is tried first.
	// A comma separates two items: it is only missing in front of something that starts one, and not after a word
	// that was read as an alias (SELECT a b c - is b a column or an alias?)
	const bool starts_item = !cut_off && (error_token.type != TokenType::OPERATOR || IsOpeningBracket(error_token));
	// (unless the failing word is followed by "(" or ".": it starts a function call or a qualified name, a new item)
	bool starts_new_item = false;
	if (error_index + 1 < tokens.Size()) {
		auto &next = tokens.GetToken(error_index + 1);
		starts_new_item =
		    IsWordToken(error_token) && next.type == TokenType::OPERATOR && (next.text == "(" || next.text == ".");
	}
	if (starts_item && expected.HasKeyword(",") &&
	    EditRepairs(tokens, error_index, EditKind::INSERT, grammar, options, ",") &&
	    (starts_new_item || !PreviousIsAlias(tokens, error_index, grammar, options))) {
		auto comma = Repair::Edit(RepairKind::INSERT, error_index, error_index, ",");
		comma.concrete = !OtherRepairParses(tokens, error_index, ",", expected, grammar, options);
		return comma;
	}
	if (expected.AcceptsIdentifiers()) {
		// a missing identifier cannot be guessed, and a keyword that happens to parse (LIMIT ALL) is rarely meant;
		// where an identifier would also fit, a closing bracket is not a safe guess either
		return Repair();
	}
	for (auto closer : {")", "]", "}"}) {
		if (expected.HasKeyword(closer) &&
		    EditRepairs(tokens, error_index, EditKind::INSERT, grammar, options, closer)) {
			return MissingBracketHint(tokens, error_index, closer, grammar, options);
		}
	}
	if (cut_off) {
		return Repair();
	}
	vector<string> candidates;
	for (auto &keyword : expected.keywords) {
		if (IsWordKeyword(keyword)) {
			candidates.push_back(keyword);
		}
	}
	if (candidates.empty() || candidates.size() > MAX_REPAIR_CANDIDATES) {
		return Repair();
	}
	vector<string> repairs;
	for (auto &candidate : candidates) {
		if (repairs.size() > 1) {
			// only a unique keyword repair is reported
			break;
		}
		if (EditRepairs(tokens, error_index, EditKind::INSERT, grammar, options, candidate)) {
			repairs.push_back(candidate);
		}
	}
	if (repairs.size() != 1) {
		// a keyword that is one of several is a guess: the expected tokens describe the position instead
		return Repair();
	}
	if (IsWordToken(error_token) && error_token.text.size() >= 2) {
		// A failing word that begins the keyword or is spelled like it is the keyword cut short or misspelled, and
		// not a name that follows it.
		auto word = StringUtil::Upper(error_token.text);
		const idx_t max_distance = word.size() <= 4 ? 1 : 2;
		if (StringUtil::StartsWith(repairs[0], word) ||
		    StringUtil::DamerauLevenshteinDistance(word, repairs[0]) <= max_distance) {
			return Repair();
		}
	}
	auto missing = Repair::Edit(RepairKind::INSERT, error_index, error_index, repairs[0]);
	missing.concrete = !OtherRepairParses(tokens, error_index, repairs[0], expected, grammar, options);
	return missing;
}

//! The repair for a token whose removal makes the statement parse
Repair UnexpectedToken(const TokenIterator &tokens, idx_t index) {
	auto &token = tokens.GetToken(index);
	if (ClosesNoBracket(tokens, index)) {
		// removing it is one repair; the bracket it was meant to close may be what is missing
		string opener = token.text == ")" ? "(" : token.text == "]" ? "[" : "{";
		return Repair::Describe("This closing " + string(BracketName(token.text)) + " \"" + token.text +
		                            "\" has no opening \"" + opener + "\" before it",
		                        index);
	}
	return Repair::Edit(RepairKind::REMOVE, index, index + 1, string());
}

//! Keywords and punctuation can be stray; literals and identifiers are content, a terminator is where input ends.
//! Opening brackets are excluded: nesting repeats them legitimately, and a missing closer is reported instead.
bool IsDroppable(const MatcherToken &token, const PEGKeywordHelper &keyword_helper) {
	if (token.type == TokenType::OPERATOR) {
		return token.text != "(" && token.text != "[" && token.text != "{";
	}
	return IsWordToken(token) && keyword_helper.IsKeyword(token.text);
}

//! Whether the token at `index` is the token in front of it written again: the same text and the same kind of token
bool RepeatsPredecessor(const TokenIterator &tokens, idx_t index) {
	if (index == 0) {
		return false;
	}
	auto &previous = tokens.GetToken(index - 1);
	auto &token = tokens.GetToken(index);
	if (!StringUtil::CIEquals(previous.text, token.text)) {
		return false;
	}
	return previous.type == token.type || (IsWordToken(previous) && IsWordToken(token));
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

//! Whether the token is a value or an operator in an expression: SELECT x = <token>, SELECT x = <token> 1,
//! SELECT (1 <token> 1) or, for an operator, SELECT (1 <token>) parses. Punctuation and the keywords that structure
//! a statement do not. (The probes put the token where only an expression fits: a keyword that starts a clause or a
//! query cannot follow there.)
bool CarriesMeaning(const MatcherToken &token, const CompiledGrammar &grammar, const ParserOptions &options) {
	if (token.type == TokenType::OPERATOR && (token.text == "," || token.text == "." || IsClosingBracket(token))) {
		return false;
	}
	MatcherToken select("SELECT", token.offset, TokenType::KEYWORD);
	MatcherToken name("x", token.offset, TokenType::IDENTIFIER);
	MatcherToken equals("=", token.offset, TokenType::OPERATOR);
	MatcherToken open("(", token.offset, TokenType::OPERATOR);
	MatcherToken close(")", token.offset, TokenType::OPERATOR);
	MatcherToken one("1", token.offset, TokenType::NUMBER_LITERAL);
	MatcherToken end("", token.offset, TokenType::END_OF_INPUT);
	vector<vector<MatcherToken>> probes;
	probes.push_back({select, name, equals, token, end});
	probes.push_back({select, name, equals, token, one, end});
	probes.push_back({select, open, one, token, one, close, end});
	if (token.type == TokenType::OPERATOR) {
		probes.push_back({select, open, one, token, close, end});
	}
	for (auto &probe : probes) {
		idx_t furthest;
		if (Recognize(probe, grammar, options, furthest)) {
			return true;
		}
	}
	return false;
}

vector<MatcherToken> StatementTokens(const TokenIterator &tokens);

//! Whether the token at `index`, which repeats the one in front of it, says nothing the second time, so that removing
//! it is taken not to change what the statement means: a keyword that structures the statement (SELECT SELECT, FROM
//! FROM). These are not such a repeat:
//! * a token that is a value, an operator or a modifier of an expression on its own (NOT NOT negates twice, x AND AND
//!   y may lack an operand, DISTINCT, ALL and any word that can be a name),
//! * punctuation: between two commas an item may be missing (VALUES (1,,3) without the second comma has a column
//!   less), two of the same operator can be an operator of their own, and brackets nest,
//! * a keyword between whose two copies something may be missing: the statement parses with a name or with a query
//!   in parentheses between them (a JOIN b JOIN JOIN c ON ... ON ..., SELECT 1 UNION UNION SELECT 2),
//! * a keyword of which one copy may be a name: the statement parses with either copy as a quoted name.
bool IsHarmlessRepeat(const TokenIterator &tokens, idx_t index, const CompiledGrammar &grammar,
                      const ParserOptions &options) {
	auto &token = tokens.GetToken(index);
	if (token.type == TokenType::OPERATOR || !IsDroppable(token, grammar.GetKeywordHelper()) ||
	    CarriesMeaning(token, grammar, options)) {
		return false;
	}
	auto statement = StatementTokens(tokens);
	MatcherToken operand("\"operand\"", token.offset, TokenType::IDENTIFIER);
	idx_t furthest;
	auto with_name = statement;
	with_name.insert(with_name.begin() + NumericCast<int64_t>(index), operand);
	if (Recognize(with_name, grammar, options, furthest)) {
		return false;
	}
	auto with_query = statement;
	with_query.insert(with_query.begin() + NumericCast<int64_t>(index),
	                  {MatcherToken("(", token.offset, TokenType::OPERATOR),
	                   MatcherToken("SELECT", token.offset, TokenType::KEYWORD), operand,
	                   MatcherToken(")", token.offset, TokenType::OPERATOR)});
	if (Recognize(with_query, grammar, options, furthest)) {
		return false;
	}
	for (idx_t copy = index - 1; copy <= index; copy++) {
		auto with_quoted = statement;
		with_quoted[copy] =
		    MatcherToken("\"" + statement[copy].text + "\"", statement[copy].offset, TokenType::IDENTIFIER);
		if (!Recognize(with_quoted, grammar, options, furthest)) {
			continue;
		}
		// (a name that would only be an alias is no reading: see FindKeywordsToQuote)
		with_quoted.insert(with_quoted.begin() + NumericCast<int64_t>(copy),
		                   MatcherToken("AS", statement[copy].offset, TokenType::KEYWORD));
		if (!Recognize(with_quoted, grammar, options, furthest)) {
			return false;
		}
	}
	return true;
}

//! The token at `index` if it repeats its predecessor ("WHERE WHERE", "AS AS", ",,") and the statement parses
//! without it. Removing it is only suggested for a repeat that cannot mean anything (see IsHarmlessRepeat).
Repair RepeatedToken(const TokenIterator &tokens, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options) {
	if (!RepeatsPredecessor(tokens, index)) {
		return Repair();
	}
	auto &token = tokens.GetToken(index);
	if (!IsDroppable(token, grammar.GetKeywordHelper()) && !IsRepeatedFunctionName(tokens, index)) {
		return Repair();
	}
	if (!EditRepairs(tokens, index, EditKind::DELETE, grammar, options)) {
		return Repair();
	}
	auto repair = UnexpectedToken(tokens, index);
	repair.concrete = repair.kind == RepairKind::REMOVE && IsHarmlessRepeat(tokens, index, grammar, options);
	return repair;
}

//! A repeated token whose removal makes the statement parse: the failing token, or the token right before it when
//! the repeat was still consumed.
Repair FindRepeatedToken(const TokenIterator &tokens, idx_t error_index, const CompiledGrammar &grammar,
                         const ParserOptions &options) {
	auto repeated = RepeatedToken(tokens, error_index, grammar, options);
	if (repeated.Found() || error_index == 0) {
		return repeated;
	}
	return RepeatedToken(tokens, error_index - 1, grammar, options);
}

//! Whether the failing token is stray where only literal tokens fit: the statement parses without it. Where an
//! identifier or expression fits, the failure usually means something is missing, not that a token is extra. This
//! decides how the error is described (Unexpected "X"); removing the token is never suggested, since a token that
//! is not a plain repeat was written for a reason (FROM t WITH (NOLOCK), NULLS NOT FIRST).
bool IsStrayToken(const TokenIterator &tokens, idx_t error_index, const ExpectedTokens &expected,
                  const CompiledGrammar &grammar, const ParserOptions &options) {
	// Each alternative costs one parse of the statement. With more alternatives than this, whether a keyword fits in
	// place of the token is not known, and the token is not called stray: the expected tokens are listed instead.
	static constexpr idx_t MAX_ALTERNATIVES = 32;
	if (expected.AcceptsIdentifiers()) {
		return false;
	}
	auto &token = tokens.GetToken(error_index);
	if (!IsDroppable(token, grammar.GetKeywordHelper())) {
		return false;
	}
	// An operator that is a value or an operator on its own (%, !) is part of an expression that is incomplete: what
	// the grammar expects in its place says more than calling it unexpected.
	if (token.type == TokenType::OPERATOR && CarriesMeaning(token, grammar, options)) {
		return false;
	}
	if (!EditRepairs(tokens, error_index, EditKind::DELETE, grammar, options)) {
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
		if (alternatives.size() > MAX_ALTERNATIVES) {
			return false;
		}
		for (auto &keyword : alternatives) {
			if (EditRepairs(tokens, error_index, EditKind::REPLACE, grammar, options, keyword)) {
				return false;
			}
		}
	}
	return true;
}

//! What the grammar expects at a position, as a list to display: "BY" or "(", an expression. Empty if there is
//! nothing to name or too much.
string ExpectedList(const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper, bool &single) {
	// Long lists (e.g. every operator that can follow an expression) tell the user nothing: this bounds what is
	// displayed, and a longer list is left out. Nothing is concluded from it.
	static constexpr idx_t MAX_EXPECTED = 8;
	// Every keyword is listed if the list stays short. If it does not, the keywords that a name at this position may
	// be spelled like are left out first: "an identifier" stands for them (the type keywords where a type name fits).
	vector<string> items;
	for (auto with_names : {true, false}) {
		items.clear();
		for (auto &keyword : expected.keywords) {
			if (!with_names && KeywordMayBeName(keyword, expected, keyword_helper)) {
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
		if (items.size() <= MAX_EXPECTED) {
			break;
		}
	}
	if (items.size() > MAX_EXPECTED) {
		// too many literal alternatives - only a sub-grammar label summarises the position well enough
		if (expected.labels.empty() || expected.labels.size() + expected.categories.size() > MAX_EXPECTED) {
			return string();
		}
		items = expected.labels;
		items.insert(items.end(), expected.categories.begin(), expected.categories.end());
	}
	single = items.size() == 1;
	return StringUtil::Join(items, ", ");
}

string DescribeExpected(const ExpectedTokens &expected, const PEGKeywordHelper &keyword_helper) {
	bool single = false;
	auto list = ExpectedList(expected, keyword_helper, single);
	if (list.empty()) {
		return string();
	}
	return (single ? "Expected " : "Expected one of: ") + list;
}

//===--------------------------------------------------------------------===//
// Token-level repairs: the statement is edited as a sequence of tokens and parsed again
//===--------------------------------------------------------------------===//
//! A copy of the tokens of the statement, for the repairs that edit them
vector<MatcherToken> StatementTokens(const TokenIterator &tokens) {
	vector<MatcherToken> result;
	result.reserve(tokens.Size());
	for (idx_t i = 0; i < tokens.Size(); i++) {
		result.push_back(tokens.GetToken(i));
	}
	return result;
}

bool IsKeywordToken(const MatcherToken &token, const PEGKeywordHelper &keyword_helper) {
	return IsWordToken(token) && keyword_helper.IsKeyword(token.text);
}

//! Whether the word at `index` is written again elsewhere in the statement, quoted or not. A word that the statement
//! uses twice is a name it refers to (WITH form AS (...) SELECT a form t), not a keyword that was misspelled or run
//! together with another word. Where the other occurrence is and what scope it is in does not matter: this only
//! ever withholds a suggestion.
bool OccursElsewhere(const vector<MatcherToken> &statement, idx_t index) {
	auto &word = statement[index].text;
	for (idx_t i = 0; i < statement.size(); i++) {
		auto &token = statement[i];
		if (i == index || token.type == TokenType::STRING_LITERAL || token.type == TokenType::COMMENT) {
			continue;
		}
		if (StringUtil::CIEquals(token.text, word) || StringUtil::CIEquals(token.text, "\"" + word + "\"")) {
			return true;
		}
	}
	return false;
}

//! Keywords that make the statement parse once they are written as quoted identifiers.
//! `error_index` and the returned indexes are relative to `statement`.
//! The candidates are the failing token and the one before it (a keyword that starts a clause is consumed first and
//! the parser fails one token later: SELECT order, x). A candidate that makes the statement parse wins; one that only
//! moves the failure further is followed up (SELECT order, group FROM t needs two), up to MAX_QUOTED_KEYWORDS deep.
//! This only establishes that the statement parses with keywords read as names; the hint is about the first of them
//! (see QuoteKeywordHint), and a statement that needs more keywords quoted than the cap gets no quoting hint.
bool FindKeywordsToQuote(const vector<MatcherToken> &statement, idx_t error_index, const CompiledGrammar &grammar,
                         const ParserOptions &options, vector<idx_t> &quoted) {
	// Each keyword that is quoted costs parses of the statement for the keywords behind it. A statement that needs
	// more keywords quoted than this gets no quoting hint.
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

//! The hint for a keyword that the statement parses with as a quoted name. It is conditional: whether a name was
//! meant is not for the parser to say, so quoting is named as what to do if one was, and no statement is suggested.
//! The hint is about the one keyword the parser failed at. If the statement only parsed with the same keyword quoted
//! in a further place (`occurs_again`: SELECT order FROM t GROUP BY order), the hint adds that it is quoted wherever
//! else it is a name: which occurrences those are is not said, and of other keywords nothing is said.
//! `expected_after` is what the grammar expects behind the keyword where the parser read it as one and failed on the
//! token after it (CREATE TABLE t (a INTEGER, UNIQUE INTEGER) expects the column list of a constraint): there the
//! keyword reading is a reading of the statement as well, and both are named.
string QuoteKeywordHint(const MatcherToken &keyword, const string &expected_after, bool occurs_again) {
	auto result = StringUtil::Upper(keyword.text) + " is a keyword";
	if (!expected_after.empty()) {
		result += " (expected after it: " + expected_after + ")";
	}
	result += "; if it is meant as a name here, quote it: \"" + keyword.text + "\"";
	if (occurs_again) {
		result += " (and wherever else it is used as a name)";
	}
	return result;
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
//! token, an empty text removes). A `first` past the statement adds the text behind the last token of the statement,
//! so that a comment behind that token stays behind the text. Token indexes are absolute. An edit is placed by the
//! tokens around it, never by the text between them: text that is added cannot end up inside a comment.
struct TokenEdit {
	idx_t first;
	idx_t last;
	string text;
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

//! What the search for the place of a misplaced clause may spend. The search parses the statement once for every
//! place it tries, so what it costs grows with the length of the statement times the number of clauses in it. Every
//! parse is paid for with the number of tokens that are parsed, and a search that cannot pay stops: what it has not
//! tried is not known, so the moves it found are named and none is suggested.
struct ParseBudget {
	explicit ParseBudget(idx_t tokens_p) : tokens(tokens_p) {
	}
	//! Pays for a parse of `count` tokens. False if that is more than what is left: the parse must not be run, and
	//! the budget stays exhausted.
	bool Spend(idx_t count) {
		if (exhausted || count > tokens) {
			exhausted = true;
			return false;
		}
		tokens -= count;
		return true;
	}
	idx_t tokens;
	bool exhausted = false;
};

//! Whether another query starts in (from, to) of the statement, outside of brackets: the tokens from a keyword that a
//! statement can start with up to `to` are a query of their own (UNION ALL SELECT ...). The grammar is asked: they are
//! one if `repaired`, the statement with a clause moved, still parses with these tokens in parentheses; `shift` is
//! where a token of that range ended up in `repaired`. A clause that was written behind such a query is not moved to
//! the query in front of it, or the other way around.
bool StartsQueryBetween(const vector<MatcherToken> &statement, idx_t from, idx_t to,
                        const vector<MatcherToken> &repaired, int64_t shift, const CompiledGrammar &grammar,
                        const ParserOptions &options, ParseBudget &budget) {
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
		// (out of budget counts as yes: the clause is then not moved)
		if (!budget.Spend(probe.size()) || Recognize(probe, grammar, options, furthest)) {
			return true;
		}
	}
	return false;
}

//! Whether the clause at `boundary` of the statement may be a clause of a set operation as a whole, and not of its
//! last branch (SELECT ... UNION SELECT ... LIMIT 3: the LIMIT is the one of the whole result). The grammar is asked
//! twice. A set operation is there if a keyword a statement can start with follows a keyword, outside of brackets,
//! and the tokens of the group in front of those keywords are a query of their own (in CREATE TABLE x AS SELECT and
//! EXPLAIN SELECT they are not). And the clause can belong to all of it if the statement still parses with the last
//! branch in parentheses up to the clause. `group_start` is the first token of the bracket group the clause is in.
bool MayBelongToSetOperation(const vector<MatcherToken> &statement, idx_t group_start, idx_t boundary,
                             const CompiledGrammar &grammar, const ParserOptions &options, ParseBudget &budget) {
	// The keywords between two branches (UNION ALL BY NAME) are few. If more keywords than this are in front of a
	// branch and no query was found in front of them, a set operation is assumed: the clause is then not moved.
	static constexpr idx_t MAX_OPERATOR_KEYWORDS = 4;
	auto &keyword_helper = grammar.GetKeywordHelper();
	idx_t furthest;
	idx_t depth = 0;
	optional_idx branch;
	for (idx_t i = group_start + 1; i < boundary && i < statement.size(); i++) {
		auto &token = statement[i];
		if (token.type == TokenType::OPERATOR) {
			if (IsOpeningBracket(token)) {
				depth++;
			} else if (IsClosingBracket(token) && depth > 0) {
				depth--;
			}
			continue;
		}
		if (depth > 0 || !IsWordToken(token) || !IsKeywordToken(statement[i - 1], keyword_helper) ||
		    !grammar.IsStatementStart(token.text)) {
			continue;
		}
		idx_t keywords = 0;
		for (idx_t k = i - 1; k > group_start && IsKeywordToken(statement[k], keyword_helper); k--) {
			if (++keywords > MAX_OPERATOR_KEYWORDS) {
				branch = i;
				break;
			}
			vector<MatcherToken> first_query(statement.begin() + NumericCast<int64_t>(group_start),
			                                 statement.begin() + NumericCast<int64_t>(k));
			first_query.emplace_back("", statement[k].offset, TokenType::END_OF_INPUT);
			// (out of budget counts as yes, here and below: the clause is then not moved)
			if (!budget.Spend(first_query.size()) || Recognize(first_query, grammar, options, furthest)) {
				branch = i;
				break;
			}
		}
	}
	if (!branch.IsValid()) {
		return false;
	}
	vector<MatcherToken> probe;
	probe.reserve(statement.size() + 2);
	for (idx_t k = 0; k < statement.size(); k++) {
		if (k == branch.GetIndex()) {
			probe.emplace_back("(", statement[k].offset, TokenType::OPERATOR);
		}
		if (k == boundary) {
			probe.emplace_back(")", statement[k].offset, TokenType::OPERATOR);
		}
		probe.push_back(statement[k]);
	}
	return !budget.Spend(probe.size()) || Recognize(probe, grammar, options, furthest);
}

//! A clause that is valid in this statement, just not at this position: the failing keyword and the tokens after it
//! are moved to an earlier clause boundary (or to the end of the statement), and the move is reported when the
//! result parses. Nothing here knows about SQL clauses - the grammar decides what a clause is and which order is
//! valid. Every move that parses is returned, the nearest one first: the caller suggests the first one only if the
//! others give the same statement (see FindRepairHint). A move is not suggested where the clause may belong to a set
//! operation as a whole: the order of the clauses is then still named, and where the clause goes is left open.
vector<Repair> MisplacedClauseMoves(const vector<MatcherToken> &statement, idx_t error_index,
                                    const CompiledGrammar &grammar, const ParserOptions &options, ParseBudget &budget) {
	// Each place a clause is moved to costs a few parses of the statement. A clause is moved in front of one of the
	// nearest keywords in front of it or in front of another clause of its query, and it ends where one of the next
	// keywords stands. If the query has more clauses in front of the misplaced one or behind it than are tried,
	// whether a move that was found is the only one is not known, and none is suggested. The same holds if the
	// search runs out of its budget, which bounds what these numbers cost in a long statement.
	static constexpr idx_t MAX_NEAREST_TARGETS = 8;
	static constexpr idx_t MAX_TARGETS = 32;
	static constexpr idx_t MAX_SPAN_ENDS = 6;
	vector<Repair> moves;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (error_index >= statement.size() || !IsKeywordToken(statement[error_index], keyword_helper)) {
		return moves;
	}
	idx_t group_start, group_end;
	EnclosingGroup(statement, error_index, group_start, group_end);
	// Only a clause can be in the wrong position: the keyword has to start a clause of the statement (or subquery)
	// it is in, which the grammar knows. An operator or a modifier that fits somewhere else (AND, LIKE, AS, DESC)
	// would be moved into a different expression.
	if (group_start >= statement.size() ||
	    !grammar.IsClauseKeyword(statement[error_index].text, statement[group_start].text, group_start > 0)) {
		return moves;
	}
	auto is_clause = [&](idx_t index) {
		return index == group_start ||
		       grammar.IsClauseKeyword(statement[index].text, statement[group_start].text, group_start > 0);
	};
	bool all_tried = true;
	auto boundaries = ClauseBoundaries(statement, group_start, error_index, keyword_helper);
	std::reverse(boundaries.begin(), boundaries.end());
	vector<idx_t> targets;
	for (idx_t i = 0; i < boundaries.size(); i++) {
		if (i >= MAX_NEAREST_TARGETS && !is_clause(boundaries[i])) {
			continue;
		}
		if (targets.size() == MAX_TARGETS) {
			all_tried = false;
			break;
		}
		targets.push_back(boundaries[i]);
	}
	// the misplaced clause runs to the end of the group, or to one of the next keywords
	vector<idx_t> span_ends {group_end};
	// a clause ends where the next clause starts: a keyword of its expression (the AND of its condition) is no
	// boundary, or only a part of the clause would be moved
	auto later = ClauseBoundaries(statement, error_index + 1, group_end, keyword_helper);
	for (auto boundary : later) {
		const bool clause = is_clause(boundary);
		if (span_ends.size() > MAX_SPAN_ENDS) {
			// a keyword of the clause itself (NULLS, FIRST) is tried as its end while there are few of them; a
			// following clause that is not tried may be where the clause ends
			if (clause) {
				all_tried = false;
				break;
			}
			continue;
		}
		if (clause || !grammar.IsExpressionKeyword(statement[boundary].text)) {
			span_ends.push_back(boundary);
		}
	}
	idx_t furthest;
	// move the clause earlier
	for (auto span_end : span_ends) {
		for (auto target : targets) {
			// A clause goes in front of another clause, or to the start of its query. In front of any other keyword
			// (the AS of an alias) only the nearest place is taken; a further one is no second reading of the
			// statement.
			if (!moves.empty() && !is_clause(target)) {
				continue;
			}
			if (budget.exhausted) {
				break;
			}
			auto repaired = MoveSpan(statement, error_index, span_end, target);
			if (!budget.Spend(repaired.size()) || !Recognize(repaired, grammar, options, furthest)) {
				continue;
			}
			// the keyword the clause was moved in front of must still be a keyword there, not a name that happens
			// to fit after the moved clause (SELECT count(*) OVER FROM t -> FROM t OVER, with OVER as an alias)
			idx_t moved_target = target + (span_end - error_index);
			repaired[moved_target] =
			    MatcherToken("\"" + statement[target].text + "\"", statement[target].offset, TokenType::IDENTIFIER);
			if (!budget.Spend(repaired.size()) || Recognize(repaired, grammar, options, furthest)) {
				continue;
			}
			// the clause stays in its query: between its new and its old place no other query starts (the next branch
			// of a set operation, the query of an INSERT), or it would be moved into a query it was not written in
			repaired = MoveSpan(statement, error_index, span_end, target);
			if (StartsQueryBetween(statement, target, error_index, repaired,
			                       NumericCast<int64_t>(span_end - error_index), grammar, options, budget)) {
				continue;
			}
			auto move = Repair::Edit(RepairKind::MOVE, error_index, span_end, string());
			move.target = target;
			// the clause it was moved in front of may be one of a whole set operation, and so may the moved clause
			move.concrete =
			    all_tried && !MayBelongToSetOperation(repaired, group_start, moved_target, grammar, options, budget);
			moves.push_back(std::move(move));
		}
	}
	// move the clause to the end of the group
	for (idx_t i = 1; i < span_ends.size() && !budget.exhausted; i++) {
		auto repaired = MoveSpan(statement, error_index, span_ends[i], group_end);
		if (budget.Spend(repaired.size()) && Recognize(repaired, grammar, options, furthest) &&
		    !StartsQueryBetween(statement, span_ends[i] - 1, group_end, repaired,
		                        -NumericCast<int64_t>(span_ends[i] - error_index), grammar, options, budget)) {
			auto move = Repair::Edit(RepairKind::MOVE, error_index, span_ends[i], string());
			move.target = group_end;
			// at the end of the group the clause may have become one of a whole set operation
			move.concrete =
			    all_tried && !MayBelongToSetOperation(repaired, group_start, group_end - (span_ends[i] - error_index),
			                                          grammar, options, budget);
			moves.push_back(std::move(move));
		}
	}
	if (budget.exhausted) {
		// places that were not tried may parse as well
		for (auto &move : moves) {
			move.concrete = false;
		}
	}
	return moves;
}

//! Whether the word at `index`, which is taken for the keyword `keyword` misspelled or run together with the next word,
//! may as well be an alias with a comma missing behind it: SELECT a ASS b FROM t is a AS b, or a AS ass, b. The
//! statement parses that way, and it is a reading of the statement if the keyword only belongs to the item it is in.
//! A keyword that starts a clause (the grammar is asked: FROM, WHERE, GROUP BY) is another matter: with the word as
//! an alias the statement would lack the clause that the tokens behind the word are written for (SELECT a, b form t
//! names a table and would have no FROM; FROM t GROUPBY a names a column to group by, which would be a second table).
//! That reading is not counted. The first word of a statement is no alias either.
bool MayBeAliasBeforeComma(const vector<MatcherToken> &statement, idx_t index, const string &keyword,
                           const CompiledGrammar &grammar, const ParserOptions &options) {
	if (index == 0) {
		return false;
	}
	idx_t group_start, group_end;
	EnclosingGroup(statement, index, group_start, group_end);
	if (group_start < statement.size() &&
	    grammar.IsClauseKeyword(keyword, statement[group_start].text, group_start > 0)) {
		return false;
	}
	auto with_comma = statement;
	with_comma.insert(with_comma.begin() + NumericCast<int64_t>(index) + 1,
	                  MatcherToken(",", statement[index].offset, TokenType::OPERATOR));
	idx_t furthest;
	return Recognize(with_comma, grammar, options, furthest);
}

//! A word that is two words run together, split after a leading keyword when that parses.
//! With `respelling_only` only splits that are evident from the spelling are made, and they are tried before any
//! correction: two keywords (GROUPBY, LEFTJOIN, ISNOT), a keyword and a number (BETWEEN6), a keyword and a name
//! written in the other case (FROMlineitem). Any other keyword followed by a name is tried after the corrections,
//! since it is more often a misspelled keyword (ORDR is not OR DR). `expected` is what the grammar accepts at the
//! word: a short keyword is then only split off if it is one of few alternatives there, since many names start
//! with the letters of one (order_id is not OR der_id).
Repair SplitWordHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options, bool respelling_only,
                     optional_ptr<const ExpectedTokens> expected = nullptr) {
	// Each split costs one parse of the statement. A word that can be split in more places than this is not split:
	// whether one split is the only one that parses is then not known.
	static constexpr idx_t MAX_SPLITS = 4;
	// A keyword of up to this many letters is the start of many names: it is only split off where the grammar
	// expects it among at most MAX_SHORT_KEYWORD_ALTERNATIVES keywords. More alternatives mean no split.
	static constexpr idx_t SHORT_KEYWORD = 3;
	static constexpr idx_t MAX_SHORT_KEYWORD_ALTERNATIVES = 8;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index >= statement.size() || !IsWordToken(statement[index]) ||
	    keyword_helper.IsKeyword(statement[index].text)) {
		return Repair();
	}
	auto &text = statement[index].text;
	auto &literals = keyword_helper.GetLiteralTable();
	// the splits that parse: a word that parses when split in two different places is not split (ORDERkey is ORDER
	// key or OR DERkey)
	vector<string> splits;
	idx_t attempts = 0;
	// only a keyword is split off: no split is further in than the longest literal
	for (idx_t split = MinValue<idx_t>(text.size() - 1, literals.MaxLiteralLength()); split >= 2; split--) {
		if (!literals.Lookup(text.data(), split).IsKeyword()) {
			continue;
		}
		auto left = text.substr(0, split);
		if (!IsWordKeyword(left)) {
			continue;
		}
		auto right = text.substr(split);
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
		if (attempts++ >= MAX_SPLITS) {
			return Repair();
		}
		auto attempt = statement;
		attempt[index] = MatcherToken(left, statement[index].offset, TokenType::KEYWORD);
		attempt.insert(attempt.begin() + NumericCast<int64_t>(index) + 1,
		               MatcherToken(right, statement[index].offset + split, right_type));
		idx_t furthest;
		if (Recognize(attempt, grammar, options, furthest)) {
			splits.push_back(left + " " + right);
		}
	}
	if (splits.size() != 1) {
		return Repair();
	}
	auto repair = Repair::Edit(RepairKind::RESPELL, index, index + 1, splits[0]);
	// a word the statement has elsewhere is a name: the split is named and not suggested
	auto keyword = splits[0].substr(0, splits[0].find(' '));
	repair.concrete =
	    !OccursElsewhere(statement, index) && !MayBeAliasBeforeComma(statement, index, keyword, grammar, options);
	return repair;
}

//! A keyword written as two words (GR OUP BY, SELE CT): the two words at `index` are joined when that gives a
//! keyword and the statement parses with it
Repair JoinWordsHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                     const ParserOptions &options) {
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index + 1 >= statement.size() || !IsWordToken(statement[index]) || !IsWordToken(statement[index + 1])) {
		return Repair();
	}
	auto &left = statement[index];
	auto &right = statement[index + 1];
	if (left.offset + left.length == right.offset) {
		// not separated by a space
		return Repair();
	}
	auto joined = left.text + right.text;
	if (!keyword_helper.IsKeyword(joined) || !IsWordKeyword(joined) || joined.size() < 4) {
		return Repair();
	}
	auto attempt = statement;
	attempt[index] = MatcherToken(joined, left.offset, TokenType::KEYWORD);
	attempt.erase(attempt.begin() + NumericCast<int64_t>(index) + 1);
	idx_t furthest;
	if (!Recognize(attempt, grammar, options, furthest)) {
		return Repair();
	}
	auto repair = Repair::Edit(RepairKind::RESPELL, index, index + 2, StringUtil::Upper(joined));
	repair.report_last = index + 1;
	// Two words can be two names as well: if the statement has one of them elsewhere, or parses with a comma between
	// them (SELECT a un ion FROM t: an alias and a column, or UNION), the keyword is named and not suggested.
	auto with_comma = statement;
	with_comma.insert(with_comma.begin() + NumericCast<int64_t>(index) + 1,
	                  MatcherToken(",", right.offset, TokenType::OPERATOR));
	repair.concrete = !OccursElsewhere(statement, index) && !OccursElsewhere(statement, index + 1) &&
	                  !Recognize(with_comma, grammar, options, furthest);
	return repair;
}

//! Two operator tokens that form one operator when written together (> =, < >, : :), when that parses: the operator
//! is named, without a suggested statement
Repair MergeOperatorsHint(const vector<MatcherToken> &statement, idx_t index, const CompiledGrammar &grammar,
                          const ParserOptions &options) {
	if (index == 0 || index >= statement.size()) {
		return Repair();
	}
	auto &left = statement[index - 1];
	auto &right = statement[index];
	if (left.type != TokenType::OPERATOR || right.type != TokenType::OPERATOR) {
		return Repair();
	}
	auto merged = left.text + right.text;
	if (grammar.GetKeywordHelper().LookupKeyword(merged).LiteralId() == 0) {
		// not an operator the grammar spells out
		return Repair();
	}
	auto attempt = statement;
	attempt[index - 1] = MatcherToken(merged, left.offset, TokenType::OPERATOR);
	attempt.erase(attempt.begin() + NumericCast<int64_t>(index));
	idx_t furthest;
	if (!Recognize(attempt, grammar, options, furthest)) {
		return Repair();
	}
	if (left.text == right.text) {
		// the same operator twice (> >): it may also have been typed once too often, which means something else
		auto single = statement;
		single.erase(single.begin() + NumericCast<int64_t>(index));
		if (Recognize(single, grammar, options, furthest)) {
			return Repair::Describe("\"" + left.text + "\" is written twice: once too often, or \"" + merged +
			                            "\" written apart",
			                        index - 1);
		}
	}
	// The operator is named and not suggested: two operators in a row can as well lack the operand between them
	// (a - > b is a -> b or a - x > b, f(a = > 1) is f(a => 1) or a comparison), and an operand fits between any two
	// operators that each stand between operands.
	auto repair = Repair::Edit(RepairKind::RESPELL, index - 1, index + 1, merged);
	repair.concrete = false;
	return repair;
}

//! How far into a statement a failure can be for the statement to lack the keyword it starts with
constexpr idx_t MAX_STATEMENT_START_DISTANCE = 3;

//! The statement does not begin with anything a statement can begin with, and fails right there. If exactly one
//! of the keywords that start a statement makes it parse, that keyword is missing (a AS (...) SELECT ... lacks WITH).
//! Unless the statement also parses without its first word or with a keyword in its place: the word may then be
//! text in front of the statement, or stand for the keyword.
Repair NotAStatementHint(const vector<MatcherToken> &statement, idx_t error_index, const CompiledGrammar &grammar,
                         const ParserOptions &options, const ExpectedTokens &statement_starts) {
	// Each keyword a statement can start with costs one parse of the statement. With more of them than this, whether
	// a keyword is the only one that fits is not known, and none is named.
	static constexpr idx_t MAX_KEYWORDS = 128;
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (statement.empty() || error_index > MAX_STATEMENT_START_DISTANCE || !IsWordToken(statement[0]) ||
	    grammar.IsStatementStart(statement[0].text)) {
		return Repair();
	}
	// a word that can be a name: reserved keywords have their own messages (a statement cannot start with WHERE)
	auto name_mask = keyword_helper.GetIdentifierMask(SuggestionState::SUGGEST_VARIABLE);
	if (keyword_helper.IsKeyword(statement[0].text) &&
	    !keyword_helper.LookupKeyword(statement[0].text).HasAnyFlags(name_mask)) {
		return Repair();
	}
	vector<string> candidates;
	for (auto &keyword : statement_starts.keywords) {
		if (IsWordKeyword(keyword)) {
			candidates.push_back(keyword);
		}
	}
	if (candidates.size() > MAX_KEYWORDS) {
		return Repair();
	}
	idx_t furthest;
	// the statement without its first word is another reading: the word may be text in front of the statement
	vector<MatcherToken> without_first(statement.begin() + 1, statement.end());
	if (Recognize(without_first, grammar, options, furthest)) {
		return Repair();
	}
	vector<string> repairs;
	for (auto &keyword : candidates) {
		auto attempt = statement;
		attempt[0] = MatcherToken(keyword, statement[0].offset, TokenType::KEYWORD);
		if (Recognize(attempt, grammar, options, furthest)) {
			return Repair();
		}
		attempt.insert(attempt.begin() + 1, statement[0]);
		if (Recognize(attempt, grammar, options, furthest)) {
			repairs.push_back(keyword);
			if (repairs.size() > 1) {
				return Repair();
			}
		}
	}
	if (repairs.size() == 1) {
		return Repair::Edit(RepairKind::INSERT, 0, 0, repairs[0]);
	}
	return Repair();
}

//! A hint for the syntax error and the tokens it is about.
struct SyntaxHint {
	SyntaxHint(string text_p, idx_t index_p) : text(std::move(text_p)), index(index_p), last_index(index_p) {
	}

	string text;
	//! The token the error is reported at, and the last token of the reported range
	idx_t index;
	idx_t last_index;
	//! The recovery rule that provided the hint, if one did
	string recovery_rule;
	//! The repairs the hint proposes: alternatives, each a list of edits. A hint without repairs describes the error.
	//! What a hint says to write is only shown after the repaired statement parsed (see VerifyHint).
	vector<vector<TokenEdit>> repairs;
	//! Whether the repairs are suggested. A hint that only describes the error keeps the repair it was found with
	//! until that repair has been parsed (see VerifyHint); no statement is reported for it.
	bool concrete = true;
	//! For a recovery rule: how each repair is worded (write X, remove Y); the text is then only the prose
	vector<string> repair_phrases;
	//! The repaired statements that parsed, in the order of the repairs
	vector<string> suggested_statements;
	//! Why repairs were not shown, if they were not
	string suppressed;
	//! Whether the repairs have been parsed (see VerifyHint)
	bool verified = false;

	//! Whether the hint names a repair that parses and that is not suggested
	bool names_repair = false;
	//! The kind of statement the first suggested statement is
	StatementType statement_type = StatementType::INVALID_STATEMENT;

	SyntaxHint &Replace(idx_t first, idx_t last, string replacement) {
		repairs.push_back({TokenEdit {first, last, std::move(replacement)}});
		return *this;
	}
};

//! The hint for a repair: how it reads, and the edits of the statement that it stands for. This is the one place
//! where a repair is put into words. A repair that is not suggested (Repair::concrete) reads the same - it names
//! what is missing, unexpected or out of place - and comes without a statement.
SyntaxHint RepairHint(const Repair &repair, const vector<MatcherToken> &statement, optional_ptr<const string> source) {
	D_ASSERT(repair.Found());
	SyntaxHint hint(string(), repair.report_first.IsValid() ? repair.report_first.GetIndex() : repair.first);
	if (repair.report_last.IsValid()) {
		hint.last_index = repair.report_last.GetIndex();
	}
	hint.concrete = repair.concrete;
	switch (repair.kind) {
	case RepairKind::DESCRIPTION:
		hint.text = repair.text;
		break;
	case RepairKind::INSERT:
		hint.text = "Missing \"" + repair.text + "\"";
		hint.Replace(repair.first, repair.first, repair.text);
		break;
	case RepairKind::RESPELL:
	case RepairKind::CORRECT:
		hint.text = "Did you mean \"" + repair.text + "\"?";
		hint.Replace(repair.first, repair.last, repair.text);
		break;
	case RepairKind::REMOVE:
		hint.text = "Unexpected \"" + statement[repair.first].text + "\"";
		hint.Replace(repair.first, repair.last, string());
		break;
	case RepairKind::MOVE: {
		vector<TokenEdit> edits;
		edits.push_back({repair.first, repair.last, string()});
		edits.push_back({repair.target, repair.target, TokenRangeText(statement, repair.first, repair.last, source)});
		hint.repairs.push_back(std::move(edits));
		// moved in front of an earlier clause, or behind the clause that followed it
		if (repair.target < repair.first) {
			hint.text =
			    ClauseName(statement, repair.first) + " must come before " + ClauseName(statement, repair.target);
		} else {
			hint.text = ClauseName(statement, repair.first) + " must come after " + ClauseName(statement, repair.last);
		}
		break;
	}
	default:
		break;
	}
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
	//! Where the tokens end that a replacement of the rule replaces: span_end, or the start of what follows & in the
	//! span
	idx_t replace_end = 0;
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

//! The search for the recovery rule of the grammar that applies to a failure (see RecoveryGrammar).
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
	                   const ParserOptions &options_p, optional_ptr<const string> source_p)
	    : statement(statement_p), error_index(error_index_p), grammar(grammar_p), options(options_p), source(source_p) {
	}

	//! The best regular or fallback rule that applies, as a hint. Returns false if none does.
	bool Find(bool fallback, SyntaxHint &result) {
		RecoveryMatch best;
		Search(fallback, best);
		return BuildHint(best, result);
	}

	//! Every match of a rule, for a search that was created with the last token of the statement as the failing
	//! token: what Find considers when the parser fails on a token of the offending span of the match (on any token
	//! from there on, for a rule that is anchored to the start of the statement). See
	//! PEGSyntaxError::MatchRecoveryRules.
	void FindAll(vector<RecoveryMatch> &result) {
		D_ASSERT(error_index + 1 == statement.size());
		all_matches = result;
		RecoveryMatch best;
		Search(false, best);
		Search(true, best);
		all_matches = nullptr;
	}

private:
	//! Tries the regular or the fallback rules at the tokens they can start at
	void Search(bool fallback, RecoveryMatch &best) {
		Initialize();
		// In which order rules and tokens are tried does not matter: of two matches the longer one wins, then the
		// rule declared first, then the one that starts first, and no two matches tie in all three.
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
	}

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

	void Initialize() {
		if (initialized) {
			return;
		}
		initialized = true;
		recovery = grammar.GetRecoveryGrammar();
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
			if (i == rule.replace_end) {
				match.replace_end = position;
			}
			idx_t element_start = position;
			if (position >= statement.size() ||
			    !MatchAt(rule_matchers.elements[i].get(), match_state.iterator, position, match_state.context)) {
				return;
			}
			match.elements.emplace_back(element_start, position);
		}
		match.span_end = position;
		if (rule.replace_end >= rule_matchers.elements.size()) {
			match.replace_end = position;
		}
		if (all_matches) {
			// the match applies to a failure on one of the tokens of its span, if it has any
			if (match.span_end > match.span_start || rule.at_statement_start) {
				match.rule = rule_index;
				all_matches->push_back(std::move(match));
			}
			return;
		}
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

	//! A message or replacement of the rule: a piece of it can be followed by what an element of the pattern matched
	string Expand(const vector<RecoveryTextPiece> &text, const RecoveryMatch &best) const {
		string expanded;
		for (auto &piece : text) {
			expanded += piece.text;
			if (piece.element == 0) {
				continue;
			}
			D_ASSERT(piece.element <= best.elements.size());
			auto &range = best.elements[piece.element - 1];
			// an element that matched the end of the statement did not match text to write: the semicolon stays
			// where it is
			idx_t last = range.second;
			while (last > range.first && last <= statement.size() &&
			       statement[last - 1].type == TokenType::TERMINATOR) {
				last--;
			}
			expanded += TokenRangeText(statement, range.first, last, source);
		}
		return expanded;
	}

	bool BuildHint(const RecoveryMatch &best, SyntaxHint &result) const {
		if (!best.rule.IsValid()) {
			return false;
		}
		auto &rule = recovery->rules[best.rule.GetIndex()];
		result = SyntaxHint(Expand(rule.message, best), best.span_start);
		// what follows & in the span is not part of the mistake
		result.last_index = best.replace_end - 1;
		// What the rule proposes to write is not part of its message: the replacements become edits of the statement,
		// and each is only shown once the statement it gives has parsed.
		for (auto &replacement : rule.replacements) {
			idx_t first = replacement.whole_match ? best.start : best.span_start;
			auto text = Expand(replacement.text, best);
			// an element that matched nothing leaves a space behind
			StringUtil::Trim(text);
			vector<TokenEdit> edits;
			edits.push_back({first, best.replace_end, text});
			string phrase;
			if (!text.empty()) {
				phrase = "write " + text;
			}
			if (text.empty()) {
				phrase = "remove " + TokenRangeText(statement, first, best.replace_end, source);
			}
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
	//! Set while every match is collected (see FindAll)
	optional_ptr<vector<RecoveryMatch>> all_matches;
};

void VerifyHint(SyntaxHint &hint, const TokenIterator &tokens, const CompiledGrammar &grammar,
                const ParserOptions &options);

Repair KeywordChoiceHint(const TokenIterator &tokens, idx_t index, const ExpectedTokens &expected,
                         const CompiledGrammar &grammar, const ParserOptions &options);

bool StatementMeaning(const TokenIterator &tokens, const vector<TokenEdit> &edits, const CompiledGrammar &grammar,
                      const ParserOptions &options, string &result, idx_t &unprintable);

SyntaxHint FindRepairHint(const TokenIterator &tokens, idx_t error_index, const CompiledGrammar &grammar,
                          const ParserOptions &options, const vector<MatcherToken> &statement,
                          const ExpectedTokens &expected, RecoveryRuleSearch &recovery_rules, bool keyword_may_be_name);

//! The most specific hint for the failure at `error_index`, tried from the most to the least confident kind.
SyntaxHint FindHint(const TokenIterator &tokens, idx_t error_index, const CompiledGrammar &grammar,
                    const ParserOptions &options) {
	// token-level repairs work on a copy of the statement's tokens, indexed from its start
	auto statement = StatementTokens(tokens);
	auto &error_token = tokens.GetToken(error_index);
	const bool at_end = IsEndOfInput(error_token);
	// a word written twice comes first: a keyword that says nothing the second time is the repair least likely to
	// change what the statement means, and any other repeated word is named before a rule reads it as something else
	// (repeated punctuation waits, since two operator tokens can also be one operator written apart)
	if (!at_end) {
		auto repeated = FindRepeatedToken(tokens, error_index, grammar, options);
		if (repeated.Found() && IsWordToken(tokens.GetToken(repeated.first))) {
			return RepairHint(repeated, statement, tokens.Source());
		}
	}
	// a recovery rule of the grammar knows this mistake: its message beats any other repair. A closing bracket that
	// closes nothing, and without which the statement parses, is the mistake itself: a rule would read it as the end
	// of a clause or of a query in brackets, and describe as missing there what follows the bracket.
	const bool rules_apply =
	    !ClosesNoBracket(tokens, error_index) || !EditRepairs(tokens, error_index, EditKind::DELETE, grammar, options);
	RecoveryRuleSearch recovery_rules(statement, error_index, grammar, options, tokens.Source());
	SyntaxHint recovery_hint(string(), error_index);
	if (rules_apply && recovery_rules.Find(false, recovery_hint)) {
		return recovery_hint;
	}
	auto expected = ComputeExpectedTokens(tokens, error_index, grammar, options);
	vector<idx_t> quoted;
	if (!FindKeywordsToQuote(statement, error_index, grammar, options, quoted)) {
		return FindRepairHint(tokens, error_index, grammar, options, statement, expected, recovery_rules, false);
	}
	// The statement is recognized with keywords written as quoted names. That only counts if the statement parses in
	// full that way: the gate every suggestion passes decides. The quoted statement is parsed and never suggested.
	SyntaxHint quoting(string(), quoted[0]);
	vector<TokenEdit> edits;
	for (auto index : quoted) {
		edits.push_back({index, index + 1, "\"" + statement[index].text + "\""});
	}
	quoting.repairs.push_back(std::move(edits));
	VerifyHint(quoting, tokens, grammar, options);
	if (quoting.suggested_statements.empty()) {
		return FindRepairHint(tokens, error_index, grammar, options, statement, expected, recovery_rules, false);
	}
	// Whether a name is what was meant is not for the parser to say: a column or a table of that name may not exist,
	// the keyword may be one and the statement broken around it, and the same word may be a name elsewhere in the
	// statement. A repair that parses and a recovery rule explain the failure without assuming a name, and so does a
	// statement that parses with a name put in front of the failing token: an operand is missing there, which the
	// expected tokens say. Otherwise quoting is named as what to do if a name is meant.
	auto other = FindRepairHint(tokens, error_index, grammar, options, statement, expected, recovery_rules, true);
	VerifyHint(other, tokens, grammar, options);
	if (!other.suggested_statements.empty() || other.names_repair || !other.recovery_rule.empty()) {
		return other;
	}
	// A statement that sets an option has no columns or tables: what it takes is a value (SET x = on), and a keyword
	// that parses as a quoted name there is not a reference to anything.
	if (quoting.statement_type == StatementType::SET_STATEMENT ||
	    quoting.statement_type == StatementType::PRAGMA_STATEMENT) {
		return other;
	}
	auto with_operand = statement;
	with_operand.insert(with_operand.begin() + NumericCast<int64_t>(error_index),
	                    MatcherToken("\"operand\"", error_token.offset, TokenType::IDENTIFIER));
	idx_t furthest;
	if (Recognize(with_operand, grammar, options, furthest)) {
		return other;
	}
	// The hint names the keyword at the failing position: the failing token, or the token in front of it that the
	// parser read as a keyword. In the second case the statement continues as the keyword expects up to there, and
	// what the grammar expects behind the keyword is named along with the quoting.
	const idx_t keyword_index = quoted[0];
	string expected_after;
	if (keyword_index < error_index) {
		bool single = false;
		expected_after = ExpectedList(expected, grammar.GetKeywordHelper(), single);
	}
	// the statement only parsed with the same keyword quoted in a further place
	bool occurs_again = false;
	for (idx_t i = 1; i < quoted.size(); i++) {
		occurs_again = occurs_again || StringUtil::CIEquals(statement[quoted[i]].text, statement[keyword_index].text);
	}
	return SyntaxHint(QuoteKeywordHint(statement[keyword_index], expected_after, occurs_again), keyword_index);
}

//! The repairs that are tried once no recovery rule knows the mistake.
//! `keyword_may_be_name`: the statement parses with a keyword written as a quoted name. Only the most certain repairs
//! are tried then, since moving or replacing keywords around it is guesswork.
SyntaxHint FindRepairHint(const TokenIterator &tokens, idx_t error_index, const CompiledGrammar &grammar,
                          const ParserOptions &options, const vector<MatcherToken> &statement,
                          const ExpectedTokens &expected, RecoveryRuleSearch &recovery_rules,
                          bool keyword_may_be_name) {
	const bool conservative = keyword_may_be_name;
	auto &error_token = tokens.GetToken(error_index);
	const bool at_end = IsEndOfInput(error_token);
	auto source = tokens.Source();
	// lexer-level repairs: two words run together, one operator written as two. They only respell what was
	// written, so they come before corrections that replace a word (ISNOT -> IS NOT, not NOT)
	// (The matcher stops at the token it cannot continue with, which is the misspelled token or at most two tokens
	// behind it, when the token itself was still read as a name or an alias. These loops look that far and no
	// further: a token outside that window gets no respelling, and the error is described.)
	for (idx_t back = 0; back < 2 && back <= error_index; back++) {
		auto split = SplitWordHint(statement, error_index - back, grammar, options, true);
		if (split.Found()) {
			return RepairHint(split, statement, source);
		}
	}
	for (idx_t back = 0; back < 3 && back <= error_index; back++) {
		auto joined = JoinWordsHint(statement, error_index - back, grammar, options);
		if (joined.Found()) {
			return RepairHint(joined, statement, source);
		}
	}
	for (idx_t ahead = 0; ahead < 2; ahead++) {
		auto merged = MergeOperatorsHint(statement, error_index + ahead, grammar, options);
		if (merged.Found()) {
			return RepairHint(merged, statement, source);
		}
	}

	// (a word the statement has elsewhere is a name: the keyword it is spelled like is named and not suggested)
	if (!at_end && IsWordToken(error_token)) {
		auto correction = KeywordCorrectionHint(tokens, error_index, expected, grammar, options);
		if (correction.Found()) {
			if (correction.kind == RepairKind::CORRECT) {
				correction.concrete = correction.concrete && !OccursElsewhere(statement, error_index) &&
				                      !MayBeAliasBeforeComma(statement, error_index, correction.text, grammar, options);
			}
			return RepairHint(correction, statement, source);
		}
	}

	// a misspelled keyword or a missing comma often hides one token earlier, in a word taken as an alias
	const bool previous_is_word = error_index > 0 && IsWordToken(tokens.GetToken(error_index - 1)) &&
	                              !grammar.GetKeywordHelper().IsKeyword(tokens.GetToken(error_index - 1).text);
	ExpectedTokens previous_expected;
	if (previous_is_word) {
		previous_expected = ComputeExpectedTokens(tokens, error_index - 1, grammar, options);
		auto correction = KeywordCorrectionHint(tokens, error_index - 1, previous_expected, grammar, options);
		if (correction.Found()) {
			if (correction.kind == RepairKind::CORRECT) {
				correction.concrete =
				    correction.concrete && !OccursElsewhere(statement, error_index - 1) &&
				    !MayBeAliasBeforeComma(statement, error_index - 1, correction.text, grammar, options);
			}
			return RepairHint(correction, statement, source);
		}
	}

	// a keyword run together with the name or number after it
	if (!at_end) {
		auto split = SplitWordHint(statement, error_index, grammar, options, false, &expected);
		if (split.Found()) {
			return RepairHint(split, statement, source);
		}
		if (previous_is_word) {
			split = SplitWordHint(statement, error_index - 1, grammar, options, false, &previous_expected);
			if (split.Found()) {
				return RepairHint(split, statement, source);
			}
		}
	}

	if (!at_end) {
		auto repeated = FindRepeatedToken(tokens, error_index, grammar, options);
		if (repeated.Found()) {
			return RepairHint(repeated, statement, source);
		}
	}

	// two keywords of which only one can stay
	if (!at_end) {
		auto choice = KeywordChoiceHint(tokens, error_index, expected, grammar, options);
		if (choice.Found()) {
			auto hint = RepairHint(choice, statement, source);
			hint.suppressed = "the statement has more than one repair";
			return hint;
		}
	}

	auto missing = MissingTokenHint(tokens, error_index, expected, grammar, options);
	if (missing.Found()) {
		return RepairHint(missing, statement, source);
	}

	// A token the statement parses without is named, and removing it is not suggested: it was written for a reason,
	// and what it stood for may be missing once it is gone.
	if (!at_end && IsStrayToken(tokens, error_index, expected, grammar, options)) {
		auto stray = UnexpectedToken(tokens, error_index);
		stray.concrete = false;
		return RepairHint(stray, statement, source);
	}
	// A closing bracket that closes nothing, and without which the statement parses, is named also where a name or
	// an expression would fit (SELECT 1)): nothing that could be missing in front of it makes it close a bracket.
	if (!at_end && ClosesNoBracket(tokens, error_index) &&
	    EditRepairs(tokens, error_index, EditKind::DELETE, grammar, options)) {
		return RepairHint(UnexpectedToken(tokens, error_index), statement, source);
	}

	if (!at_end && !conservative) {
		// a clause in the wrong position
		// The search and the comparison of what it finds parse at most this many tokens. A statement of a hundred
		// tokens is parsed for every place that is tried; a statement of thousands of tokens only for the nearest
		// places, which bounds the time an error takes whatever the length of the statement is.
		static constexpr idx_t MAX_PARSED_TOKENS = 16384;
		// (comparing two moves parses, transforms and writes back each statement: it is charged as this many parses)
		static constexpr idx_t MEANING_COST = 3;
		ParseBudget budget(MAX_PARSED_TOKENS);
		auto moves = MisplacedClauseMoves(statement, error_index, grammar, options, budget);
		if (!moves.empty()) {
			// The nearest move is named. It is suggested if it is the only one, or if every other move that parses
			// gives the same statement (SELECT a WHERE b FROM t: FROM in front of WHERE, or in front of SELECT). A
			// clause that fits in two places and means something else in each (the WHERE of INSERT ... SELECT ... ON
			// CONFLICT (a) DO NOTHING WHERE ...) is not moved for the user.
			auto hint = RepairHint(moves[0], statement, source);
			idx_t unprintable = 0;
			string meaning;
			if (hint.concrete && moves.size() > 1 &&
			    (!budget.Spend(MEANING_COST * statement.size()) ||
			     !StatementMeaning(tokens, hint.repairs[0], grammar, options, meaning, unprintable))) {
				hint.concrete = false;
			}
			for (idx_t i = 1; i < moves.size() && hint.concrete; i++) {
				auto other = RepairHint(moves[i], statement, source);
				string other_meaning;
				hint.concrete =
				    budget.Spend(MEANING_COST * statement.size()) &&
				    StatementMeaning(tokens, other.repairs[0], grammar, options, other_meaning, unprintable) &&
				    other_meaning == meaning;
			}
			return hint;
		}
	}

	// a statement without the keyword it starts with
	// (cheap checks first: the keywords a statement can start with are only collected for a statement that fails
	// within its first tokens and does not start with one of them)
	if (!at_end && !conservative && error_index <= MAX_STATEMENT_START_DISTANCE && IsWordToken(statement[0]) &&
	    !grammar.IsStatementStart(statement[0].text)) {
		auto statement_starts = error_index == 0 ? expected : ComputeExpectedTokens(tokens, 0, grammar, options);
		auto not_a_statement = NotAStatementHint(statement, error_index, grammar, options, statement_starts);
		if (not_a_statement.Found()) {
			return RepairHint(not_a_statement, statement, source);
		}
	}

	// the general recovery rules, for failures that no repair explains: they are only searched here, since most
	// failures are explained before
	SyntaxHint recovery_hint(string(), error_index);
	if (recovery_rules.Find(true, recovery_hint)) {
		return recovery_hint;
	}

	if (at_end) {
		return {IncompleteStatementHint(tokens, error_index, expected, grammar.GetKeywordHelper()), error_index};
	}
	// A comma makes the statement parse, but the word in front of it may be an alias, so the comma may as well
	// belong one word earlier (SELECT a b c): the comma is named and no statement is suggested. In front of an
	// operator it is not named: an operator continues an expression, it does not start the next item of a list.
	if (error_token.type != TokenType::OPERATOR && expected.HasKeyword(",") &&
	    EditRepairs(tokens, error_index, EditKind::INSERT, grammar, options, ",")) {
		return {"Missing \",\"", error_index};
	}
	// A word in front of an operator was read as an alias and may start the next item (SELECT a count(*), SELECT
	// t.a t.b, SELECT a b + 1). The comma is named in front of that word if the statement parses with it.
	if (previous_is_word && error_token.type == TokenType::OPERATOR && previous_expected.HasKeyword(",") &&
	    EditRepairs(tokens, error_index - 1, EditKind::INSERT, grammar, options, ",")) {
		return {"Missing \",\"", error_index - 1};
	}
	// The statement starts with a token that no statement starts with and parses without it. The token is named and
	// no statement is suggested: an operator may be what is left of something that is missing in front of it
	if (error_index == 0 && !expected.AcceptsIdentifiers() && IsDroppable(error_token, grammar.GetKeywordHelper()) &&
	    EditRepairs(tokens, error_index, EditKind::DELETE, grammar, options)) {
		return {"Unexpected \"" + error_token.text + "\"", error_index};
	}
	return {DescribeExpected(expected, grammar.GetKeywordHelper()), error_index};
}

//! The token behind the last token of the statement that starts at `statement_start`: its terminator, or the end of
//! the input
idx_t StatementEnd(const TokenIterator &tokens, idx_t statement_start = 0) {
	idx_t statement_end = statement_start;
	while (statement_end < tokens.Size() && tokens.GetToken(statement_end).type != TokenType::TERMINATOR &&
	       !IsEndOfInput(tokens.GetToken(statement_end))) {
		statement_end++;
	}
	return statement_end;
}

//! Where the text of the statement is in the query text: from its first token up to its semicolon or the end of the
//! query text, without the white space in front of that. A comment behind the last token is part of it.
void StatementTextRange(const TokenIterator &tokens, idx_t &begin, idx_t &end) {
	auto source = tokens.Source();
	D_ASSERT(source);
	const idx_t statement_end = StatementEnd(tokens);
	begin = MinValue<idx_t>(tokens.GetToken(0).offset, source->size());
	end = statement_end < tokens.Size() ? tokens.GetToken(statement_end).offset : source->size();
	end = MaxValue<idx_t>(MinValue<idx_t>(end, source->size()), begin);
	while (end > begin && StringUtil::CharacterIsSpace((*source)[end - 1])) {
		end--;
	}
}

//! The text of the statement that a rule can take: with its terminator, unless another statement follows. There the
//! terminator ends the statement, and a rule that takes it does not parse.
string StatementTextToMatch(const TokenIterator &tokens, bool statement_follows) {
	auto source = tokens.Source();
	D_ASSERT(source);
	idx_t begin, end;
	StatementTextRange(tokens, begin, end);
	const idx_t statement_end = StatementEnd(tokens);
	if (!statement_follows && statement_end < tokens.Size() &&
	    tokens.GetToken(statement_end).type == TokenType::TERMINATOR) {
		auto &terminator = tokens.GetToken(statement_end);
		end = MaxValue<idx_t>(MinValue<idx_t>(terminator.offset + terminator.length, source->size()), end);
	}
	return source->substr(begin, end - begin);
}

//! A statement with edits applied
struct EditedText {
	//! The text of the statement; empty if the edits cannot be applied
	string text;
	//! The offset in the text behind the last edit that replaces something
	idx_t edited_until = 0;
	//! The edits in the order of the text, with the tokens each one stands for: [first, last) of the statement
	vector<TokenEdit> applied;
	idx_t statement_end = 0;
};

//! Applies the edits to the text of the statement. Every edit is placed by the tokens around it: a replacement covers
//! the text from the first to the last token it replaces, an insertion goes right in front of a token, and text that
//! is added behind a token goes right behind it - in front of a comment that follows the token, never inside one.
EditedText ApplyEdits(const TokenIterator &tokens, const vector<TokenEdit> &edits) {
	EditedText edited;
	auto source = tokens.Source();
	if (!source) {
		return edited;
	}
	const idx_t statement_end = StatementEnd(tokens);
	edited.statement_end = statement_end;
	idx_t begin, end;
	StatementTextRange(tokens, begin, end);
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
		if (edit.first >= statement_end && first > 0) {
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
			// what is added at the end of the statement can clash with anything in it: only an edit that replaces
			// or inserts in place marks where the replacement itself ends
			edited.edited_until = result.size();
		}
		position = edit.end;
		edited.applied.push_back({edit.first, edit.last, std::move(edit.text)});
	}
	result += source->substr(position, end - position);
	// what was removed or moved away from the end of the statement leaves no white space behind
	while (!result.empty() && StringUtil::CharacterIsSpace(result.back())) {
		result.pop_back();
	}
	edited.edited_until = MinValue<idx_t>(edited.edited_until, result.size());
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
bool EditedTokensMatch(const TokenIterator &edited_tokens, const TokenIterator &tokens, const EditedText &edited,
                       const CompiledGrammar &grammar) {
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
	idx_t index = 0;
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

//! Whether an exception is one the tokenizer and the transformer reject a text with that is not a valid statement:
//! a ParserException, a NotImplementedException for syntax that is not supported, a CatalogException for a name that
//! cannot stand where it does (a column name used twice), and for a value that does not fit where it stands an
//! InvalidInputException, a BinderException, or the ConversionException or OutOfRangeException of a cast. Anything
//! else (an internal error, an interrupt, running out of memory) is not about the statement and is not for this file
//! to handle.
bool RejectsStatement(const Exception &exception) {
	switch (ErrorData(exception).Type()) {
	case ExceptionType::PARSER:
	case ExceptionType::NOT_IMPLEMENTED:
	case ExceptionType::INVALID_INPUT:
	case ExceptionType::BINDER:
	case ExceptionType::CATALOG:
	case ExceptionType::CONVERSION:
	case ExceptionType::OUT_OF_RANGE:
		return true;
	default:
		return false;
	}
}

//! Parses the edited statement the way the parser does - tokenizer, grammar and transformer of this connection - and
//! tells whether it parses as what the edits mean. A failure behind the last edit is an error the edit is not about.
//! With `parsed` the statement is returned.
ParseOutcome ParseSuggestion(const EditedText &edited, const TokenIterator &tokens, const CompiledGrammar &grammar,
                             const ParserOptions &options, optional_ptr<unique_ptr<SQLStatement>> parsed = nullptr) {
	if (edited.text.empty()) {
		return ParseOutcome::FAILS_IN_EDIT;
	}
	auto &sql = edited.text;
	try {
		ParserTokenizerBehavior behavior(sql);
		grammar.GetTokenizer().TokenizeInput(behavior);
		TokenIterator token_iterator(behavior);
		if (!token_iterator.Current()) {
			return ParseOutcome::FAILS_IN_EDIT;
		}
		if (!EditedTokensMatch(token_iterator, tokens, edited, grammar)) {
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
		if (parsed) {
			*parsed = std::move(statement);
		}
		return ParseOutcome::PARSES;
	} catch (const Exception &exception) {
		if (!RejectsStatement(exception)) {
			throw;
		}
		// the tokenizer or the transformer rejects the statement: such an error has no position to compare
		return ParseOutcome::FAILS_LATER;
	}
}

//! What the statement with the edits applied means, as far as the parser can tell: the statement it parses to,
//! written back. Two edited statements with the same text here are the same statement. Returns false if the edited
//! statement does not parse. A statement that cannot be written back (not every kind of statement can) is like no
//! other: it gets a text of its own, numbered by `unprintable`.
bool StatementMeaning(const TokenIterator &tokens, const vector<TokenEdit> &edits, const CompiledGrammar &grammar,
                      const ParserOptions &options, string &result, idx_t &unprintable) {
	unique_ptr<SQLStatement> parsed;
	auto outcome = ParseSuggestion(ApplyEdits(tokens, edits), tokens, grammar, options, &parsed);
	if (outcome != ParseOutcome::PARSES || !parsed) {
		return false;
	}
	try {
		result = parsed->ToString();
	} catch (const Exception &exception) {
		if (!RejectsStatement(exception)) {
			throw;
		}
		result = "?" + to_string(unprintable++);
	}
	return true;
}

//! A keyword that fails behind another keyword: if the statement parses without either one of the two, and the two
//! statements differ, the keywords exclude each other (FULL LEFT JOIN: FULL JOIN or LEFT JOIN; ASC DESC; NULLS FIRST
//! LAST). The hint says so and suggests neither. This only holds where no operand fits at the failing keyword
//! (LIMIT OFFSET 5 lacks a number), if the keyword in front cannot be a name where it stands - a keyword that was
//! read as an alias there (FROM t USE INDEX) is not one of two keywords to choose from - and if the failing keyword
//! fits in its place.
Repair KeywordChoiceHint(const TokenIterator &tokens, idx_t index, const ExpectedTokens &expected,
                         const CompiledGrammar &grammar, const ParserOptions &options) {
	auto &keyword_helper = grammar.GetKeywordHelper();
	if (index == 0 || index >= tokens.Size() || expected.AcceptsIdentifiers()) {
		return Repair();
	}
	auto &keyword = tokens.GetToken(index);
	auto &previous = tokens.GetToken(index - 1);
	if (!IsKeywordToken(keyword, keyword_helper) || !IsKeywordToken(previous, keyword_helper) ||
	    StringUtil::CIEquals(previous.text, keyword.text)) {
		return Repair();
	}
	auto previous_expected = ComputeExpectedTokens(tokens, index - 1, grammar, options);
	if (previous_expected.AcceptsIdentifiers() &&
	    KeywordMayBeName(StringUtil::Upper(previous.text), previous_expected, keyword_helper)) {
		return Repair();
	}
	// the two are alternatives if the grammar takes the failing keyword where the one in front of it stands
	if (!previous_expected.HasKeyword(StringUtil::Upper(keyword.text))) {
		return Repair();
	}
	idx_t unprintable = 0;
	auto meaning = [&](const vector<TokenEdit> &edits, string &result) {
		return StatementMeaning(tokens, edits, grammar, options, result, unprintable);
	};
	string without_keyword;
	string without_previous;
	if (!meaning({TokenEdit {index, index + 1, string()}}, without_keyword) ||
	    !meaning({TokenEdit {index - 1, index, string()}}, without_previous) || without_keyword == without_previous) {
		return Repair();
	}
	return Repair::Describe(StringUtil::Upper(previous.text) + " and " + StringUtil::Upper(keyword.text) +
	                            " cannot be combined here: use only one of them",
	                        index);
}

//! The gate every hint that names a repair passes: each repair of the hint is applied to the text of the statement
//! and the result is parsed. Only repairs that parse are shown, and they are reported as suggested statements if the
//! hint suggests them. A hint whose repair does not parse loses its text: the caller describes the error instead.
void VerifyHint(SyntaxHint &hint, const TokenIterator &tokens, const CompiledGrammar &grammar,
                const ParserOptions &options) {
	if (hint.verified) {
		return;
	}
	hint.verified = true;
	if (hint.repairs.empty()) {
		return;
	}
	vector<string> phrases;
	bool invalid = false;
	for (idx_t i = 0; i < hint.repairs.size(); i++) {
		auto edited = ApplyEdits(tokens, hint.repairs[i]);
		// The suggestion is the text of the failing statement, repaired. What the query text has in front of the
		// statement and behind it (other statements, its semicolon) is not part of it and has no say in it.
		unique_ptr<SQLStatement> parsed;
		auto outcome = ParseSuggestion(edited, tokens, grammar, options, &parsed);
		auto repaired = edited.text;
		if (outcome == ParseOutcome::PARSES) {
			if (hint.suggested_statements.empty() && parsed) {
				hint.statement_type = parsed->type;
			}
			if (std::find(hint.suggested_statements.begin(), hint.suggested_statements.end(), repaired) ==
			    hint.suggested_statements.end()) {
				hint.suggested_statements.push_back(std::move(repaired));
				if (i < hint.repair_phrases.size()) {
					phrases.push_back(hint.repair_phrases[i]);
				}
			}
			continue;
		}
		invalid = invalid || outcome == ParseOutcome::FAILS_IN_EDIT;
	}
	const bool is_rule = !hint.recovery_rule.empty();
	if (!hint.concrete && !hint.suggested_statements.empty()) {
		// The repair parses, so what the hint says about the statement holds. It is one of several repairs or may
		// change what the statement means: it is not offered as a statement to run.
		hint.suggested_statements.clear();
		hint.repairs.clear();
		hint.suppressed = "the repair may not be what was meant";
		hint.names_repair = true;
		return;
	}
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
	// statement (deleting the only token of a statement leaves nothing to parse), and that must not become a
	// different error for the user. The tests of the recovery rules assert that none of their replacements is
	// suppressed this way.
	hint.suppressed = invalid ? "the suggestion does not parse" : "the statement has another error";
	if (!is_rule) {
		// the text of a generic repair names the repair: without one that parses, nothing of it is left, and the
		// error is described by what the grammar expects (see StatementSyntaxError)
		hint.text.clear();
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

//===--------------------------------------------------------------------===//
// Grammar extensions that are loaded but not active
//===--------------------------------------------------------------------===//
//! The grammar extensions that are registered, are not part of the grammar the statement failed with, and accept the
//! statement as it is written: it matches the grammar of the connection with that one extension added, which is the
//! grammar CALL add_grammar_extension gives. The statement is only matched (ParserOptions::match_only): what an
//! extension that is not active transforms a statement with does not run. Each extension costs one parse of the
//! statement and a grammar to compile, unless the parser cache of the database has it.
vector<string> AcceptingGrammarExtensions(const TokenIterator &tokens, bool statement_follows,
                                          const CompiledGrammar &grammar, const ParserOptions &options) {
	vector<string> accepting;
	auto source = tokens.Source();
	auto client = Context::TryGetClientContext(options.context);
	if (!options.extensions || !client || !source || !grammar.SupportsGrammarExtensions()) {
		return accepting;
	}
	if (client->IsConnected()) {
		// the statements go to the connected database, CALL add_grammar_extension as well
		return accepting;
	}
	auto &active = grammar.GrammarExtensionNames();
	vector<string> inactive;
	for (auto &entry : options.extensions->GrammarExtensions()) {
		auto &name = entry.second->Name();
		bool is_active = false;
		for (auto &active_name : active) {
			is_active = is_active || StringUtil::CIEquals(active_name, name);
		}
		if (!is_active) {
			inactive.push_back(name);
		}
	}
	if (inactive.empty()) {
		return accepting;
	}
	std::sort(inactive.begin(), inactive.end());
	// An extension has keywords and operators of its own: its grammar tokenizes the statement itself. It is given
	// what a rule of it can take once it is active (see StatementTextToMatch).
	auto text = StatementTextToMatch(tokens, statement_follows);
	auto probe_options = options;
	probe_options.match_only = true;
	for (auto &name : inactive) {
		// An extension that is not active must not turn the syntax error into another error: whatever it throws
		// while its grammar is composed or matched, it is passed over
		try {
			// nullptr: the extension does not compose with the grammar of the connection
			auto candidate = CompiledGrammar::CreateCandidate(*client, active, name);
			if (!candidate) {
				continue;
			}
			ParserTokenizerBehavior behavior(text);
			candidate->GetTokenizer().TokenizeInput(behavior);
			TokenIterator input(behavior);
			optional_idx failure_index;
			auto statement =
			    PEGTransformerFactory::TransformTopLevelStatement(input, probe_options, *candidate, failure_index);
			if (statement && input.AtEnd()) {
				accepting.push_back(name);
			}
		} catch (std::exception &) { // NOLINT
			continue;
		}
	}
	return accepting;
}

//! How the connection can activate a grammar extension that is not active
struct GrammarExtensionActivation {
	//! With CALL add_grammar_extension
	bool in_connection = false;
	//! With the setting default_grammar_extensions
	bool in_database_default = false;
};

GrammarExtensionActivation GetGrammarExtensionActivation(ClientContext &client) {
	GrammarExtensionActivation result;
	auto &config = DBConfig::GetConfig(client);
	// the check of add_grammar_extension
	result.in_connection = config.TryCheckLock(ActiveGrammarExtensionsSetting::Name);
	// the default only applies to a connection without a selection of its own
	result.in_database_default = !ClientConfig::GetConfig(client).active_grammar_extensions.atomic_load() &&
	                             config.TryCheckLock(DefaultGrammarExtensionsSetting::Name);
	return result;
}

//! The hint for a statement that grammar extensions accept which are not active: it names them and the ways one can
//! be activated in the connection. Under a locked configuration there may be none.
string InactiveGrammarExtensionHint(const vector<string> &extensions, GrammarExtensionActivation activation) {
	D_ASSERT(!extensions.empty());
	const bool single = extensions.size() == 1;
	string list;
	for (idx_t i = 0; i < extensions.size(); i++) {
		list += (i == 0 ? "" : i + 1 == extensions.size() ? " and " : ", ") + ("\"" + extensions[i] + "\"");
	}
	auto result =
	    (single ? "The grammar extension " + list + " accepts" : "The grammar extensions " + list + " accept") +
	    " this statement as it is written, but " + (single ? "it is" : "they are") + " not active";
	if (!activation.in_connection && !activation.in_database_default) {
		return result + ", and the configuration is locked: a grammar extension has to be activated before the "
		                "configuration is locked";
	}
	result += single ? ". To activate it, " : ". To activate one, ";
	if (activation.in_connection && single) {
		result += "run CALL add_grammar_extension(" + SQLString::ToString(extensions[0]) + ") in this connection";
	} else if (activation.in_connection) {
		result += "run CALL add_grammar_extension with its name in this connection";
	}
	if (activation.in_database_default) {
		result += string(activation.in_connection ? ", or " : "") +
		          "add it to the database-wide setting default_grammar_extensions";
	}
	return result;
}

struct SyntaxErrorMessage {
	string message;
	QueryLocation location;
};

SyntaxErrorMessage BuildMessage(const TokenIterator &tokens, idx_t error_index, const SyntaxHint &hint) {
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
		if (report_index > 0) {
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

//! The error of the statement `tokens` hold, which the matcher rejected at `error_index`. `statement_follows`:
//! another statement follows it in the query text.
ParserException StatementSyntaxError(const TokenIterator &tokens, idx_t error_index, bool statement_follows,
                                     const CompiledGrammar &grammar, const ParserOptions &options) {
	// Hints re-parse the statement several times - they are skipped for a huge statement. Reaching the limit means no
	// hint, which is always safe.
	static constexpr idx_t MAX_HINT_TOKENS = 5000;
	const bool compute_hints = tokens.Size() <= MAX_HINT_TOKENS;

	// The error without a hint is what the statement gets whatever happens below: if looking for a hint fails the way
	// a statement is rejected (see RejectsStatement), the syntax error is still what is reported. An internal error is
	// not contained: it is a bug and propagates.
	SyntaxHint hint(string(), error_index);
	if (compute_hints) {
		try {
			hint = FindHint(tokens, error_index, grammar, options);
			VerifyHint(hint, tokens, grammar, options);
			if (hint.text.empty() && !hint.suppressed.empty()) {
				// the repair that was found does not parse: what is left to say is what the grammar expects
				auto suppressed = hint.suppressed;
				auto expected = ComputeExpectedTokens(tokens, error_index, grammar, options);
				auto &keyword_helper = grammar.GetKeywordHelper();
				hint = SyntaxHint(IsEndOfInput(tokens.GetToken(error_index))
				                      ? IncompleteStatementHint(tokens, error_index, expected, keyword_helper)
				                      : DescribeExpected(expected, keyword_helper),
				                  error_index);
				hint.suppressed = suppressed;
			}
		} catch (const Exception &exception) {
			if (!RejectsStatement(exception)) {
				throw;
			}
			hint = SyntaxHint(string(), error_index);
		}
	}
	auto error = BuildMessage(tokens, error_index, hint);
	// A grammar extension that accepts the statement as it is written is another reading of it. It is named behind the
	// hint and changes nothing of it: an extension that accepts much (any expression) would otherwise hide the repair
	// of every statement it happens to accept.
	vector<string> grammar_extensions;
	if (compute_hints) {
		grammar_extensions = AcceptingGrammarExtensions(tokens, statement_follows, grammar, options);
	}
	if (!grammar_extensions.empty()) {
		auto &client = *Context::TryGetClientContext(options.context);
		error.message += "\n" + InactiveGrammarExtensionHint(grammar_extensions, GetGrammarExtensionActivation(client));
	}
	auto extra_info = Exception::InitializeExtraInfo("SYNTAX_ERROR", error.location);
	if (!hint.recovery_rule.empty()) {
		extra_info[SyntaxErrorInfo::RECOVERY_RULE] = hint.recovery_rule;
	}
	if (!grammar_extensions.empty()) {
		extra_info[SyntaxErrorInfo::INACTIVE_GRAMMAR_EXTENSIONS] = ToJSONArray(grammar_extensions);
	}
	// what the hint proposes, as statements that parsed, and the text they replace: for tools and agents to apply
	if (!hint.suggested_statements.empty()) {
		idx_t begin, end;
		StatementTextRange(tokens, begin, end);
		extra_info[SyntaxErrorInfo::SUGGESTED_STATEMENTS] = ToJSONArray(hint.suggested_statements);
		extra_info[SyntaxErrorInfo::SUGGESTION_VERIFIED] = "parse";
		extra_info[SyntaxErrorInfo::FAILING_STATEMENT_OFFSET] = to_string(begin);
		extra_info[SyntaxErrorInfo::FAILING_STATEMENT_LENGTH] = to_string(end - begin);
	} else if (!hint.suppressed.empty()) {
		extra_info[SyntaxErrorInfo::SUGGESTION_SUPPRESSED] = hint.suppressed;
	}
	return ParserException(extra_info, error.message);
}

//! The tokens of the statement that starts at `statement_start`, cut out of the query text: the statement keeps its
//! terminator and ends with the end of the input, like a query text of its own; the offsets of its tokens stay
//! offsets into the query text.
vector<MatcherToken> CutOutStatement(const TokenIterator &tokens, idx_t statement_start) {
	D_ASSERT(statement_start < tokens.Size());
	const idx_t statement_end = MinValue<idx_t>(StatementEnd(tokens, statement_start), tokens.Size() - 1);
	vector<MatcherToken> statement;
	statement.reserve(statement_end - statement_start + 2);
	for (idx_t i = statement_start; i <= statement_end; i++) {
		statement.push_back(tokens.GetToken(i));
	}
	if (!IsEndOfInput(statement.back())) {
		auto &terminator = statement.back();
		statement.emplace_back("", terminator.offset + terminator.length, TokenType::END_OF_INPUT);
	}
	return statement;
}

} // namespace

vector<RecoveryRuleMatch> PEGSyntaxError::MatchRecoveryRules(const TokenIterator &tokens, idx_t statement_start,
                                                             const CompiledGrammar &grammar,
                                                             const ParserOptions &options) {
	// the statement as a syntax error sees it, searched as if the parser had failed on its last token: no rule is
	// left out for starting, or for having its span, behind the failing token
	auto statement = CutOutStatement(tokens, statement_start);
	RecoveryRuleSearch search(statement, statement.size() - 1, grammar, options, tokens.Source());
	vector<RecoveryMatch> matches;
	search.FindAll(matches);
	vector<RecoveryRuleMatch> result;
	result.reserve(matches.size());
	for (auto &match : matches) {
		result.push_back(RecoveryRuleMatch {match.rule.GetIndex(), match.start, match.span_start, match.span_end});
	}
	return result;
}

ParserException PEGSyntaxError::Create(const TokenIterator &tokens, idx_t statement_start, idx_t failure_index,
                                       const CompiledGrammar &grammar, const ParserOptions &options) {
	// The hint is about the statement that failed and nothing else: its tokens are cut out here, and everything else
	// in this file sees only them. What follows the statement in the query text cannot change the hint, what is
	// suggested, or what it costs to find. One thing about it is passed on, for the grammar extensions that are
	// named behind the hint: whether it is another statement.
	auto statement = CutOutStatement(tokens, statement_start);
	const idx_t statement_end = MinValue<idx_t>(StatementEnd(tokens, statement_start), tokens.Size() - 1);
	const bool statement_follows = statement_end + 1 < tokens.Size() &&
	                               tokens.GetToken(statement_end).type == TokenType::TERMINATOR &&
	                               tokens.GetToken(statement_end + 1).type != TokenType::TERMINATOR &&
	                               !IsEndOfInput(tokens.GetToken(statement_end + 1));
	idx_t error_index = MaxValue<idx_t>(failure_index, statement_start) - statement_start;
	error_index = MinValue<idx_t>(error_index, statement_end - statement_start);
	auto source = tokens.Source();
	if (!source) {
		TokenIterator statement_tokens(statement);
		return StatementSyntaxError(statement_tokens, error_index, statement_follows, grammar, options);
	}
	TokenizerBehavior statement_source(*source);
	statement_source.tokens = std::move(statement);
	TokenIterator statement_tokens(statement_source);
	return StatementSyntaxError(statement_tokens, error_index, statement_follows, grammar, options);
}

} // namespace duckdb
