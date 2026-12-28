#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/parser_options.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/inlined_recovery_grammar.hpp"
#include "duckdb/parser/peg/matcher/choice_matcher.hpp"
#include "duckdb/parser/peg/matcher/keyword_matcher.hpp"
#include "duckdb/parser/peg/matcher/list_matcher.hpp"
#include "duckdb/parser/peg/matcher/optional_matcher.hpp"
#include "duckdb/parser/peg/matcher/repeat_matcher.hpp"
#include "duckdb/parser/peg/syntax_error.hpp"
#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/token_iterator.hpp"
#include "recovery_rule_cases.hpp"

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <map>
#include <set>

using namespace duckdb;

// A recovery rule describes a mistake: what its pattern matches must not be something the grammar accepts in the same
// place. A rule that matches inside a statement that parses calls valid syntax a mistake - it gives its message when
// an unrelated error sits inside what it matches, and it is the first thing to go wrong when the grammar learns the
// syntax the rule is about. Whether the language of a rule and the language of the grammar overlap cannot be decided
// from the rules, so it is tested by sampling, in both directions:
//
// * from the grammar to the rules: statements that parse - those of the tests of this repository, the TPC-H and TPC-DS
//   queries, the `# valid:` statements of the rules, and statements derived from the grammar itself - are searched
//   for matches of every rule (PEGSyntaxError::MatchRecoveryRules);
// * from the rules to the grammar: sentences derived from the pattern of a rule are put where the `# fires:` statement
//   of the rule has its match: the statement that gives must not parse, and the recovery rule that answers is this
//   rule or one that outranks it.
//
// A match is expected if the rule says so (`# overlaps:` above the rule, see "Recovery Rules" in
// src/parser/peg/README.md); any other match fails the test, and so does an expected match that no longer occurs.

namespace {

//! The same sequence on every platform (xorshift64*)
struct SampleRandom {
	explicit SampleRandom(uint64_t seed) : state(seed * 0x9E3779B97F4A7C15ULL + 0x2545F4914F6CDD1DULL) {
		if (state == 0) {
			state = 1;
		}
		Next();
	}

	uint64_t Next() {
		state ^= state >> 12;
		state ^= state << 25;
		state ^= state >> 27;
		return state * 0x2545F4914F6CDD1DULL;
	}

	//! A number in [0, count)
	idx_t Below(idx_t count) {
		return NumericCast<idx_t>((Next() >> 16) % count);
	}

	uint64_t state;
};

//! FNV-1a: the statements of the fast test are picked by it, so that the choice does not depend on anything but the
//! file a statement is in and where
uint64_t StableHash(const string &text) {
	uint64_t hash = 0xCBF29CE484222325ULL;
	for (auto c : text) {
		hash ^= static_cast<uint8_t>(c);
		hash *= 0x100000001B3ULL;
	}
	return hash;
}

//! The children of a matcher that is built from other matchers
vector<reference<const Matcher>> MatcherChildren(const Matcher &matcher) {
	vector<reference<const Matcher>> children;
	if (matcher.IsAtomic()) {
		return children;
	}
	switch (matcher.Type()) {
	case MatcherType::LIST:
		for (auto &child : matcher.Cast<ListMatcher>().matchers) {
			children.push_back(child.get());
		}
		break;
	case MatcherType::CHOICE:
		for (auto &child : matcher.Cast<ChoiceMatcher>().matchers) {
			children.push_back(child.get());
		}
		break;
	case MatcherType::OPTIONAL:
		children.push_back(matcher.Cast<OptionalMatcher>().GetChildMatcher());
		break;
	case MatcherType::REPEAT:
		children.push_back(matcher.Cast<RepeatMatcher>().GetChildMatcher());
		break;
	default:
		break;
	}
	return children;
}

bool IsComposite(const Matcher &matcher) {
	if (matcher.IsAtomic()) {
		return false;
	}
	switch (matcher.Type()) {
	case MatcherType::LIST:
	case MatcherType::CHOICE:
	case MatcherType::OPTIONAL:
	case MatcherType::REPEAT:
		return true;
	default:
		return false;
	}
}

//! Which branches of the choices and optional parts of a rule's own pattern have been derived: the next derivation
//! takes a branch that has not been
struct BranchCoverage {
	//! The matchers of the pattern that are not matchers of the grammar
	reference_set_t<const Matcher> own;
	//! Per choice or optional part: the branches taken so far (for an optional part: 0 left out, 1 written)
	reference_map_t<const Matcher, set<idx_t>> taken;
	//! Whether the current derivation took a branch for the first time
	bool progress = false;

	bool Take(const Matcher &matcher, idx_t branch) {
		if (taken[matcher].insert(branch).second) {
			progress = true;
			return true;
		}
		return false;
	}
};

//! Derives sentences from matchers: a random derivation, with a seed, that turns into the shortest derivation once
//! its budget of random decisions is used up.
//! * a keyword is written as it is; any other token is written as the first of a few fixed texts that the matcher
//!   of the token accepts (a name `t`, a number `1`, a string `'s'`, ...),
//! * of a choice a random alternative is derived, an optional part is written one time in three, a repetition has one
//!   or two items; each such decision takes one from the budget,
//! * without budget the alternative with the smallest derivation is taken, optional parts are left out and
//!   repetitions have one item. The height of the smallest derivation of every matcher is computed up front, so this
//!   always ends. So that what is derived this way is not the same every time, a few times per sentence (`detours`)
//!   one of the alternatives that are nearly as small as the smallest is taken.
//! The choice of a PEG is ordered and its repetitions are greedy, so a sentence that is derived is not always read
//! back the way it was derived, or at all: whoever uses a sentence checks what the parser or the rule makes of it.
class SentenceSampler {
public:
	static constexpr idx_t NO_DERIVATION = NumericLimits<idx_t>::Maximum();
	static constexpr idx_t MAX_TOKENS = 200;
	static constexpr idx_t DETOUR_HEIGHT = 2;

	explicit SentenceSampler(const CompiledGrammar &grammar_p) : grammar(grammar_p) {
	}

	//! Makes the matchers reachable from `root` known
	void AddRoot(const Matcher &root) {
		vector<reference<const Matcher>> pending;
		if (known.insert(root).second) {
			pending.push_back(root);
		}
		while (!pending.empty()) {
			auto &matcher = pending.back().get();
			pending.pop_back();
			all.push_back(matcher);
			for (auto &child : MatcherChildren(matcher)) {
				if (known.insert(child.get()).second) {
					pending.push_back(child.get());
				}
			}
		}
		heights_computed = false;
	}

	struct Sentence {
		vector<string> tokens;
		//! The derivation ended with the end of the input: nothing can follow the tokens
		bool at_end = false;

		string Text() const {
			return StringUtil::Join(tokens, " ");
		}
	};

	//! Derives a sentence from the matchers one after the other. Returns false if there is none.
	bool Derive(const vector<reference<const Matcher>> &matchers, uint64_t seed, idx_t budget, idx_t detours,
	            optional_ptr<BranchCoverage> coverage, Sentence &result) {
		ComputeHeights();
		Derivation derivation(seed, budget, detours, coverage);
		for (auto &matcher : matchers) {
			if (!Derive(matcher.get(), derivation, 0)) {
				return false;
			}
		}
		result.tokens = std::move(derivation.tokens);
		result.at_end = derivation.at_end;
		return true;
	}

	//! The matcher of a rule of the grammar, among the matchers that are known
	optional_ptr<const Matcher> FindRule(const string &rule_name) const {
		for (auto &matcher : all) {
			auto rule = matcher.get().GetRule();
			if (rule && rule->name == rule_name) {
				return matcher.get();
			}
		}
		return nullptr;
	}

	//! The matchers no sentence can be derived from: tokens that none of the fixed texts is
	vector<string> WithoutDerivation() {
		ComputeHeights();
		vector<string> result;
		for (auto &matcher : all) {
			if (!IsComposite(matcher.get()) && heights[matcher.get()] == NO_DERIVATION) {
				result.push_back(matcher.get().GetPrintName());
			}
		}
		return result;
	}

private:
	struct Derivation {
		Derivation(uint64_t seed, idx_t budget_p, idx_t detours_p, optional_ptr<BranchCoverage> coverage_p)
		    : random(seed), budget(budget_p), detours(detours_p), coverage(coverage_p) {
		}

		SampleRandom random;
		//! How many more decisions are random
		idx_t budget;
		//! How many more times an alternative that is not the smallest is taken once they are not
		idx_t detours;
		optional_ptr<BranchCoverage> coverage;
		vector<string> tokens;
		bool at_end = false;
	};

	//! The text a matcher of one token is written as: empty if none of the texts is accepted
	string TokenText(const Matcher &matcher) {
		if (matcher.Type() == MatcherType::KEYWORD) {
			return matcher.Cast<KeywordMatcher>().GetKeyword();
		}
		static constexpr const char *TEXTS[] = {"t", "1", "'s'", "+", "t.t", "$1", "||", "-", "=", "*", "<", "?"};
		for (auto &candidate : TEXTS) {
			// the tokenizer keeps a reference to the text
			const string text(candidate);
			ParserTokenizerBehavior behavior(text);
			grammar.GetTokenizer().TokenizeInput(behavior);
			idx_t token_count = 0;
			for (auto &token : behavior.tokens) {
				token_count += token.type == TokenType::END_OF_INPUT ? 0 : 1;
			}
			TokenIterator iterator(behavior);
			vector<MatcherSuggestion> suggestions;
			ParseResultAllocator allocator;
			idx_t max_token_index = 0;
			ArenaAllocator process_allocator(Allocator::DefaultAllocator());
			MatchContext context(suggestions, allocator, process_allocator, max_token_index);
			MatchState state(iterator, context);
			if (matcher.MatchParseResult(state).IsSuccess() && state.token_iterator.Position() == token_count) {
				return text;
			}
		}
		return string();
	}

	void ComputeHeights() {
		if (heights_computed) {
			return;
		}
		heights_computed = true;
		for (auto &entry : all) {
			auto &matcher = entry.get();
			if (heights.count(matcher)) {
				continue;
			}
			if (IsComposite(matcher)) {
				heights[matcher] = matcher.Type() == MatcherType::OPTIONAL ? 0 : NO_DERIVATION;
			} else if (matcher.Type() == MatcherType::END_OF_INPUT) {
				heights[matcher] = 0;
			} else {
				auto text = TokenText(matcher);
				heights[matcher] = text.empty() ? NO_DERIVATION : 0;
				token_texts[matcher] = std::move(text);
			}
		}
		// the least fixed point: a matcher gets a height once what it is made of has one
		bool changed = true;
		while (changed) {
			changed = false;
			for (auto &entry : all) {
				auto &matcher = entry.get();
				if (!IsComposite(matcher) || matcher.Type() == MatcherType::OPTIONAL) {
					continue;
				}
				const bool is_choice = matcher.Type() == MatcherType::CHOICE;
				idx_t height = is_choice ? NO_DERIVATION : 0;
				for (auto &child : MatcherChildren(matcher)) {
					auto child_height = heights[child.get()];
					height = is_choice ? MinValue(height, child_height) : MaxValue(height, child_height);
				}
				if (height != NO_DERIVATION) {
					height++;
				}
				if (height < heights[matcher]) {
					heights[matcher] = height;
					changed = true;
				}
			}
		}
	}

	//! Whether the part of a rule's own pattern under `matcher` has a branch that no sentence has taken yet
	bool HasUntakenBranch(const Matcher &matcher, BranchCoverage &coverage) {
		if (!coverage.own.count(matcher) || heights[matcher] == NO_DERIVATION) {
			return false;
		}
		auto children = MatcherChildren(matcher);
		auto &taken = coverage.taken[matcher];
		if (matcher.Type() == MatcherType::OPTIONAL && taken.size() < 2 &&
		    heights[children[0].get()] != NO_DERIVATION) {
			return true;
		}
		for (idx_t i = 0; i < children.size(); i++) {
			if (heights[children[i].get()] == NO_DERIVATION) {
				continue;
			}
			if (matcher.Type() == MatcherType::CHOICE && !taken.count(i)) {
				return true;
			}
			if (HasUntakenBranch(children[i].get(), coverage)) {
				return true;
			}
		}
		return false;
	}

	bool Emit(Derivation &derivation, const string &text) {
		if (derivation.at_end || derivation.tokens.size() >= MAX_TOKENS) {
			// nothing follows the end of the input, and a sentence this long is not a sample
			return false;
		}
		derivation.tokens.push_back(text);
		return true;
	}

	bool Derive(const Matcher &matcher, Derivation &derivation, idx_t depth) {
		static constexpr idx_t MAX_DEPTH = 400;
		if (heights[matcher] == NO_DERIVATION) {
			return false;
		}
		if (depth > MAX_DEPTH) {
			derivation.budget = 0;
		}
		if (!IsComposite(matcher)) {
			if (matcher.Type() == MatcherType::END_OF_INPUT) {
				if (derivation.at_end) {
					return false;
				}
				derivation.at_end = true;
				return true;
			}
			return Emit(derivation, token_texts[matcher]);
		}
		auto children = MatcherChildren(matcher);
		auto coverage = derivation.coverage;
		const bool own = coverage && coverage->own.count(matcher) > 0;
		switch (matcher.Type()) {
		case MatcherType::LIST:
			for (auto &child : children) {
				if (!Derive(child.get(), derivation, depth + 1)) {
					return false;
				}
			}
			return true;
		case MatcherType::CHOICE: {
			vector<idx_t> candidates;
			idx_t smallest = 0;
			for (idx_t i = 0; i < children.size(); i++) {
				auto height = heights[children[i].get()];
				if (height == NO_DERIVATION) {
					continue;
				}
				if (candidates.empty() || height < heights[children[smallest].get()]) {
					smallest = i;
				}
				candidates.push_back(i);
			}
			idx_t chosen = smallest;
			bool decided = false;
			if (own) {
				// an alternative of the rule that no sentence has yet, or one that has a branch no sentence has
				for (auto candidate : candidates) {
					if (coverage->Take(matcher, candidate)) {
						chosen = candidate;
						decided = true;
						break;
					}
				}
				for (idx_t i = 0; i < candidates.size() && !decided; i++) {
					if (HasUntakenBranch(children[candidates[i]].get(), *coverage)) {
						chosen = candidates[i];
						decided = true;
					}
				}
			}
			if (!decided && derivation.budget > 0) {
				derivation.budget--;
				chosen = candidates[derivation.random.Below(candidates.size())];
			} else if (!decided && derivation.detours > 0) {
				// an alternative that is nearly as small as the smallest
				vector<idx_t> small;
				for (auto candidate : candidates) {
					if (heights[children[candidate].get()] <= heights[children[smallest].get()] + DETOUR_HEIGHT) {
						small.push_back(candidate);
					}
				}
				if (small.size() > 1) {
					derivation.detours--;
					chosen = small[derivation.random.Below(small.size())];
				}
			}
			return Derive(children[chosen].get(), derivation, depth + 1);
		}
		case MatcherType::OPTIONAL: {
			if (heights[children[0].get()] == NO_DERIVATION) {
				return true;
			}
			bool written = false;
			bool decided = false;
			if (own) {
				// first left out, then written
				if (coverage->Take(matcher, 0)) {
					decided = true;
				} else if (coverage->Take(matcher, 1) || HasUntakenBranch(children[0].get(), *coverage)) {
					decided = true;
					written = true;
				}
			}
			if (!decided && derivation.budget > 0) {
				derivation.budget--;
				written = derivation.random.Below(3) == 0;
			}
			return !written || Derive(children[0].get(), derivation, depth + 1);
		}
		case MatcherType::REPEAT: {
			idx_t count = 1;
			if (derivation.budget > 0) {
				derivation.budget--;
				count += derivation.random.Below(4) == 0 ? 1 : 0;
			}
			for (idx_t i = 0; i < count; i++) {
				if (!Derive(children[0].get(), derivation, depth + 1)) {
					return false;
				}
			}
			return true;
		}
		default:
			return false;
		}
	}

private:
	const CompiledGrammar &grammar;
	reference_set_t<const Matcher> known;
	vector<reference<const Matcher>> all;
	bool heights_computed = false;
	//! Per matcher: the height of its smallest derivation
	reference_map_t<const Matcher, idx_t> heights;
	reference_map_t<const Matcher, string> token_texts;
};

//! A match of a recovery rule in a statement that parses
struct OverlapFinding {
	string rule;
	string source;
	string statement;
	idx_t start = 0;
	idx_t span_start = 0;
	idx_t span_end = 0;
	//! The tokens that matched, as written
	string matched;
	//! The tokens that matched, names and values replaced by a placeholder
	string shape;
};

struct SourceCounts {
	idx_t statements = 0;
	idx_t accepted = 0;
	idx_t positions = 0;
	idx_t matches = 0;
};

//! What a sentence of a rule did in the statement it was put into
enum class SampleOutcome : uint8_t {
	//! the statement does not parse and gets the message of the rule
	FIRES,
	//! the statement does not parse and gets the message of another rule, which wins over this one
	OUTRANKED,
	//! the statement parses, with the rule matching in it
	PARSES,
	//! the parser fails behind what the rule matched: up to there the statement is valid
	FAILS_BEHIND,
	//! the parser fails in front of the span of the rule
	FAILS_BEFORE,
	//! the rule applies and no rule gives the message: a hint that comes before the rules does
	NO_RULE,
	//! the rule does not match the sentence where it was put: the pattern reads it differently
	NOT_MATCHED
};

struct SampleResult {
	string rule;
	string sentence;
	string statement;
	SampleOutcome outcome;
	//! The rule that gave the message, or the first line of the hint
	string detail;
};

class OverlapChecker {
public:
	OverlapChecker()
	    : grammar(CompiledGrammar::Create()), recovery(grammar->GetRecoveryGrammar()),
	      options(ParserOptions::Builtin()), sampler(*grammar) {
		auto errors = recovery.CompileAllRules();
		INFO(errors);
		REQUIRE(errors.empty());
		// the words that are part of the shape of a match: the reserved keywords, and per rule the words it names
		for (auto &keyword : grammar->GetKeywordHelper().KeywordList()) {
			if (keyword.category == "reserved") {
				shape_words.insert(StringUtil::Upper(keyword.name));
			}
		}
		REQUIRE(shape_words.count("SELECT") == 1);
		for (auto &data : INLINED_RECOVERY_RULES) {
			set<string> words;
			for (idx_t i = 0; i < data.elements.count; i++) {
				AddPatternWords(INLINED_RECOVERY_ELEMENTS[data.elements.begin + i], words, 0);
			}
			rule_words.push_back(std::move(words));
		}
	}

	//! What the parser makes of the first statement of a text
	struct ParsedText {
		bool tokenized = false;
		bool accepted = false;
		//! The token the parser failed on, counted from the first token
		optional_idx failure;
		vector<MatcherToken> tokens;
		//! The tokens of the statement: up to its terminator
		idx_t token_count = 0;
		vector<RecoveryRuleMatch> matches;
	};

	//! Searches the statements of `sql` that parse for matches of the rules
	void CheckText(const string &sql, const string &source) {
		auto &counts = source_counts[source];
		ParserTokenizerBehavior behavior(sql);
		try {
			grammar->GetTokenizer().TokenizeInput(behavior);
		} catch (std::exception &) {
			counts.statements++;
			return;
		}
		// (matching changes the types of tokens)
		auto original_tokens = behavior.tokens;
		TokenIterator iterator(behavior);
		while (iterator.Current() && iterator.Current()->type != TokenType::END_OF_INPUT) {
			const idx_t start = iterator.Position();
			counts.statements++;
			bool accepted = false;
			try {
				optional_idx failure;
				auto statement =
				    PEGTransformerFactory::TransformTopLevelStatement(iterator, options, *grammar, failure);
				accepted = statement && !failure.IsValid();
			} catch (std::exception &) {
				accepted = false;
			}
			idx_t end = start;
			while (end < original_tokens.size() && original_tokens[end].type != TokenType::TERMINATOR &&
			       original_tokens[end].type != TokenType::END_OF_INPUT) {
				end++;
			}
			if (accepted) {
				counts.accepted++;
				auto &kind = accepted_by_first_token[source][StringUtil::Upper(original_tokens[start].text)];
				kind.first++;
				if (kind.second.empty() || sql.size() > kind.second.size()) {
					kind.second = sql;
				}
				// every token of the statement, and its end, can be where a parser fails
				counts.positions += end - start + 1;
				auto matches = PEGSyntaxError::MatchRecoveryRules(iterator, start, *grammar, options);
				for (auto &match : matches) {
					counts.matches++;
					AddFinding(match, original_tokens, start, sql, source);
				}
			}
			if (!accepted && end > start) {
				auto &kind = rejected_by_first_token[source][StringUtil::Upper(original_tokens[start].text)];
				kind.first++;
				if (kind.second.empty() || sql.size() < kind.second.size()) {
					kind.second = sql;
				}
			}
			if (!accepted || iterator.Position() <= start) {
				// on to the statement behind the terminator
				if (end + 1 >= iterator.Size()) {
					break;
				}
				iterator.SetPosition(end + 1);
			}
		}
	}

	//! Parses the first statement of a text and searches it for matches of the rules, whether it parses or not
	ParsedText ParseText(const string &sql) {
		ParsedText result;
		ParserTokenizerBehavior behavior(sql);
		try {
			grammar->GetTokenizer().TokenizeInput(behavior);
		} catch (std::exception &) {
			return result;
		}
		result.tokens = behavior.tokens;
		if (result.tokens.empty() || result.tokens[0].type == TokenType::END_OF_INPUT) {
			return result;
		}
		result.tokenized = true;
		while (result.token_count < result.tokens.size() &&
		       result.tokens[result.token_count].type != TokenType::TERMINATOR &&
		       result.tokens[result.token_count].type != TokenType::END_OF_INPUT) {
			result.token_count++;
		}
		TokenIterator iterator(behavior);
		try {
			auto statement =
			    PEGTransformerFactory::TransformTopLevelStatement(iterator, options, *grammar, result.failure);
			result.accepted = statement && !result.failure.IsValid();
		} catch (std::exception &) {
			// matched, and not a statement after all: no token to name
			result.accepted = false;
		}
		if (result.failure.IsValid()) {
			// (the end of the input is the last token a statement can fail on)
			result.failure = MinValue<idx_t>(result.failure.GetIndex(), result.token_count);
		}
		result.matches = PEGSyntaxError::MatchRecoveryRules(iterator, 0, *grammar, options);
		return result;
	}

	//! The words a pattern names as literals, those of the helper rules it refers to included
	static void AddPatternWords(const string &pattern, set<string> &words, idx_t depth) {
		for (idx_t i = 0; i < pattern.size(); i++) {
			if (pattern[i] != '\'') {
				continue;
			}
			auto end = pattern.find('\'', i + 1);
			if (end == string::npos) {
				break;
			}
			words.insert(StringUtil::Upper(pattern.substr(i + 1, end - i - 1)));
			i = end;
		}
		for (auto &helper : INLINED_RECOVERY_HELPER_RULES) {
			if (depth < 8 && StringUtil::Contains(pattern, helper.name)) {
				AddPatternWords(helper.definition, words, depth + 1);
			}
		}
	}

	//! The text of the tokens [first, last) of a statement
	static string TokenText(const vector<MatcherToken> &tokens, idx_t first, idx_t last) {
		vector<string> texts;
		for (idx_t i = first; i < last && i < tokens.size(); i++) {
			if (tokens[i].type == TokenType::END_OF_INPUT) {
				texts.push_back("<end>");
				continue;
			}
			texts.push_back(tokens[i].text);
		}
		if (last > tokens.size()) {
			texts.push_back("<end>");
		}
		return StringUtil::Join(texts, " ");
	}

	//! The tokens [first, last) with names and values replaced by a placeholder: matches that differ in nothing else
	//! are the same shape
	string TokenShape(idx_t rule_index, const vector<MatcherToken> &tokens, idx_t first, idx_t last) const {
		auto &words_of_rule = rule_words[rule_index];
		vector<string> texts;
		for (idx_t i = first; i < last && i < tokens.size(); i++) {
			auto &token = tokens[i];
			auto &text = token.text;
			if (token.type == TokenType::END_OF_INPUT) {
				texts.push_back("<end>");
			} else if (text.empty()) {
				continue;
			} else if (text[0] == '\'' || text.back() == '\'' || text[0] == '$') {
				texts.push_back("'s'");
			} else if (StringUtil::CharacterIsDigit(text[0]) || (text[0] == '.' && text.size() > 1)) {
				texts.push_back("1");
			} else if (text[0] == '"' || text[0] == '`') {
				texts.push_back("x");
			} else if (StringUtil::CharacterIsAlpha(text[0]) || text[0] == '_') {
				auto word = StringUtil::Upper(text);
				texts.push_back(shape_words.count(word) || words_of_rule.count(word) ? word : "x");
			} else {
				texts.push_back(text);
			}
		}
		if (last > tokens.size()) {
			texts.push_back("<end>");
		}
		return StringUtil::Join(texts, " ");
	}

	void AddFinding(const RecoveryRuleMatch &match, const vector<MatcherToken> &tokens, idx_t statement_start,
	                const string &sql, const string &source) {
		OverlapFinding finding;
		finding.rule = recovery.rules[match.rule].name;
		finding.source = source;
		finding.statement = sql;
		finding.start = match.start;
		finding.span_start = match.span_start;
		finding.span_end = match.span_end;
		finding.matched = TokenText(tokens, statement_start + match.start, statement_start + match.span_end);
		finding.shape = TokenShape(match.rule, tokens, statement_start + match.start, statement_start + match.span_end);
		auto &rule_findings = findings[finding.rule];
		rule_findings.count++;
		rule_findings.statements.insert(StableHash(sql));
		auto &shape = rule_findings.shapes[finding.shape];
		shape.count++;
		if (shape.shortest.empty() || sql.size() < shape.shortest.size()) {
			shape.shortest = sql;
		}
		if (shape.examples.size() < MAX_EXAMPLES_PER_SHAPE) {
			shape.examples.push_back(std::move(finding));
		}
	}

	//! Statements derived from the grammar: `count` derivations from the rule of a statement, numbered from `first`
	void CheckDerivedStatements(idx_t first, idx_t count, const string &source) {
		auto &root = grammar->TopLevelStatementMatcher();
		sampler.AddRoot(root);
		CheckDerivedSentences(root, string(), first, count, source);
	}

	//! Statements derived from a rule of the grammar, which is one of many alternatives of a statement and would
	//! rarely be derived from there: `prefix` and a derivation of the rule
	void CheckDerivedSentences(const string &rule_name, const string &prefix, idx_t first, idx_t count,
	                           const string &source) {
		auto &root = grammar->TopLevelStatementMatcher();
		sampler.AddRoot(root);
		auto rule_matcher = sampler.FindRule(rule_name);
		INFO("the grammar has no rule " + rule_name + ": name the rule that took its place");
		REQUIRE(rule_matcher);
		CheckDerivedSentences(*rule_matcher, prefix, first, count, source);
	}

	void CheckDerivedSentences(const Matcher &root, const string &prefix, idx_t first, idx_t count,
	                           const string &source) {
		vector<reference<const Matcher>> roots;
		roots.push_back(root);
		const auto seed = DERIVATION_SEED + StableHash(source);
		for (idx_t i = first; i < first + count; i++) {
			SentenceSampler::Sentence sentence;
			SampleRandom budget(seed + i);
			if (!sampler.Derive(roots, seed + i, 1 + budget.Below(MAX_DERIVATION_BUDGET), budget.Below(8), nullptr,
			                    sentence)) {
				source_counts[source].statements++;
				continue;
			}
			CheckText(prefix + sentence.Text(), source);
		}
	}

	//! The matchers of the grammar: what a rule refers to and does not define itself
	void CollectGrammarMatchers() {
		if (!grammar_matchers.empty()) {
			return;
		}
		vector<reference<const Matcher>> pending;
		pending.push_back(grammar->ProgramMatcher());
		grammar_matchers.insert(grammar->ProgramMatcher());
		while (!pending.empty()) {
			auto &matcher = pending.back().get();
			pending.pop_back();
			for (auto &child : MatcherChildren(matcher)) {
				if (grammar_matchers.insert(child.get()).second) {
					pending.push_back(child.get());
				}
			}
		}
	}

	//! Sentences derived from the pattern of every rule, each put where the `# fires:` statement of the rule has its
	//! match: per rule one sentence per branch of the choices and optional parts of its own pattern, with the
	//! smallest derivation for what it refers to in the grammar, and `random_per_rule` random derivations
	void CheckRuleSentences(idx_t random_per_rule) {
		CollectGrammarMatchers();
		DuckDB db(nullptr);
		Connection con(db);
		unordered_map<string, string> fires;
		for (auto &rule_case : RECOVERY_RULE_CASES) {
			if (rule_case.kind == RecoveryRuleCaseKind::FIRES && !fires.count(rule_case.rule)) {
				fires[rule_case.rule] = rule_case.text;
			}
		}
		for (idx_t rule_index = 0; rule_index < recovery.rules.size(); rule_index++) {
			auto &rule = recovery.rules[rule_index];
			auto matchers = recovery.GetMatchers(rule_index);
			REQUIRE(matchers);
			REQUIRE(fires.count(rule.name));
			// where the rule matches its statement: the match the syntax error takes, the longest one that applies
			// to the token the parser fails on
			auto &frame_sql = fires[rule.name];
			auto frame = ParseText(frame_sql);
			REQUIRE(frame.tokenized);
			REQUIRE(!frame.accepted);
			optional_idx frame_match;
			for (idx_t i = 0; i < frame.matches.size(); i++) {
				auto &match = frame.matches[i];
				if (match.rule != rule_index || !Applies(match, frame)) {
					continue;
				}
				if (!frame_match.IsValid()) {
					frame_match = i;
					continue;
				}
				auto &best = frame.matches[frame_match.GetIndex()];
				auto length = match.span_end - match.start;
				auto best_length = best.span_end - best.start;
				if (length > best_length || (length == best_length && match.start < best.start)) {
					frame_match = i;
				}
			}
			if (!frame_match.IsValid()) {
				rules_without_frame.push_back(rule.name);
				continue;
			}
			auto &match = frame.matches[frame_match.GetIndex()];
			auto prefix = frame_sql.substr(0, frame.tokens[match.start].offset);
			string suffix;
			if (match.span_end > 0 && match.span_end - 1 < frame.tokens.size()) {
				auto &last = frame.tokens[match.span_end - 1];
				suffix = frame_sql.substr(MinValue<idx_t>(last.offset + last.length, frame_sql.size()));
			}

			BranchCoverage coverage;
			vector<reference<const Matcher>> elements;
			for (auto &element : matchers->elements) {
				elements.push_back(element.get());
				sampler.AddRoot(element.get());
				// the matchers of the rule and of the helper rules it uses
				vector<reference<const Matcher>> pending;
				pending.push_back(element.get());
				while (!pending.empty()) {
					auto &matcher = pending.back().get();
					pending.pop_back();
					if (grammar_matchers.count(matcher) || !coverage.own.insert(matcher).second) {
						continue;
					}
					for (auto &child : MatcherChildren(matcher)) {
						pending.push_back(child.get());
					}
				}
			}
			set<string> sentences;
			auto check = [&](const SentenceSampler::Sentence &sentence) {
				auto text = sentence.Text();
				if (!sentences.insert(text + (sentence.at_end ? " <end>" : "")).second) {
					return;
				}
				const bool has_suffix = !sentence.at_end && !suffix.empty();
				auto result = CheckRuleSentence(con, rule_index, match.start, text,
				                                prefix + text + (has_suffix ? " " + suffix : string()));
				if (has_suffix && result.outcome != SampleOutcome::PARSES) {
					// what follows the match in the statement of the rule may be what keeps the statement from
					// parsing: the sentence can also end the statement
					auto at_end = CheckRuleSentence(con, rule_index, match.start, text, prefix + text);
					if (at_end.outcome == SampleOutcome::PARSES) {
						result = std::move(at_end);
					}
				}
				if (result.outcome == SampleOutcome::PARSES) {
					// the rule matches in a statement that parses. (Where the parser fails behind the match the
					// statement is valid only as far as the match goes: the rule misses a mistake there, it does not
					// call valid syntax one. That is reported, and nothing is held against the rule.)
					auto parsed = ParseText(result.statement);
					for (auto &found : parsed.matches) {
						if (found.rule == rule_index && found.start == match.start) {
							AddFinding(found, parsed.tokens, 0, result.statement, "sentence of the rule");
							break;
						}
					}
				}
				sample_results.push_back(std::move(result));
			};
			// the smallest sentence, then one for every branch of the pattern that has none yet
			for (idx_t i = 0; i < MAX_BRANCH_SENTENCES; i++) {
				coverage.progress = false;
				SentenceSampler::Sentence sentence;
				bool derived =
				    sampler.Derive(elements, DERIVATION_SEED, 0, 0, optional_ptr<BranchCoverage>(coverage), sentence);
				if (!coverage.progress) {
					break;
				}
				if (derived) {
					check(sentence);
				}
			}
			for (idx_t i = 0; i < random_per_rule; i++) {
				SentenceSampler::Sentence sentence;
				auto seed = DERIVATION_SEED + StableHash(rule.name) + i;
				SampleRandom budget(seed);
				if (sampler.Derive(elements, seed, 2 + budget.Below(MAX_RULE_DERIVATION_BUDGET), budget.Below(4),
				                   nullptr, sentence)) {
					check(sentence);
				}
			}
			sentences_per_rule[rule.name] = sentences.size();
		}
	}

	//! Whether a syntax error considers the match: the parser failed on a token of its span
	bool Applies(const RecoveryRuleMatch &match, const ParsedText &parsed) const {
		if (!parsed.failure.IsValid()) {
			return false;
		}
		auto failure = parsed.failure.GetIndex();
		if (recovery.rules[match.rule].at_statement_start) {
			return match.span_start <= failure;
		}
		return match.span_start <= failure && failure < match.span_end;
	}

	SampleResult CheckRuleSentence(Connection &con, idx_t rule_index, idx_t frame_start, const string &sentence,
	                               const string &statement) {
		auto &rule = recovery.rules[rule_index];
		SampleResult result;
		result.rule = rule.name;
		result.sentence = sentence;
		result.statement = statement;
		result.outcome = SampleOutcome::NOT_MATCHED;
		auto parsed = ParseText(statement);
		optional_idx own_match;
		for (idx_t i = 0; i < parsed.matches.size(); i++) {
			auto &match = parsed.matches[i];
			if (match.rule != rule_index || match.start != frame_start) {
				continue;
			}
			if (!own_match.IsValid() || Applies(match, parsed)) {
				own_match = i;
			}
		}
		if (!parsed.tokenized || !own_match.IsValid()) {
			return result;
		}
		auto &match = parsed.matches[own_match.GetIndex()];
		if (parsed.accepted) {
			result.outcome = SampleOutcome::PARSES;
			return result;
		}
		string fired;
		string hint;
		try {
			con.ExtractStatements(statement);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			auto info = error.ExtraInfo();
			fired = info["recovery_rule"];
			auto lines = StringUtil::Split(error.RawMessage(), "\n");
			hint = lines.size() > 1 && !StringUtil::StartsWith(lines[1], "LINE ") ? lines[1] : string();
		}
		if (fired == rule.name) {
			result.outcome = SampleOutcome::FIRES;
		} else if (!Applies(match, parsed)) {
			const bool behind = parsed.failure.IsValid() && parsed.failure.GetIndex() >= match.span_end;
			result.outcome = behind ? SampleOutcome::FAILS_BEHIND : SampleOutcome::FAILS_BEFORE;
			result.detail = fired.empty() ? hint : fired;
		} else if (!fired.empty()) {
			result.outcome = SampleOutcome::OUTRANKED;
			result.detail = fired;
		} else {
			result.outcome = SampleOutcome::NO_RULE;
			result.detail = hint;
		}
		return result;
	}

public:
	static constexpr idx_t MAX_EXAMPLES_PER_SHAPE = 3;
	static constexpr idx_t MAX_LISTED_SHAPES = 5;
	static constexpr uint64_t DERIVATION_SEED = 20240229;
	static constexpr idx_t MAX_DERIVATION_BUDGET = 48;
	static constexpr idx_t MAX_RULE_DERIVATION_BUDGET = 12;
	static constexpr idx_t MAX_BRANCH_SENTENCES = 64;

	struct ShapeFindings {
		idx_t count = 0;
		vector<OverlapFinding> examples;
		//! The shortest statement that parses and has the shape, if one was found
		string shortest;
	};
	struct RuleFindings {
		idx_t count = 0;
		set<uint64_t> statements;
		map<string, ShapeFindings> shapes;
	};

	shared_ptr<CompiledGrammar> grammar;
	const RecoveryGrammar &recovery;
	ParserOptions options;
	SentenceSampler sampler;
	set<string> shape_words;
	vector<set<string>> rule_words;
	reference_set_t<const Matcher> grammar_matchers;
	map<string, SourceCounts> source_counts;
	//! Per source and first token of a statement that parses: how many there are, and the longest
	map<string, map<string, pair<idx_t, string>>> accepted_by_first_token;
	//! The same for the statements that do not parse, with the shortest
	map<string, map<string, pair<idx_t, string>>> rejected_by_first_token;
	//! Per rule: its matches in statements that parse
	map<string, RuleFindings> findings;
	vector<SampleResult> sample_results;
	map<string, idx_t> sentences_per_rule;
	vector<string> rules_without_frame;
};

//! The statements of a sqllogictest file that are expected to run: what follows `statement ok` or `query`, up to an
//! empty line or the `----` in front of the result
vector<string> TestFileStatements(const string &path) {
	vector<string> result;
	std::ifstream file(path);
	string line;
	bool in_statement = false;
	string statement;
	auto finish = [&]() {
		if (in_statement && !statement.empty()) {
			result.push_back(statement);
		}
		in_statement = false;
		statement.clear();
	};
	while (std::getline(file, line)) {
		if (!line.empty() && line.back() == '\r') {
			line.pop_back();
		}
		if (in_statement) {
			if (line.empty() || line == "----") {
				finish();
				continue;
			}
			statement += (statement.empty() ? "" : "\n") + line;
			continue;
		}
		if (StringUtil::StartsWith(line, "statement ok") || StringUtil::StartsWith(line, "query")) {
			in_statement = true;
		}
	}
	finish();
	return result;
}

void CollectFiles(FileSystem &fs, const string &directory, const vector<string> &extensions, vector<string> &result) {
	vector<string> directories;
	fs.ListFiles(directory, [&](const string &name, bool is_directory) {
		auto path = fs.JoinPath(directory, name);
		if (is_directory) {
			directories.push_back(path);
			return;
		}
		for (auto &extension : extensions) {
			if (StringUtil::EndsWith(name, extension)) {
				result.push_back(path);
				break;
			}
		}
	});
	for (auto &child : directories) {
		CollectFiles(fs, child, extensions, result);
	}
}

string ReadFile(const string &path) {
	std::ifstream file(path);
	return string((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
}

//! The statements of the tests of this repository: the files whose path hashes to `remainder` modulo `one_in`
void CheckTestStatements(OverlapChecker &checker, idx_t one_in, idx_t remainder = 0) {
	auto &fs = TestLocalFileSystem();
	vector<string> files;
	CollectFiles(fs, "test", {".test", ".test_slow", ".test_coverage"}, files);
	std::sort(files.begin(), files.end());
	// the tests are run from the root of the repository
	REQUIRE(files.size() > 1000);
	for (auto &path : files) {
		// (whole files are left out: reading the files takes longer than searching their statements)
		if (StableHash(path) % one_in != remainder) {
			continue;
		}
		for (auto &statement : TestFileStatements(path)) {
			checker.CheckText(statement, "tests");
		}
	}
}

//! The TPC-H and TPC-DS queries: the files whose path hashes to `remainder` modulo `one_in`
void CheckQueryFiles(OverlapChecker &checker, idx_t one_in, idx_t remainder = 0) {
	auto &fs = TestLocalFileSystem();
	vector<string> files;
	CollectFiles(fs, "extension/tpch/dbgen/queries", {".sql"}, files);
	CollectFiles(fs, "extension/tpcds/dsdgen/queries", {".sql"}, files);
	std::sort(files.begin(), files.end());
	REQUIRE(files.size() > 100);
	for (auto &path : files) {
		if (StableHash(path) % one_in != remainder) {
			continue;
		}
		checker.CheckText(ReadFile(path), "tpc");
	}
}

void CheckValidStatements(OverlapChecker &checker) {
	for (auto &rule_case : RECOVERY_RULE_CASES) {
		if (rule_case.kind == RecoveryRuleCaseKind::VALID) {
			checker.CheckText(rule_case.text, "valid");
		}
	}
}

//! Statements derived from the grammar: from the rule of a statement, and - since a query is one of very many
//! statements, and most rules are about queries and expressions - from the rules of a SELECT and of an expression.
//! `count` derivations of each, numbered from `first`
void CheckDerivedStatements(OverlapChecker &checker, idx_t first, idx_t count) {
	checker.CheckDerivedStatements(first, count, "derived: statements");
	checker.CheckDerivedSentences("SimpleSelect", string(), first, count, "derived: queries");
	checker.CheckDerivedSentences(INLINED_EXPRESSION_RULE, "SELECT ", first, count, "derived: expressions");
}

string OneLine(const string &text, idx_t max_length = 400) {
	auto result = StringUtil::Replace(StringUtil::Replace(text, "\n", " "), "\t", " ");
	if (result.size() > max_length) {
		result = result.substr(0, max_length) + " ...";
	}
	return result;
}

const char *OutcomeName(SampleOutcome outcome) {
	switch (outcome) {
	case SampleOutcome::FIRES:
		return "fires";
	case SampleOutcome::OUTRANKED:
		return "another rule wins";
	case SampleOutcome::PARSES:
		return "PARSES";
	case SampleOutcome::FAILS_BEHIND:
		return "parser fails behind the match";
	case SampleOutcome::FAILS_BEFORE:
		return "parser fails in front of the span";
	case SampleOutcome::NO_RULE:
		return "no rule gives the message";
	default:
		return "not matched as derived";
	}
}

//! Writes everything that was found to a file, for whoever changes the grammar or the rules: the test itself only
//! shows the first findings
void WriteReport(OverlapChecker &checker, const string &path, bool with_sentences) {
	std::ofstream out(path);
	out << "statements searched for matches of recovery rules (a match: the pattern of a rule, context and span,\n"
	    << "matches tokens of a statement that parses)\n";
	for (auto &entry : checker.source_counts) {
		out << "  " << entry.first << ": " << entry.second.statements << " statements, " << entry.second.accepted
		    << " parse, " << entry.second.positions << " token positions, " << entry.second.matches << " matches\n";
	}
	out << "rules: " << checker.recovery.rules.size() << ", with a match: " << checker.findings.size() << "\n\n";
	for (auto &source : checker.accepted_by_first_token) {
		if (source.first == "tests") {
			continue;
		}
		out << "statements that parse, " << source.first << ", by first token (with the longest):\n";
		for (auto &kind : source.second) {
			out << "  " << kind.first << " " << kind.second.first << ": " << OneLine(kind.second.second, 300) << "\n";
		}
		out << "\n";
	}
	for (auto &source : checker.rejected_by_first_token) {
		if (source.first == "tests") {
			continue;
		}
		out << "statements that do not parse, " << source.first << ", by first token (with the shortest):\n";
		for (auto &kind : source.second) {
			out << "  " << kind.first << " " << kind.second.first << ": " << OneLine(kind.second.second, 300) << "\n";
		}
		out << "\n";
	}
	vector<pair<idx_t, string>> ranked;
	for (auto &entry : checker.findings) {
		ranked.emplace_back(entry.second.count, entry.first);
	}
	std::sort(ranked.begin(), ranked.end(), [](const pair<idx_t, string> &a, const pair<idx_t, string> &b) {
		return a.first != b.first ? a.first > b.first : a.second < b.second;
	});
	for (auto &entry : ranked) {
		auto &rule = checker.findings[entry.second];
		out << entry.second << ": " << rule.count << " matches in " << rule.statements.size() << " statements, "
		    << rule.shapes.size() << " shapes\n";
		for (idx_t i = 0; i < checker.recovery.rules.size(); i++) {
			if (checker.recovery.rules[i].name != entry.second) {
				continue;
			}
			auto &data = INLINED_RECOVERY_RULES[i];
			out << "  pattern:" << (data.at_statement_start ? " ^" : "");
			for (idx_t k = 0; k < data.elements.count; k++) {
				out << (k == data.span_begin ? " @ " : " ") << INLINED_RECOVERY_ELEMENTS[data.elements.begin + k];
			}
			out << "\n";
		}
		vector<pair<idx_t, string>> shapes;
		for (auto &shape : rule.shapes) {
			shapes.emplace_back(shape.second.count, shape.first);
		}
		std::sort(shapes.begin(), shapes.end(), [](const pair<idx_t, string> &a, const pair<idx_t, string> &b) {
			return a.first != b.first ? a.first > b.first : a.second < b.second;
		});
		idx_t shown = 0;
		for (auto &shape : shapes) {
			if (shown++ >= 40) {
				out << "  ... " << shapes.size() - 40 << " more shapes\n";
				break;
			}
			out << "  shape (" << shape.first << "x): " << OneLine(shape.second, 200) << "\n";
			for (auto &example : rule.shapes[shape.second].examples) {
				out << "    [" << example.source << "] tokens " << example.start << "-" << example.span_end
				    << ", span from " << example.span_start << ": " << OneLine(example.matched, 200) << "\n"
				    << "      in: " << OneLine(example.statement) << "\n";
				if (shown > 5) {
					break;
				}
			}
		}
		out << "\n";
	}
	out << "the matches as `# overlaps:` lines (one statement per shape; * for a rule with more than "
	    << OverlapChecker::MAX_LISTED_SHAPES << " shapes), the reason left to give:\n";
	for (auto &entry : checker.findings) {
		auto &rule = entry.second;
		const bool any = rule.shapes.size() > OverlapChecker::MAX_LISTED_SHAPES;
		if (any) {
			out << entry.first << "\t# overlaps: * -- \n";
		}
		idx_t listed = 0;
		for (auto &shape : rule.shapes) {
			if (any && listed++ >= 1) {
				break;
			}
			out << entry.first << "\t# overlaps: " << OneLine(shape.second.shortest, 2000) << " -- \n";
		}
	}
	if (!with_sentences) {
		return;
	}
	out << "\nsentences derived from the patterns of the rules, each put into the `# fires:` statement of its rule\n";
	map<string, map<SampleOutcome, vector<reference<SampleResult>>>> by_rule;
	map<SampleOutcome, idx_t> totals;
	for (auto &result : checker.sample_results) {
		by_rule[result.rule][result.outcome].push_back(result);
		totals[result.outcome]++;
	}
	out << "  sentences: " << checker.sample_results.size() << "\n";
	for (auto &entry : totals) {
		out << "  " << OutcomeName(entry.first) << ": " << entry.second << "\n";
	}
	for (auto &rule : checker.rules_without_frame) {
		out << "  no match of " << rule << " on its `# fires:` statement applies to the failing token\n";
	}
	out << "\n";
	for (auto &rule : by_rule) {
		out << rule.first << ":";
		for (auto &outcome : rule.second) {
			out << " " << OutcomeName(outcome.first) << " " << outcome.second.size() << ";";
		}
		out << "\n";
		for (auto &outcome : rule.second) {
			if (outcome.first == SampleOutcome::FIRES) {
				continue;
			}
			idx_t shown = 0;
			for (auto &result : outcome.second) {
				if (shown++ >= 6) {
					out << "    ...\n";
					break;
				}
				out << "  " << OutcomeName(outcome.first)
				    << (result.get().detail.empty() ? "" : " (" + OneLine(result.get().detail, 120) + ")") << ": "
				    << OneLine(result.get().statement) << "\n      sentence: " << OneLine(result.get().sentence, 200)
				    << "\n";
			}
		}
	}
}

//! What the `# overlaps:` lines above a rule say it may match in statements that parse
struct ExpectedOverlaps {
	//! `# overlaps: *`
	bool any = false;
	//! The shapes of the matches of the rule in its `# overlaps:` statements
	set<string> shapes;
};

//! Holds what was found against what the rules say about themselves. Returns what is wrong, one entry per defect.
vector<string> VerifyFindings(OverlapChecker &checker) {
	static constexpr idx_t MAX_REPORTED_SHAPES = 3;
	vector<string> failures;
	auto &rules = checker.recovery.rules;
	unordered_map<string, idx_t> rule_index;
	for (idx_t i = 0; i < rules.size(); i++) {
		rule_index[rules[i].name] = i;
	}
	// The `# overlaps:` lines are the complete list of what a rule may match in statements that parse. A line whose
	// statement the rule does not match in (any more) is stale: the rule or the grammar changed, and the line has
	// to go.
	map<string, ExpectedOverlaps> expected;
	for (auto &rule_case : RECOVERY_RULE_CASES) {
		string rule = rule_case.rule;
		string text = rule_case.text;
		if (rule_case.kind == RecoveryRuleCaseKind::OVERLAPS_ANY) {
			expected[rule].any = true;
			continue;
		}
		if (rule_case.kind != RecoveryRuleCaseKind::OVERLAPS) {
			continue;
		}
		REQUIRE(rule_index.count(rule));
		auto parsed = checker.ParseText(text);
		if (!parsed.accepted) {
			failures.push_back(rule + ": the statement of `# overlaps: " + text +
			                   "` does not parse: an `# overlaps:` line is for a statement that parses");
			continue;
		}
		bool matched = false;
		for (auto &match : parsed.matches) {
			if (match.rule != rule_index[rule]) {
				continue;
			}
			matched = true;
			expected[rule].shapes.insert(checker.TokenShape(match.rule, parsed.tokens, match.start, match.span_end));
		}
		if (!matched) {
			failures.push_back(rule + ": the rule does not match in the statement of `# overlaps: " + text +
			                   "`: remove the line");
		}
	}
	// a match in a statement that parses, without a line that says so
	for (auto &entry : checker.findings) {
		auto &rule_expected = expected[entry.first];
		if (rule_expected.any) {
			continue;
		}
		idx_t unexpected = 0;
		string examples;
		for (auto &shape : entry.second.shapes) {
			if (rule_expected.shapes.count(shape.first)) {
				continue;
			}
			if (unexpected++ < MAX_REPORTED_SHAPES) {
				auto &example = shape.second.examples[0];
				examples +=
				    "\n    `" + example.matched + "` (" + example.source + ") in: " + OneLine(example.statement);
			}
		}
		if (unexpected > 0) {
			failures.push_back(entry.first + " matches in statements that parse: " + to_string(unexpected) +
			                   " shape(s) that no `# overlaps:` line above the rule accounts for:" + examples);
		}
	}
	// The sentences of a rule. At least one gets the message of the rule itself. Where the rule applies - the parser
	// fails on a token of its span - the rule answers: a sentence that gets the message of another rule shows two
	// rules that claim the same mistake, and one that gets no rule shows a hint that comes before the rules (a
	// fallback rule gives way to those). And the parser does not get past the match: a sentence that is valid up to
	// the end of the span of the rule is not the mistake the rule describes.
	set<string> fires;
	for (auto &result : checker.sample_results) {
		switch (result.outcome) {
		case SampleOutcome::FIRES:
			fires.insert(result.rule);
			break;
		case SampleOutcome::OUTRANKED:
			failures.push_back(result.rule + ": `" + result.statement + "` gets the message of " + result.detail +
			                   ": two rules match the same mistake, narrow one of them");
			break;
		case SampleOutcome::NO_RULE:
			if (!rules[rule_index[result.rule]].fallback) {
				failures.push_back(result.rule + ": `" + result.statement + "` gets no rule, but: " + result.detail);
			}
			break;
		case SampleOutcome::FAILS_BEHIND:
			failures.push_back(result.rule + ": `" + result.statement +
			                   "` is valid up to the end of what the rule matches (the parser fails behind it): the "
			                   "span has to reach the token that is wrong");
			break;
		default:
			break;
		}
	}
	for (auto &rule : checker.rules_without_frame) {
		failures.push_back(rule + ": no match of the rule on its `# fires:` statement applies to the failing token");
	}
	if (!checker.sample_results.empty()) {
		for (auto &rule : rules) {
			if (!fires.count(rule.name)) {
				failures.push_back(rule.name + ": no sentence derived from its pattern gets the message of the rule");
			}
		}
	}
	return failures;
}

//! Reports what was found. With RECOVERY_RULE_OVERLAP_REPORT=<file> everything is written to that file: the test
//! itself shows the first matches of every rule only.
void RequireNoFindings(OverlapChecker &checker) {
	auto report = std::getenv("RECOVERY_RULE_OVERLAP_REPORT");
	if (report) {
		WriteReport(checker, report, true);
	}
	auto failures = VerifyFindings(checker);
	INFO(StringUtil::Join(failures, "\n"));
	REQUIRE(failures.empty());
}

} // namespace

TEST_CASE("No recovery rule matches inside a statement that parses", "[api][grammar_extension][.]") {
	// a share of the query files and of the test files, and fewer derivations: the test below has all of them
	static constexpr idx_t FAST_QUERY_SHARE = 4;
	static constexpr idx_t FAST_TEST_SHARE = 48;
	OverlapChecker checker;
	CheckValidStatements(checker);
	CheckQueryFiles(checker, FAST_QUERY_SHARE);
	CheckTestStatements(checker, FAST_TEST_SHARE);
	CheckDerivedStatements(checker, 0, 300);
	checker.CheckRuleSentences(3);
	RequireNoFindings(checker);
	// what was searched is there: the files were found, and derivations parse
	REQUIRE(checker.source_counts["valid"].accepted >= checker.recovery.rules.size() * 9 / 10);
	REQUIRE(checker.source_counts["tpc"].accepted > 10);
	REQUIRE(checker.source_counts["tests"].accepted > 500);
	REQUIRE(checker.source_counts["derived: statements"].accepted > 30);
	REQUIRE(checker.source_counts["derived: queries"].accepted > 30);
	REQUIRE(checker.source_counts["derived: expressions"].accepted > 30);
	REQUIRE(checker.sample_results.size() >= checker.recovery.rules.size());
}

// Everything, in hidden tests (`[.]`): the CI test runner gives a batch with a slow test 300 seconds, so the full
// search is split into cases that each take a fraction of that. Together they cover all query files and test
// files, 30000 derivations of each kind and 20 random sentences per rule.
static constexpr idx_t ALL_TEST_SHARES = 6;

static void CheckAllTestStatements(idx_t share) {
	OverlapChecker checker;
	CheckTestStatements(checker, ALL_TEST_SHARES, share);
	RequireNoFindings(checker);
	// the files were found: the shares are not of the same size
	REQUIRE(checker.source_counts["tests"].accepted > 80000 / ALL_TEST_SHARES / 2);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (test files 1 of 6)",
          "[api][grammar_extension][.]") {
	CheckAllTestStatements(0);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (test files 2 of 6)",
          "[api][grammar_extension][.]") {
	CheckAllTestStatements(1);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (test files 3 of 6)",
          "[api][grammar_extension][.]") {
	CheckAllTestStatements(2);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (test files 4 of 6)",
          "[api][grammar_extension][.]") {
	CheckAllTestStatements(3);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (test files 5 of 6)",
          "[api][grammar_extension][.]") {
	CheckAllTestStatements(4);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (test files 6 of 6)",
          "[api][grammar_extension][.]") {
	CheckAllTestStatements(5);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (query files and rule sentences)",
          "[api][grammar_extension][.]") {
	OverlapChecker checker;
	CheckValidStatements(checker);
	CheckQueryFiles(checker, 1);
	checker.CheckRuleSentences(20);
	RequireNoFindings(checker);
	REQUIRE(checker.source_counts["tpc"].accepted > 100);
}

TEST_CASE("No recovery rule matches inside any statement of the tests (derivations)", "[api][grammar_extension][.]") {
	OverlapChecker checker;
	CheckDerivedStatements(checker, 0, 30000);
	RequireNoFindings(checker);
}
