#include "catch.hpp"
#include <fstream>
#include <set>
#include <algorithm>
#include <atomic>
#include <thread>
#include <type_traits>
#include "test_helpers.hpp"
#include "test_exception_matcher.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/main/parse_iterator.hpp"
#include "duckdb/main/settings/sql.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/grammar_extension.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/dialect_extension.hpp"
#include "duckdb/parser/peg/syntax_error.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/peg/keyword_helper/default_keyword_maps.hpp"
#include "duckdb/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "duckdb/parser/peg/keyword_helper/parsed_grammar_keyword_helper.hpp"
#include "duckdb/parser/peg/matcher/identifier_matcher.hpp"
#include "duckdb/parser/peg/matcher/choice_matcher.hpp"
#include "duckdb/parser/peg/matcher/keyword_matcher.hpp"
#include "duckdb/parser/peg/matcher/list.hpp"
#include "duckdb/parser/peg/matcher/list_matcher.hpp"
#include "duckdb/parser/peg/matcher_stack.hpp"
#include "duckdb/parser/peg/matcher_factory.hpp"
#include "duckdb/parser/peg/parsed_grammar.hpp"
#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "recovery_rule_cases.hpp"

using namespace duckdb;

struct LiteralChoiceTestResult {
	bool success;
	idx_t position;
	idx_t max_position;
	string tree;
};

static compiled_rules_map_t CompileTestProgramRule(const ParsedGrammar &grammar) {
	compiled_rules_map_t rules;
	auto rule = grammar.GetRule("Program");
	if (!rule) {
		throw InternalException("Test grammar is missing the Program rule");
	}
	rules.emplace(rule->name, make_uniq<CompiledGrammarRule>(rule->name, rule->transform_process, rule->collapsible));
	return rules;
}

static vector<MatcherSuggestion> GetLiteralChoiceSuggestions(const Matcher &matcher) {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_position = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_position);
	MatchState state(iterator, context);
	matcher.AddSuggestion(state);
	return suggestions;
}

TEST_CASE("Literal choice dispatch retains autocomplete metadata", "[api][grammar_extension]") {
	auto compiled = CompiledGrammar::Create();
	auto grammar = ParsedGrammar::Parse("Program <- 'TABLE' / '(' / '.' / 'table'");
	auto rules = CompileTestProgramRule(grammar);
	MatcherAllocator allocator;
	MatcherFactory factory(allocator, grammar, rules, compiled->GetKeywordHelper(), {});
	auto &root = factory.CreateRootMatcher("Program").Cast<ListMatcher>();
	auto &choice = root.matchers[0].get().Cast<ChoiceMatcher>();
	vector<reference<Matcher>> children = choice.matchers;
	ChoiceMatcher sequential(std::move(children));
	auto actual = GetLiteralChoiceSuggestions(choice);
	auto expected = GetLiteralChoiceSuggestions(sequential);
	REQUIRE(actual.size() == 3);
	REQUIRE(actual.size() == expected.size());
	for (idx_t i = 0; i < actual.size(); i++) {
		REQUIRE(actual[i].type == expected[i].type);
		REQUIRE(actual[i].keyword.candidate == expected[i].keyword.candidate);
		REQUIRE(actual[i].keyword.score_bonus == expected[i].keyword.score_bonus);
		REQUIRE(actual[i].keyword.extra_char == expected[i].keyword.extra_char);
		REQUIRE(actual[i].keyword.candidate_type == expected[i].keyword.candidate_type);
	}
}

static LiteralChoiceTestResult MatchLiteralChoiceTest(const Matcher &matcher, const string &text, MatchMode mode) {
	vector<MatcherToken> tokens;
	if (!text.empty()) {
		tokens.emplace_back(text, 0, TokenType::KEYWORD);
	}
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	ArenaAllocator packrat_allocator(Allocator::DefaultAllocator());
	ParserPackratCache packrat(packrat_allocator);
	idx_t max_position = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_position, mode,
	                     IdentifierCaseMode::PRESERVE_CASE, &packrat);
	MatchState state(iterator, context);
	auto result = matcher.MatchParseResult(state);
	return {result.IsSuccess(), state.token_iterator.Position(), max_position,
	        result.HasParseResult() ? result.GetParseResult()->ToString() : string()};
}

TEST_CASE("Literal choice dispatch preserves ordered choice results", "[api][grammar_extension]") {
	auto compiled = CompiledGrammar::Create();
	auto grammar = ParsedGrammar::Parse("Program <- 'SELECT' / 'FROM' / 'select' / 'WHERE' / '('");
	auto rules = CompileTestProgramRule(grammar);
	MatcherAllocator allocator;
	MatcherFactory factory(allocator, grammar, rules, compiled->GetKeywordHelper(), {});
	auto &root = factory.CreateRootMatcher("Program").Cast<ListMatcher>();
	auto &choice = root.matchers[0].get().Cast<ChoiceMatcher>();
	vector<reference<Matcher>> children = choice.matchers;
	ChoiceMatcher sequential(std::move(children));
	auto &table = compiled->GetKeywordHelper().GetLiteralTable();
	REQUIRE(choice.matchers[0].get().Cast<KeywordMatcher>().GetDispatchLiteral(table).IsValid());
	for (auto &text : vector<string> {"WHERE", "unknown_literal"}) {
		vector<MatcherToken> tokens {MatcherToken(text, 0, TokenType::KEYWORD)};
		TokenIterator iterator(tokens);
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator parse_results;
		idx_t max_position = 0;
		ArenaAllocator process_allocator(Allocator::DefaultAllocator());
		MatchContext context(suggestions, parse_results, process_allocator, max_position);
		MatchState state(iterator, context);
		auto process = choice.StartMatch(state);
		auto step = process->Resume(nullopt);
		if (text == "WHERE") {
			REQUIRE(step.GetChild());
			REQUIRE(&step.GetChild()->matcher == &choice.matchers[3].get());
		} else {
			REQUIRE_FALSE(step.GetChild());
			REQUIRE_FALSE(step.GetResult().IsSuccess());
		}
	}
	for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
		for (auto &text : vector<string> {"select", "FROM", "where", "(", "unknown_literal", ""}) {
			auto actual = MatchLiteralChoiceTest(choice, text, mode);
			auto expected = MatchLiteralChoiceTest(sequential, text, mode);
			REQUIRE(actual.success == expected.success);
			REQUIRE(actual.position == expected.position);
			REQUIRE(actual.max_position == expected.max_position);
			REQUIRE(actual.tree == expected.tree);
		}
	}
}

class DispatchOverrideKeywordMatcher final : public KeywordMatcher {
public:
	DispatchOverrideKeywordMatcher(const string &keyword, const KeywordInfo &info, const PEGKeywordHelper &helper,
	                               idx_t &calls_p)
	    : KeywordMatcher(keyword, info, helper), calls(calls_p), accepts_from(keyword == "SELECT") {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		calls++;
		auto token = state.token_iterator.Current();
		if (accepts_from && token && StringUtil::CIEquals(token->text, "FROM")) {
			state.token_iterator.Advance();
			return MatcherResult::Success();
		}
		return KeywordMatcher::MatchAtomic(state);
	}

private:
	idx_t &calls;
	bool accepts_from;
};

class DispatchOverrideMatcherFactory final : public MatcherFactory {
public:
	DispatchOverrideMatcherFactory(MatcherAllocator &allocator, const ParsedGrammar &grammar,
	                               const compiled_rules_map_t &rules, const PEGKeywordHelper &helper_p, idx_t &calls_p)
	    : MatcherFactory(allocator, grammar, rules, helper_p, {}), helper(helper_p), calls(calls_p) {
	}

private:
	unique_ptr<KeywordMatcher> CreateKeyword(const string &keyword, const KeywordInfo &info) const override {
		return make_uniq<DispatchOverrideKeywordMatcher>(keyword, info, helper, calls);
	}

	const PEGKeywordHelper &helper;
	idx_t &calls;
};

TEST_CASE("Literal dispatch does not assume custom keyword matcher semantics", "[api][grammar_extension]") {
	auto compiled = CompiledGrammar::Create();
	auto grammar = ParsedGrammar::Parse("Program <- 'SELECT' / 'FROM'");
	auto rules = CompileTestProgramRule(grammar);
	MatcherAllocator allocator;
	idx_t calls = 0;
	DispatchOverrideMatcherFactory factory(allocator, grammar, rules, compiled->GetKeywordHelper(), calls);
	auto &root = factory.CreateRootMatcher("Program");
	auto result = MatchLiteralChoiceTest(root, "FROM", MatchMode::RECOGNIZE_ONLY);
	REQUIRE(result.success);
	REQUIRE(result.position == 1);
	REQUIRE(calls == 1);
}

TEST_CASE("Literal dispatch leaves mixed and unregistered alternatives unchanged", "[api][grammar_extension]") {
	auto compiled = CompiledGrammar::Create();
	for (auto &definition : vector<string> {"Program <- 'SELECT' / ('FROM' 'WHERE')",
	                                        "Program <- 'SELECT' / 'unregistered_dispatch_word'"}) {
		auto grammar = ParsedGrammar::Parse(definition);
		auto rules = CompileTestProgramRule(grammar);
		MatcherAllocator allocator;
		MatcherFactory factory(allocator, grammar, rules, compiled->GetKeywordHelper(), {});
		auto &root = factory.CreateRootMatcher("Program").Cast<ListMatcher>();
		auto &choice = root.matchers[0].get().Cast<ChoiceMatcher>();
		vector<reference<Matcher>> children = choice.matchers;
		ChoiceMatcher sequential(std::move(children));
		for (auto &text : vector<string> {"SELECT", "FROM", "unregistered_dispatch_word", "missing"}) {
			auto actual = MatchLiteralChoiceTest(choice, text, MatchMode::BUILD_PARSE_RESULT);
			auto expected = MatchLiteralChoiceTest(sequential, text, MatchMode::BUILD_PARSE_RESULT);
			REQUIRE(actual.success == expected.success);
			REQUIRE(actual.position == expected.position);
			REQUIRE(actual.max_position == expected.max_position);
			REQUIRE(actual.tree == expected.tree);
		}
	}
}

TEST_CASE("Keyword category masks require explicit conversions and valid IDs", "[api][grammar_extension]") {
	static_assert(!std::is_convertible<uint8_t, keyword_categories_t>::value, "Category masks must be explicit");
	static_assert(!std::is_convertible<keyword_categories_t, uint8_t>::value, "Category masks must stay opaque");
	static_assert(!std::is_assignable<keyword_categories_t &, uint8_t>::value, "Raw masks must be explicit");
	constexpr auto first = keyword_categories_t::CreateCategory(0);
	constexpr auto last = keyword_categories_t::CreateCategory(keyword_categories_t::MAX_CATEGORY_ID - 1);
	static_assert(sizeof(keyword_categories_t) == sizeof(uint8_t), "Category masks must remain compact");
	REQUIRE(static_cast<uint8_t>(first) == 1);
	REQUIRE(static_cast<uint8_t>(last) == 128);
	REQUIRE(keyword_categories_t(static_cast<uint8_t>(first)) == first);
	REQUIRE((first & last) == keyword_categories_t());
	REQUIRE(((first | last) & first) == first);
	REQUIRE(first != keyword_categories_t());
	REQUIRE_THROWS_WITH(keyword_categories_t::CreateCategory(keyword_categories_t::MAX_CATEGORY_ID),
	                    Catch::Contains("Keyword category ID must be between"));
	REQUIRE_THROWS_WITH(keyword_categories_t::CreateCategory(256),
	                    Catch::Contains("Keyword category ID must be between"));
}

TEST_CASE("Literal IDs and opaque flags are independent", "[api][grammar_extension]") {
	REQUIRE(sizeof(LiteralInfo) == sizeof(uint32_t));
	REQUIRE(sizeof(LiteralInfo().LiteralId()) == sizeof(uint16_t));
	LiteralInfo missing;
	REQUIRE(missing.LiteralId() == 0);
	REQUIRE_FALSE(missing.IsKeyword());
	REQUIRE_FALSE(missing.HasAnyFlags(~keyword_categories_t()));
	LiteralInfo original(LiteralInfo::MAX_LITERAL_ID);
	REQUIRE(original.LiteralId() == 65535);
	REQUIRE_FALSE(original.IsKeyword());
	LiteralInfo accumulated(LiteralInfo::MAX_LITERAL_ID);
	keyword_categories_t expected_flags;
	for (idx_t id = 0; id < keyword_categories_t::MAX_CATEGORY_ID; id++) {
		auto flag = keyword_categories_t::CreateCategory(id);
		LiteralInfo literal(LiteralInfo::MAX_LITERAL_ID, flag);
		REQUIRE(literal.HasAnyFlags(flag));
		REQUIRE_FALSE(literal.HasAnyFlags(~flag));
		REQUIRE_FALSE(literal.HasAnyFlags(keyword_categories_t()));
		REQUIRE(literal.IsKeyword());
		REQUIRE(literal.LiteralId() == original.LiteralId());
		REQUIRE_FALSE(literal == original);
		LiteralInfo copy(literal);
		REQUIRE(copy == literal);
		LiteralInfo unassigned;
		unassigned.AddCategories(flag);
		REQUIRE(unassigned.LiteralId() == 0);
		REQUIRE(unassigned.IsKeyword());
		REQUIRE(unassigned.CategoryFlags() == flag);
		accumulated.AddCategories(flag);
		expected_flags |= flag;
		REQUIRE(accumulated.LiteralId() == LiteralInfo::MAX_LITERAL_ID);
		REQUIRE(accumulated.CategoryFlags() == expected_flags);
		LiteralInfo before(accumulated);
		accumulated.AddCategories(flag);
		accumulated.AddCategories(keyword_categories_t());
		REQUIRE(accumulated == before);
	}
}

TEST_CASE("Keyword categories match the grammar literal table", "[api][grammar_extension]") {
	auto &keyword_helper = DuckDBKeywordHelper::Instance();
	auto keywords = keyword_helper.KeywordList();
	REQUIRE(!keywords.empty());
	for (auto &keyword : keywords) {
		auto mixed_case = StringUtil::Lower(keyword.name);
		mixed_case[0] = StringUtil::CharacterToUpper(mixed_case[0]);
		for (auto &word : {StringUtil::Lower(keyword.name), StringUtil::Upper(keyword.name), mixed_case}) {
			INFO(word);
			auto expected = DefaultKeywordMaps::GetKeywordCategory(keyword_helper.LookupKeyword(word));
			REQUIRE(expected != KeywordCategory::KEYWORD_NONE);
			REQUIRE(KeywordHelper::KeywordCategoryType(word) == expected);
		}
	}
	// a grammar literal that is not a keyword
	REQUIRE(keyword_helper.IsGrammarWord("REPOSITORY"));
	REQUIRE(KeywordHelper::KeywordCategoryType("REPOSITORY") == KeywordCategory::KEYWORD_NONE);
	REQUIRE(KeywordHelper::KeywordCategoryType("my_column") == KeywordCategory::KEYWORD_NONE);
}

TEST_CASE("Default keyword categories decode independently of literal IDs", "[api][grammar_extension]") {
	DefaultKeywordMaps maps;
	vector<KeywordCategory> expected;
	REQUIRE(DefaultKeywordMaps::GetKeywordCategories(LiteralInfo()).empty());
	REQUIRE(DefaultKeywordMaps::GetKeywordCategories(LiteralInfo(LiteralInfo::MAX_LITERAL_ID)).empty());
	vector<pair<KeywordCategory, reference<case_insensitive_set_t>>> categories {
	    {KeywordCategory::KEYWORD_RESERVED, maps.reserved_keyword_map},
	    {KeywordCategory::KEYWORD_UNRESERVED, maps.unreserved_keyword_map},
	    {KeywordCategory::KEYWORD_TYPE_FUNC, maps.typefunc_keyword_map},
	    {KeywordCategory::KEYWORD_COL_NAME, maps.colname_keyword_map},
	    {KeywordCategory::KEYWORD_TYPE_NAME, maps.typename_keyword_map}};
	for (auto &category : categories) {
		category.second.get().insert("overlapping");
		expected.push_back(category.first);
		auto single_word = "category_" + to_string(expected.size());
		category.second.get().insert(single_word);
		REQUIRE(DefaultKeywordMaps::GetKeywordCategories(maps.LookupKeyword(single_word)) ==
		        vector<KeywordCategory> {category.first});
		for (auto id : {uint16_t(0), uint16_t(1), LiteralInfo::MAX_LITERAL_ID}) {
			auto info = maps.LookupKeyword("OVERLAPPING", id);
			REQUIRE(info.LiteralId() == id);
			REQUIRE(DefaultKeywordMaps::GetKeywordCategories(info) == expected);
		}
	}
}

TEST_CASE("Grammar literal IDs reject overflow", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("LiteralTest <- '('");
	case_insensitive_map_t<LiteralInfo> keywords;
	const auto flags = keyword_categories_t::CreateCategory(6) | keyword_categories_t::CreateCategory(7);
	for (idx_t i = 1; i < LiteralInfo::MAX_LITERAL_ID; i++) {
		keywords.emplace("literal_limit_" + to_string(i), LiteralInfo(0, flags));
	}
	GrammarLiteralTable table(grammar, keywords);
	idx_t max_id = table.Lookup("(").LiteralId();
	for (auto &entry : keywords) {
		auto info = table.Lookup(entry.first);
		REQUIRE(info.LiteralId() != 0);
		REQUIRE(info.HasAnyFlags(keyword_categories_t::CreateCategory(6)));
		REQUIRE(info.HasAnyFlags(keyword_categories_t::CreateCategory(7)));
		max_id = MaxValue<idx_t>(max_id, info.LiteralId());
	}
	REQUIRE(max_id == LiteralInfo::MAX_LITERAL_ID);
	keywords.emplace("one_literal_too_many", LiteralInfo());
	REQUIRE_THROWS_WITH(GrammarLiteralTable(grammar, keywords),
	                    Catch::Matchers::Contains("Grammar has too many distinct literals"));
}

TEST_CASE("Grammar literal IDs include category-only words and overlapping categories", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("LiteralTest <- 'SELECT' / 'select' / '('");
	DefaultKeywordMaps categories;
	categories.reserved_keyword_map.insert("SELECT");
	categories.typefunc_keyword_map.insert("category_only");
	categories.typename_keyword_map.insert("CATEGORY_ONLY");
	GrammarLiteralTable table(grammar, categories.ToLiteralMap());
	REQUIRE(sizeof(LiteralInfo) == sizeof(uint32_t));
	REQUIRE(table.Lookup("select") == table.Lookup("SELECT"));
	REQUIRE(table.Lookup("SELECT").LiteralId() != 0);
	REQUIRE(table.Lookup("SELECT").IsKeyword());
	REQUIRE(table.Lookup("(").LiteralId() != 0);
	REQUIRE_FALSE(table.Lookup("(").IsKeyword());
	REQUIRE(table.Lookup("category_only").LiteralId() != 0);
	vector<KeywordCategory> expected {KeywordCategory::KEYWORD_TYPE_FUNC, KeywordCategory::KEYWORD_TYPE_NAME};
	REQUIRE(DefaultKeywordMaps::GetKeywordCategories(table.Lookup("category_only")) == expected);
	REQUIRE(DefaultKeywordMaps::GetKeywordCategories(table.Lookup("SELECT")) ==
	        vector<KeywordCategory> {KeywordCategory::KEYWORD_RESERVED});
	REQUIRE(DefaultKeywordMaps::GetKeywordCategories(table.Lookup("(")).empty());
	REQUIRE(DefaultKeywordMaps::GetKeywordCategories(table.Lookup("missing")).empty());
	REQUIRE(table.Lookup("missing").LiteralId() == 0);
	REQUIRE_FALSE(table.Lookup("missing").IsKeyword());
}

TEST_CASE("Literal lookup preserves long grammar literals and category-only words", "[api][grammar_extension]") {
	auto literal = string(256, 'a');
	auto keyword = string(512, 'b');
	auto grammar = ParsedGrammar::Parse("LiteralTest <- '" + literal + "'");
	const auto flag = keyword_categories_t::CreateCategory(6);
	case_insensitive_map_t<LiteralInfo> keywords;
	keywords.emplace(keyword, LiteralInfo(0, flag));
	GrammarLiteralTable table(grammar, keywords);
	REQUIRE(table.Lookup(literal).LiteralId() != 0);
	REQUIRE(table.Lookup(StringUtil::Upper(literal)) == table.Lookup(literal));
	REQUIRE(table.Lookup(keyword).HasAnyFlags(flag));
	REQUIRE(table.Lookup(StringUtil::Upper(keyword)) == table.Lookup(keyword));
	REQUIRE(table.Lookup(keyword + "b") == LiteralInfo());
	REQUIRE(table.Lookup(string(512, 'c')) == LiteralInfo());
	REQUIRE(table.Lookup(string(65536, 'a')) == LiteralInfo());
}

TEST_CASE("Grammar literal tables preserve dialect-defined flags", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("LiteralTest <- 'SHARED' / 'shared' / 'plain'");
	const keyword_categories_t first_flag = keyword_categories_t::CreateCategory(6);
	const keyword_categories_t second_flag = keyword_categories_t::CreateCategory(7);
	case_insensitive_map_t<LiteralInfo> keywords;
	keywords.emplace("shared", LiteralInfo(0, first_flag | second_flag));
	keywords.emplace("category_only", LiteralInfo(0, second_flag));
	GrammarLiteralTable table(grammar, keywords);

	auto shared = table.Lookup("SHARED");
	auto category_only = table.Lookup("CATEGORY_ONLY");
	auto plain = table.Lookup("plain");
	REQUIRE(shared == table.Lookup("shared"));
	REQUIRE(shared.LiteralId() != 0);
	REQUIRE(category_only.LiteralId() != 0);
	REQUIRE(plain.LiteralId() != 0);
	REQUIRE(shared.LiteralId() != category_only.LiteralId());
	REQUIRE(shared.LiteralId() != plain.LiteralId());
	REQUIRE(category_only.LiteralId() != plain.LiteralId());
	REQUIRE(shared.HasAnyFlags(first_flag));
	REQUIRE(shared.HasAnyFlags(second_flag));
	REQUIRE(category_only.HasAnyFlags(second_flag));
	REQUIRE_FALSE(category_only.HasAnyFlags(first_flag));
	REQUIRE_FALSE(plain.IsKeyword());
	REQUIRE_FALSE(plain.HasAnyFlags(first_flag | second_flag));
	REQUIRE(table.Lookup("missing") == LiteralInfo());
}

TEST_CASE("Token literal caches follow grammar identity and token edits", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("LiteralTest <- 'SELECT'");
	DefaultKeywordMaps first_categories;
	first_categories.reserved_keyword_map.insert("SELECT");
	DefaultKeywordMaps second_categories;
	second_categories.unreserved_keyword_map.insert("SELECT");
	second_categories.typename_keyword_map.insert("extension_word");
	GrammarLiteralTable first(grammar, first_categories.ToLiteralMap());
	optional<GrammarLiteralTable> second;
	second.emplace(grammar, second_categories.ToLiteralMap());
	vector<MatcherToken> tokens {MatcherToken("select", 0, TokenType::KEYWORD),
	                             MatcherToken("extension_word", 7, TokenType::IDENTIFIER)};
	TokenIterator iterator(tokens);
	REQUIRE(iterator.CurrentLiteralInfo(first) == first.Lookup("SELECT"));
	TokenIterator branch(iterator);
	branch.Advance();
	branch.SetPreviousTokenType(TokenType::COLUMN_NAME);
	REQUIRE(iterator.CurrentLiteralInfo(first) == first.Lookup("SELECT"));
	REQUIRE(iterator.CurrentLiteralInfo(*second) == second->Lookup("SELECT"));
	REQUIRE_FALSE(iterator.CurrentLiteralInfo(*second) == first.Lookup("SELECT"));
	REQUIRE(branch.CurrentLiteralInfo(first).LiteralId() == 0);
	REQUIRE(branch.CurrentLiteralInfo(*second) == second->Lookup("extension_word"));
	REQUIRE(branch.CurrentLiteralInfo(first).LiteralId() == 0);
	iterator.CurrentLiteralInfo(*second);
	auto old_cache_id = second->CacheId();
	second.reset();
	second.emplace(grammar, first_categories.ToLiteralMap());
	REQUIRE(second->CacheId() != old_cache_id);
	REQUIRE(iterator.CurrentLiteralInfo(*second) == first.Lookup("SELECT"));
	tokens[0] = MatcherToken("extension_word", 0, TokenType::IDENTIFIER);
	TokenIterator edited(tokens);
	REQUIRE(edited.CurrentLiteralInfo(*second).LiteralId() == 0);
	branch.Advance();
	REQUIRE(branch.CurrentLiteralInfo(first).LiteralId() == 0);
}

class LiteralTestKeywordHelper final : public PEGKeywordHelper {
public:
	explicit LiteralTestKeywordHelper(bool allow_identifier = false)
	    : literal_table(ParsedGrammar::Parse("LiteralTest <- 'custom_word'"), BuildKeywords(allow_identifier)) {
	}
	const GrammarLiteralTable &GetLiteralTable() const override {
		return literal_table;
	}
	keyword_categories_t GetIdentifierMask(SuggestionState type) const override {
		return DefaultKeywordMaps::GetIdentifierMask(type);
	}
	vector<ParserKeyword> KeywordList() const override {
		return {};
	}

private:
	static case_insensitive_map_t<LiteralInfo> BuildKeywords(bool allow_identifier) {
		DefaultKeywordMaps maps;
		if (allow_identifier) {
			maps.unreserved_keyword_map.insert("custom_word");
		} else {
			maps.reserved_keyword_map.insert("custom_word");
		}
		return maps.ToLiteralMap();
	}

	GrammarLiteralTable literal_table;
};

static bool MatchLiteralTestToken(const Matcher &matcher, const string &text) {
	vector<MatcherToken> tokens {MatcherToken(text, 0, TokenType::IDENTIFIER)};
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	MatchState state(iterator, context);
	return matcher.MatchParseResult(state).IsSuccess();
}

TEST_CASE("Custom keyword helpers and standalone literal matchers keep their semantics", "[api][grammar_extension]") {
	LiteralTestKeywordHelper helper;
	REQUIRE(helper.GetLiteralTable().Lookup("custom_word").LiteralId() != 0);
	IdentifierMatcher identifier(SuggestionState::SUGGEST_COLUMN_NAME, helper);
	REQUIRE_FALSE(MatchLiteralTestToken(identifier, "CUSTOM_WORD"));
	LiteralTestKeywordHelper permissive_helper(true);
	IdentifierMatcher permissive_identifier(SuggestionState::SUGGEST_COLUMN_NAME, permissive_helper);
	REQUIRE(MatchLiteralTestToken(permissive_identifier, "CUSTOM_WORD"));
	KeywordMatcher standalone("custom_word", KeywordInfo());
	KeywordMatcher custom_helper("custom_word", KeywordInfo(), helper);
	REQUIRE(MatchLiteralTestToken(standalone, "CUSTOM_WORD"));
	REQUIRE(MatchLiteralTestToken(custom_helper, "CUSTOM_WORD"));
	REQUIRE_FALSE(MatchLiteralTestToken(custom_helper, "another_word"));
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	KeywordMatcher unregistered("unregistered_literal_test_word", KeywordInfo(), grammar->GetKeywordHelper());
	REQUIRE(MatchLiteralTestToken(unregistered, "UNREGISTERED_LITERAL_TEST_WORD"));
	REQUIRE_FALSE(MatchLiteralTestToken(unregistered, "another_word"));
}

struct RegisteredTransformResult {
	idx_t value;
};

namespace duckdb {
DUCKDB_REGISTER_TRANSFORM_RESULT_TYPE("duckdb.test.RegisteredTransformResult", ::RegisteredTransformResult);
} // namespace duckdb

TEST_CASE("Transform result types use stable registered names", "[api][grammar_extension]") {
	TypedTransformResult<RegisteredTransformResult> result({42});
	auto copied_type_name = string(TransformResultTypeName<RegisteredTransformResult>());

	// a copied name (different address, as across an extension boundary) still matches
	REQUIRE(result.GetValuePointer(copied_type_name.c_str()) == &result.value);
	REQUIRE(result.type_hash == TransformResultTypeNameHash(copied_type_name.c_str()));
	REQUIRE(result.type_hash != TransformResultTypeHash<bool>());
	REQUIRE(TryGetTransformResult<RegisteredTransformResult>(result) == &result.value);
	REQUIRE(TryGetTransformResult<bool>(result) == nullptr);
}

struct TransformLifetimeState {
	idx_t active = 0;
	idx_t started = 0;
	idx_t depth = 257;
	bool throw_at_leaf = false;
	bool throw_in_factory = false;
	vector<idx_t> destroyed;
};

class NestedTestTransformProcess final : public TransformProcess {
public:
	NestedTestTransformProcess(PEGTransformer &transformer, ParseResult &input, TransformLifetimeState &lifetime)
	    : transformer(transformer), input(input.Cast<OptionalParseResult>()), lifetime(lifetime),
	      depth(++lifetime.active) {
		lifetime.started++;
	}

	~NestedTestTransformProcess() override {
		lifetime.destroyed.push_back(depth);
		lifetime.active--;
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		if (child_result) {
			if (depth == 1 && ++completed_children < 2) {
				return TransformStep::Child({input.GetResult()});
			}
			return TransformStep::Complete(std::move(child_result));
		}
		if (input.HasResult()) {
			return TransformStep::Child({input.GetResult()});
		}
		if (lifetime.throw_at_leaf) {
			throw InvalidInputException("Nested transform test failure");
		}
		return TransformStep::Complete(transformer.MakeResult<bool>(true));
	}

private:
	PEGTransformer &transformer;
	OptionalParseResult &input;
	TransformLifetimeState &lifetime;
	idx_t depth;
	idx_t completed_children = 0;
};

TEST_CASE("Transform stack growth preserves processes and unwinds expression depth", "[api][grammar_extension]") {
	TransformLifetimeState lifetime;
	CompiledGrammarRule rule(
	    "NestedTransformTest",
	    [&lifetime](PEGTransformer &transformer, ParseResult &input) {
		    if (lifetime.throw_in_factory && lifetime.active + 1 == lifetime.depth) {
			    throw InvalidInputException("Nested transform factory failure");
		    }
		    return transformer.MakeProcess<NestedTestTransformProcess>(transformer, input, lifetime);
	    },
	    false, ExpressionDepthKind::NESTING);
	vector<unique_ptr<OptionalParseResult>> nodes;
	for (idx_t i = 0; i < lifetime.depth; i++) {
		auto node = nodes.empty() ? make_uniq<OptionalParseResult>()
		                          : make_uniq<OptionalParseResult>(nodes.back().get(), optional_idx());
		node->SetRule(rule);
		nodes.push_back(std::move(node));
	}
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto options = ParserOptions::Builtin();
	options.max_expression_depth = lifetime.depth;
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	ArenaAllocator arena(Allocator::DefaultAllocator());
	PEGTransformer transformer(arena, iterator, options, *grammar);
	SECTION("Parents resume after two deep children") {
	}
	SECTION("A child throws while its parents wait") {
		lifetime.throw_at_leaf = true;
	}
	SECTION("A new frame's process factory throws") {
		lifetime.throw_in_factory = true;
	}
	{
		TransformStack stack(transformer);
		if (lifetime.throw_at_leaf || lifetime.throw_in_factory) {
			REQUIRE_THROWS_WITH(stack.Execute<bool>({*nodes.back()}), Catch::Contains("Nested transform"));
		} else {
			REQUIRE(stack.Execute<bool>({*nodes.back()}));
			REQUIRE(lifetime.started == 1 + 2 * (lifetime.depth - 1));
		}
	}
	REQUIRE(lifetime.active == 0);
	REQUIRE(lifetime.destroyed.size() == lifetime.started);
	REQUIRE(lifetime.destroyed.back() == 1);
	for (idx_t i = 1; i < lifetime.destroyed.size(); i++) {
		REQUIRE((lifetime.destroyed[i] == lifetime.depth || lifetime.destroyed[i] + 1 == lifetime.destroyed[i - 1]));
	}
	// Reusing the transformer at its exact depth limit also checks exceptional depth accounting.
	lifetime.throw_at_leaf = false;
	lifetime.throw_in_factory = false;
	TransformStack stack(transformer);
	REQUIRE(stack.Execute<bool>({*nodes.back()}));
	REQUIRE(lifetime.active == 0);
}

struct TransformAllocationData : PrivateAllocatorData {
	idx_t current = 0;
	idx_t peak = 0;
};

static data_ptr_t TrackedAllocate(PrivateAllocatorData *data, idx_t size) {
	auto result = Allocator::DefaultAllocate(nullptr, size);
	auto &stats = data->Cast<TransformAllocationData>();
	stats.current += size;
	stats.peak = MaxValue(stats.peak, stats.current);
	return result;
}

static void TrackedFree(PrivateAllocatorData *data, data_ptr_t pointer, idx_t size) {
	data->Cast<TransformAllocationData>().current -= size;
	Allocator::DefaultFree(nullptr, pointer, size);
}

static data_ptr_t TrackedReallocate(PrivateAllocatorData *data, data_ptr_t pointer, idx_t old_size, idx_t size) {
	auto result = Allocator::DefaultReallocate(nullptr, pointer, old_size, size);
	auto &stats = data->Cast<TransformAllocationData>();
	stats.current = stats.current - old_size + size;
	stats.peak = MaxValue(stats.peak, stats.current);
	return result;
}

struct TransformMemoryState {
	idx_t active = 0;
	idx_t started = 0;
	idx_t destroyed = 0;
	idx_t leaves = 0;
	idx_t throw_after = 0;
	bool intact = true;
	bool reentrant = false;
};

class ScratchTransformProcess final : public TransformProcess {
public:
	ScratchTransformProcess(PEGTransformer &transformer, ParseResult &input, TransformMemoryState &state)
	    : transformer(transformer), input(input.Cast<OptionalParseResult>()), state(state) {
		state.active++;
		state.started++;
		std::fill_n(scratch, sizeof(scratch), this->input.HasResult() ? 0x35 : 0x77);
	}

	~ScratchTransformProcess() override {
		auto expected = input.HasResult() ? 0x35 : 0x77;
		for (auto value : scratch) {
			state.intact = state.intact && value == expected;
		}
		state.active--;
		state.destroyed++;
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		if (state.reentrant && input.HasResult()) {
			for (idx_t i = 0; i < 4096; i++) {
				TransformStack nested(transformer);
				if (!nested.Execute<bool>({input.GetResult()})) {
					throw InternalException("Reentrant scratch transform returned false");
				}
			}
			return TransformStep::Complete(transformer.MakeResult<bool>(true));
		}
		if (child_result) {
			auto value = TryGetTransformResult<bool>(*child_result);
			if (!value || !*value) {
				throw InternalException("Scratch transform child result did not survive");
			}
			if (++completed_children == 4096) {
				return TransformStep::Complete(std::move(child_result));
			}
		}
		if (input.HasResult()) {
			return TransformStep::Child({input.GetResult()});
		}
		state.leaves++;
		if (state.throw_after && state.leaves == state.throw_after) {
			throw InvalidInputException("Scratch transform test failure");
		}
		return TransformStep::Complete(transformer.MakeResult<bool>(true));
	}

private:
	PEGTransformer &transformer;
	OptionalParseResult &input;
	TransformMemoryState &state;
	idx_t completed_children = 0;
	uint8_t scratch[4096];
};

static idx_t MeasureTransformScratchMemory(bool throws, bool reentrant) {
	TransformMemoryState state;
	state.reentrant = reentrant;
	CompiledGrammarRule rule("ScratchTransformTest", [&state](PEGTransformer &transformer, ParseResult &input) {
		return transformer.MakeProcess<ScratchTransformProcess>(transformer, input, state);
	});
	OptionalParseResult leaf;
	leaf.SetRule(rule);
	OptionalParseResult root(&leaf, optional_idx());
	root.SetRule(rule);
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto options = ParserOptions::Builtin();
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	auto data = make_uniq<TransformAllocationData>();
	auto &stats = *data;
	Allocator underlying(TrackedAllocate, TrackedFree, TrackedReallocate, std::move(data));
	{
		ArenaAllocator results(underlying);
		PEGTransformer transformer(results, iterator, options, *grammar);
		for (idx_t attempt = 0; attempt < 2; attempt++) {
			state.leaves = 0;
			state.throw_after = throws && attempt == 0 ? 2048 : 0;
			bool caught = false;
			try {
				TransformStack stack(transformer);
				if (!stack.Execute<bool>({root})) {
					throw InternalException("Scratch transform returned false");
				}
			} catch (std::exception &ex) {
				const ErrorData error(ex);
				if (error.Type() != ExceptionType::INVALID_INPUT ||
				    error.RawMessage() != "Scratch transform test failure") {
					throw;
				}
				caught = true;
			}
			if (caught != bool(state.throw_after) || state.active || !state.intact ||
			    state.started != state.destroyed) {
				throw InternalException("Scratch transform lifetime contract failed");
			}
		}
	}
	if (stats.current) {
		throw InternalException("Scratch transform leaked tracked arena storage");
	}
	return stats.peak;
}

TEST_CASE("Transform process storage follows live frames across siblings and reentry", "[api][grammar_extension]") {
	bool throws = false;
	bool reentrant = false;
	SECTION("Success and reuse") {
	}
	SECTION("Exception and reuse") {
		throws = true;
	}
	SECTION("Reentrant success and reuse") {
		reentrant = true;
	}
	SECTION("Reentrant exception and reuse") {
		throws = true;
		reentrant = true;
	}
	REQUIRE(MeasureTransformScratchMemory(throws, reentrant) < 4 * 1024 * 1024);
}

TEST_CASE("Failed generated process initialization releases child buffers", "[api][grammar_extension]") {
	static const TransformFrameOps ops {
	    "ThrowInInitializer",
	    [](PEGTransformer &, GeneratedTransformProcess &process) {
		    process.ReserveChildSlots(4096);
		    throw InvalidInputException("Generated initializer test failure");
	    },
	    [](PEGTransformer &, GeneratedTransformProcess &) -> arena_ptr<TransformResultValue> {
		    throw InternalException("Failed initializer must not reach finalization");
	    }};
	CompiledGrammarRule rule("ThrowInInitializer", [](PEGTransformer &transformer, ParseResult &input) {
		return transformer.MakeProcess<GeneratedTransformProcess>(transformer, TransformInput {input}, ops);
	});
	OptionalParseResult input;
	input.SetRule(rule);
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto options = ParserOptions::Builtin();
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	auto data = make_uniq<TransformAllocationData>();
	auto &stats = *data;
	Allocator underlying(TrackedAllocate, TrackedFree, TrackedReallocate, std::move(data));
	{
		ArenaAllocator results(underlying);
		PEGTransformer transformer(results, iterator, options, *grammar);
		for (idx_t i = 0; i < 512; i++) {
			REQUIRE_THROWS_WITH(transformer.Transform<bool>(input),
			                    Catch::Contains("Generated initializer test failure"));
		}
		REQUIRE(stats.peak < 4 * 1024 * 1024);
	}
	REQUIRE(stats.current == 0);
}

class GrammarExtensionTestValueTransformProcess final : public TransformProcess {
public:
	explicit GrammarExtensionTestValueTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		return TransformStep::Complete(transformer.MakeResult<bool>(true));
	}

private:
	PEGTransformer &transformer;
};

class GrammarExtensionTestTransformProcess final : public TransformProcess {
public:
	GrammarExtensionTestTransformProcess(PEGTransformer &transformer_p, ParseResult &parse_result_p)
	    : transformer(transformer_p), parse_result(parse_result_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		if (!child_result) {
			auto &list = parse_result.Cast<ListParseResult>();
			return TransformStep::Child({transformer.GetRule("GrammarExtensionTestValue"), list.GetChild(0)});
		}
		D_ASSERT(TryGetTransformResult<bool>(*child_result));
		auto statement = make_uniq<SelectStatement>();
		auto select_node = make_uniq<SelectNode>();
		select_node->select_list.push_back(ConstantExpression::Integer(42));
		select_node->from_table = make_uniq<EmptyTableRef>();
		statement->node = std::move(select_node);
		return TransformStep::Complete(transformer.MakeResult<unique_ptr<SelectStatement>>(std::move(statement)));
	}

private:
	PEGTransformer &transformer;
	ParseResult &parse_result;
};

static arena_ptr<TransformProcess> StartGrammarExtensionTestValueTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<GrammarExtensionTestValueTransformProcess>(transformer);
}

static arena_ptr<TransformProcess> StartGrammarExtensionTestTransform(PEGTransformer &transformer,
                                                                      ParseResult &parse_result) {
	return transformer.MakeProcess<GrammarExtensionTestTransformProcess>(transformer, parse_result);
}

class GrammarExtensionTestMatchProcess final : public MatchProcess {
public:
	GrammarExtensionTestMatchProcess(const Matcher &child_p, MatchState &state_p)
	    : child(child_p), state(state_p), child_state(state_p) {
	}

	MatchStep Resume(optional<MatcherResult> child_result) override {
		D_ASSERT(awaiting_child == child_result.has_value());
		if (!child_result) {
			awaiting_child = true;
			return MatchStep::Child({child, child_state});
		}
		awaiting_child = false;
		if (child_result->IsSuccess()) {
			state.token_iterator.SetPosition(child_state.token_iterator);
		}
		return MatchStep::Complete(*child_result);
	}

private:
	const Matcher &child;
	MatchState &state;
	MatchState child_state;
	bool awaiting_child = false;
};

class GrammarExtensionTestMatcher final : public Matcher {
public:
	GrammarExtensionTestMatcher() : child("ANSWER", KeywordInfo()) {
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		return state.Make<GrammarExtensionTestMatchProcess>(child, state);
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return child.AddSuggestion(state);
	}

	string ToString() const override {
		return "GrammarExtensionTestMatcher";
	}

private:
	KeywordMatcher child;
};

class AddGrammarExtensionTestValue final : public GrammarExtension {
public:
	AddGrammarExtensionTestValue() : GrammarExtension("extension_test_value", "GrammarExtensionTestValue") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(
		    GrammarChange::AddRule("GrammarExtensionTestValue <- 'WRONG'", StartGrammarExtensionTestValueTransform));
		changes.push_back(GrammarChange::AddChoice("UnreservedKeyword", "'ANSWER'"));
		changes.push_back(GrammarChange::AddTerminalRuleOverride(
		    "GrammarExtensionTestValue", [](const PEGKeywordHelper &keyword_helper) {
			    if (DefaultKeywordMaps::GetKeywordCategory(keyword_helper.LookupKeyword("ANSWER")) !=
			        KeywordCategory::KEYWORD_UNRESERVED) {
				    throw InternalException("Parser change keyword is missing from the compiled keyword helper");
			    }
			    return make_uniq<GrammarExtensionTestMatcher>();
		    }));
		return changes;
	}
};

class AddGrammarExtensionTestAtom final : public GrammarExtension {
public:
	AddGrammarExtensionTestAtom() : GrammarExtension("extension_test_atom", "GrammarExtensionTestAtom") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule("GrammarExtensionTestAtom <- GrammarExtensionTestValue",
		                                         StartGrammarExtensionTestTransform));
		changes.push_back(
		    GrammarChange::PrependChoice("SelectAtom", "GrammarExtensionTestAtom", [](const PEGExpression &expression) {
			    return expression.type == PEGExpression::Type::REFERENCE &&
			           expression.text.GetString() == "SelectParens";
		    }));
		return changes;
	}
};

static void RegisterGrammarExtensionTestSyntax(DatabaseInstance &db) {
	GrammarExtension::Register(db, make_shared_ptr<AddGrammarExtensionTestValue>());
	GrammarExtension::Register(db, make_shared_ptr<AddGrammarExtensionTestAtom>());
}

static void ActivateGrammarExtensionTestSyntax(Connection &con) {
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['extension_test_value', 'extension_test_atom']"));
}

namespace {

//! The entries of the JSON array of strings that suggested_statements holds
vector<string> ParseSuggestedStatements(const string &json) {
	vector<string> result;
	idx_t i = 0;
	while (i < json.size()) {
		if (json[i] != '"') {
			i++;
			continue;
		}
		string entry;
		for (i++; i < json.size() && json[i] != '"'; i++) {
			if (json[i] != '\\' || i + 1 >= json.size()) {
				entry += json[i];
				continue;
			}
			i++;
			switch (json[i]) {
			case 'n':
				entry += '\n';
				break;
			case 't':
				entry += '\t';
				break;
			case 'r':
				entry += '\r';
				break;
			default:
				entry += json[i];
			}
		}
		i++;
		result.push_back(entry);
	}
	return result;
}

//! The statements of the `statement error` blocks of a sqllogictest file
vector<string> ReadErrorStatements(const string &path) {
	std::ifstream file(path);
	REQUIRE(file.good());
	vector<string> result;
	string line;
	while (std::getline(file, line)) {
		if (!StringUtil::StartsWith(line, "statement error")) {
			continue;
		}
		string sql;
		while (std::getline(file, line) && line != "----") {
			sql += (sql.empty() ? "" : "\n") + line;
		}
		result.push_back(sql);
	}
	return result;
}

} // namespace

TEST_CASE("What a syntax error hint says to write parses and binds on a schema", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	// the tables and columns that the statements of the syntax error tests use
	for (auto &sql :
	     {"CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER, d DATE, x INTEGER, y INTEGER, i INTEGER, "
	      "j INTEGER, id INTEGER, name VARCHAR, l INTEGER[], \"order\" INTEGER, \"group\" VARCHAR)",
	      "CREATE TABLE u (a INTEGER, b INTEGER, c INTEGER, id INTEGER)", "CREATE TABLE t1 (a INTEGER, b VARCHAR)",
	      "CREATE TABLE t2 (a INTEGER, b VARCHAR, c INTEGER)", "CREATE TABLE s (a INTEGER, b VARCHAR)",
	      "CREATE TABLE tbl (a INTEGER, b VARCHAR, i INTEGER)", "CREATE INDEX idx ON t (a)",
	      "CREATE VIEW v AS SELECT a, b FROM t", "CREATE SEQUENCE seq", "CREATE MACRO f() AS TABLE SELECT 1",
	      "PREPARE p AS SELECT 1"}) {
		REQUIRE_NO_FAIL(*con.Query(sql));
	}
	vector<string> files;
	for (auto &name :
	     {"recovery_rules/behaviour", "recovery_rules/case", "recovery_rules/clause_order", "recovery_rules/copy",
	      "recovery_rules/cte", "recovery_rules/ddl", "recovery_rules/dml", "recovery_rules/expressions",
	      "recovery_rules/fallback", "recovery_rules/joins", "recovery_rules/statements", "recovery_rules/subqueries",
	      "syntax_error_hints", "syntax_error_repairs", "syntax_error_safety"}) {
		files.push_back(string("test/sql/parser/") + name + ".test");
	}
	// The statements whose suggestion parses and still does not bind, with what the binder says about it. Each is
	// wrong in a second way that its syntax error hides, and the hint repairs the syntax only.
	map<string, string> wrong_beyond_syntax {
	    // all columns of the table are selected and one of them is grouped by
	    {"SELECT * FROM t GROUP BY a HAVNG count(*) > 1", "must appear in the GROUP BY clause"},
	    {"SELECT * FROM t GROUP x", "must appear in the GROUP BY clause"},
	    {"SELECT * FROM t WHERE x = 1 GRUOP BY x", "must appear in the GROUP BY clause"},
	    // two values for a table of more columns
	    {"INSERT INTO t VALEUS (1, 2)", "2 values were supplied"},
	};
	set<string> wrong_beyond_syntax_seen;
	set<string> verified_rules;
	set<string> unexpected;
	set<string> suppressed;
	idx_t checked = 0;
	idx_t bound = 0;
	for (auto &path : files) {
		for (auto &sql : ReadErrorStatements(path)) {
			// The statement is only parsed. Nothing of a test file is run here: a statement that fails in its own
			// test for another reason than its syntax (a file or a table that is not there) may run on this schema.
			ErrorData error;
			try {
				con.ExtractStatements(sql);
			} catch (std::exception &ex) {
				error = ErrorData(ex);
			}
			if (!error.HasError()) {
				continue;
			}
			auto info = error.ExtraInfo();
			// A replacement that does not parse where it was applied is a bug of the rule or of the repair: the parser
			// only withholds it, so it is caught here.
			auto suppressed_entry = info.find("suggestion_suppressed");
			if (suppressed_entry != info.end() && suppressed_entry->second == "the suggestion does not parse") {
				suppressed.insert(sql + "  =>  " + error.Message());
			}
			auto suggested = info.find("suggested_statements");
			if (suggested == info.end()) {
				continue;
			}
			INFO(sql);
			REQUIRE(info["suggestion_verified"] == "parse");
			for (auto &statement : ParseSuggestedStatements(suggested->second)) {
				INFO(statement);
				checked++;
				// valid for a parser that knows nothing about this connection
				Parser parser(ParserOptions::Builtin());
				REQUIRE_NOTHROW(parser.ParseQuery(statement));
				REQUIRE(!parser.statements.empty());
				// and it binds: nothing is run. The suggestion is the whole query text, which can be several statements
				string bind_error;
				for (auto &parsed : parser.statements) {
					auto prepared = con.Prepare(std::move(parsed));
					if (prepared->HasError()) {
						bind_error = prepared->GetError();
						break;
					}
				}
				if (bind_error.empty()) {
					bound++;
				} else {
					auto entry = wrong_beyond_syntax.find(sql);
					if (entry != wrong_beyond_syntax.end() && StringUtil::Contains(bind_error, entry->second)) {
						wrong_beyond_syntax_seen.insert(sql);
					} else {
						unexpected.insert(sql + "  =>  " + statement + "  =>  " + bind_error.substr(0, 120));
					}
				}
			}
			if (info.count("recovery_rule")) {
				verified_rules.insert(info["recovery_rule"]);
			}
		}
	}
	string unexpected_list;
	for (auto &entry : unexpected) {
		unexpected_list += entry + "\n";
	}
	INFO(unexpected_list);
	REQUIRE(unexpected.empty());
	string suppressed_list;
	for (auto &entry : suppressed) {
		suppressed_list += entry + "\n";
	}
	INFO(suppressed_list);
	REQUIRE(suppressed.empty());
	// every other suggestion binds, and every statement of the list above is still one that does not
	REQUIRE(bound + wrong_beyond_syntax.size() == checked);
	REQUIRE(wrong_beyond_syntax_seen.size() == wrong_beyond_syntax.size());

	// every rule that declares a replacement has a test case in which the replacement is suggested
	auto grammar = CompiledGrammar::Create();
	vector<string> untested;
	for (auto &rule : grammar->GetRecoveryGrammar().rules) {
		if (!rule.replacements.empty() && !verified_rules.count(rule.name)) {
			untested.push_back(rule.name);
		}
	}
	INFO(StringUtil::Join(untested, ", "));
	REQUIRE(untested.empty());
}

namespace {

//! A case of test/sql/parser/syntax_error_equivalence.test: a statement with a syntax error and the statements that
//! were meant, one per alternative of the hint; none if the hint must not suggest anything
struct EquivalenceCase {
	string sql;
	vector<string> intended;
	bool no_suggestion = false;
};

struct EquivalenceCases {
	//! The statements that create and fill the tables
	vector<string> setup;
	vector<EquivalenceCase> cases;
};

EquivalenceCases ReadEquivalenceCases(const string &path) {
	std::ifstream file(path);
	REQUIRE(file.good());
	EquivalenceCases result;
	EquivalenceCase next;
	string line;
	const string intended_prefix = "# intended: ";
	while (std::getline(file, line)) {
		if (StringUtil::StartsWith(line, intended_prefix)) {
			auto intended = line.substr(intended_prefix.size());
			if (intended == "none") {
				next.no_suggestion = true;
			} else {
				next.intended.push_back(intended);
			}
		} else if (line == "statement ok") {
			string sql;
			while (std::getline(file, line) && !line.empty()) {
				sql += (sql.empty() ? "" : "\n") + line;
			}
			result.setup.push_back(sql);
		} else if (StringUtil::StartsWith(line, "statement error")) {
			while (std::getline(file, line) && line != "----") {
				next.sql += (next.sql.empty() ? "" : "\n") + line;
			}
			// every case says what was meant
			INFO(next.sql);
			REQUIRE((next.no_suggestion || !next.intended.empty()));
			result.cases.push_back(std::move(next));
			next = EquivalenceCase();
		}
	}
	return result;
}

//! A database with the tables of the equivalence cases, and a connection that runs one thread: the order of rows that
//! a query without ORDER BY returns is then the same for two statements that only differ in how they are written
struct EquivalenceDatabase {
	//! `extra_setup` is a statement a variant needs; if it cannot run, the variant does not apply (`valid`)
	explicit EquivalenceDatabase(const vector<string> &setup, const string &extra_setup = string())
	    : config(SingleThreaded()), db(nullptr, config.get()), con(db) {
		for (auto &sql : setup) {
			INFO(sql);
			REQUIRE_NO_FAIL(*con.Query(sql));
		}
		valid = extra_setup.empty() || !con.Query(extra_setup)->HasError();
	}
	static unique_ptr<DBConfig> SingleThreaded() {
		auto config = make_uniq<DBConfig>();
		config->SetOptionByName("threads", Value::INTEGER(1));
		return config;
	}
	unique_ptr<DBConfig> config;
	DuckDB db;
	Connection con;
	bool valid = true;
};

//! The hint a statement gets: nothing is run
struct SyntaxHintResult {
	bool is_syntax_error = false;
	string message;
	string recovery_rule;
	//! The suggested statements: each stands for the failing statement of the query text
	vector<string> suggested;
	//! The query text with the failing statement replaced by each suggested statement
	vector<string> spliced;
	//! Where the failing statement is in the query text
	idx_t statement_offset = 0;
	idx_t statement_length = 0;
};

SyntaxHintResult GetSyntaxHint(Connection &con, const string &sql) {
	SyntaxHintResult result;
	try {
		con.ExtractStatements(sql);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		result.is_syntax_error = error.Type() == ExceptionType::PARSER;
		result.message = error.Message();
		auto info = error.ExtraInfo();
		result.recovery_rule = info["recovery_rule"];
		if (info.count("suggested_statements")) {
			REQUIRE(info["suggestion_verified"] == "parse");
			result.suggested = ParseSuggestedStatements(info["suggested_statements"]);
			// a suggestion comes with the part of the query text it replaces
			REQUIRE(info.count("failing_statement_offset") == 1);
			REQUIRE(info.count("failing_statement_length") == 1);
			result.statement_offset = std::stoull(info["failing_statement_offset"]);
			result.statement_length = std::stoull(info["failing_statement_length"]);
			REQUIRE(result.statement_offset + result.statement_length <= sql.size());
			for (auto &suggested : result.suggested) {
				result.spliced.push_back(sql.substr(0, result.statement_offset) + suggested +
				                         sql.substr(result.statement_offset + result.statement_length));
			}
		} else {
			REQUIRE(info.count("failing_statement_offset") == 0);
			REQUIRE(info.count("failing_statement_length") == 0);
		}
	}
	return result;
}

//! What running a query text gives: its error, or the rows of its last statement
struct RunResult {
	bool failed = false;
	string error;
	vector<string> rows;
};

RunResult RunQuery(Connection &con, const string &sql) {
	RunResult result;
	auto query_result = con.Query(sql);
	if (query_result->HasError()) {
		result.failed = true;
		result.error = query_result->GetError();
		return result;
	}
	for (idx_t row = 0; row < query_result->RowCount(); row++) {
		string text;
		for (idx_t column = 0; column < query_result->ColumnCount(); column++) {
			text += query_result->Collection().GetValue(column, row).ToString() + "|";
		}
		result.rows.push_back(std::move(text));
	}
	return result;
}

//! Whether a query text can only change the rows of tables: one query, INSERT, UPDATE or DELETE
bool ChangesOnlyRows(const string &sql) {
	Parser parser(ParserOptions::Builtin());
	try {
		parser.ParseQuery(sql);
	} catch (std::exception &ex) {
		return false;
	}
	if (parser.statements.size() != 1) {
		return false;
	}
	switch (parser.statements[0]->type) {
	case StatementType::SELECT_STATEMENT:
	case StatementType::INSERT_STATEMENT:
	case StatementType::UPDATE_STATEMENT:
	case StatementType::DELETE_STATEMENT:
		return true;
	default:
		return false;
	}
}

//! The tables with their columns and the other objects of the catalog
string CatalogState(Connection &con) {
	auto catalog = RunQuery(
	    con, "SELECT 'column', concat_ws('|', database_name, schema_name, table_name, column_name, data_type, "
	         "is_nullable) AS entry FROM duckdb_columns() WHERE NOT internal "
	         "UNION ALL SELECT 'constraint', concat_ws('|', database_name, schema_name, table_name, constraint_type, "
	         "constraint_text) FROM duckdb_constraints() "
	         "UNION ALL SELECT 'view', concat_ws('|', database_name, schema_name, view_name, sql) FROM duckdb_views() "
	         "WHERE NOT internal "
	         "UNION ALL SELECT 'index', concat_ws('|', database_name, schema_name, index_name, table_name) "
	         "FROM duckdb_indexes() "
	         "UNION ALL SELECT 'sequence', concat_ws('|', database_name, schema_name, sequence_name) "
	         "FROM duckdb_sequences() "
	         "UNION ALL SELECT 'database', concat_ws('|', database_name, readonly) FROM duckdb_databases() "
	         "WHERE NOT internal "
	         "UNION ALL SELECT 'current', concat_ws('|', current_database(), current_schema()) ORDER BY ALL");
	return catalog.failed ? catalog.error : StringUtil::Join(catalog.rows, "\n");
}

//! Everything a statement can have changed: the contents of the tables and, unless the statement can only change rows
//! (`only_rows`), the catalog
string DatabaseState(Connection &con, bool only_rows) {
	string state = only_rows ? string() : CatalogState(con);
	auto tables = RunQuery(con, "SELECT concat('\"', database_name, '\".\"', schema_name, '\".\"', table_name, '\"') "
	                            "FROM duckdb_tables() WHERE NOT internal ORDER BY ALL");
	string contents_query;
	for (auto &row : tables.rows) {
		auto name = row.substr(0, row.size() - 1);
		contents_query += contents_query.empty() ? "" : " UNION ALL ";
		contents_query += "SELECT '" + name + "', tbl::VARCHAR FROM " + name + " AS tbl";
	}
	if (!contents_query.empty()) {
		auto contents = RunQuery(con, contents_query + " ORDER BY ALL");
		state += "\n" + (contents.failed ? contents.error : StringUtil::Join(contents.rows, "\n"));
	}
	return state;
}

//! Whether the statements can be run in a transaction that is rolled back afterwards
bool RunsInTransaction(const vector<unique_ptr<SQLStatement>> &statements) {
	if (statements.size() != 1) {
		return false;
	}
	switch (statements[0]->type) {
	case StatementType::SELECT_STATEMENT:
	case StatementType::INSERT_STATEMENT:
	case StatementType::UPDATE_STATEMENT:
	case StatementType::DELETE_STATEMENT:
	case StatementType::CREATE_STATEMENT:
	case StatementType::DROP_STATEMENT:
	case StatementType::ALTER_STATEMENT:
		return true;
	default:
		return false;
	}
}

//! Whether a suggested query text and the intended one do the same on the tables of the cases. `ran` tells whether
//! the intended one ran at all: two texts that fail with the same error are not told apart.
bool SameOutcome(const EquivalenceCases &cases, EquivalenceDatabase &shared, const string &suggested,
                 const string &intended, const string &extra_setup, bool &ran, string &difference) {
	Parser parser(ParserOptions::Builtin());
	parser.ParseQuery(intended);
	REQUIRE(!parser.statements.empty());
	const bool is_query = parser.statements.size() == 1 && extra_setup.empty() &&
	                      parser.statements[0]->type == StatementType::SELECT_STATEMENT;
	// the catalog is compared unless neither text can change it
	const bool only_rows = ChangesOnlyRows(suggested) && ChangesOnlyRows(intended);
	RunResult suggested_result, intended_result;
	string suggested_state, intended_state;
	if (is_query) {
		// a query changes nothing
		suggested_result = RunQuery(shared.con, suggested);
		intended_result = RunQuery(shared.con, intended);
		bool ordered = false;
		for (auto &modifier : parser.statements[0]->Cast<SelectStatement>().node->modifiers) {
			ordered = ordered || modifier->type == ResultModifierType::ORDER_MODIFIER;
		}
		if (!ordered) {
			std::sort(suggested_result.rows.begin(), suggested_result.rows.end());
			std::sort(intended_result.rows.begin(), intended_result.rows.end());
		}
	} else if (RunsInTransaction(parser.statements)) {
		// what the statement changes is compared as well, and then undone
		bool valid = true;
		auto run = [&](const string &sql, RunResult &result, string &state) {
			REQUIRE_NO_FAIL(*shared.con.Query("BEGIN TRANSACTION"));
			valid = valid && (extra_setup.empty() || !shared.con.Query(extra_setup)->HasError());
			if (valid) {
				result = RunQuery(shared.con, sql);
				state = DatabaseState(shared.con, only_rows);
			}
			shared.con.Query("ROLLBACK");
			// a text that ends the transaction by itself is not one of these statements
			REQUIRE(!shared.con.context->transaction.HasActiveTransaction());
		};
		run(suggested, suggested_result, suggested_state);
		run(intended, intended_result, intended_state);
		if (!valid) {
			// the variant does not apply to this case
			ran = false;
			return true;
		}
	} else {
		// a statement that a transaction does not undo (ATTACH, USE, BEGIN) runs on a database of its own
		EquivalenceDatabase suggested_database(cases.setup, extra_setup);
		EquivalenceDatabase intended_database(cases.setup, extra_setup);
		if (!suggested_database.valid || !intended_database.valid) {
			ran = false;
			return true;
		}
		suggested_result = RunQuery(suggested_database.con, suggested);
		intended_result = RunQuery(intended_database.con, intended);
		suggested_state = DatabaseState(suggested_database.con, false);
		intended_state = DatabaseState(intended_database.con, false);
	}
	ran = !intended_result.failed;
	if (suggested_result.failed != intended_result.failed || suggested_result.error != intended_result.error) {
		difference = "suggested: " + suggested_result.error + "\nintended: " + intended_result.error;
		return false;
	}
	if (suggested_result.rows != intended_result.rows) {
		difference = "suggested returns " + to_string(suggested_result.rows.size()) + " rows:\n" +
		             StringUtil::Join(suggested_result.rows, "\n").substr(0, 300) + "\nintended returns " +
		             to_string(intended_result.rows.size()) + " rows:\n" +
		             StringUtil::Join(intended_result.rows, "\n").substr(0, 300);
		return false;
	}
	if (suggested_state != intended_state) {
		difference = "the databases differ afterwards:\n" + suggested_state + "\n==\n" + intended_state;
		return false;
	}
	return true;
}

//! The text with `separator` in place of the white space between its tokens (not inside quotes)
string BetweenTokens(const string &sql, const string &separator) {
	string result;
	char quote = '\0';
	for (idx_t i = 0; i < sql.size(); i++) {
		char c = sql[i];
		if (quote != '\0') {
			quote = c == quote ? '\0' : quote;
			result += c;
		} else if (c == '\'' || c == '"') {
			quote = c;
			result += c;
		} else if (StringUtil::CharacterIsSpace(c)) {
			while (i + 1 < sql.size() && StringUtil::CharacterIsSpace(sql[i + 1])) {
				i++;
			}
			result += separator;
		} else {
			result += c;
		}
	}
	return result;
}

//! The tokens of a query text without its comments, white space and semicolons at the end: two texts with the same
//! tokens are the same statement
string StatementTokens(const string &sql) {
	auto tokens = Parser::Tokenize(sql);
	vector<string> texts;
	for (idx_t i = 0; i < tokens.size(); i++) {
		if (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
			continue;
		}
		auto end = i + 1 < tokens.size() ? tokens[i + 1].start : sql.size();
		auto text = sql.substr(tokens[i].start, end - tokens[i].start);
		StringUtil::Trim(text);
		texts.push_back(std::move(text));
	}
	while (!texts.empty() && (texts.back() == ";" || texts.back().empty())) {
		texts.pop_back();
	}
	return StringUtil::Join(texts, " ");
}

//! A case rewritten mechanically: with comments and line breaks, or nested in another statement
struct EquivalenceVariant {
	string name;
	string sql;
	vector<string> intended;
	//! A statement to run before (the table an INSERT fills)
	string extra_setup;
	//! The statement is the case itself with other white space: the hint has to suggest what it suggests for the case
	bool same_tokens = false;
};

vector<EquivalenceVariant> EquivalenceVariants(const EquivalenceCase &test_case, bool is_query) {
	vector<EquivalenceVariant> variants;
	auto add = [&](const string &name, const string &sql, const std::function<string(const string &)> &intended,
	               bool same_tokens, const string &extra_setup = string()) {
		EquivalenceVariant variant;
		variant.name = name;
		variant.sql = sql;
		for (auto &entry : test_case.intended) {
			variant.intended.push_back(intended(entry));
		}
		variant.same_tokens = same_tokens;
		variant.extra_setup = extra_setup;
		variants.push_back(std::move(variant));
	};
	auto unchanged = [](const string &intended) {
		return intended;
	};
	auto &sql = test_case.sql;
	if (sql.find("--") != string::npos || sql.find("/*") != string::npos || sql.find(';') != string::npos) {
		// a case that is about comments or several statements is not rewritten
		return variants;
	}
	// comments and line breaks: behind the statement, and between all of its tokens
	add("a line comment behind it", sql + " -- a comment", unchanged, true);
	add("a line comment and a semicolon on the next line", sql + " -- a comment\n;", unchanged, true);
	add("a block comment behind it", sql + " /* a comment */", unchanged, true);
	add("a block comment and a semicolon", sql + " /* a comment */ ;", unchanged, true);
	add("block comments between the tokens", BetweenTokens(sql, " /* a comment */ "), unchanged, true);
	add("line comments between the tokens", BetweenTokens(sql, " -- a comment\n"), unchanged, true);
	add("Windows line breaks between the tokens", BetweenTokens(sql, "\r\n"), unchanged, true);
	if (!is_query) {
		return variants;
	}
	// nested: what the hint suggests has to stay inside the query it is about. The statement around the query is one
	// that fails or returns something else if a clause of the query ends up outside of it.
	add(
	    "in a subquery", "SELECT * FROM (" + sql + ") AS q ORDER BY ALL",
	    [](const string &intended) { return "SELECT * FROM (" + intended + ") AS q ORDER BY ALL"; }, false);
	add(
	    "in a CTE", "WITH q AS (" + sql + ") SELECT * FROM q ORDER BY ALL",
	    [](const string &intended) { return "WITH q AS (" + intended + ") SELECT * FROM q ORDER BY ALL"; }, false);
	add(
	    "in a LATERAL join", "SELECT * FROM range(3) AS r(n), LATERAL (" + sql + ") AS q ORDER BY ALL",
	    [](const string &intended) {
		    return "SELECT * FROM range(3) AS r(n), LATERAL (" + intended + ") AS q ORDER BY ALL";
	    },
	    false);
	auto &first = test_case.intended[0];
	add(
	    "as the first branch of a set operation", sql + " UNION ALL SELECT * FROM (" + first + ") AS q",
	    [&](const string &intended) { return "(" + intended + ") UNION ALL SELECT * FROM (" + first + ") AS q"; },
	    false);
	add(
	    "as the query of an INSERT", "INSERT INTO sink " + sql,
	    [](const string &intended) { return "INSERT INTO sink " + intended; }, false,
	    "CREATE TABLE sink AS SELECT * FROM (" + first + ") AS q LIMIT 0");
	return variants;
}

//! Runs the cases of test/sql/parser/syntax_error_equivalence.test. Every case is run as it is written. Of the
//! variants of a case (see EquivalenceVariants) all are run with `every_variant`, and otherwise one in
//! VARIANT_STRIDE, a different one from case to case, so that the cases together still run every kind of variant.
void RunEquivalenceCases(bool every_variant) {
	static constexpr idx_t VARIANT_STRIDE = 6;
	auto cases = ReadEquivalenceCases("test/sql/parser/syntax_error_equivalence.test");
	REQUIRE(!cases.cases.empty());
	EquivalenceDatabase shared(cases.setup);
	set<string> variants_run;
	// the rules and the kinds of generic repairs whose suggestion ran and returned what the intended statement returns
	set<string> verified_rules;
	string verified_hints;
	vector<string> failures;
	// nested variants: whether the hint still suggests something there (it has to be right), or withholds it
	idx_t nested_suggested = 0;
	vector<string> nested_withheld;
	idx_t compared = 0;
	// suggestions for a case with other white space that are, token by token, what was suggested and run for the case
	idx_t same_statement = 0;
	for (idx_t case_index = 0; case_index < cases.cases.size(); case_index++) {
		auto &test_case = cases.cases[case_index];
		INFO(test_case.sql);
		auto hint = GetSyntaxHint(shared.con, test_case.sql);
		REQUIRE(hint.is_syntax_error);
		if (test_case.no_suggestion) {
			if (!hint.suggested.empty()) {
				failures.push_back(test_case.sql + "\n  must not suggest anything, suggested: " + hint.suggested[0]);
			}
			continue;
		}
		// one suggestion per alternative, in the order of the intended statements
		if (hint.suggested.size() != test_case.intended.size()) {
			failures.push_back(test_case.sql + "\n  suggests " + to_string(hint.suggested.size()) +
			                   " statements instead of " + to_string(test_case.intended.size()) + ": " + hint.message);
			continue;
		}
		bool all_ran = true;
		for (idx_t i = 0; i < hint.suggested.size(); i++) {
			bool ran = false;
			string difference;
			compared++;
			if (!SameOutcome(cases, shared, hint.suggested[i], test_case.intended[i], string(), ran, difference)) {
				failures.push_back(test_case.sql + "\n  suggested: " + hint.suggested[i] +
				                   "\n  intended: " + test_case.intended[i] + "\n  " + difference);
			}
			all_ran = all_ran && ran;
		}
		if (all_ran) {
			if (!hint.recovery_rule.empty()) {
				verified_rules.insert(hint.recovery_rule);
			} else {
				verified_hints += hint.message + "\n";
			}
		}
		Parser parser(ParserOptions::Builtin());
		parser.ParseQuery(test_case.intended[0]);
		const bool is_query =
		    parser.statements.size() == 1 && parser.statements[0]->type == StatementType::SELECT_STATEMENT;
		auto variants = EquivalenceVariants(test_case, is_query);
		for (idx_t variant_index = 0; variant_index < variants.size(); variant_index++) {
			if (!every_variant && variant_index % VARIANT_STRIDE != case_index % VARIANT_STRIDE) {
				continue;
			}
			auto &variant = variants[variant_index];
			variants_run.insert(variant.name);
			auto variant_hint = GetSyntaxHint(shared.con, variant.sql);
			auto label = test_case.sql + "  [" + variant.name + "]";
			if (!variant_hint.is_syntax_error) {
				failures.push_back(label + "\n  is not a syntax error: " + variant.sql);
				continue;
			}
			if (variant.same_tokens && variant_hint.suggested.size() != hint.suggested.size()) {
				// comments and line breaks do not change what the statement is
				failures.push_back(label + "\n  suggests " + to_string(variant_hint.suggested.size()) +
				                   " statements instead of " + to_string(hint.suggested.size()) + ": " +
				                   variant_hint.message);
				continue;
			}
			if (variant_hint.suggested.empty()) {
				nested_withheld.push_back(label + ": " + variant_hint.message.substr(0, 160));
				continue;
			}
			nested_suggested += variant.same_tokens ? 0 : 1;
			for (idx_t i = 0; i < variant_hint.suggested.size(); i++) {
				// each suggestion means one of the intended statements (the one of the same alternative, where the hint
				// offers as many as the case has)
				bool same = false;
				string difference;
				if (variant.same_tokens &&
				    StatementTokens(variant_hint.suggested[i]) == StatementTokens(hint.suggested[i])) {
					// the statement that was run for the case, with other comments and white space
					same_statement++;
					continue;
				}
				compared++;
				for (idx_t k = 0; k < variant.intended.size() && !same; k++) {
					if (variant.same_tokens && k != i) {
						continue;
					}
					bool ran = false;
					same = SameOutcome(cases, shared, variant_hint.suggested[i], variant.intended[k],
					                   variant.extra_setup, ran, difference);
				}
				if (!same) {
					failures.push_back(label + "\n  suggested: " + variant_hint.suggested[i] + "\n  intended: " +
					                   variant.intended[MinValue<idx_t>(i, variant.intended.size() - 1)] + "\n  " +
					                   difference);
				}
			}
		}
	}
	INFO(StringUtil::Join(failures, "\n\n"));
	REQUIRE(failures.empty());
	INFO("compared by running: " << compared << ", same statement as the case: " << same_statement);
	// every case with an intended statement was compared by running it, and every kind of variant was run
	REQUIRE(compared > 0);
	REQUIRE(same_statement > 0);
	REQUIRE(variants_run.size() == 12);

	// every recovery rule that proposes a replacement has a case here whose suggestion ran
	auto grammar = CompiledGrammar::Create();
	vector<string> untested;
	for (auto &rule : grammar->GetRecoveryGrammar().rules) {
		if (!rule.replacements.empty() && !verified_rules.count(rule.name)) {
			untested.push_back(rule.name);
		}
	}
	INFO(StringUtil::Join(untested, ", "));
	REQUIRE(untested.empty());
	// and so has every kind of generic repair that suggests a statement: a repeated keyword, a word split in two,
	// two words joined, a corrected keyword, a missing keyword, a missing bracket, a moved clause, a missing first
	// keyword. (A keyword that parses as a quoted name, a repeated comma or operator, two operators written apart, a
	// stray token and a keyword in place of another keyword are described and suggest nothing: whether a name was
	// meant or an operand is missing is not known, and removing or replacing a token that was written on purpose
	// can change what the statement means. Their cases above require that nothing is suggested.)
	for (auto &marker :
	     {"Unexpected \"WHERE\"", "Did you mean \"GROUP BY\"?", "Did you mean \"ORDER\"?", "Did you mean \"FROM\"?",
	      "Missing \"BY\"", "Missing \")\"", "must come before", "Missing \"SELECT\""}) {
		INFO(marker);
		REQUIRE(StringUtil::Contains(verified_hints, marker));
	}
	// a hint may withhold what it suggests when the statement is nested; most do not
	INFO(StringUtil::Join(nested_withheld, "\n"));
	REQUIRE(nested_suggested > nested_withheld.size());
}

} // namespace

TEST_CASE("What a syntax error hint says to write returns what the intended statement returns",
          "[api][grammar_extension]") {
	RunEquivalenceCases(false);
}

// The same with every variant of every case: several times the work, so it is run by name or with the slow tests
TEST_CASE("What a syntax error hint says to write returns what the intended statement returns in every variant",
          "[api][grammar_extension][.]") {
	RunEquivalenceCases(true);
}

TEST_CASE("TOP is described and no statement is suggested for it", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t(a INTEGER, c INTEGER)"));
	// The LIMIT that stands for TOP goes to the end of the query that TOP is in, which the match of the rule does
	// not cover: on its own, in parentheses, in a subquery, in a branch of a set operation, in a CTE, in an INSERT
	const string prose = "TOP is not supported: LIMIT at the end of the query limits the number of rows; a branch of a "
	                     "set operation such as UNION needs parentheses around it to have a LIMIT of its own";
	for (auto &sql : {"SELECT TOP 3 a FROM t", "SELECT TOP (3) * FROM t", "SELECT DISTINCT TOP 2 a FROM t ORDER BY a",
	                  "SELECT count(*) FROM (SELECT TOP 1 * FROM t) AS q", "SELECT 100 UNION ALL SELECT TOP 2 a FROM t",
	                  "SELECT TOP 2 a FROM t UNION ALL SELECT 100", "SELECT TOP (2) * FROM t UNION ALL SELECT 100, 100",
	                  "WITH q AS (SELECT TOP 1 c FROM t ORDER BY c) SELECT count(*) FROM q",
	                  "SELECT c FROM t WHERE c IN (SELECT TOP 1 c FROM t ORDER BY c)",
	                  "INSERT INTO t SELECT TOP 1 a, c FROM t ORDER BY c DESC", "SELECT TOP 1 * FROM t LIMIT 5"}) {
		INFO(sql);
		auto result = con.Query(sql);
		REQUIRE(result->HasError());
		REQUIRE(result->GetErrorObject().Type() == ExceptionType::PARSER);
		auto info = result->GetErrorObject().ExtraInfo();
		REQUIRE(StringUtil::StartsWith(info["recovery_rule"], "SelectTop"));
		REQUIRE(info.count("suggested_statements") == 0);
		REQUIRE(info.count("suggestion_verified") == 0);
		// nothing was found and withheld either: the rule has no replacement
		REQUIRE(info.count("suggestion_suppressed") == 0);
		// the prose is the whole hint
		REQUIRE(StringUtil::StartsWith(result->GetErrorObject().RawMessage(),
		                               "syntax error at or near \"TOP\"\n" + prose + "\n\nLINE 1:"));
	}
}

TEST_CASE("A replacement leaves the semicolon of the statement where it is", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t(a INTEGER, b INTEGER)"));
	// the rule requires the end of the predicate behind the part it replaces: the semicolon matches it and stays
	auto hint = GetSyntaxHint(con, "SELECT a FROM t WHERE a IS NULL NOT;");
	REQUIRE(hint.recovery_rule == "IsNullNot");
	// the suggested statement is the statement without its semicolon, which stays in the query text
	REQUIRE(hint.suggested == vector<string> {"SELECT a FROM t WHERE a IS NOT NULL"});
	REQUIRE(hint.spliced == vector<string> {"SELECT a FROM t WHERE a IS NOT NULL;"});
	hint = GetSyntaxHint(con, "SELECT 1;\nSELECT a FROM t WHERE a IS NULL NOT ;\nSELECT 2;");
	REQUIRE(hint.recovery_rule == "IsNullNot");
	REQUIRE(hint.suggested == vector<string> {"SELECT a FROM t WHERE a IS NOT NULL"});
	REQUIRE(hint.spliced == vector<string> {"SELECT 1;\nSELECT a FROM t WHERE a IS NOT NULL ;\nSELECT 2;"});
	// an element that matched text in front of the semicolon is written as before
	hint = GetSyntaxHint(con, "SELECT a FROM t WHERE a IS NULL NOT AND b = 1;");
	REQUIRE(hint.spliced == vector<string> {"SELECT a FROM t WHERE a IS NOT NULL AND b = 1;"});
}

TEST_CASE("A syntax error hint is about the failing statement only", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	// the statements behind the failing one have no say in its hint: not one that fails as well
	auto hint = GetSyntaxHint(con, "SELEC 1; SELEC 2;");
	REQUIRE(StringUtil::Contains(hint.message, "Did you mean \"SELECT\"?"));
	REQUIRE(hint.suggested == vector<string> {"SELECT 1"});
	REQUIRE(hint.statement_offset == 0);
	REQUIRE(hint.statement_length == 7);
	REQUIRE(hint.spliced == vector<string> {"SELECT 1; SELEC 2;"});
	// not one that the grammar accepts and only the transformer rejects
	hint = GetSyntaxHint(con, "SELEC 1; SELECT 1 FROM t WINDOW w AS (), w AS ();");
	REQUIRE(hint.suggested == vector<string> {"SELECT 1"});
	// not one that has the keyword of the failing one where it reads both as a keyword and as a name
	const string alone = "CREATE TABLE x (order INTEGER)";
	auto single = GetSyntaxHint(con, alone);
	REQUIRE(StringUtil::Contains(single.message, "if it is meant as a name here, quote it: \"order\""));
	REQUIRE(single.suggested.empty());
	// (the message ends with the line of the query text the error is in)
	auto hint_text = [](const SyntaxHintResult &result) {
		return result.message.substr(0, result.message.find("\n\nLINE"));
	};
	for (auto &behind : {"; SELECT 1 ORDER BY 1;", "; SELECT a FROM t ORDER BY 1; SELECT order FROM t",
	                     "; SELECT order, array[1] FROM x; CREATE TABLE y (UNIQUE INTEGER)"}) {
		hint = GetSyntaxHint(con, alone + behind);
		REQUIRE(hint_text(hint) == hint_text(single));
		REQUIRE(hint.suggested.empty());
	}
	// nor has a statement in front of it
	hint = GetSyntaxHint(con, "SELECT 1 ORDER BY 1; " + alone + "; SELECT order FROM t");
	REQUIRE(StringUtil::Contains(hint.message, "if it is meant as a name here, quote it: \"order\""));
	REQUIRE(hint.suggested.empty());
	// the second of three statements: the suggested statement is that statement, and the offsets say where it is
	const string script = "CREATE TABLE t (a INTEGER);\n  SELECT a FORM t -- the rows\n  ;\nDROP TABLE t;";
	hint = GetSyntaxHint(con, script);
	REQUIRE(StringUtil::Contains(hint.message, "Did you mean \"FROM\"?"));
	REQUIRE(hint.suggested == vector<string> {"SELECT a FROM t -- the rows"});
	REQUIRE(script.substr(hint.statement_offset, hint.statement_length) == "SELECT a FORM t -- the rows");
	REQUIRE(hint.spliced ==
	        vector<string> {"CREATE TABLE t (a INTEGER);\n  SELECT a FROM t -- the rows\n  ;\nDROP TABLE t;"});
	// a rule that matched up to the end of the statement does not reach into the next one
	hint = GetSyntaxHint(con, "CALL pragma_database_size; ();");
	REQUIRE(hint.recovery_rule == "CallWithoutParentheses");
	REQUIRE(hint.suggested == vector<string> {"CALL pragma_database_size()"});
	REQUIRE(hint.spliced == vector<string> {"CALL pragma_database_size(); ();"});
	// a short statement gets its hint whatever the length of the script behind it: the limit on the size of a
	// statement that gets a hint counts the tokens of the failing statement
	string long_script = "SELEC 1;";
	for (idx_t i = 0; i < 3000; i++) {
		long_script += " SELECT 1;";
	}
	hint = GetSyntaxHint(con, long_script);
	REQUIRE(StringUtil::Contains(hint.message, "Did you mean \"SELECT\"?"));
	REQUIRE(hint.suggested == vector<string> {"SELECT 1"});
	// and a statement of that size gets none
	string long_statement = "SELEC 1";
	for (idx_t i = 0; i < 3000; i++) {
		long_statement += ", 1";
	}
	hint = GetSyntaxHint(con, long_statement + "; SELECT 1;");
	REQUIRE(hint.is_syntax_error);
	REQUIRE(hint.suggested.empty());
	REQUIRE(!StringUtil::Contains(hint.message, "Did you mean"));
}

TEST_CASE("All built-in recovery rules compile", "[api][grammar_extension]") {
	auto grammar = CompiledGrammar::Create();
	auto &recovery = grammar->GetRecoveryGrammar();
	// the matchers of a rule are built when a statement needs them: here all of them are
	auto errors = recovery.CompileAllRules();
	INFO(errors);
	REQUIRE(errors.empty());
	REQUIRE(!recovery.rules.empty());
	idx_t tried_at_every_token = 0;
	for (idx_t i = 0; i < recovery.rules.size(); i++) {
		auto &rule = recovery.rules[i];
		INFO(rule.name);
		auto matchers = recovery.GetMatchers(i);
		REQUIRE(matchers);
		REQUIRE(matchers->elements.size() == matchers->element_starts.size());
		REQUIRE(rule.span_begin < matchers->elements.size());
		REQUIRE(!rule.message.empty());
		tried_at_every_token += !rule.at_statement_start && rule.first_literals.empty() ? 1 : 0;
	}
	// most rules are found through the literal their pattern starts with
	REQUIRE(tried_at_every_token * 10 < recovery.rules.size());
}

TEST_CASE("Every recovery rule fires on its statement and the valid form of it parses", "[api][grammar_extension]") {
	// Above every rule of grammar/recovery/*.gram stand a statement the rule gives its message for (# fires:) and the
	// valid way to write the same thing (# valid:), which inline_grammar.py writes to recovery_rule_cases.hpp. That
	// they are there is checked when the grammar is generated; that they do what they say is checked here. A
	// statement of `# fires:` that parses means that the grammar accepts what the rule calls a mistake: the rule is
	// dead and its message is wrong.
	DuckDB db(nullptr);
	Connection con(db);
	struct CaseCounts {
		idx_t fires = 0;
		idx_t valid = 0;
		idx_t no_valid_form = 0;
	};
	unordered_map<string, CaseCounts> counts;
	vector<string> failures;
	idx_t rules_without_valid_form = 0;
	for (auto &rule_case : RECOVERY_RULE_CASES) {
		string rule = rule_case.rule;
		string text = rule_case.text;
		REQUIRE(!text.empty());
		auto &count = counts[rule];
		switch (rule_case.kind) {
		case RecoveryRuleCaseKind::FIRES: {
			count.fires++;
			string parse_error;
			try {
				con.ExtractStatements(text);
			} catch (std::exception &ex) {
				ErrorData error(ex);
				if (error.Type() != ExceptionType::PARSER) {
					failures.push_back(rule + ": `" + text +
					                   "` fails with an error that is no syntax error: " + error.Message());
					break;
				}
				auto info = error.ExtraInfo();
				if (info["recovery_rule"] != rule) {
					failures.push_back(rule + ": `" + text + "` does not get the message of the rule but " +
					                   (info["recovery_rule"].empty() ? "of no rule" : "of " + info["recovery_rule"]) +
					                   ": " + error.RawMessage());
				}
				break;
			}
			failures.push_back(rule + ": `" + text + "` parses: the rule describes a statement that is valid");
			break;
		}
		case RecoveryRuleCaseKind::VALID:
			count.valid++;
			try {
				con.ExtractStatements(text);
			} catch (std::exception &ex) {
				ErrorData error(ex);
				failures.push_back(rule + ": the valid form `" + text + "` does not parse: " + error.RawMessage());
			}
			break;
		case RecoveryRuleCaseKind::NO_VALID_FORM:
			count.no_valid_form++;
			rules_without_valid_form++;
			break;
		case RecoveryRuleCaseKind::OVERLAPS:
		case RecoveryRuleCaseKind::OVERLAPS_ANY:
			// (statements that parse and that the rule matches in: see test_recovery_rule_overlap.cpp)
			break;
		default:
			FAIL("unknown kind of case");
		}
	}
	// every rule has a statement it fires on, and a valid form or the reason why there is none
	auto grammar = CompiledGrammar::Create();
	auto &rules = grammar->GetRecoveryGrammar().rules;
	for (auto &rule : rules) {
		auto entry = counts.find(rule.name);
		if (entry == counts.end() || entry->second.fires == 0) {
			failures.push_back(rule.name + " has no `# fires:` statement");
		}
		if (entry == counts.end() || (entry->second.valid == 0) == (entry->second.no_valid_form == 0)) {
			failures.push_back(rule.name + " needs a `# valid:` statement or `# valid: none (reason)`");
		}
	}
	INFO(StringUtil::Join(failures, "\n"));
	REQUIRE(failures.empty());
	// the cases are those of the rules that exist
	REQUIRE(counts.size() == rules.size());
	// a rule about something that cannot be written in a valid way is the exception
	REQUIRE(rules_without_valid_form * 10 <= rules.size());
}

namespace {

//! The matchers reachable from `root` by their packrat id. Returns false if two matchers have the same id.
bool CollectPackratIds(const Matcher &root, unordered_map<idx_t, reference<const Matcher>> &matcher_by_id) {
	vector<reference<const Matcher>> pending;
	pending.push_back(root);
	while (!pending.empty()) {
		auto &matcher = pending.back().get();
		pending.pop_back();
		if (!matcher.GetPackratId().IsValid()) {
			continue;
		}
		auto entry = matcher_by_id.emplace(matcher.GetPackratId().GetIndex(), matcher);
		if (!entry.second) {
			if (&entry.first->second.get() != &matcher) {
				return false;
			}
			continue;
		}
		if (!matcher.IsStructural()) {
			continue;
		}
		switch (matcher.Type()) {
		case MatcherType::LIST:
			for (auto &child : matcher.Cast<ListMatcher>().matchers) {
				pending.push_back(child.get());
			}
			break;
		case MatcherType::CHOICE:
			for (auto &child : matcher.Cast<ChoiceMatcher>().matchers) {
				pending.push_back(child.get());
			}
			break;
		case MatcherType::OPTIONAL:
			pending.push_back(matcher.Cast<OptionalMatcher>().GetChildMatcher());
			break;
		case MatcherType::REPEAT:
			pending.push_back(matcher.Cast<RepeatMatcher>().GetChildMatcher());
			break;
		default:
			break;
		}
	}
	return true;
}

} // namespace

TEST_CASE("The matchers of recovery rules share no packrat id with the matchers of the grammar",
          "[api][grammar_extension]") {
	// A failing statement is matched against the rules with one packrat cache, in which a memoized result is found by
	// the packrat id of its matcher. The elements of the rules are built later than the grammar, by two builders, and
	// refer to memoized matchers of the grammar (an expression, a table reference, a WITH clause).
	//
	// Statements on which rules of both builders are matched over a WITH clause and a joined table reference, with
	// one cache: the comma join rule calls a rule with parameters and is built from the rules of the grammar, the
	// CTE and join rules refer to the matchers of the grammar only.
	DuckDB db(nullptr);
	Connection con(db);
	struct Case {
		string sql;
		string rule;
	};
	const string nested_with = "WITH c AS (WITH d AS (SELECT 1 AS a) SELECT a FROM d)";
	const string joined = "(t1 JOIN (t2 JOIN t3 USING (a)) ON t1.a = t2.a)";
	vector<Case> cases {
	    {"SELECT * FROM (" + nested_with + " SELECT a FROM c) AS q JOIN " + joined + " USING (a), t4 ON q.a = t4.a",
	     "CommaJoinWithOn"},
	    {nested_with + " SELECT * FROM c JOIN " + joined + " USING (a), (" + nested_with + " SELECT a FROM c) ON true",
	     "CommaJoinWithOn"},
	    {nested_with + " SELECT * FROM c JOIN " + joined + " USING (a) JOIN c AS c2", "JoinWithoutCondition"},
	    {nested_with + " COPY (SELECT * FROM c JOIN " + joined + " USING (a)) TO 'file'", "CteBeforeOtherStatement"},
	    {nested_with + ", e AS (SELECT * FROM c JOIN " + joined + " USING (a))", "CteWithoutStatement"},
	    {"SELECT * FROM " + joined + " CROSS JOIN (" + nested_with + " SELECT a FROM c) ON true",
	     "CrossJoinWithCondition"},
	};
	auto check_cases = [&]() {
		for (auto &test_case : cases) {
			INFO(test_case.sql);
			auto hint = GetSyntaxHint(con, test_case.sql);
			REQUIRE(hint.is_syntax_error);
			REQUIRE(hint.recovery_rule == test_case.rule);
		}
	};
	// the rules are built as the statements need them, which makes the two builders take turns
	check_cases();

	auto grammar = CompiledGrammar::Get(*con.context);
	auto &recovery = grammar->GetRecoveryGrammar();
	unordered_map<idx_t, reference<const Matcher>> matcher_by_id;
	REQUIRE(CollectPackratIds(grammar->ProgramMatcher(), matcher_by_id));
	const idx_t grammar_matchers = matcher_by_id.size();
	idx_t largest_grammar_id = 0;
	bool memoized_with_clause = false, memoized_joined_table = false;
	for (auto &entry : matcher_by_id) {
		largest_grammar_id = MaxValue(largest_grammar_id, entry.first);
		auto &matcher = entry.second.get();
		memoized_with_clause =
		    memoized_with_clause || (matcher.IsPackratMemoized() && matcher.GetName() == "WithClause");
		memoized_joined_table =
		    memoized_joined_table || (matcher.IsPackratMemoized() && matcher.GetName() == "JoinedTableRef");
	}
	REQUIRE(memoized_with_clause);
	REQUIRE(memoized_joined_table);
	// the rules the statements did not need are built as well
	REQUIRE(recovery.CompileAllRules().empty());
	idx_t element_count = 0;
	for (idx_t i = 0; i < recovery.rules.size(); i++) {
		INFO(recovery.rules[i].name);
		auto matchers = recovery.GetMatchers(i);
		REQUIRE(matchers);
		for (auto &element : matchers->elements) {
			REQUIRE(element.get().GetPackratId().IsValid());
			// numbered behind the matchers of the grammar
			REQUIRE(element.get().GetPackratId().GetIndex() > largest_grammar_id);
			REQUIRE(CollectPackratIds(element.get(), matcher_by_id));
			element_count++;
		}
	}
	REQUIRE(matcher_by_id.size() >= grammar_matchers + element_count);

	check_cases();
	// what the rules match parses when the mistake is taken out
	for (auto &sql : vector<string> {
	         "SELECT * FROM (" + nested_with + " SELECT a FROM c) AS q JOIN " + joined + " USING (a), t4",
	         nested_with + " SELECT * FROM c JOIN " + joined + " USING (a) JOIN c AS c2 USING (a)",
	         "COPY (" + nested_with + " SELECT * FROM c JOIN " + joined + " USING (a)) TO 'file'",
	     }) {
		INFO(sql);
		REQUIRE(con.ExtractStatements(sql).size() == 1);
	}
}

TEST_CASE("Recovery rules name themselves and stay silent on statements that only look close",
          "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t(a INTEGER, b INTEGER)"));

	auto result = con.Query("SELECT a, count(*) FROM t GROUP BY a WHERE b > 1");
	REQUIRE(result->HasError());
	auto info = result->GetErrorObject().ExtraInfo();
	REQUIRE(info["recovery_rule"] == "MisplacedWhereAfterGroupBy");

	// IS in COMMENT ON, JOIN TRANSACTION, a keyword meant as an alias, a comma before ON outside of FROM, a stray
	// INTO, FILTER after a method call, a word written twice, a misspelled keyword, a doubled closing parenthesis, a
	// closing parenthesis too many in front of a join condition, a WITH clause without a statement in a CTE, an
	// incomplete NEAREST clause
	vector<string> not_covered {"SELECT a FROM t WHERE a IN (1, 2))",
	                            "COMMENT ON TABLE t IS 1337",
	                            "JOIN TRANSACTION",
	                            "SELECT a select FROM t",
	                            "SELECT a FROM t ORDER BY a, b ON",
	                            "SELECT * INTO FROM t",
	                            "SELECT (NULL).coalesce(5) FILTER (WHERE true)",
	                            "CREATE TABLE IF IF NOT EXISTS t3(a INTEGER)",
	                            "SELECT * FROM t WHERE a = 1 ORDR",
	                            "SELECT * FROM t JOIN t AS u) ON t.a = u.a",
	                            "WITH c AS (WITH d AS (SELECT 1)) SELECT * FROM c",
	                            "SELECT * FROM t JOIN (t AS u JOIN t AS v ON u.a = v.a) NEAREST BY u.a"};
	for (auto &sql : not_covered) {
		INFO(sql);
		result = con.Query(sql);
		REQUIRE(result->HasError());
		info = result->GetErrorObject().ExtraInfo();
		REQUIRE(info["error_subtype"] == "SYNTAX_ERROR");
		REQUIRE(info.count("recovery_rule") == 0);
	}
}

static void CheckGrammarExtensionTestSyntax(Connection &con);

TEST_CASE("Built-in recovery rules apply while grammar extensions are active", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t(a INTEGER, b INTEGER)"));
	auto base = CompiledGrammar::Get(*con.context);
	ActivateGrammarExtensionTestSyntax(con);
	// the recovery rules are compiled against the grammar of the connection, which is not the built-in one
	REQUIRE(CompiledGrammar::Get(*con.context) != base);
	CheckGrammarExtensionTestSyntax(con);

	auto hint = GetSyntaxHint(con, "SELECT a, count(*) FROM t GROUP BY a WHERE b > 1");
	REQUIRE(hint.is_syntax_error);
	REQUIRE(hint.recovery_rule == "MisplacedWhereAfterGroupBy");
	// a rule with a replacement: the statement it suggests parses with the grammar of the connection
	hint = GetSyntaxHint(con, "SELECT a FROM t WHERE a IS NULL NOT");
	REQUIRE(hint.recovery_rule == "IsNullNot");
	REQUIRE(hint.suggested == vector<string> {"SELECT a FROM t WHERE a IS NOT NULL"});
	// a recovery rule never makes a statement valid, and the syntax of the extensions still parses
	REQUIRE_NO_FAIL(*con.Query("SELECT a FROM t"));
	CheckGrammarExtensionTestSyntax(con);
}

TEST_CASE("A recovery rule that a grammar extension leaves without the rule it refers to is left out",
          "[api][grammar_extension]") {
	//! Turns OrderByExpressions into a rule with a parameter: the rules of the grammar that use it pass one, the
	//! recovery rule OrderByInsideSetOperation refers to it without
	class ParameterisedOrderBy final : public GrammarExtension {
	public:
		ParameterisedOrderBy() : GrammarExtension("parameterised_order_by", "OrderByExpressions takes a parameter") {
		}
		vector<GrammarChange> GetChanges() const override {
			vector<GrammarChange> changes;
			changes.push_back(GrammarChange::ReplaceRule("OrderByExpressions(D) <- OrderByAll / D"));
			changes.push_back(
			    GrammarChange::ReplaceRule("OrderByClause <- 'ORDER' 'BY' OrderByExpressions(OrderByExpressionList)"));
			changes.push_back(GrammarChange::ReplaceRule(
			    "SetSortedBy <- 'SET' 'SORTED' 'BY' Parens(OrderByExpressions(OrderByExpressionList))"));
			return changes;
		}
	};
	const string order_by_in_branch = "SELECT a FROM t ORDER BY a UNION SELECT a FROM t";
	const string where_after_group_by = "SELECT a, count(*) FROM t GROUP BY a WHERE b > 1";

	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<ParameterisedOrderBy>());
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t(a INTEGER, b INTEGER)"));
	auto hint = GetSyntaxHint(con, order_by_in_branch);
	REQUIRE(hint.recovery_rule == "OrderByInsideSetOperation");

	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['parameterised_order_by']"));
	// In every build type: the statement still gets its syntax error, without the rule that does not compile
	// against this grammar
	hint = GetSyntaxHint(con, order_by_in_branch);
	REQUIRE(hint.is_syntax_error);
	REQUIRE(hint.recovery_rule != "OrderByInsideSetOperation");
	// the other rules still apply
	hint = GetSyntaxHint(con, where_after_group_by);
	REQUIRE(hint.recovery_rule == "MisplacedWhereAfterGroupBy");
	hint = GetSyntaxHint(con, "SELECT a FROM t WHERE a IS NULL NOT");
	REQUIRE(hint.recovery_rule == "IsNullNot");
	REQUIRE(hint.suggested == vector<string> {"SELECT a FROM t WHERE a IS NOT NULL"});
	REQUIRE_NO_FAIL(*con.Query("SELECT a FROM t"));

	// exactly that rule is left out, and the grammar says why
	auto grammar = CompiledGrammar::Get(*con.context);
	auto &recovery = grammar->GetRecoveryGrammar();
	auto errors = recovery.CompileAllRules();
	INFO(errors);
	REQUIRE(StringUtil::StartsWith(errors, "Recovery rule OrderByInsideSetOperation: "));
	REQUIRE(!StringUtil::Contains(errors, "\n"));
	for (idx_t i = 0; i < recovery.rules.size(); i++) {
		INFO(recovery.rules[i].name);
		REQUIRE((recovery.GetMatchers(i) != nullptr) == (recovery.rules[i].name != "OrderByInsideSetOperation"));
	}
}

static string SyntaxErrorOf(const ParserOptions &options, const string &sql) {
	try {
		Parser parser(options);
		parser.ParseQuery(sql);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto info = error.ExtraInfo();
		return error.RawMessage() + " [" + info["recovery_rule"] + "]";
	}
	return "no error";
}

TEST_CASE("Recovery rules are built on demand, also by statements that fail at the same time",
          "[api][grammar_extension]") {
	// statements that need different rules, and some that need none
	vector<string> statements {"SELECT TOP 5 a FROM t",
	                           "SELECT a FROM t LIMIT 5, 10",
	                           "SELECT a FROM t MINUS SELECT a FROM u",
	                           "SELECT a, count(*) FROM t GROUP BY a WHERE b > 1",
	                           "SELECT a FROM t JOIN u USING a",
	                           "SELECT a FROM t WHERE b = 1 SELECT a FROM u",
	                           "CREATE TABLE x (a INT NOTNULL)",
	                           "SELECT CASE WHEN a = 1 THEN 2 ELSIF a = 2 THEN 3 END FROM t",
	                           "INSERT INTO t VALUES 1, 2",
	                           "SELECT a FRO t",
	                           "SELECT (((a FROM t"};
	// what a grammar of its own says about each statement, one after the other
	ParserOptions reference_options = ParserOptions::Builtin();
	reference_options.compiled_grammar = CompiledGrammar::Create();
	vector<string> expected;
	idx_t with_rule = 0;
	for (auto &sql : statements) {
		expected.push_back(SyntaxErrorOf(reference_options, sql));
		REQUIRE(StringUtil::Contains(expected.back(), "syntax error"));
		with_rule += StringUtil::EndsWith(expected.back(), "[]") ? 0 : 1;
	}
	REQUIRE(with_rule >= 8);

	// a grammar that has not seen a syntax error: its rules are read and built by the threads
	ParserOptions options = ParserOptions::Builtin();
	options.compiled_grammar = CompiledGrammar::Create();
	constexpr idx_t THREAD_COUNT = 8;
	vector<std::thread> threads;
	atomic<idx_t> mismatches {0};
	for (idx_t thread_index = 0; thread_index < THREAD_COUNT; thread_index++) {
		threads.emplace_back([&, thread_index]() {
			for (idx_t round = 0; round < 3; round++) {
				for (idx_t i = 0; i < statements.size(); i++) {
					// every thread starts with a different statement
					auto index = (i + thread_index) % statements.size();
					if (SyntaxErrorOf(options, statements[index]) != expected[index]) {
						mismatches++;
					}
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(mismatches.load() == 0);
	// the rules those statements did not need are built here: none was left out
	REQUIRE(options.compiled_grammar->GetRecoveryGrammar().CompileAllRules().empty());
}

TEST_CASE("Quoting a keyword is named as what to do if a name is meant and is never suggested",
          "[api][grammar_extension]") {
	Parser parser(ParserOptions::Builtin());
	auto fail = [&](const string &sql) {
		try {
			parser.ParseQuery(sql);
		} catch (std::exception &ex) {
			return ErrorData(ex);
		}
		FAIL("the statement parses: " + sql);
		return ErrorData();
	};
	const string hint = " is a keyword; if it is meant as a name here, quote it: ";
	// Wherever the keyword stands - a column or a table that is read, a column that is defined or inserted into, an
	// alias, the name or a column of a CTE - and in any kind of statement: whether a name was meant is not for the
	// parser to say, and no statement is suggested
	for (auto &sql :
	     {"SELECT a FROM t WHERE order = 1", "SELECT a FROM order", "DELETE FROM t WHERE order = 1",
	      "COPY (SELECT a FROM t ORDER BY order) TO 'f.csv'", "CREATE TABLE t (order INTEGER)",
	      "CREATE TABLE t (a INTEGER, order INTEGER)", "ALTER TABLE t ADD COLUMN order INTEGER",
	      "INSERT INTO t (order) VALUES (1)", "INSERT INTO t (a, order) VALUES (1, 2)", "SELECT a FROM t AS order",
	      "SELECT a b FROM t AS x (order)", "WITH order AS (SELECT 1) SELECT * FROM order",
	      "WITH q(order) AS (SELECT 1) SELECT * FROM q", "CREATE TABLE t5 (order INTEGER); SELECT 1 ORDER BY 1;",
	      "WITH q(order, \"array\") AS (VALUES (1, [9])) SELECT order, array[1] FROM q"}) {
		INFO(sql);
		auto error = fail(sql);
		REQUIRE(StringUtil::Contains(error.RawMessage(), "ORDER" + hint + "\"order\""));
		REQUIRE(error.ExtraInfo().count("suggested_statements") == 0);
	}
	// the hint names the keyword the parser failed at, whatever else the statement has: a name that another scope
	// declares, the same word where it parses as the keyword, however often
	string casts;
	for (idx_t i = 0; i < 16; i++) {
		casts += "CAST(NULL AS INTEGER ARRAY), ";
	}
	vector<std::pair<string, string>> named;
	named.emplace_back("WITH q(desc) AS (VALUES (0)) SELECT x FROM (VALUES (1), (2)) AS t(x) ORDER BY DESC",
	                   "DESC" + hint + "\"desc\"");
	named.emplace_back(
	    "WITH q(array) AS (VALUES ([9])) SELECT len(array), CAST(NULL AS INTEGER ARRAY), array[1] FROM q",
	    "ARRAY" + hint + "\"array\"");
	named.emplace_back("WITH q(array) AS (VALUES ([9])) SELECT len(array), " + casts + "array[1] FROM q",
	                   "ARRAY" + hint + "\"array\"");
	// the parser read the keyword as one and failed behind it: what the keyword expects is named as well. A keyword
	// that starts a constraint where a column can be defined may be the constraint (UNIQUE (...)) or a column.
	named.emplace_back("SELECT order, a FROM t",
	                   "ORDER is a keyword (expected after it: \"BY\"); if it is meant as a name here, quote it: "
	                   "\"order\"");
	named.emplace_back("SELECT order, group FROM t",
	                   "ORDER is a keyword (expected after it: \"BY\"); if it is meant as a name here, quote it: "
	                   "\"order\"");
	named.emplace_back("CREATE TABLE t7 (\"integer\" INTEGER, UNIQUE INTEGER)",
	                   "UNIQUE is a keyword (expected after it: \"(\"); if it is meant as a name here, quote it: "
	                   "\"UNIQUE\"");
	for (auto &entry : named) {
		INFO(entry.first);
		auto error = fail(entry.first);
		REQUIRE(StringUtil::Contains(error.RawMessage(), entry.second));
		// nothing else is named: no second keyword, no other occurrence
		REQUIRE(!StringUtil::Contains(error.RawMessage(), "\"group\""));
		REQUIRE(error.ExtraInfo().count("suggested_statements") == 0);
	}
	// the keyword is one and an operand is missing in front of it, or the statement that follows needs the name and
	// the failing one does not: quoting is not mentioned
	for (auto &sql : {"SELECT a:: FROM t", "SELECT count(*) OVER FROM t", "SELECT a + FROM t",
	                  "SELECT a FROM t ORDER BY DESC", "SELECT 1 +; CREATE TABLE t (order INTEGER)"}) {
		INFO(sql);
		auto error = fail(sql);
		REQUIRE(!StringUtil::Contains(error.RawMessage(), "quote"));
		REQUIRE(error.ExtraInfo().count("suggested_statements") == 0);
	}
}

TEST_CASE("A repair that is one of several or may change what the statement means is not suggested",
          "[api][grammar_extension]") {
	Parser parser(ParserOptions::Builtin());
	auto fail = [&](const string &sql) {
		try {
			parser.ParseQuery(sql);
		} catch (std::exception &ex) {
			return ErrorData(ex);
		}
		FAIL("the statement parses: " + sql);
		return ErrorData();
	};
	// the hint of a statement: what follows the first line of the message
	auto hint_of = [](const ErrorData &error) {
		auto message = error.RawMessage();
		auto line_end = message.find('\n');
		return line_end == string::npos ? string() : message.substr(line_end + 1);
	};
	struct Described {
		string sql;
		string hint;
	};
	const string unclosed = "The \"(\" at line 1, column 8 is not closed: a closing parenthesis \")\" is missing";
	vector<Described> described {
	    // a bracket that can be closed in more than one place, however far it has been open, or that is open where the
	    // statement was cut off: the bracket is named, not a place to close it
	    {"SELECT (a + b * c FROM t", unclosed},
	    {"SELECT (a + [1,2,3,4,5,6,7] FROM t", unclosed},
	    {"SELECT (a + [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20] FROM t", unclosed},
	    {"SELECT (1;", unclosed},
	    // a token that is not the token in front of it written again, or that says something of its own: removing it
	    // is not suggested
	    {"SELECT a FROM t ORDER BY a NULLS NOT FIRST", "Unexpected \"NOT\""},
	    {"SELECT a FROM t1 UNION NOT ALL SELECT a FROM t2", "Unexpected \"NOT\""},
	    {"SELECT a FROM t WHERE a IS NOT DISTINCT NOT FROM b", "Unexpected \"NOT\""},
	    {"SELECT a FROM t WHERE a IS NOT NOT NULL", "Unexpected \"NOT\""},
	    {"SELECT a FROM t WHERE a = 1 AND AND b = 2", "Unexpected \"AND\""},
	    {"SELECT a FROM s..t", "Unexpected \".\""},
	    {"CREATE TEMP TEMPORARY TABLE x (i INTEGER)", "Unexpected \"TEMPORARY\""},
	    {"DROP TABLE IF NOT EXISTS t", "Unexpected \"NOT\""},
	    {"SELECT * FROM t x WITH (NOLOCK) JOIN u ON x.a = u.a", "Unexpected \"WITH\""},
	    {"SELECT * FROM t WITH (NOLOCK) WHERE a = 1", ""},
	    {"DO $$ BEGIN DELETE FROM t; END $$", ""},
	    {"SELECT a FROM t WHERE d >= DATE \\'2024-01-01\\' AND a = 1", "Unexpected \"\\\""},
	    {"\\dt", ""},
	    {"SELECT a, upper upper(b) FROM t", "Unexpected \"upper\""},
	    // a repeated token is not removed either if something may be missing between its two copies - an item
	    // between two commas, a query between two UNION, a table between two JOIN - or if one copy may be a name
	    {"SELECT a,, b FROM t", "Unexpected \",\""},
	    {"INSERT INTO t VALUES (1,,3)", "Unexpected \",\""},
	    {"SELECT 1 UNION UNION SELECT 2", "Unexpected \"UNION\""},
	    {"SELECT * FROM a JOIN b JOIN JOIN c ON b.x = c.x ON a.x = b.x", "Unexpected \"JOIN\""},
	    {"SELECT a FROM FROM t", "Unexpected \"FROM\""},
	    {"SELECT DISTINCT DISTINCT a FROM t", "Unexpected \"DISTINCT\""},
	    // two operators that form one when written together may lack the operand between them
	    {"SELECT a FROM t WHERE a < > 1", "Did you mean \"<>\"?"},
	    {"SELECT a - > 'k' FROM t", "Did you mean \"->\"?"},
	    {"SELECT f(a = > 1) FROM t", "Did you mean \"=>\"?"},
	    // two words that spell a keyword may be two names with a comma missing between them
	    {"SELECT a un ion FROM t", "Did you mean \"UNION\"?"},
	    {"SELECT a FR OM t", "Did you mean \"FROM\"?"},
	    // a word that the statement has elsewhere is a name, not a keyword misspelled or run together
	    {"WITH form AS (SELECT 1 a) SELECT a form t", "Did you mean \"FROM\"?"},
	    {"WITH q(des) AS (SELECT 1) SELECT des FROM q ORDER BY des des", "Did you mean \"DESC\"?"},
	    {"SELECT \"GROUPBY\" FROM t GROUPBY a", "Did you mean \"GROUP BY\"?"},
	    {"WITH un AS (SELECT 1 a) SELECT a FROM t UN ION SELECT a FROM un", "Did you mean \"UNION\"?"},
	    // a word with a digit in it is not a keyword, and a word that differs from a keyword in its first letter only
	    // may be another keyword that starts with that letter
	    {"SELECT a FROM t LIMIT10 5", ""},
	    {"SELECT a FROM t AS2 x", "Missing \",\""},
	    {"SELECT a FROM t ORDER BY a NULLS FAST",
	     "\"FAST\" is not a keyword here; \"LAST\" and \"FIRST\" are spelled alike"},
	    {"SELECT a FROM t WHERE a = 1 OND b = 2",
	     "\"OND\" is not a keyword here; \"AND\" and \"OR\" are spelled alike"},
	    // a keyword is not replaced by another keyword, and a word is not corrected into a keyword of two letters it
	    // only ends with
	    {"CREATE TABLE q (a INT GENERATED ALWAYS AS (1) NOT STORED)", "Expected \"NULL\""},
	    {"SELECT a FROM t WHERE (a = 1) XOR (b = 2)", ""},
	    {"SELECT a FROM t WHERE a = 7 FOR UPDATE", ""},
	    {"SELECT a FROM t WHERE a BETWEEN SYMMETRIC 1 AND 2", "Expected one of: \"ASYMMETRIC\", an expression"},
	    {"SELECT a FROM t WHERE a BETWEEN 1 OR 5", ""},
	    {"SELECT a FROM t GROUP WITH a", "Expected \"BY\""},
	    {"CREATE TABLE x LIKE y", "Expected one of: \"(\", \".\", \"AS\", \"PARTITIONED\", \"SORTED\", \"WITH\""},
	    {"GET a, b FROM t", ""},
	    {"EXEC foo", ""},
	    // a correction that does not make the statement parse is not named as what was expected
	    {"SELECT a FROM t WHERE a = 1 ANDb = 2", ""},
	    {"CREATE SCHEMA IF NOT EXIS", "Expected \"EXISTS\""},
	    {"SELECT a FROM t WHERE a = 1 ORDR", "\"ORDR\" is not a keyword here; \"ORDER\" is spelled alike"},
	    {"SELECT a FROM t WHERE a > > 1", "\">\" is written twice: once too often, or \">>\" written apart"},
	    // a token that is missing is named and not inserted if another repair of one token parses as well
	    {"SELECT a XOR b FROM t", "Missing \",\""},
	    {"SELECT count(*) total / 2 FROM t", "Missing \",\""},
	    {"SELECT a b + 1 FROM t", "Missing \",\""},
	    {"SELECT x y(1) FROM t", "Missing \",\""},
	    {"SELECT 1 2", "Missing \",\""},
	    {"SELECT a FROM t WHERE b IN (‘x y’, ‘z’)", "Missing \",\""},
	    {"DECLARE @cutoff DATE = '2024-01-01'", ""},
	    {"SELECT * FROM t WHERE a = %(value)s", ""},
	    {"CREATE TABLE t (a INT IDENTITY(1,1))", "Missing \"DEFAULT\""},
	    {"CREATE REPLACE VIEW v AS SELECT 1", "Missing \"OR\""},
	    {"SELECT * FROM a STRAIGHT_JOIN orders ON a.x = orders.x", "Missing \"JOIN\""},
	    {"DELETE FROM orders OUTPUT deleted.x", "Expected one of: \";\", \"RETURNING\", \"USING\", \"WHERE\""},
	    // a keyword that is missing between two keywords, of which the statement parses without the first one as well
	    {"CREATE OR TABLE x (a INT)", "Missing \"REPLACE\""},
	    {"CREATE OR VIEW v AS SELECT 1", "Missing \"REPLACE\""},
	    // a misspelled keyword of an item that may be an alias in front of a forgotten comma: 'x' AS s, or 'x' AS aas,
	    // s
	    {"SELECT 'x' AAS s", "Did you mean \"AS\"?"},
	    {"SELECT a ASS b, c FROM t", "Did you mean \"AS\"?"},
	    {"SELECT count(*) OVEER () FROM t", "Did you mean \"OVER\"?"},
	    // a closing bracket that closes nothing is named where a name would fit as well
	    {"SELECT 1)", "This closing parenthesis \")\" has no opening \"(\" before it"},
	    {"SELECT a FROM t) WHERE a > 1", "This closing parenthesis \")\" has no opening \"(\" before it"},
	    // a clause that may belong to a set operation as a whole is not moved into its last branch
	    {"SELECT a FROM t1 UNION SELECT a FROM t2 LIMIT 3 WHERE a > 1", "WHERE must come before LIMIT"},
	    {"SELECT a FROM t1 UNION ALL SELECT a FROM t2 ORDER BY a WHERE a > 1", "WHERE must come before ORDER BY"},
	    {"SELECT * FROM (SELECT a FROM t1 UNION SELECT a FROM t2 LIMIT 3 WHERE a > 1) q",
	     "WHERE must come before LIMIT"},
	    // a clause that fits in two places and means something else in each is not moved
	    {"INSERT INTO t SELECT a FROM u ON CONFLICT (a) DO NOTHING WHERE a > 1", "WHERE must come before DO"},
	    // the value of an option is not a column or a table: quoting is not mentioned
	    {"SET threads TO all", "Expected an expression"},
	};
	for (auto &test_case : described) {
		INFO(test_case.sql);
		auto error = fail(test_case.sql);
		REQUIRE(error.Type() == ExceptionType::PARSER);
		CHECK(hint_of(error) == test_case.hint);
		CHECK(error.ExtraInfo().count("suggested_statements") == 0);
		REQUIRE(error.ExtraInfo().count("suggestion_verified") == 0);
	}

	// the repairs that are suggested: the only repair of one token that parses, and one that leaves what the
	// statement says as it is
	struct Suggested {
		string sql;
		string hint;
		string statement;
	};
	vector<Suggested> suggested {
	    {"SELECT SELECT 1", "Unexpected \"SELECT\"", "SELECT 1"},
	    {"SELECT a FROM t WHERE WHERE a = 1", "Unexpected \"WHERE\"", "SELECT a FROM t WHERE a = 1"},
	    {"SELECT a FROM t GROUP GROUP BY a", "Unexpected \"GROUP\"", "SELECT a FROM t GROUP BY a"},
	    {"SELECT a FROM t ORDER BY a DESC DESC", "Unexpected \"DESC\"", "SELECT a FROM t ORDER BY a DESC"},
	    {"SELECT * FROM a LEFT LEFT JOIN b ON a.x = b.x", "Unexpected \"LEFT\"",
	     "SELECT * FROM a LEFT JOIN b ON a.x = b.x"},
	    {"SELECT count(a FROM t", "Missing \")\"", "SELECT count(a ) FROM t"},
	    {"SELECT a FROM t WHERE a IN (1, 2 ORDER BY a", "Missing \")\"",
	     "SELECT a FROM t WHERE a IN (1, 2 ) ORDER BY a"},
	    {"SELECT CASE WHEN a THEN 1 FROM t", "Missing \"END\"", "SELECT CASE WHEN a THEN 1 END FROM t"},
	    {"SELECT a FROM t ORDER a", "Missing \"BY\"", "SELECT a FROM t ORDER BY a"},
	    {"SELECT a FROM t WHERE a BETWEEN 1 5", "Missing \"AND\"", "SELECT a FROM t WHERE a BETWEEN 1 AND 5"},
	    {"SELECT a FORM t", "Did you mean \"FROM\"?", "SELECT a FROM t"},
	    {"SELECT a FROM t ORDER BBY a", "Did you mean \"BY\"?", "SELECT a FROM t ORDER BY a"},
	    {"WITH c AAS (SELECT 1) SELECT * FROM c", "Did you mean \"AS\"?", "WITH c AS (SELECT 1) SELECT * FROM c"},
	    // a misspelled keyword that starts a clause is no alias in front of a forgotten comma: the statement would
	    // lack the clause that the tokens behind it are written for
	    {"SELECT a, b form t", "Did you mean \"FROM\"?", "SELECT a, b FROM t"},
	    {"SELECT a FROM t GROUPBY a", "Did you mean \"GROUP BY\"?", "SELECT a FROM t GROUP BY a"},
	    {"SELECT a FROM t GR OUP BY a", "Did you mean \"GROUP\"?", "SELECT a FROM t GROUP BY a"},
	    {"a, b FROM t", "Missing \"SELECT\"", "SELECT a, b FROM t"},
	    // what a string or a comment says and what the statements around the failing one are has no say
	    {"SELECT 'GROUP a' FROM t GROUP a -- GROUP a", "Missing \"BY\"",
	     "SELECT 'GROUP a' FROM t GROUP BY a -- GROUP a"},
	    {"SELECT 'form'; SELECT a FORM t /* form */; SELECT form", "Did you mean \"FROM\"?",
	     "SELECT a FROM t /* form */"},
	    // a clause of a query that is not a set operation is moved, also behind a keyword a statement can start with
	    {"SELECT a FROM t LIMIT 3 WHERE a > 1", "WHERE must come before LIMIT", "SELECT a FROM t WHERE a > 1 LIMIT 3"},
	    {"CREATE TABLE x AS SELECT a FROM t LIMIT 3 WHERE a > 1", "WHERE must come before LIMIT",
	     "CREATE TABLE x AS SELECT a FROM t WHERE a > 1 LIMIT 3"},
	    {"SELECT a FROM (SELECT 1 AS a UNION SELECT 2) q LIMIT 3 WHERE a > 1", "WHERE must come before LIMIT",
	     "SELECT a FROM (SELECT 1 AS a UNION SELECT 2) q WHERE a > 1 LIMIT 3"},
	    {"WITH q AS (SELECT 1 AS a) SELECT a FROM q LIMIT 3 WHERE a > 1", "WHERE must come before LIMIT",
	     "WITH q AS (SELECT 1 AS a) SELECT a FROM q WHERE a > 1 LIMIT 3"},
	    // a clause that fits in two places which give the same statement is moved to the nearest one
	    {"SELECT a WHERE b > 1 FROM t", "FROM must come before WHERE", "SELECT a FROM t WHERE b > 1"},
	    // in front of a keyword that starts no clause (the AS of an alias) a clause has no second place
	    {"SELECT a, count(*) AS n GROUP BY a FROM t", "FROM must come before GROUP BY",
	     "SELECT a, count(*) AS n FROM t GROUP BY a"},
	    // a word that differs from a keyword in its first letter is that keyword if no other one starts like it
	    {"MELECT a FROM t", "Did you mean \"SELECT\"?", "SELECT a FROM t"},
	    {"SELECT a AROM t", "Did you mean \"FROM\"?", "SELECT a FROM t"},
	    {"INSERT INTO t SELECT a FROM u ON CONFLICT DO NOTHING WHERE a > 1", "WHERE must come before ON",
	     "INSERT INTO t SELECT a FROM u WHERE a > 1 ON CONFLICT DO NOTHING"},
	};
	for (auto &test_case : suggested) {
		INFO(test_case.sql);
		auto error = fail(test_case.sql);
		CHECK(hint_of(error) == test_case.hint);
		REQUIRE(error.ExtraInfo().count("suggested_statements") == 1);
		auto statements = ParseSuggestedStatements(error.ExtraInfo().at("suggested_statements"));
		REQUIRE(statements.size() == 1);
		REQUIRE(statements[0] == test_case.statement);
	}

	// The search for the place of a misplaced clause parses a bounded number of tokens. In a statement of thousands
	// of tokens it stops before every place is tried: the move it found is named and not suggested.
	string items;
	for (idx_t i = 0; i < 700; i++) {
		items += "a + " + to_string(i) + " AS c" + to_string(i) + ", ";
	}
	auto short_error = fail("SELECT a + 1 AS c1, b FROM t LIMIT 3 ORDER BY 1");
	CHECK(hint_of(short_error) == "ORDER BY must come before LIMIT");
	CHECK(short_error.ExtraInfo().count("suggested_statements") == 1);
	auto long_error = fail("SELECT " + items + "b FROM t LIMIT 3 ORDER BY 1");
	CHECK(hint_of(long_error) == "ORDER BY must come before LIMIT");
	CHECK(long_error.ExtraInfo().count("suggested_statements") == 0);
}

namespace {

//! `open` repeated depth times, then `core`, then `close` repeated depth times
string NestStatement(const string &open, const string &core, const string &close, idx_t depth) {
	string sql;
	for (idx_t i = 0; i < depth; i++) {
		sql += open;
	}
	sql += core;
	for (idx_t i = 0; i < depth; i++) {
		sql += close;
	}
	return sql;
}

//! The message of the syntax error of a statement
string FailNestedStatement(Connection &con, const string &sql) {
	auto query_result = con.Query(sql);
	REQUIRE(query_result->HasError());
	REQUIRE(query_result->GetErrorObject().Type() == ExceptionType::PARSER);
	return query_result->GetError();
}

} // namespace

TEST_CASE("The error of a deeply nested statement is found at any depth", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t(\"order\" INTEGER, a INTEGER, b INTEGER)"));
	// A walk that visits a nested query twice per level doubles its work with every level, and one that parses the
	// statement once per level multiplies it by the depth. With the first, none of these statements returns at depth
	// 100 or 200: the test does not end. No time is measured, so the test says the same on every machine and in
	// every build type.
	for (idx_t depth : {30, 100, 200}) {
		INFO("depth " << depth);
		vector<string> failing;
		// a keyword that may be meant as a name, in the innermost query
		failing.push_back(NestStatement("SELECT 1 ORDER BY (", "SELECT order FROM t", ")", depth));
		failing.push_back(NestStatement("SELECT * FROM (", "SELECT order FROM t", ") AS q", depth));
		// parentheses: an operand is missing, one is not closed, one is closed too often
		failing.push_back("SELECT " + NestStatement("(", "1 +", ")", depth) + " FROM t");
		failing.push_back("SELECT " + NestStatement("(", "a", "", depth) + " FROM t");
		failing.push_back("SELECT " + NestStatement("", "a", ")", depth) + " FROM t");
		// subqueries: a misspelt keyword, a clause out of order and TOP in the innermost query
		failing.push_back(NestStatement("SELECT * FROM (", "SELECT a FORM t", ") AS q", depth));
		failing.push_back(NestStatement("SELECT * FROM (", "SELECT a FROM t ORDER BY a WHERE a > 1", ") AS q", depth));
		failing.push_back(NestStatement("SELECT * FROM (", "SELECT TOP 1 a FROM t", ") AS q", depth));
		failing.push_back(NestStatement("SELECT (", "SELECT a FORM t", ")", depth));
		// function calls and CASE
		failing.push_back("SELECT " + NestStatement("abs(", "a +", ")", depth) + " FROM t");
		failing.push_back("SELECT " + NestStatement("CASE WHEN a > 1 THEN ", "a ELSE", " END", depth) + " FROM t");
		// a chain of common table expressions, each reading the one before it
		string chain = "WITH c0 AS (SELECT a FROM t)";
		for (idx_t i = 1; i <= depth; i++) {
			chain += ", c" + to_string(i) + " AS (SELECT a FROM c" + to_string(i - 1) + ")";
		}
		failing.push_back(chain + " SELECT a FORM c" + to_string(depth));
		failing.push_back(chain + " SELECT order FROM c" + to_string(depth) + ", t");
		failing.push_back(chain + " SELECT TOP 1 a FROM c" + to_string(depth));
		// a query in a WITH clause in a WITH clause, with the mistake in the innermost query, in the outermost one and
		// behind the WITH clause
		const string with_open = "WITH c AS (", with_close = ") SELECT a FROM c";
		auto nested_with = NestStatement(with_open, "SELECT a FROM t", with_close, depth);
		failing.push_back(NestStatement(with_open, "SELECT a FORM t", with_close, depth));
		failing.push_back(NestStatement(with_open, "SELECT order FROM t", with_close, depth));
		failing.push_back(NestStatement(with_open, "SELECT TOP 1 a FROM t", with_close, depth));
		failing.push_back(NestStatement(with_open, "SELECT a FROM t ORDER BY a WHERE a > 1", with_close, depth));
		failing.push_back(NestStatement(with_open, "WITH d AS SELECT 1 SELECT a FROM t", with_close, depth));
		failing.push_back(nested_with + " ORDER BY a WHERE a > 1");
		failing.push_back(nested_with + " WHERE");
		failing.push_back(with_open + nested_with + ")");
		failing.push_back(with_open + nested_with + ") COPY t TO 'file'");
		// joins in parentheses in joins, NEAREST joins and runs of prefix operators
		auto nested_join = NestStatement("t JOIN (", "t", ") USING (a)", depth);
		failing.push_back("SELECT * FROM " + nested_join + " WERE a > 1");
		failing.push_back("SELECT * FROM " + nested_join + ", t ON true");
		failing.push_back("SELECT * FROM " + nested_join + " JOIN t");
		failing.push_back("SELECT * FROM " + NestStatement("t JOIN (", "t JOIN t", ") USING (a)", depth));
		failing.push_back("SELECT * FROM " + NestStatement("t JOIN (", "t", ") NEAREST 1 BY DISTANCE a", depth) +
		                  " NEAREST BY a");
		failing.push_back("SELECT " + NestStatement("- ", "FROM t", "", depth));
		failing.push_back("SELECT " + NestStatement("- @ ", "a +", "", depth) + " FROM t");
		failing.push_back("SELECT " + NestStatement("~ - ", "a b c", "", depth) + " FROM t");
		// a chain of set operations and a long condition
		string branches = "SELECT a FROM t";
		string condition = "a = 0";
		for (idx_t i = 1; i <= depth; i++) {
			branches += " UNION ALL SELECT a FROM t";
			condition += " AND a <> " + to_string(i);
		}
		failing.push_back(branches + " UNION ALL SELECT TOP 1 a FROM t");
		failing.push_back("SELECT a FROM t WHERE " + condition + " AND");
		for (auto &sql : failing) {
			INFO(sql);
			auto message = FailNestedStatement(con, sql);
			REQUIRE(StringUtil::Contains(message, "syntax error"));
		}
	}
}

TEST_CASE("The error of a statement with a very long word is found", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	// A word is only split where a keyword ends, which is never further in than the longest keyword: trying every
	// letter of the word would copy it as often as it is long. No time is measured, see above.
	for (idx_t length : {65536, 524288}) {
		INFO("length " << length);
		const string word(length, 'a');
		auto message = FailNestedStatement(con, "SELECT 1 " + word + " 2");
		REQUIRE(StringUtil::Contains(message, "syntax error at or near \"2\""));
		// a keyword in the other case in front of the word is a split that is tried
		message = FailNestedStatement(con, "SELECT 1 FROM" + word + " 2");
		REQUIRE(StringUtil::Contains(message, "syntax error at or near \"2\""));
		// a quoted name is not split
		message = FailNestedStatement(con, "SELECT 1 \"" + word + "\" 2");
		REQUIRE(StringUtil::Contains(message, "syntax error at or near \"2\""));
	}
}

TEST_CASE("Grammar changes expose their flags and whether they depend on code", "[api][grammar_extension]") {
	auto cursor = [](const PEGExpression &) {
		return true;
	};
	auto matcher = [](const PEGKeywordHelper &) {
		return make_uniq<GrammarExtensionTestMatcher>();
	};

	// changes that are data: their type, rule name and definition describe them
	auto add_rule =
	    GrammarChange::AddRule("GrammarExtensionTestValue <- 'WRONG'", StartGrammarExtensionTestValueTransform, true);
	REQUIRE_FALSE(add_rule.HasCode());
	REQUIRE(add_rule.SuppressSuggestions());
	REQUIRE_FALSE(add_rule.Collapsible());
	auto set_transform = GrammarChange::SetTransformProcess("GrammarExtensionTestValue",
	                                                        StartGrammarExtensionTestValueTransform, true, false);
	REQUIRE_FALSE(set_transform.HasCode());
	REQUIRE(set_transform.Collapsible());
	REQUIRE_FALSE(set_transform.SuppressSuggestions());
	REQUIRE_FALSE(GrammarChange::AddChoice("UnreservedKeyword", "'ANSWER'").HasCode());
	REQUIRE_FALSE(GrammarChange::PrependChoice("UnreservedKeyword", "'ANSWER'").HasCode());

	// changes that depend on a function
	REQUIRE(GrammarChange::AddChoice("UnreservedKeyword", "'ANSWER'", cursor).HasCode());
	REQUIRE(GrammarChange::PrependChoice("SelectAtom", "GrammarExtensionTestAtom", cursor).HasCode());
	REQUIRE(GrammarChange::RemoveChoice("SelectAtom", cursor).HasCode());
	REQUIRE(GrammarChange::ReplaceChoice("SelectAtom", "GrammarExtensionTestAtom", cursor).HasCode());
	REQUIRE(GrammarChange::AddTerminalRuleOverride("GrammarExtensionTestValue", matcher).HasCode());
}

TEST_CASE("Literal caches respect active grammar extensions", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto base = CompiledGrammar::Get(*con.context);
	auto &base_table = base->GetKeywordHelper().GetLiteralTable();
	vector<MatcherToken> tokens {MatcherToken("answer", 0, TokenType::IDENTIFIER)};
	TokenIterator iterator(tokens);
	REQUIRE(iterator.CurrentLiteralInfo(base_table).LiteralId() == 0);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	ActivateGrammarExtensionTestSyntax(con);
	auto extended = CompiledGrammar::Get(*con.context);
	auto &extended_table = extended->GetKeywordHelper().GetLiteralTable();
	REQUIRE(extended_table.CacheId() != base_table.CacheId());
	REQUIRE(iterator.CurrentLiteralInfo(extended_table)
	            .HasAnyFlags(DefaultKeywordMaps::GetIdentifierMask(SuggestionState::SUGGEST_COLUMN_NAME)));
	REQUIRE(iterator.CurrentLiteralInfo(base_table).LiteralId() == 0);
	KeywordMatcher keyword("ANSWER", KeywordInfo(), extended->GetKeywordHelper());
	REQUIRE(MatchLiteralTestToken(keyword, "answer"));
	REQUIRE_FALSE(MatchLiteralTestToken(keyword, "missing"));
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = []"));
	REQUIRE(CompiledGrammar::Get(*con.context) == base);
}

static void CheckGrammarExtensionTestSyntax(Connection &con) {
	auto result = con.Query("ANSWER");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(42));
}

TEST_CASE("Grammar extensions apply in registration order", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection con(db);
	ActivateGrammarExtensionTestSyntax(con);
	CheckGrammarExtensionTestSyntax(con);
}

TEST_CASE("add_grammar_extension appends to the active grammar extensions", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection set_con(db);
	ActivateGrammarExtensionTestSyntax(set_con);

	// adding the extensions one by one compiles the same grammar as setting them at once
	Connection con(db);
	auto base = CompiledGrammar::Get(*con.context);
	REQUIRE_NO_FAIL(*con.Query("CALL add_grammar_extension('extension_test_value')"));
	REQUIRE(CompiledGrammar::Get(*con.context) != base);
	REQUIRE_NO_FAIL(*con.Query("CALL add_grammar_extension('extension_test_atom')"));
	REQUIRE(CompiledGrammar::Get(*con.context) == CompiledGrammar::Get(*set_con.context));
	CheckGrammarExtensionTestSyntax(con);

	// the active extensions are reported by the setting and by duckdb_grammar_extensions
	auto result = con.Query("SELECT current_setting('active_grammar_extensions')");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0).ToString() == "[extension_test_value, extension_test_atom]");
	result = con.Query("SELECT name FROM duckdb_grammar_extensions() WHERE active ORDER BY name");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 2);

	// removing one keeps the other active
	REQUIRE_NO_FAIL(*con.Query("CALL remove_grammar_extension('extension_test_atom')"));
	Connection value_con(db);
	REQUIRE_NO_FAIL(*value_con.Query("SET active_grammar_extensions = ['extension_test_value']"));
	REQUIRE(CompiledGrammar::Get(*con.context) == CompiledGrammar::Get(*value_con.context));
	REQUIRE_FAIL(con.Query("ANSWER"));

	// removing the last one falls back to the default grammar
	REQUIRE_NO_FAIL(*con.Query("CALL remove_grammar_extension('extension_test_value')"));
	REQUIRE(CompiledGrammar::Get(*con.context) == base);
	result = con.Query("SELECT count(*) FROM duckdb_grammar_extensions() WHERE active");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(0));
}

TEST_CASE("duckdb_grammar_changes lists the changes of the active grammar extensions", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection con(db);

	// no active grammar extension, no changes
	auto result = con.Query("SELECT count(*) FROM duckdb_grammar_changes()");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(0));

	// the changes come in the order they are applied: by extension as activated, then by position
	ActivateGrammarExtensionTestSyntax(con);
	result = con.Query("SELECT extension, position, type, rule_name, definition, collapsible, suppress_suggestions, "
	                   "has_code FROM duckdb_grammar_changes() ORDER BY extension DESC, position");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 5);
	struct ExpectedChange {
		const char *extension;
		int64_t position;
		const char *type;
		const char *rule_name;
		const char *definition;
		bool has_code;
	};
	// the definitions of a change are data, a change that depends on a function (a cursor lookup or a matcher) is
	// flagged: a client that parses on its own cannot rebuild it
	ExpectedChange expected[] = {
	    {"extension_test_value", 0, "ADD_RULE", "GrammarExtensionTestValue", "GrammarExtensionTestValue <- 'WRONG'",
	     false},
	    {"extension_test_value", 1, "ADD_CHOICE", "UnreservedKeyword", "'ANSWER'", false},
	    {"extension_test_value", 2, "ADD_TERMINAL_RULE_OVERRIDE", "GrammarExtensionTestValue", "", true},
	    {"extension_test_atom", 0, "ADD_RULE", "GrammarExtensionTestAtom",
	     "GrammarExtensionTestAtom <- GrammarExtensionTestValue", false},
	    {"extension_test_atom", 1, "PREPEND_CHOICE", "SelectAtom", "GrammarExtensionTestAtom", true},
	};
	for (idx_t row = 0; row < 5; row++) {
		auto &change = expected[row];
		REQUIRE(result->Collection().GetValue(0, row) == Value(change.extension));
		REQUIRE(result->Collection().GetValue(1, row) == Value::BIGINT(change.position));
		REQUIRE(result->Collection().GetValue(2, row) == Value(change.type));
		REQUIRE(result->Collection().GetValue(3, row) == Value(change.rule_name));
		REQUIRE(result->Collection().GetValue(4, row) == Value(change.definition));
		REQUIRE(result->Collection().GetValue(5, row) == Value::BOOLEAN(false));
		REQUIRE(result->Collection().GetValue(6, row) == Value::BOOLEAN(false));
		REQUIRE(result->Collection().GetValue(7, row) == Value::BOOLEAN(change.has_code));
	}

	// an extension that is registered but not active lists nothing
	REQUIRE_NO_FAIL(*con.Query("CALL remove_grammar_extension('extension_test_atom')"));
	result = con.Query("SELECT count(*) FROM duckdb_grammar_changes() WHERE extension = 'extension_test_atom'");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(0));
}

class ConstantSevenTransformProcess final : public TransformProcess {
public:
	explicit ConstantSevenTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		return TransformStep::Complete(
		    transformer.MakeResult<unique_ptr<ParsedExpression>>(ConstantExpression::Integer(7)));
	}

private:
	PEGTransformer &transformer;
};

static arena_ptr<TransformProcess> StartConstantSevenTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<ConstantSevenTransformProcess>(transformer);
}

//! Replaces the transform of a rule the default grammar marks as collapsible with one that does not forward its
//! operand
class OverrideAdditiveExpressionTransform final : public GrammarExtension {
public:
	OverrideAdditiveExpressionTransform(const string &name, bool collapsible_p)
	    : GrammarExtension(name, "OverrideAdditiveExpressionTransform"), collapsible(collapsible_p) {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(
		    GrammarChange::SetTransformProcess("AdditiveExpression", StartConstantSevenTransform, collapsible));
		return changes;
	}

private:
	bool collapsible;
};

TEST_CASE("Generated transform rule references belong to the active compiled grammar", "[api][grammar_extension]") {
	auto original = CompiledGrammar::DefaultGrammar();
	OverrideAdditiveExpressionTransform extension("seven", false);
	auto modified = CompiledGrammar::Create({extension});
	for (idx_t i = 1; i < static_cast<idx_t>(PEGRuleId::BUILTIN_COUNT); i++) {
		auto id = static_cast<PEGRuleId>(i);
		auto name = PEGRuleIdToString(id);
		REQUIRE(original->GetRule(id).get() == original->GetRule(name).get());
		REQUIRE(modified->GetRule(id).get() == modified->GetRule(name).get());
	}
	auto id = PEGRuleId::AdditiveExpression;
	REQUIRE(original->GetRule(id));
	REQUIRE(modified->GetRule(id));
	REQUIRE(original->GetRule(id).get() != modified->GetRule(id).get());
	REQUIRE_FALSE(modified->GetRule(id)->collapsible);
	auto options = ParserOptions::Builtin();
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	ArenaAllocator arena(Allocator::DefaultAllocator());
	PEGTransformer first(arena, iterator, options, *original);
	PEGTransformer second(arena, iterator, options, *modified);
	REQUIRE(&first.GetRule(id) == original->GetRule(id).get());
	REQUIRE(&second.GetRule(id) == modified->GetRule(id).get());
}

TEST_CASE("Small grammars resolve missing generated references only when used", "[api][grammar_extension]") {
	auto parsed = ParsedGrammar::Parse("Program <- TopLevelStatement\nTopLevelStatement <- 'SELECT'");
	compiled_rules_map_t rules;
	for (auto name : {"Program", "TopLevelStatement"}) {
		auto rule = parsed.GetRule(name);
		REQUIRE(rule);
		rules.emplace(name, make_uniq<CompiledGrammarRule>(name, rule->transform_process));
	}
	auto keyword_grammar = ParsedGrammar::CreateDefault();
	auto keywords = make_uniq<ParsedGrammarKeywordHelper>(keyword_grammar);
	auto tokenizer = make_uniq<Tokenizer>(*keywords);
	MatcherAllocator allocator;
	MatcherFactory factory(allocator, parsed, rules, *keywords, {});
	auto &program = factory.CreateRootMatcher("Program");
	auto &top_level = factory.GetMatcher("TopLevelStatement");
	CompiledGrammar grammar(std::move(allocator), std::move(keywords), std::move(tokenizer), std::move(rules), program,
	                        top_level);
	auto id = PEGRuleId::AdditiveExpression;
	REQUIRE_FALSE(grammar.GetRule(id));
	REQUIRE_FALSE(grammar.GetRule("AdditiveExpression"));
	auto options = ParserOptions::Builtin();
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	ArenaAllocator arena(Allocator::DefaultAllocator());
	PEGTransformer transformer(arena, iterator, options, grammar);
#ifndef DUCKDB_CRASH_ON_ASSERT
	// InternalException aborts instead of throwing in crash-on-assert builds.
	REQUIRE_THROWS_WITH(transformer.GetRule(id), Catch::Contains("No registered data exists for rule"));
	REQUIRE_THROWS_WITH(transformer.GetRule("AdditiveExpression"),
	                    Catch::Contains("No registered data exists for rule"));
#endif
}

TEST_CASE("Overriding a transform opts its rule out of collapsing", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<OverrideAdditiveExpressionTransform>("seven", false));
	GrammarExtension::Register(*db.instance,
	                           make_shared_ptr<OverrideAdditiveExpressionTransform>("collapsible_seven", true));
	// separate connections, because once an extension is active it also rewrites the literals of a later SET
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['seven']"));
	auto result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));

	// the extension promised the collapse is safe, so an operand without a tail skips its transform
	Connection collapsible_con(db);
	REQUIRE_NO_FAIL(*collapsible_con.Query("SET active_grammar_extensions = ['collapsible_seven']"));
	result = collapsible_con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
	result = collapsible_con.Query("SELECT 1 + 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));
}

TEST_CASE("Connections share the grammar compiled for the same active grammar extensions", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<OverrideAdditiveExpressionTransform>("seven", false));
	GrammarExtension::Register(*db.instance,
	                           make_shared_ptr<OverrideAdditiveExpressionTransform>("collapsible_seven", true));
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['seven', 'collapsible_seven']"));
	auto grammar = CompiledGrammar::Get(*con.context);

	// the names of grammar extensions are case insensitive
	Connection same_con(db);
	REQUIRE_NO_FAIL(*same_con.Query("SET active_grammar_extensions = ['SEVEN', 'collapsible_seven']"));
	REQUIRE(CompiledGrammar::Get(*same_con.context) == grammar);

	// the order of the grammar extensions determines the grammar: the last transform override wins
	Connection reversed_con(db);
	REQUIRE_NO_FAIL(*reversed_con.Query("SET active_grammar_extensions = ['collapsible_seven', 'seven']"));
	REQUIRE(CompiledGrammar::Get(*reversed_con.context) != grammar);
	auto result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
	result = reversed_con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));

	Connection subset_con(db);
	REQUIRE_NO_FAIL(*subset_con.Query("SET active_grammar_extensions = ['seven']"));
	REQUIRE(CompiledGrammar::Get(*subset_con.context) != grammar);
	REQUIRE(CompiledGrammar::Get(*subset_con.context) != CompiledGrammar::Get(*reversed_con.context));
}

//! Replaces the transform of AdditiveExpression like OverrideAdditiveExpressionTransform, and counts how often a
//! grammar is compiled with it
class CountingSevenGrammarExtension final : public GrammarExtension {
public:
	CountingSevenGrammarExtension(const string &name, std::atomic<idx_t> &compilations_p)
	    : GrammarExtension(name, "CountingSevenGrammarExtension"), compilations(compilations_p) {
	}

	vector<GrammarChange> GetChanges() const override {
		compilations++;
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::SetTransformProcess("AdditiveExpression", StartConstantSevenTransform, false));
		return changes;
	}

private:
	std::atomic<idx_t> &compilations;
};

static void RequireSeven(Connection &con) {
	auto result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));
}

TEST_CASE("Grammars for active grammar extensions are compiled once and outlive the connections that set them",
          "[api][grammar_extension]") {
	DuckDB db(nullptr);
	std::atomic<idx_t> compilations(0);
	GrammarExtension::Register(*db.instance, make_shared_ptr<CountingSevenGrammarExtension>("counted", compilations));

	// connections that set the same extensions concurrently compile the grammar once
	const idx_t thread_count = 8;
	vector<shared_ptr<CompiledGrammar>> grammars(thread_count);
	vector<uint8_t> succeeded(thread_count, 0);
	vector<std::thread> threads;
	for (idx_t i = 0; i < thread_count; i++) {
		threads.emplace_back([&, i]() {
			Connection con(db);
			auto set_result = con.Query("SET active_grammar_extensions = ['counted']");
			auto result = con.Query("SELECT 1");
			succeeded[i] = !set_result->HasError() && !result->HasError() &&
			               result->Collection().GetValue(0, 0) == Value::INTEGER(7);
			grammars[i] = CompiledGrammar::Get(*con.context);
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(compilations == 1);
	for (idx_t i = 0; i < thread_count; i++) {
		REQUIRE(succeeded[i]);
		REQUIRE(grammars[i] == grammars[0]);
	}

	// setting the extensions again after a RESET uses the cached grammar
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['counted']"));
	REQUIRE(CompiledGrammar::Get(*con.context) == grammars[0]);
	REQUIRE_NO_FAIL(*con.Query("RESET active_grammar_extensions"));
	REQUIRE(CompiledGrammar::Get(*con.context) != grammars[0]);
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['counted']"));
	REQUIRE(CompiledGrammar::Get(*con.context) == grammars[0]);
	REQUIRE(compilations == 1);

	// the grammar stays usable for a connection after the connection that compiled it is gone
	auto other_con = make_uniq<Connection>(db);
	Connection shared_con(db);
	REQUIRE_NO_FAIL(*other_con->Query("SET active_grammar_extensions = ['counted']"));
	REQUIRE_NO_FAIL(*shared_con.Query("SET active_grammar_extensions = ['counted']"));
	other_con.reset();
	REQUIRE_NO_FAIL(*con.Query("RESET active_grammar_extensions"));
	RequireSeven(shared_con);
	REQUIRE(compilations == 1);
}

//! Rewrites every additive expression to the constant seven
class SevenGrammarExtension final : public GrammarExtension {
public:
	explicit SevenGrammarExtension(const string &name) : GrammarExtension(name, "SevenGrammarExtension") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::SetTransformProcess("AdditiveExpression", StartConstantSevenTransform, false));
		return changes;
	}
};

//! The rendered constant of the single select-list expression of a parsed SELECT
static string ParsedSelectConstant(const SQLStatement &statement) {
	auto &select = statement.Cast<SelectStatement>().node->Cast<SelectNode>();
	REQUIRE(select.select_list[0]->GetExpressionClass() == ExpressionClass::CONSTANT);
	return select.select_list[0]->ToString();
}

//! SET through the C++ setting entry: the seven/eight transforms rewrite every parsed expression,
//! so a SQL SET statement's own list value could not survive parsing
static void SetActiveGrammarExtensions(Connection &con, const vector<Value> &names) {
	ActiveGrammarExtensionsSetting::SetLocal(*con.context, Value::LIST(LogicalType::VARCHAR, names));
}

//! SET GLOBAL through the C++ setting entry, for the same reason as SetActiveGrammarExtensions
static void SetDefaultGrammarExtensions(DuckDB &db, const vector<Value> &names) {
	DefaultGrammarExtensionsSetting::SetGlobal(db.instance.get(), db.instance->config,
	                                           Value::LIST(LogicalType::VARCHAR, names));
}

TEST_CASE("The database default applies to sessions without an explicit selection", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection empty_con(db);
	auto result = empty_con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
	auto base_grammar = CompiledGrammar::Get(*con.context);
	// registration alone activates nothing
	GrammarExtension::Register(*db.instance, make_shared_ptr<SevenGrammarExtension>("seven"));
	result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));

	// one iterator across the global SET: the second statement must parse with the new default,
	// the snapshot identity (not only the registry version) invalidates the session cache
	ParseIterator iterator(*empty_con.context, "SELECT 1; SELECT 1", false, nullptr);
	REQUIRE(iterator.Peek());
	auto first = iterator.GetStatement();
	REQUIRE(ParsedSelectConstant(*first) == "1");
	SetDefaultGrammarExtensions(db, {Value("seven")});
	REQUIRE(iterator.Peek());
	auto second = iterator.GetStatement();
	REQUIRE(ParsedSelectConstant(*second) == "7");

	// every session without an explicit selection parses with the default, existing or new
	RequireSeven(con);
	RequireSeven(empty_con);
	Connection later(db);
	RequireSeven(later);
	REQUIRE(CompiledGrammar::Get(*con.context) != base_grammar);

	// an explicitly empty session selection opts out, RESET returns to the database default
	SetActiveGrammarExtensions(con, {});
	result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
	RequireSeven(later);
	REQUIRE_NO_FAIL(*con.Query("RESET active_grammar_extensions"));
	RequireSeven(con);

	// resetting the global deactivates it for every session without an explicit selection
	DefaultGrammarExtensionsSetting::ResetGlobal(db.instance.get(), db.instance->config);
	result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
}

class ConstantEightTransformProcess final : public TransformProcess {
public:
	explicit ConstantEightTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		return TransformStep::Complete(
		    transformer.MakeResult<unique_ptr<ParsedExpression>>(ConstantExpression::Integer(8)));
	}

private:
	PEGTransformer &transformer;
};

static arena_ptr<TransformProcess> StartConstantEightTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<ConstantEightTransformProcess>(transformer);
}

//! Overrides the same rule as SevenGrammarExtension and yields 8
class OverrideAdditiveExpressionEight final : public GrammarExtension {
public:
	explicit OverrideAdditiveExpressionEight(const string &name)
	    : GrammarExtension(name, "OverrideAdditiveExpressionEight") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::SetTransformProcess("AdditiveExpression", StartConstantEightTransform, false));
		return changes;
	}
};

static void RequireEight(Connection &con) {
	auto result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(8));
}

TEST_CASE("The session selection replaces the database default", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<SevenGrammarExtension>("seven"));
	GrammarExtension::Register(*db.instance, make_shared_ptr<OverrideAdditiveExpressionEight>("explicit_eight"));
	SetDefaultGrammarExtensions(db, {Value("seven")});
	Connection con(db);
	RequireSeven(con);
	// a session selection does not compose with the default, it replaces it
	SetActiveGrammarExtensions(con, {Value("explicit_eight")});
	RequireEight(con);
	// both listed: the later grammar wins, names are case insensitive
	SetActiveGrammarExtensions(con, {Value("explicit_eight"), Value("SEVEN")});
	RequireSeven(con);
	SetActiveGrammarExtensions(con, {Value("seven"), Value("explicit_eight")});
	RequireEight(con);
	// the settings surface the session list and the database default independently
	auto session_value = ActiveGrammarExtensionsSetting::GetSetting(*con.context);
	REQUIRE(ListValue::GetChildren(session_value).size() == 2);
	auto default_value = DefaultGrammarExtensionsSetting::GetSetting(*con.context);
	REQUIRE(ListValue::GetChildren(default_value).size() == 1);
	REQUIRE(ListValue::GetChildren(default_value)[0] == Value("seven"));
	// RESET returns the session to the database default
	REQUIRE_NO_FAIL(*con.Query("RESET active_grammar_extensions"));
	RequireSeven(con);
	session_value = ActiveGrammarExtensionsSetting::GetSetting(*con.context);
	REQUIRE(ListValue::GetChildren(session_value).empty());
	// a local NULL also returns to the database default
	SetActiveGrammarExtensions(con, {Value("explicit_eight")});
	RequireEight(con);
	ActiveGrammarExtensionsSetting::SetLocal(*con.context, Value(LogicalType::LIST(LogicalType::VARCHAR)));
	RequireSeven(con);
}

//! Grammar adding a rule another grammar can reference
class ProvidingGrammarExtension final : public GrammarExtension {
public:
	ProvidingGrammarExtension() : GrammarExtension("providing_grammar", "ProvidingGrammarExtension") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule("ProvidedTestRule <- 'PROVIDEDTESTTOKEN'"));
		return changes;
	}
};

//! Grammar that only compiles together with the providing grammar
class DependentGrammarExtension final : public GrammarExtension {
public:
	DependentGrammarExtension() : GrammarExtension("dependent_grammar", "DependentGrammarExtension") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule("DependentTestRule <- ProvidedTestRule"));
		return changes;
	}
};

TEST_CASE("The session selection does not compose with the database default", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<ProvidingGrammarExtension>());
	GrammarExtension::Register(*db.instance, make_shared_ptr<DependentGrammarExtension>());
	SetDefaultGrammarExtensions(db, {Value("providing_grammar")});
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	// the dependent grammar compiles only together with the provider: a session selection that
	// composed WITH the default would succeed here, replacement must fail
	REQUIRE_THROWS(SetActiveGrammarExtensions(con, {Value("dependent_grammar")}));
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	// listing both in the session selection composes
	SetActiveGrammarExtensions(con, {Value("providing_grammar"), Value("dependent_grammar")});
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	// clearing a nonempty database default with an empty list and with NULL deactivates it
	GrammarExtension::Register(*db.instance, make_shared_ptr<SevenGrammarExtension>("seven_b"));
	SetDefaultGrammarExtensions(db, {Value("seven_b")});
	REQUIRE_NO_FAIL(*con.Query("RESET active_grammar_extensions"));
	RequireSeven(con);
	SetDefaultGrammarExtensions(db, {});
	auto result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
	SetDefaultGrammarExtensions(db, {Value("seven_b")});
	RequireSeven(con);
	DefaultGrammarExtensionsSetting::SetGlobal(db.instance.get(), db.instance->config,
	                                           Value(LogicalType::LIST(LogicalType::VARCHAR)));
	result = con.Query("SELECT 1");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
}

TEST_CASE("Add and remove grammar extensions act on the effective selection", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<ProvidingGrammarExtension>());
	GrammarExtension::Register(*db.instance, make_shared_ptr<SevenGrammarExtension>("seven"));
	SetDefaultGrammarExtensions(db, {Value("providing_grammar")});

	// a no-op add on a default-driven session must not install a session selection
	Connection noop_con(db);
	REQUIRE_NO_FAIL(*noop_con.Query("CALL add_grammar_extension('providing_grammar')"));
	REQUIRE(ListValue::GetChildren(ActiveGrammarExtensionsSetting::GetSetting(*noop_con.context)).empty());

	// adding snapshots the default into the session selection, keeping its entries in order
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("CALL add_grammar_extension('seven')"));
	auto children = ListValue::GetChildren(ActiveGrammarExtensionsSetting::GetSetting(*con.context));
	REQUIRE(children.size() == 2);
	REQUIRE(children[0] == Value("providing_grammar"));
	REQUIRE(children[1] == Value("seven"));
	RequireSeven(con);

	// the snapshot decouples that session from later default changes, the no-op add did not
	SetDefaultGrammarExtensions(db, {});
	RequireSeven(con);
	// the inherited entry stays in the stored session selection after the default change
	children = ListValue::GetChildren(ActiveGrammarExtensionsSetting::GetSetting(*con.context));
	REQUIRE(children.size() == 2);
	REQUIRE(children[0] == Value("providing_grammar"));
	auto noop_active =
	    noop_con.Query("SELECT active FROM duckdb_grammar_extensions() WHERE name = 'providing_grammar'");
	REQUIRE_NO_FAIL(*noop_active);
	REQUIRE(noop_active->Collection().GetValue(0, 0) == Value::BOOLEAN(false));
	// restoring the default re-applies to the no-op session, so the no-op installed no opt-out
	SetDefaultGrammarExtensions(db, {Value("providing_grammar")});
	auto noop_follows =
	    noop_con.Query("SELECT active FROM duckdb_grammar_extensions() WHERE name = 'providing_grammar'");
	REQUIRE_NO_FAIL(*noop_follows);
	REQUIRE(noop_follows->Collection().GetValue(0, 0) == Value::BOOLEAN(true));
	SetDefaultGrammarExtensions(db, {});

	// removing a default-provided grammar opts the session out without touching the default
	SetDefaultGrammarExtensions(db, {Value("providing_grammar")});
	Connection removing(db);
	auto before = removing.Query("SELECT active FROM duckdb_grammar_extensions() WHERE name = 'providing_grammar'");
	REQUIRE_NO_FAIL(*before);
	REQUIRE(before->Collection().GetValue(0, 0) == Value::BOOLEAN(true));
	REQUIRE_NO_FAIL(*removing.Query("CALL remove_grammar_extension('providing_grammar')"));
	auto after = removing.Query("SELECT active FROM duckdb_grammar_extensions() WHERE name = 'providing_grammar'");
	REQUIRE_NO_FAIL(*after);
	REQUIRE(after->Collection().GetValue(0, 0) == Value::BOOLEAN(false));
	Connection still_default(db);
	auto fresh_active =
	    still_default.Query("SELECT active FROM duckdb_grammar_extensions() WHERE name = 'providing_grammar'");
	REQUIRE_NO_FAIL(*fresh_active);
	REQUIRE(fresh_active->Collection().GetValue(0, 0) == Value::BOOLEAN(true));

	// a no-op remove of an inactive name leaves the selection untouched: the session still
	// follows the default rather than holding an installed empty opt-out
	REQUIRE_NO_FAIL(*still_default.Query("CALL remove_grammar_extension('seven')"));
	REQUIRE(ListValue::GetChildren(ActiveGrammarExtensionsSetting::GetSetting(*still_default.context)).empty());
	auto still_follows =
	    still_default.Query("SELECT active FROM duckdb_grammar_extensions() WHERE name = 'providing_grammar'");
	REQUIRE_NO_FAIL(*still_follows);
	REQUIRE(still_follows->Collection().GetValue(0, 0) == Value::BOOLEAN(true));
}

TEST_CASE("The database default rejects values it cannot validate", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	// unknown names fail at SET and leave the default unchanged
	REQUIRE_FAIL(con.Query("SET GLOBAL default_grammar_extensions = ['no_such_grammar']"));
	auto default_value = DefaultGrammarExtensionsSetting::GetSetting(*con.context);
	REQUIRE(ListValue::GetChildren(default_value).empty());
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	// without a running database the named extensions cannot be validated, so the value is rejected:
	// a broken default would make every parse fail, including the SET that fixes it
	DBConfig config;
	REQUIRE_THROWS(config.SetOptionByName(Identifier("default_grammar_extensions"),
	                                      Value::LIST(LogicalType::VARCHAR, {Value("not_loaded")})));
	// a registered selection that does not compile: the eager composition fails the SET and the
	// previous default stays, so sessions never meet a default they cannot parse with
	GrammarExtension::Register(*db.instance, make_shared_ptr<ProvidingGrammarExtension>());
	GrammarExtension::Register(*db.instance, make_shared_ptr<DependentGrammarExtension>());
	REQUIRE_NO_FAIL(*con.Query("SET GLOBAL default_grammar_extensions = ['providing_grammar', 'dependent_grammar']"));
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	REQUIRE_FAIL(con.Query("SET GLOBAL default_grammar_extensions = ['dependent_grammar']"));
	default_value = DefaultGrammarExtensionsSetting::GetSetting(*con.context);
	REQUIRE(ListValue::GetChildren(default_value).size() == 2);
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	// RESET deactivates the default for sessions without an explicit selection
	REQUIRE_NO_FAIL(*con.Query("RESET GLOBAL default_grammar_extensions"));
	default_value = DefaultGrammarExtensionsSetting::GetSetting(*con.context);
	REQUIRE(ListValue::GetChildren(default_value).empty());
}

TEST_CASE("The least recently used grammar for active grammar extensions is evicted", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	std::atomic<idx_t> compilations(0);
	const idx_t extension_count = ParserCache::MAX_CACHED_EXTENSION_MATCHERS + 1;
	for (idx_t i = 0; i < extension_count; i++) {
		GrammarExtension::Register(
		    *db.instance, make_shared_ptr<CountingSevenGrammarExtension>("counted_" + to_string(i), compilations));
	}
	auto set_extension = [&](idx_t i) {
		Connection con(db);
		REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['counted_" + to_string(i) + "']"));
		RequireSeven(con);
		return CompiledGrammar::Get(*con.context);
	};
	auto first = set_extension(0);
	for (idx_t i = 1; i < ParserCache::MAX_CACHED_EXTENSION_MATCHERS; i++) {
		set_extension(i);
	}
	REQUIRE(compilations == ParserCache::MAX_CACHED_EXTENSION_MATCHERS);
	// using the first grammar again makes it the most recently used one, so adding another evicts the second
	REQUIRE(set_extension(0) == first);
	set_extension(ParserCache::MAX_CACHED_EXTENSION_MATCHERS);
	REQUIRE(compilations == ParserCache::MAX_CACHED_EXTENSION_MATCHERS + 1);
	REQUIRE(set_extension(0) == first);
	REQUIRE(compilations == ParserCache::MAX_CACHED_EXTENSION_MATCHERS + 1);
	set_extension(1);
	REQUIRE(compilations == ParserCache::MAX_CACHED_EXTENSION_MATCHERS + 2);
}

static std::atomic<idx_t> keyword_statement_transforms(0);

class KeywordStatementTransformProcess final : public TransformProcess {
public:
	explicit KeywordStatementTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		keyword_statement_transforms++;
		auto select_node = make_uniq<SelectNode>();
		select_node->select_list.push_back(ConstantExpression::Integer(7));
		select_node->from_table = make_uniq<EmptyTableRef>();
		auto statement = make_uniq<SelectStatement>();
		statement->node = std::move(select_node);
		return TransformStep::Complete(transformer.MakeResult<unique_ptr<SQLStatement>>(std::move(statement)));
	}

private:
	PEGTransformer &transformer;
};

static arena_ptr<TransformProcess> StartKeywordStatementTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<KeywordStatementTransformProcess>(transformer);
}

//! Adds a statement that is the rule `definition`, and counts how often a grammar is compiled with it
class KeywordStatementExtension final : public GrammarExtension {
public:
	KeywordStatementExtension(const string &name, string rule_p, string definition_p,
	                          std::atomic<idx_t> &compilations_p)
	    : GrammarExtension(name, "KeywordStatementExtension"), rule(std::move(rule_p)),
	      definition(std::move(definition_p)), compilations(compilations_p) {
	}

	vector<GrammarChange> GetChanges() const override {
		compilations++;
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule(rule + " <- " + definition, StartKeywordStatementTransform));
		changes.push_back(GrammarChange::PrependChoice("Statement", rule));
		return changes;
	}

private:
	string rule;
	string definition;
	std::atomic<idx_t> &compilations;
};

//! The message of the syntax error of the statement, and the grammar extensions it names in its extra info
static string InactiveGrammarExtensionError(Connection &con, const string &sql, vector<string> &extensions) {
	auto result = con.Query(sql);
	REQUIRE(result->HasError());
	REQUIRE(result->GetErrorObject().Type() == ExceptionType::PARSER);
	auto info = result->GetErrorObject().ExtraInfo();
	extensions.clear();
	if (info.count(SyntaxErrorInfo::INACTIVE_GRAMMAR_EXTENSIONS)) {
		extensions = ParseSuggestedStatements(info[SyntaxErrorInfo::INACTIVE_GRAMMAR_EXTENSIONS]);
	}
	return result->GetErrorObject().RawMessage();
}

TEST_CASE("A syntax error names the grammar extensions that are not active and accept the statement",
          "[api][grammar_extension]") {
	DuckDB db(nullptr);
	std::atomic<idx_t> compilations(0);
	std::atomic<idx_t> dependent_compilations(0);
	auto add_statement = [&](const string &name, const string &rule, const string &definition) {
		GrammarExtension::Register(*db.instance,
		                           make_shared_ptr<KeywordStatementExtension>(name, rule, definition, compilations));
	};
	add_statement("frobnicate_b", "FrobnicateB", "'FROBNICATE'");
	add_statement("frobnicate_a", "FrobnicateA", "'FROBNICATE'");
	add_statement("defenestrate", "Defenestrate", "'DEFENESTRATE' '|||'");
	// only compiles together with the providing grammar
	GrammarExtension::Register(*db.instance, make_shared_ptr<ProvidingGrammarExtension>());
	GrammarExtension::Register(*db.instance,
	                           make_shared_ptr<KeywordStatementExtension>("dependent_statement", "DependentStatement",
	                                                                      "ProvidedTestRule", dependent_compilations));
	DialectExtension::Register(DBConfig::GetConfig(*db.instance), make_shared_ptr<DialectExtension>("plain_dialect"));
	Connection con(db);
	keyword_statement_transforms = 0;

	auto syntax_error = [&](const string &sql, vector<string> &extensions) {
		return InactiveGrammarExtensionError(con, sql, extensions);
	};
	vector<string> extensions;

	// the grammar of the connection knows what it was composed with
	REQUIRE(CompiledGrammar::Get(*con.context)->SupportsGrammarExtensions());
	REQUIRE(CompiledGrammar::Get(*con.context)->GrammarExtensionNames().empty());

	// an extension has operators of its own: the statement is tokenized with its grammar
	auto message = syntax_error("DEFENESTRATE |||", extensions);
	REQUIRE(extensions == vector<string> {"defenestrate"});
	REQUIRE(StringUtil::Contains(message, "The grammar extension \"defenestrate\" accepts this statement as it is "
	                                      "written, but it is not active. To activate it, run CALL "
	                                      "add_grammar_extension('defenestrate') in this connection"));

	// every extension that accepts the statement is named, in the order of the names
	message = syntax_error("SELECT 1; FROBNICATE; SELECT 2", extensions);
	REQUIRE(extensions == vector<string> {"frobnicate_a", "frobnicate_b"});
	REQUIRE(StringUtil::Contains(message, "The grammar extensions \"frobnicate_a\" and \"frobnicate_b\" accept this "
	                                      "statement as it is written, but they are not active. To activate one, run "
	                                      "CALL add_grammar_extension with its name in this connection"));

	// a statement that no extension accepts as it is written gets the hint it gets without them
	message = syntax_error("FROBNICATE 1", extensions);
	REQUIRE(extensions.empty());
	REQUIRE(!StringUtil::Contains(message, "grammar extension"));
	message = syntax_error("SELEC 1", extensions);
	REQUIRE(extensions.empty());
	REQUIRE(StringUtil::Contains(message, "Did you mean \"SELECT\"?"));

	// an extension that does not compose with the grammar of the connection is passed over
	message = syntax_error("PROVIDEDTESTTOKEN", extensions);
	REQUIRE(extensions.empty());
	REQUIRE(!StringUtil::Contains(message, "grammar extension"));

	// the grammars are compiled once, and the statements were only matched: no transform of an extension ran
	REQUIRE(compilations == 3);
	REQUIRE(keyword_statement_transforms == 0);
	// a composition that fails is not tried again either
	REQUIRE(dependent_compilations == 1);

	// what the hint says to run uses the grammar that was compiled for it
	REQUIRE_NO_FAIL(*con.Query("CALL add_grammar_extension('defenestrate')"));
	REQUIRE(compilations == 3);
	REQUIRE(CompiledGrammar::Get(*con.context)->GrammarExtensionNames() == vector<string> {"defenestrate"});
	auto result = con.Query("DEFENESTRATE |||");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(7));
	REQUIRE(keyword_statement_transforms == 1);

	// an extension is tried on top of the ones that are active
	REQUIRE_NO_FAIL(*con.Query("CALL add_grammar_extension('providing_grammar')"));
	message = syntax_error("PROVIDEDTESTTOKEN", extensions);
	REQUIRE(extensions == vector<string> {"dependent_statement"});
	REQUIRE_NO_FAIL(*con.Query("CALL add_grammar_extension('dependent_statement')"));
	REQUIRE_NO_FAIL(*con.Query("PROVIDEDTESTTOKEN"));

	// grammar extensions do not apply to the grammar of a dialect
	REQUIRE_NO_FAIL(*con.Query("SET current_dialect = 'plain_dialect'"));
	REQUIRE(!CompiledGrammar::Get(*con.context)->SupportsGrammarExtensions());
	message = syntax_error("FROBNICATE", extensions);
	REQUIRE(extensions.empty());
	REQUIRE(!StringUtil::Contains(message, "grammar extension"));
}

TEST_CASE("A grammar extension that is not active is named behind the hint of the statement and leaves it as it is",
          "[api][grammar_extension]") {
	DuckDB plain_db(nullptr);
	Connection plain_con(plain_db);
	// an extension that accepts much: any name is a statement of it
	DuckDB db(nullptr);
	std::atomic<idx_t> compilations(0);
	GrammarExtension::Register(*db.instance, make_shared_ptr<KeywordStatementExtension>("any_name", "AnyNameStatement",
	                                                                                    "ColId", compilations));
	Connection con(db);

	// a misspelled statement that the extension happens to accept keeps its repair
	auto result = con.Query("VACUM");
	REQUIRE(result->HasError());
	auto info = result->GetErrorObject().ExtraInfo();
	REQUIRE(StringUtil::StartsWith(result->GetErrorObject().RawMessage(),
	                               "syntax error at or near \"VACUM\"\nDid you mean \"VACUUM\"?\nThe grammar extension "
	                               "\"any_name\" accepts this statement as it is written, but it is not active"));
	REQUIRE(ParseSuggestedStatements(info[SyntaxErrorInfo::SUGGESTED_STATEMENTS]) == vector<string> {"VACUUM"});
	REQUIRE(ParseSuggestedStatements(info[SyntaxErrorInfo::INACTIVE_GRAMMAR_EXTENSIONS]) ==
	        vector<string> {"any_name"});

	// the error is the one the statement gets without the extension, with the extension named behind it
	const string extension_line =
	    "\nThe grammar extension \"any_name\" accepts this statement as it is written, but it is not active. To "
	    "activate it, run CALL add_grammar_extension('any_name') in this connection, or add it to the database-wide "
	    "setting default_grammar_extensions";
	idx_t named_count = 0;
	for (auto &sql : {"VACUM", "CHECKPONT", "SELECT 1; COMIT; SELECT 2", "frobnicate", "frobnicate 1", "SELEC 1"}) {
		CAPTURE(sql);
		auto plain_result = plain_con.Query(sql);
		result = con.Query(sql);
		REQUIRE(plain_result->HasError());
		REQUIRE(result->HasError());
		auto plain_message = plain_result->GetErrorObject().RawMessage();
		auto message = result->GetErrorObject().RawMessage();
		auto plain_info = plain_result->GetErrorObject().ExtraInfo();
		info = result->GetErrorObject().ExtraInfo();
		REQUIRE(plain_info.count(SyntaxErrorInfo::INACTIVE_GRAMMAR_EXTENSIONS) == 0);
		const bool named = info.erase(SyntaxErrorInfo::INACTIVE_GRAMMAR_EXTENSIONS) > 0;
		REQUIRE(named == StringUtil::Contains(message, extension_line));
		REQUIRE(StringUtil::Replace(message, extension_line, "") == plain_message);
		REQUIRE(info == plain_info);
		named_count += named ? 1 : 0;
	}
	REQUIRE(named_count == 4);
}

TEST_CASE("A grammar extension that is not active is given the failing statement with its terminator and nothing "
          "behind it",
          "[api][grammar_extension]") {
	DuckDB db(nullptr);
	std::atomic<idx_t> compilations(0);
	GrammarExtension::Register(*db.instance,
	                           make_shared_ptr<KeywordStatementExtension>("test_terminated", "TestTerminated",
	                                                                      "'TESTTERMINATED' ';'", compilations));
	GrammarExtension::Register(
	    *db.instance, make_shared_ptr<KeywordStatementExtension>(
	                      "test_block", "TestBlock", "'TESTBLOCKSTART' (Statement ';')* 'TESTBLOCKEND'", compilations));
	GrammarExtension::Register(*db.instance, make_shared_ptr<KeywordStatementExtension>("test_values", "TestValues",
	                                                                                    "'TESTVALUES' List(Expression)",
	                                                                                    compilations));
	Connection con(db);
	vector<string> extensions;

	// what follows the statement in the query text changes nothing
	InactiveGrammarExtensionError(con, "TESTVALUES 1, 2", extensions);
	REQUIRE(extensions == vector<string> {"test_values"});
	InactiveGrammarExtensionError(con, "TESTVALUES 1, 2; SELECT 3; TESTBLOCKEND", extensions);
	REQUIRE(extensions == vector<string> {"test_values"});
	InactiveGrammarExtensionError(con, "TESTBLOCKSTART TESTBLOCKEND; SELECT 3", extensions);
	REQUIRE(extensions == vector<string> {"test_block"});
	// a statement of an extension that contains semicolons is therefore not recognized
	InactiveGrammarExtensionError(con, "TESTBLOCKSTART SELECT 1; SELECT 2; TESTBLOCKEND; SELECT 3", extensions);
	REQUIRE(extensions.empty());

	// a huge statement gets the error without a hint
	string values = "TESTVALUES 1";
	for (idx_t i = 0; i < 3000; i++) {
		values += ", 1";
	}
	auto message = InactiveGrammarExtensionError(con, values, extensions);
	REQUIRE(extensions.empty());
	REQUIRE(!StringUtil::Contains(message, "grammar extension"));

	// the statement is given with its terminator, which the rule of an extension may take: the extension is named
	// for the text that parses once it is active
	InactiveGrammarExtensionError(con, "TESTTERMINATED;", extensions);
	REQUIRE(extensions == vector<string> {"test_terminated"});
	InactiveGrammarExtensionError(con, "TESTTERMINATED;; SELECT 1", extensions);
	REQUIRE(extensions == vector<string> {"test_terminated"});
	InactiveGrammarExtensionError(con, "TESTTERMINATED", extensions);
	REQUIRE(extensions.empty());
	// in front of another statement the terminator ends the statement: the rule does not parse there, with the
	// extension active or not, so the statement is given without it
	InactiveGrammarExtensionError(con, "TESTTERMINATED; SELECT 1", extensions);
	REQUIRE(extensions.empty());
	REQUIRE_NO_FAIL(con.Query("CALL add_grammar_extension('test_terminated')"));
	REQUIRE_NO_FAIL(con.Query("TESTTERMINATED;"));
	REQUIRE_NO_FAIL(con.Query("TESTTERMINATED;; SELECT 1"));
	REQUIRE_FAIL(con.Query("TESTTERMINATED"));
	// the extensions that are still not active are not named for what the active one takes
	InactiveGrammarExtensionError(con, "TESTTERMINATED; SELECT 1", extensions);
	REQUIRE(extensions.empty());
}

TEST_CASE("The grammars a syntax error tries are kept up to a limit and evict no grammar that is in use",
          "[api][grammar_extension]") {
	// more grammar extensions than grammars are kept of the ones a syntax error tries
	const idx_t limit = ParserCache::MAX_CACHED_CANDIDATE_MATCHERS;
	const idx_t extension_count = limit + 4;
	DuckDB db(nullptr);
	auto &parser_cache = db.instance->GetParserCache();
	std::atomic<idx_t> compilations(0);
	auto number = [](idx_t i) {
		return (i < 10 ? "0" : "") + to_string(i);
	};
	for (idx_t i = 0; i < extension_count; i++) {
		GrammarExtension::Register(*db.instance, make_shared_ptr<KeywordStatementExtension>(
		                                             "test_keyword_" + number(i), "TestKeyword" + number(i),
		                                             "'TESTKEYWORD" + number(i) + "'", compilations));
	}
	// How often a grammar extension was compiled into a grammar: once for each extension of a grammar that is composed
	vector<string> extensions;
	auto compiled_by = [&](Connection &connection, const string &sql) {
		const idx_t before = compilations;
		REQUIRE_NO_FAIL(connection.Query(sql));
		return compilations.load() - before;
	};
	auto compiled_by_error = [&](Connection &connection, const string &sql) {
		const idx_t before = compilations;
		InactiveGrammarExtensionError(connection, sql, extensions);
		return compilations.load() - before;
	};

	// a connection that uses a grammar of its own
	Connection other(db);
	REQUIRE(compiled_by(other, "SET active_grammar_extensions = ['test_keyword_03']") == 1);

	// Every extension is tried, also the ones whose grammar is not kept: the first and the last one by name. The
	// first syntax error composes each grammar once, except the one the other connection uses, which is shared.
	Connection con(db);
	const auto last_number = number(extension_count - 1);
	REQUIRE(compiled_by_error(con, "TESTKEYWORD00") == extension_count - 1);
	REQUIRE(extensions == vector<string> {"test_keyword_00"});
	REQUIRE(parser_cache.CandidateMatcherCount() == limit);
	// the grammars that are kept are not composed again, the ones over the limit are
	const idx_t over_limit = extension_count - 1 - limit;
	REQUIRE(compiled_by_error(con, "TESTKEYWORD" + last_number) == over_limit);
	REQUIRE(extensions == vector<string> {"test_keyword_" + last_number});
	REQUIRE(compiled_by_error(con, "SELEC 1") == over_limit);
	REQUIRE(extensions.empty());
	REQUIRE(parser_cache.CandidateMatcherCount() == limit);

	// activating an extension takes over the grammar that is kept for it
	Connection second(db);
	REQUIRE(compiled_by(second, "CALL add_grammar_extension('test_keyword_00')") == 0);
	REQUIRE(compiled_by(second, "TESTKEYWORD00") == 0);
	REQUIRE(parser_cache.CandidateMatcherCount() == limit - 1);

	// The limit is on the grammars of all selections together. Under another selection each grammar has two
	// extensions, and the grammars that are kept take the places of the ones of the first selection.
	REQUIRE(compiled_by_error(second, "SELEC 1") == 2 * (extension_count - 1));
	REQUIRE(parser_cache.CandidateMatcherCount() == limit);
	REQUIRE(compiled_by_error(second, "SELEC 1") == 2 * (extension_count - 1 - limit));
	REQUIRE(parser_cache.CandidateMatcherCount() == limit);
	Connection third(db);
	REQUIRE_NO_FAIL(third.Query("SET active_grammar_extensions = ['test_keyword_01', 'test_keyword_02']"));
	vector<reference<Connection>> connections {con, third, second, con};
	for (auto &connection : connections) {
		InactiveGrammarExtensionError(connection.get(), "TESTKEYWORD" + last_number, extensions);
		REQUIRE(extensions == vector<string> {"test_keyword_" + last_number});
		REQUIRE(parser_cache.CandidateMatcherCount() == limit);
	}

	// no syntax error evicted a grammar that a connection uses
	Connection fourth(db);
	REQUIRE(compiled_by(fourth, "SET active_grammar_extensions = ['test_keyword_03']") == 0);
	REQUIRE(compiled_by(fourth, "TESTKEYWORD03") == 0);
	REQUIRE(compiled_by(fourth, "SET active_grammar_extensions = ['test_keyword_01', 'test_keyword_02']") == 0);
	REQUIRE(compiled_by(fourth, "TESTKEYWORD02") == 0);
}

//! The line of a syntax error that names grammar extensions
static string GrammarExtensionLine(const string &message) {
	for (auto &line : StringUtil::Split(message, '\n')) {
		if (StringUtil::StartsWith(line, "The grammar extension")) {
			return line;
		}
	}
	return string();
}

TEST_CASE("A syntax error names the ways a grammar extension can be activated in the connection",
          "[api][grammar_extension]") {
	const string accepts =
	    "The grammar extension \"frobnicate\" accepts this statement as it is written, but it is not active";
	const string call = "run CALL add_grammar_extension('frobnicate') in this connection";
	const string database_default = "add it to the database-wide setting default_grammar_extensions";
	const string locked =
	    ", and the configuration is locked: a grammar extension has to be activated before the configuration is locked";
	std::atomic<idx_t> compilations(0);
	auto add_extensions = [&](DuckDB &db) {
		GrammarExtension::Register(*db.instance, make_shared_ptr<KeywordStatementExtension>(
		                                             "frobnicate", "Frobnicate", "'FROBNICATE'", compilations));
		GrammarExtension::Register(*db.instance, make_shared_ptr<KeywordStatementExtension>(
		                                             "defenestrate", "Defenestrate", "'DEFENESTRATE'", compilations));
	};
	vector<string> extensions;
	auto extension_line = [&](Connection &con) {
		return GrammarExtensionLine(InactiveGrammarExtensionError(con, "FROBNICATE", extensions));
	};

	SECTION("The database default is for a connection that follows it") {
		DuckDB db(nullptr);
		add_extensions(db);
		Connection con(db);
		REQUIRE(extension_line(con) == accepts + ". To activate it, " + call + ", or " + database_default);
		// a connection with a selection of its own does not follow the default, whatever that holds
		REQUIRE_NO_FAIL(con.Query("CALL add_grammar_extension('defenestrate')"));
		REQUIRE(extension_line(con) == accepts + ". To activate it, " + call);
		REQUIRE_NO_FAIL(con.Query("SET GLOBAL default_grammar_extensions = ['frobnicate']"));
		REQUIRE(extension_line(con) == accepts + ". To activate it, " + call);
		REQUIRE_NO_FAIL(con.Query("SET active_grammar_extensions = []"));
		REQUIRE(extension_line(con) == accepts + ". To activate it, " + call);
		// what the line says to run makes the statement parse
		REQUIRE_NO_FAIL(con.Query("CALL add_grammar_extension('frobnicate')"));
		REQUIRE_NO_FAIL(con.Query("FROBNICATE"));
	}
	SECTION("The name is written as a string literal") {
		DuckDB db(nullptr);
		GrammarExtension::Register(*db.instance, make_shared_ptr<KeywordStatementExtension>(
		                                             "frob'nicate", "Frobnicate", "'FROBNICATE'", compilations));
		Connection con(db);
		auto line = extension_line(con);
		REQUIRE(extensions == vector<string> {"frob'nicate"});
		REQUIRE(StringUtil::Contains(line, "run CALL add_grammar_extension('frob''nicate') in this connection"));
		REQUIRE_NO_FAIL(con.Query("CALL add_grammar_extension('frob''nicate')"));
		REQUIRE_NO_FAIL(con.Query("FROBNICATE"));
	}
	SECTION("A locked configuration") {
		DuckDB db(nullptr);
		add_extensions(db);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET lock_configuration = true"));
		REQUIRE(extension_line(con) == accepts + locked);
		REQUIRE_FAIL(con.Query("CALL add_grammar_extension('frobnicate')"));
	}
	SECTION("A locked configuration that leaves active_grammar_extensions free") {
		DuckDB db(nullptr);
		add_extensions(db);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET allowed_configs = ['active_grammar_extensions']"));
		REQUIRE_NO_FAIL(con.Query("SET lock_configuration = true"));
		REQUIRE(extension_line(con) == accepts + ". To activate it, " + call);
		REQUIRE_NO_FAIL(con.Query("CALL add_grammar_extension('frobnicate')"));
		REQUIRE_NO_FAIL(con.Query("FROBNICATE"));
	}
	SECTION("A locked configuration that leaves default_grammar_extensions free") {
		DuckDB db(nullptr);
		add_extensions(db);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET allowed_configs = ['default_grammar_extensions']"));
		REQUIRE_NO_FAIL(con.Query("SET lock_configuration = true"));
		REQUIRE(extension_line(con) == accepts + ". To activate it, " + database_default);
		REQUIRE_FAIL(con.Query("CALL add_grammar_extension('frobnicate')"));
		REQUIRE_NO_FAIL(con.Query("SET GLOBAL default_grammar_extensions = ['frobnicate']"));
		REQUIRE_NO_FAIL(con.Query("FROBNICATE"));
	}
}

//! A matcher that throws: what a grammar extension brings can fail in ways that are not about the statement
class ThrowingTestMatcher final : public Matcher {
public:
	arena_ptr<MatchProcess> StartMatch(MatchState &) const override {
		throw IOException("the matcher of a grammar extension threw");
	}

	SuggestionType AddSuggestionInternal(MatchState &) const override {
		return SuggestionType::MANDATORY;
	}

	string ToString() const override {
		return "ThrowingTestMatcher";
	}
};

//! Every statement starts with the matcher that throws
class ThrowingStatementExtension final : public GrammarExtension {
public:
	ThrowingStatementExtension() : GrammarExtension("throwing_statement", "ThrowingStatementExtension") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(
		    GrammarChange::AddRule("ThrowingTestStatement <- 'THROWINGTEST'", StartKeywordStatementTransform));
		changes.push_back(GrammarChange::PrependChoice("Statement", "ThrowingTestStatement"));
		changes.push_back(GrammarChange::AddTerminalRuleOverride(
		    "ThrowingTestStatement", [](const PEGKeywordHelper &) { return make_uniq<ThrowingTestMatcher>(); }));
		return changes;
	}
};

TEST_CASE("A grammar extension that is not active and throws leaves the syntax error as it is",
          "[api][grammar_extension]") {
	DuckDB plain_db(nullptr);
	Connection plain_con(plain_db);
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<ThrowingStatementExtension>());
	Connection con(db);

	for (auto &sql : {"SELEC 1", "THROWINGTEST", "SELECT 1; VACUM"}) {
		CAPTURE(sql);
		auto plain_result = plain_con.Query(sql);
		auto result = con.Query(sql);
		REQUIRE(plain_result->HasError());
		REQUIRE(result->HasError());
		REQUIRE(result->GetErrorObject().Type() == ExceptionType::PARSER);
		REQUIRE(result->GetErrorObject().RawMessage() == plain_result->GetErrorObject().RawMessage());
		REQUIRE(result->GetErrorObject().ExtraInfo() == plain_result->GetErrorObject().ExtraInfo());
	}
	// with the extension active the error is the one of its matcher
	REQUIRE_NO_FAIL(con.Query("CALL add_grammar_extension('throwing_statement')"));
	auto result = con.Query("SELECT 1");
	REQUIRE(result->HasError());
	REQUIRE(result->GetErrorObject().Type() == ExceptionType::IO);
}

//! A matcher that needs the text of the statement, which the parser gives a matcher (TokenIterator::Source). Only
//! what it is given is tested: the rule has no transform that fits the matcher.
class SourceTestMatcher final : public Matcher {
public:
	SourceTestMatcher() : child("SOURCETEST", KeywordInfo()) {
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		if (!state.token_iterator.Source()) {
			throw IOException("the matcher of a grammar extension is given no statement text");
		}
		return state.Make<GrammarExtensionTestMatchProcess>(child, state);
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return child.AddSuggestion(state);
	}

	string ToString() const override {
		return "SourceTestMatcher";
	}

private:
	KeywordMatcher child;
};

class SourceStatementExtension final : public GrammarExtension {
public:
	SourceStatementExtension() : GrammarExtension("source_statement", "SourceStatementExtension") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(
		    GrammarChange::AddRule("SourceTestStatement <- 'SOURCETEST'", StartKeywordStatementTransform));
		changes.push_back(GrammarChange::PrependChoice("Statement", "SourceTestStatement"));
		changes.push_back(GrammarChange::AddTerminalRuleOverride(
		    "SourceTestStatement", [](const PEGKeywordHelper &) { return make_uniq<SourceTestMatcher>(); }));
		return changes;
	}
};

TEST_CASE("A grammar extension that is not active is matched the way the parser matches a statement",
          "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<SourceStatementExtension>());
	Connection con(db);
	vector<string> extensions;
	// its matchers are given the text of the statement
	InactiveGrammarExtensionError(con, "SOURCETEST", extensions);
	REQUIRE(extensions == vector<string> {"source_statement"});
	InactiveGrammarExtensionError(con, "SELEC 1", extensions);
	REQUIRE(extensions.empty());
}

struct MatchProcessLifetimeState {
	idx_t active = 0;
	idx_t started = 0;
	idx_t depth = 0;
	bool throw_at_leaf = false;
	bool throw_in_constructor = false;
	bool storage_valid = true;
	bool create_result = false;
	bool fail_at_leaf = false;
	bool state_valid = true;
	idx_t root_children = 1;
	idx_t peak_arena_bytes = 0;
	vector<idx_t> destroyed;
};

class NestedTestMatchProcess : public MatchProcess {
public:
	NestedTestMatchProcess(const Matcher &matcher_p, MatchState &state, MatchProcessLifetimeState &lifetime_p)
	    : matcher(matcher_p), input_state(state), child_state(state), lifetime(lifetime_p), depth(++lifetime.active) {
		lifetime.started++;
	}

	~NestedTestMatchProcess() override {
		lifetime.state_valid &= &input_state.context == &child_state.context;
		lifetime.destroyed.push_back(depth);
		lifetime.active--;
	}

	MatchStep Resume(optional<MatcherResult> child_result) override {
		if (child_result) {
			if (depth == 1 && ++completed_children < lifetime.root_children) {
				return MatchStep::Child({matcher, child_state});
			}
			return MatchStep::Complete(*child_result);
		}
		if (depth < lifetime.depth) {
			return MatchStep::Child({matcher, child_state});
		}
		if (lifetime.throw_at_leaf) {
			throw InvalidInputException("Nested matcher test failure");
		}
		if (lifetime.fail_at_leaf) {
			return MatchStep::Complete(MatcherResult::Failure());
		}
		if (lifetime.create_result) {
			arena_vector<reference<ParseResult>> no_children(child_state.context.process_allocator);
			return MatchStep::Complete(child_state.AllocateParseResult<ListParseResult>(
			    child_state.context.allocator.MakeChildren(no_children), &matcher, optional_idx()));
		}
		return MatchStep::Complete(MatcherResult::Success());
	}

private:
	const Matcher &matcher;
	MatchState &input_state;
	MatchState child_state;
	MatchProcessLifetimeState &lifetime;
	idx_t depth;
	idx_t completed_children = 0;
};

class NestedTestMatcher final : public Matcher {
public:
	explicit NestedTestMatcher(MatchProcessLifetimeState &lifetime_p)
	    : Matcher(MatcherType::LIST), lifetime(lifetime_p) {
		SetName("nested result");
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		return state.Make<NestedTestMatchProcess>(*this, state, lifetime);
	}

	SuggestionType AddSuggestionInternal(MatchState &) const override {
		return SuggestionType::MANDATORY;
	}

	string ToString() const override {
		return "NestedTestMatcher";
	}

private:
	MatchProcessLifetimeState &lifetime;
};

TEST_CASE("Matcher stack vector growth preserves custom process lifetimes", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	MatchState state(iterator, context);
	MatchProcessLifetimeState lifetime;
	lifetime.destroyed.reserve(2049);
	NestedTestMatcher matcher(lifetime);

	SECTION("Completed frames are reused across vector growth boundaries") {
		MatchStack stack;
		lifetime.create_result = true;
		for (idx_t depth : {idx_t(1), idx_t(64), idx_t(65), idx_t(128), idx_t(129), idx_t(256), idx_t(257), idx_t(1025),
		                    idx_t(33), idx_t(130)}) {
			process_allocator.Reset();
			lifetime.depth = depth;
			lifetime.started = 0;
			lifetime.destroyed.clear();
			auto result = stack.Execute({matcher, state});
			REQUIRE(result.IsSuccess());
			REQUIRE(result.HasParseResult());
			REQUIRE(result.GetParseResult()->Name() == "nested result");
			REQUIRE(lifetime.active == 0);
			REQUIRE(lifetime.state_valid);
			REQUIRE(lifetime.started == depth);
			REQUIRE(lifetime.destroyed.size() == depth);
			for (idx_t i = 0; i < depth; i++) {
				REQUIRE(lifetime.destroyed[i] == depth - i);
			}
		}
	}

	SECTION("Exceptions destroy child processes before their parents") {
		lifetime.depth = 1025;
		lifetime.throw_at_leaf = true;
		{
			MatchStack stack;
			REQUIRE_THROWS_WITH(stack.Execute({matcher, state}), Catch::Contains("Nested matcher test failure"));
		}
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.state_valid);
		REQUIRE(lifetime.started == lifetime.depth);
		REQUIRE(lifetime.destroyed.size() == lifetime.depth);
		for (idx_t i = 0; i < lifetime.depth; i++) {
			REQUIRE(lifetime.destroyed[i] == lifetime.depth - i);
		}
	}

	SECTION("A waiting parent resumes after multiple deep children") {
		lifetime.depth = 1025;
		lifetime.root_children = 2;
		MatchStack stack;
		REQUIRE(stack.Execute({matcher, state}).IsSuccess());
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.state_valid);
		REQUIRE(lifetime.started == 1 + 2 * (lifetime.depth - 1));
		REQUIRE(lifetime.destroyed.size() == lifetime.started);
		for (idx_t sibling = 0; sibling < 2; sibling++) {
			for (idx_t i = 0; i < lifetime.depth - 1; i++) {
				REQUIRE(lifetime.destroyed[sibling * (lifetime.depth - 1) + i] == lifetime.depth - i);
			}
		}
		REQUIRE(lifetime.destroyed.back() == 1);
	}

	SECTION("Failed matches leave the vector ready for another execution") {
		lifetime.depth = 1025;
		lifetime.fail_at_leaf = true;
		MatchStack stack;
		REQUIRE_FALSE(stack.Execute({matcher, state}).IsSuccess());
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.state_valid);
		REQUIRE(lifetime.started == lifetime.depth);
		REQUIRE(lifetime.destroyed.size() == lifetime.depth);
		lifetime.fail_at_leaf = false;
		lifetime.started = 0;
		lifetime.destroyed.clear();
		REQUIRE(stack.Execute({matcher, state}).IsSuccess());
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.state_valid);
		REQUIRE(lifetime.started == lifetime.depth);
	}
}

class DerivedListTestMatcher final : public ListMatcher {
public:
	explicit DerivedListTestMatcher(MatchProcessLifetimeState &lifetime_p) : lifetime(lifetime_p) {
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		return state.Make<NestedTestMatchProcess>(*this, state, lifetime);
	}

private:
	MatchProcessLifetimeState &lifetime;
};

template <idx_t SIZE>
class ArenaNestedTestMatchProcess final : public NestedTestMatchProcess {
public:
	ArenaNestedTestMatchProcess(const Matcher &matcher, MatchState &state, MatchProcessLifetimeState &lifetime_p)
	    : NestedTestMatchProcess(matcher, state, lifetime_p), lifetime(lifetime_p) {
		lifetime.storage_valid &= reinterpret_cast<uintptr_t>(this) % alignof(ArenaNestedTestMatchProcess) == 0;
		lifetime.peak_arena_bytes = MaxValue(lifetime.peak_arena_bytes, state.context.process_allocator.SizeInBytes());
		if (lifetime.throw_in_constructor && lifetime.active == lifetime.depth) {
			throw InvalidInputException("Nested process constructor failure");
		}
		payload.fill(0xa5);
	}

	~ArenaNestedTestMatchProcess() override {
		for (auto byte : payload) {
			lifetime.storage_valid &= byte == 0xa5;
		}
	}

private:
	MatchProcessLifetimeState &lifetime;
	array<uint8_t, SIZE> payload;
};

class ArenaNestedTestMatcher final : public ListMatcher {
public:
	explicit ArenaNestedTestMatcher(MatchProcessLifetimeState &lifetime_p) : lifetime(lifetime_p) {
		SetName("nested result");
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		if (lifetime.active % 2) {
			return state.Make<ArenaNestedTestMatchProcess<9000>>(*this, state, lifetime);
		}
		return state.Make<ArenaNestedTestMatchProcess<32>>(*this, state, lifetime);
	}

private:
	MatchProcessLifetimeState &lifetime;
};

TEST_CASE("MatchState allocates processes through its shared context", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_results;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	idx_t max_token_index = 0;
	MatchContext context(suggestions, parse_results, process_allocator, max_token_index);
	MatchState state(iterator, context);
	MatchState child_state(state);
	MatchProcessLifetimeState lifetime;
	lifetime.depth = 3;
	ArenaNestedTestMatcher matcher(lifetime);
	auto parent = state.Make<ArenaNestedTestMatchProcess<9000>>(matcher, state, lifetime);
	auto parent_bytes = process_allocator.SizeInBytes();
	REQUIRE(parent_bytes >= sizeof(ArenaNestedTestMatchProcess<9000>));
	REQUIRE(&child_state.context.process_allocator == &process_allocator);
	REQUIRE(matcher.MatchParseResult(child_state).IsSuccess());
	// the children were allocated from the shared arena while they were alive
	REQUIRE(lifetime.peak_arena_bytes >= parent_bytes + sizeof(ArenaNestedTestMatchProcess<9000>));
	// and released again when their frames were popped
	REQUIRE(process_allocator.SizeInBytes() == parent_bytes);
	REQUIRE(lifetime.active == 1);
	parent.reset();
	REQUIRE(lifetime.active == 0);
	REQUIRE(lifetime.storage_valid);
	REQUIRE(lifetime.state_valid);
	REQUIRE(lifetime.destroyed == vector<idx_t> {3, 2, 1});
}

TEST_CASE("Matcher driver preserves overrides on derived built-in matchers", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	MatchState state(iterator, context);
	MatchProcessLifetimeState lifetime;
	lifetime.depth = 130;
	DerivedListTestMatcher matcher(lifetime);
	REQUIRE(matcher.MatchParseResult(state).IsSuccess());
	REQUIRE(lifetime.started == lifetime.depth);
	REQUIRE(lifetime.active == 0);
	REQUIRE(lifetime.destroyed.size() == lifetime.depth);
}

class DerivedChoiceTestMatcher final : public ChoiceMatcher {
public:
	DerivedChoiceTestMatcher() : child("ANSWER", KeywordInfo()) {
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		return state.Make<GrammarExtensionTestMatchProcess>(child, state);
	}

private:
	KeywordMatcher child;
};

TEST_CASE("FIRST sets do not assume built-in semantics for derived matchers", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	DerivedChoiceTestMatcher derived;
	ListMatcher list;
	list.SetStructural();
	list.matchers.push_back(derived);
	ComputeFirstSets(list, grammar->GetKeywordHelper().GetLiteralTable());

	vector<MatcherToken> tokens {MatcherToken("answer", 0, TokenType::IDENTIFIER)};
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	MatchState state(iterator, context);
	REQUIRE(list.MatchParseResult(state).IsSuccess());
}

enum class ListChainTestVariant {
	OPTIONAL_TAILS,
	INNER_REQUIRED,
	OUTER_REQUIRED,
	EMPTY_INNER,
	UNNAMED_ATOM,
	NONCOLLAPSIBLE_INNER,
	NONCOLLAPSIBLE_MIDDLE,
	NONCOLLAPSIBLE_OUTER,
	SUPPRESSED_MIDDLE,
	MEMOIZED_MIDDLE
};

static vector<string> MatchListChainTest(bool structural, ListChainTestVariant variant, MatchMode mode,
                                         const string &text, bool cursor) {
	CompiledGrammarRule atom_rule("Atom", nullptr), inner_rule("Inner", nullptr), middle_rule("Middle", nullptr),
	    outer_rule("Outer", nullptr);
	KeywordMatcher a("A", KeywordInfo()), b("B", KeywordInfo()), c("C", KeywordInfo()), d("D", KeywordInfo());
	if (variant != ListChainTestVariant::UNNAMED_ATOM) {
		a.SetRule(atom_rule);
	}
	OptionalMatcher optional_b(b), optional_c(c), optional_d(d);
	MatcherAllocator matchers;
	auto &inner = matchers.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	auto &middle = matchers.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	auto &outer = matchers.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	inner.SetRule(inner_rule);
	middle.SetRule(middle_rule);
	outer.SetRule(outer_rule);
	auto set_flags = [&](ListMatcher &matcher, ListChainTestVariant noncollapsible) {
		if (variant != noncollapsible) {
			matcher.SetCollapsible();
		}
		if (structural) {
			matcher.SetStructural();
		}
	};
	set_flags(inner, ListChainTestVariant::NONCOLLAPSIBLE_INNER);
	set_flags(middle, ListChainTestVariant::NONCOLLAPSIBLE_MIDDLE);
	set_flags(outer, ListChainTestVariant::NONCOLLAPSIBLE_OUTER);
	if (variant != ListChainTestVariant::EMPTY_INNER) {
		inner.matchers.push_back(a);
		inner.matchers.push_back(variant == ListChainTestVariant::INNER_REQUIRED ? reference<Matcher>(b)
		                                                                         : reference<Matcher>(optional_b));
	}
	middle.matchers = {inner, optional_c};
	outer.matchers = {middle, variant == ListChainTestVariant::OUTER_REQUIRED ? reference<Matcher>(d)
	                                                                          : reference<Matcher>(optional_d)};
	middle.suppress_suggestions = variant == ListChainTestVariant::SUPPRESSED_MIDDLE;
	if (variant == ListChainTestVariant::MEMOIZED_MIDDLE) {
		middle.SetPackratMemoized();
	}
	auto grammar = CompiledGrammar::DefaultGrammar();
	ComputeFirstSets(outer, grammar->GetKeywordHelper().GetLiteralTable());
	matchers.InitializeListChains();
	vector<MatcherToken> tokens;
	idx_t offset = 0;
	for (auto &word : StringUtil::Split(text, ' ')) {
		if (!word.empty()) {
			tokens.emplace_back(word, offset, TokenType::KEYWORD);
		}
		offset += word.size() + 1;
	}
	tokens.emplace_back("", text.size(), cursor ? TokenType::END_OF_INPUT_AUTOCOMPLETE : TokenType::END_OF_INPUT);
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	ArenaAllocator processes(Allocator::DefaultAllocator()), cache_allocator(Allocator::DefaultAllocator());
	ParserPackratCache cache(cache_allocator);
	idx_t max_position = 0;
	MatchContext context(suggestions, allocator, processes, max_position, mode, IdentifierCaseMode::PRESERVE_CASE,
	                     &cache);
	vector<string> snapshot;
	for (idx_t attempt = 0; attempt < 2; attempt++) {
		suggestions.clear();
		MatchState state(iterator, context);
		auto result = outer.MatchParseResult(state);
		REQUIRE(processes.SizeInBytes() == 0);
		snapshot.push_back(
		    StringUtil::Format("%d:%llu:%llu", result.IsSuccess(), state.token_iterator.Position(), max_position));
		for (auto &suggestion : suggestions) {
			snapshot.push_back(suggestion.keyword.candidate);
		}
		vector<reference<ParseResult>> pending;
		if (result.HasParseResult()) {
			pending.push_back(*result.GetParseResult());
		}
		while (!pending.empty()) {
			auto &node = pending.back().get();
			pending.pop_back();
			auto location = node.GetLocation();
			snapshot.push_back(StringUtil::Format("%s:%s:%s:%d:%llu:%llu", ParseResultToString(node.type), node.Name(),
			                                      node.GetRule() ? node.GetRule()->name : string(), node.collapsed,
			                                      location.offset, location.length));
			if (node.type == ParseResultType::LIST) {
				for (auto &child : node.Cast<ListParseResult>().GetChildren()) {
					pending.push_back(child);
				}
			} else if (node.type == ParseResultType::OPTIONAL) {
				auto &optional = node.Cast<OptionalParseResult>();
				if (optional.HasResult()) {
					pending.push_back(optional.GetResult());
				}
			}
		}
	}
	return snapshot;
}

TEST_CASE("Leading list chains preserve results, failure state and suggestions", "[api][grammar_extension]") {
	auto variant = ListChainTestVariant::OPTIONAL_TAILS;
	SECTION("Optional tails") {
	}
	SECTION("A required inner tail can fail") {
		variant = ListChainTestVariant::INNER_REQUIRED;
	}
	SECTION("A required outer tail can fail") {
		variant = ListChainTestVariant::OUTER_REQUIRED;
	}
	SECTION("An empty inner list retains its own result") {
		variant = ListChainTestVariant::EMPTY_INNER;
	}
	SECTION("An atom without a rule cannot replace its list") {
		variant = ListChainTestVariant::UNNAMED_ATOM;
	}
	SECTION("A noncollapsible inner list retains its result") {
		variant = ListChainTestVariant::NONCOLLAPSIBLE_INNER;
	}
	SECTION("A noncollapsible middle list retains its result") {
		variant = ListChainTestVariant::NONCOLLAPSIBLE_MIDDLE;
	}
	SECTION("A noncollapsible outer list retains its result") {
		variant = ListChainTestVariant::NONCOLLAPSIBLE_OUTER;
	}
	SECTION("Suggestion suppression remains a boundary") {
		variant = ListChainTestVariant::SUPPRESSED_MIDDLE;
	}
	SECTION("Memoized children retain their cache boundary") {
		variant = ListChainTestVariant::MEMOIZED_MIDDLE;
	}
	for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
		for (auto cursor : {false, true}) {
			for (auto &text : vector<string> {"", "A", "A B", "A C", "A D", "A B C D", "A X", "X"}) {
				CAPTURE(text);
				CAPTURE(cursor);
				auto expected = MatchListChainTest(false, variant, mode, text, cursor);
				auto actual = MatchListChainTest(true, variant, mode, text, cursor);
				REQUIRE(actual == expected);
			}
		}
	}
}

TEST_CASE("List chain preparation follows the finalized graph", "[api][grammar_extension]") {
	ListMatcher parent, child;
	parent.SetStructural();
	child.SetStructural();
	parent.matchers.push_back(child);
	REQUIRE_FALSE(parent.GetChainChild());
	parent.InitializeListChain();
	REQUIRE(parent.GetChainChild().get() == &child);

	SECTION("Changing a link replaces the prepared edge") {
		ListMatcher replacement;
		replacement.SetStructural();
		parent.matchers[0] = replacement;
		parent.InitializeListChain();
		REQUIRE(parent.GetChainChild().get() == &replacement);
	}
	SECTION("Removing the child clears the prepared edge") {
		parent.matchers.clear();
		parent.InitializeListChain();
		REQUIRE_FALSE(parent.GetChainChild());
	}
	SECTION("Parent suppression clears the prepared edge") {
		parent.suppress_suggestions = true;
		parent.InitializeListChain();
		REQUIRE_FALSE(parent.GetChainChild());
	}
	SECTION("Child suppression clears the prepared edge") {
		child.suppress_suggestions = true;
		parent.InitializeListChain();
		REQUIRE_FALSE(parent.GetChainChild());
	}
	SECTION("Child memoization clears the prepared edge") {
		child.SetPackratMemoized();
		parent.InitializeListChain();
		REQUIRE_FALSE(parent.GetChainChild());
	}
	SECTION("Custom implementations do not form a prepared edge") {
		MatchProcessLifetimeState lifetime;
		DerivedListTestMatcher custom(lifetime);
		parent.matchers[0] = custom;
		parent.InitializeListChain();
		REQUIRE_FALSE(parent.GetChainChild());
	}
}

TEST_CASE("Deep leading list chains retain heap-owned state through exceptions", "[api][grammar_extension]") {
	CompiledGrammarRule rule("Wrapper", nullptr);
	MatchProcessLifetimeState lifetime;
	lifetime.depth = 3;
	lifetime.create_result = true;
	NestedTestMatcher leaf(lifetime);
	vector<unique_ptr<ListMatcher>> lists;
	for (idx_t i = 0; i < 4096; i++) {
		auto list = make_uniq<ListMatcher>();
		list->SetStructural();
		list->SetCollapsible();
		list->SetRule(rule);
		list->matchers.push_back(lists.empty() ? reference<Matcher>(leaf) : reference<Matcher>(*lists.back()));
		lists.push_back(std::move(list));
	}
	for (auto &list : lists) {
		list->InitializeListChain();
	}
	SECTION("Success") {
	}
	SECTION("Exception in a custom descendant") {
		lifetime.throw_at_leaf = true;
	}
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	ArenaAllocator processes(Allocator::DefaultAllocator());
	idx_t max_position = 0;
	MatchContext context(suggestions, allocator, processes, max_position);
	MatchState state(iterator, context);
	if (lifetime.throw_at_leaf) {
		REQUIRE_THROWS_WITH(lists.back()->MatchParseResult(state), Catch::Contains("Nested matcher test failure"));
	} else {
		REQUIRE(lists.back()->MatchParseResult(state).IsSuccess());
	}
	REQUIRE(processes.SizeInBytes() == 0);
	REQUIRE(lifetime.active == 0);
	REQUIRE(lifetime.state_valid);
	REQUIRE(lifetime.destroyed == vector<idx_t> {3, 2, 1});
}

static vector<MatcherToken> TokenizeFirstSetTestInput(const CompiledGrammar &grammar, const string &sql) {
	ParserTokenizerBehavior behavior(sql);
	grammar.GetTokenizer().TokenizeInput(behavior);
	return std::move(behavior.tokens);
}

TEST_CASE("Tokenizer assigns FIRST set token classes", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	auto token_class = [&](const string &sql) {
		auto tokens = TokenizeFirstSetTestInput(*grammar, sql);
		REQUIRE(tokens.size() == 2);
		return tokens[0].token_class;
	};
	const uint8_t generic_operator = MatcherTokenClass::OPERATOR | MatcherTokenClass::GENERIC_OPERATOR;
	const uint8_t string_literal = MatcherTokenClass::STRING;

	const uint8_t identifier = MatcherTokenClass::WORD | MatcherTokenClass::IDENTIFIER;
	REQUIRE(token_class("select") == MatcherTokenClass::WORD);
	REQUIRE(token_class("some_column") == identifier);
	REQUIRE(token_class("\"quoted name\"") == identifier);
	// string literals are not words
	REQUIRE(token_class("'str'") == string_literal);
	REQUIRE(token_class("E'str'") == string_literal);
	REQUIRE(token_class("$$str$$") == string_literal);
	REQUIRE(token_class("42") == MatcherTokenClass::NUMBER);
	REQUIRE(token_class(".5") == MatcherTokenClass::NUMBER);
	REQUIRE(token_class("1e10") == MatcherTokenClass::NUMBER);
	// malformed numbers are matched by nothing
	REQUIRE(token_class("1.2.3") == 0);
	REQUIRE(token_class("1e5e5") == 0);
	REQUIRE(token_class("+") == generic_operator);
	REQUIRE(token_class("||") == generic_operator);
	for (auto punctuation : {"(", ")", "[", "]", "{", "}", ",", ":", "::", ":=", "?", "$", "#"}) {
		INFO(punctuation);
		REQUIRE((token_class(punctuation) & generic_operator) == 0);
	}
	// operators with their own precedence level are not generic operators
	REQUIRE(token_class("<=") == MatcherTokenClass::OPERATOR);
	REQUIRE(token_class("=") == MatcherTokenClass::OPERATOR);
	// terminators and the end of input are only matched as literals
	auto tokens = TokenizeFirstSetTestInput(*grammar, ";");
	REQUIRE(tokens.size() == 2);
	REQUIRE(tokens[0].type == TokenType::TERMINATOR);
	REQUIRE(tokens[0].token_class == 0);
	REQUIRE(tokens[1].type == TokenType::END_OF_INPUT);
	REQUIRE(tokens[1].token_class == 0);
	// re-typing a matched token does not change its class
	tokens = TokenizeFirstSetTestInput(*grammar, "'path'");
	TokenIterator iterator(tokens);
	iterator.Advance();
	iterator.SetPreviousTokenType(TokenType::TABLE_NAME);
	REQUIRE(tokens[0].token_class == string_literal);
}

//! Checks MightMatch against the expectation, and that a rejected matcher indeed fails to match
static void CheckFirstSet(const CompiledGrammar &grammar, const Matcher &matcher, const string &sql, bool expected) {
	INFO("Matcher " << matcher.ToString() << " on input \"" << sql << "\"");
	auto tokens = TokenizeFirstSetTestInput(grammar, sql);
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	MatchState state(iterator, context);
	auto might_match = matcher.first_set.MightMatch(state);
	REQUIRE(might_match == expected);
	if (!might_match) {
		REQUIRE_FALSE(matcher.MatchParseResult(state).IsSuccess());
	}
}

//! A matcher that describes its FIRST set but not how many tokens it consumes
class FirstOnlyKeywordTestMatcher final : public KeywordMatcher {
public:
	FirstOnlyKeywordTestMatcher(const string &word, const GrammarLiteralTable &table)
	    : KeywordMatcher(word, KeywordInfo()), literal(table.Lookup(word).LiteralId()) {
	}
	void InitializeFirstSet(MatcherFirstSet &first, const GrammarLiteralTable &table) const override {
		first.AddLiteral(literal);
	}

private:
	idx_t literal;
};

TEST_CASE("Lookahead sets reject matchers that cannot continue with the second token", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	auto &helper = grammar->GetKeywordHelper();
	auto &table = helper.GetLiteralTable();

	// keyword matchers created by the factory are matched by literal id
	auto keyword_grammar = ParsedGrammar::Parse("Program <- '.' ','");
	auto keyword_rules = CompileTestProgramRule(keyword_grammar);
	MatcherAllocator matcher_allocator;
	MatcherFactory factory(matcher_allocator, keyword_grammar, keyword_rules, helper, {});
	auto &keywords = factory.CreateRootMatcher("Program").Cast<ListMatcher>().matchers;
	auto &dot = keywords[0].get();
	auto &comma = keywords[1].get();
	IdentifierMatcher identifier(SuggestionState::SUGGEST_COLUMN_NAME, helper);
	NumberLiteralMatcher number;
	StringLiteralMatcher string_literal;
	identifier.SetBuiltIn();
	number.SetBuiltIn();
	string_literal.SetBuiltIn();
	FirstOnlyKeywordTestMatcher first_only("SELECT", table);
	// IDENTIFIER '.'
	ListMatcher qualified({identifier, dot});
	// IDENTIFIER '.' / IDENTIFIER
	ChoiceMatcher name({qualified, identifier});
	// NUMBER? IDENTIFIER '.'
	OptionalMatcher optional_number(number);
	ListMatcher optional_prefix({optional_number, qualified});
	// IDENTIFIER ','*
	RepeatMatcher commas(comma);
	OptionalMatcher optional_commas(commas);
	ListMatcher trailing({identifier, optional_commas});
	// 'SELECT' NUMBER with a first-only leading matcher
	ListMatcher first_only_list({first_only, number});
	ChoiceMatcher root({name, optional_prefix, trailing, first_only_list, string_literal});
	for (auto matcher : vector<reference<Matcher>> {qualified, name, optional_number, optional_prefix, commas,
	                                                optional_commas, trailing, first_only_list, root}) {
		matcher.get().SetStructural();
	}
	ComputeFirstSets(root, table);

	SECTION("Sequences need their second token") {
		CheckFirstSet(*grammar, qualified, "foo . bar", true);
		CheckFirstSet(*grammar, qualified, "foo , bar", false);
		CheckFirstSet(*grammar, qualified, "foo", false);
		CheckFirstSet(*grammar, qualified, "42 . bar", false);
	}
	SECTION("One-token alternatives accept any second token") {
		CheckFirstSet(*grammar, name, "foo , bar", true);
		CheckFirstSet(*grammar, name, "foo", true);
		CheckFirstSet(*grammar, trailing, "foo , ,", true);
		CheckFirstSet(*grammar, trailing, "foo 42", true);
		CheckFirstSet(*grammar, string_literal, "'a' 'b'", true);
		CheckFirstSet(*grammar, string_literal, "'a' 42", true);
	}
	SECTION("Nullable prefixes shift the second token") {
		CheckFirstSet(*grammar, optional_prefix, "42 foo . bar", true);
		CheckFirstSet(*grammar, optional_prefix, "42 foo , bar", true);
		CheckFirstSet(*grammar, optional_prefix, "foo . bar", true);
		CheckFirstSet(*grammar, optional_prefix, "foo , bar", false);
		CheckFirstSet(*grammar, optional_prefix, "42 , bar", false);
	}
	SECTION("Matchers that only describe FIRST may consume any number of tokens") {
		REQUIRE(first_only.first_set.one.any);
		REQUIRE(first_only.first_set.second.any);
		CheckFirstSet(*grammar, first_only_list, "select", true);
		CheckFirstSet(*grammar, first_only_list, "select foo", true);
		CheckFirstSet(*grammar, first_only_list, "foo", false);
	}
	SECTION("The autocomplete cursor can stand for any second token") {
		vector<MatcherToken> tokens {MatcherToken("foo", 0, TokenType::IDENTIFIER),
		                             MatcherToken("", 3, TokenType::END_OF_INPUT_AUTOCOMPLETE)};
		TokenIterator iterator(tokens);
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator allocator;
		idx_t max_token_index = 0;
		ArenaAllocator process_allocator(Allocator::DefaultAllocator());
		MatchContext context(suggestions, allocator, process_allocator, max_token_index);
		MatchState state(iterator, context);
		REQUIRE(qualified.first_set.MightMatch(state));
	}
	SECTION("A rejected matcher still reports the token it would have consumed") {
		auto tokens = TokenizeFirstSetTestInput(*grammar, "foo , bar");
		TokenIterator iterator(tokens);
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator allocator;
		idx_t max_token_index = 0;
		ArenaAllocator process_allocator(Allocator::DefaultAllocator());
		MatchContext context(suggestions, allocator, process_allocator, max_token_index);
		MatchState state(iterator, context);
		REQUIRE_FALSE(qualified.first_set.MightMatch(state));
		REQUIRE(max_token_index == 1);
		REQUIRE(iterator.Position() == 0);
	}
}

//! Runs the lookahead of matcher with the tail checks of allocator; a rejected matcher must also fail to match
static bool TailCheckMightMatch(const CompiledGrammar &grammar, const MatcherAllocator &matcher_allocator,
                                const Matcher &matcher, const string &sql, idx_t &rejected_until) {
	INFO("Matcher " << matcher.ToString() << " on input \"" << sql << "\"");
	auto tokens = TokenizeFirstSetTestInput(grammar, sql);
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	context.sequence_checks = matcher_allocator.GetSequenceChecks();
	MatchState state(iterator, context);
	auto might_match = matcher.first_set.MightMatch(state);
	rejected_until = context.tail_rejected_until;
	if (!might_match) {
		// without the checks: one of a sequence below the matcher must not confirm the rejection
		context.sequence_checks = nullptr;
		REQUIRE_FALSE(matcher.MatchParseResult(state).IsSuccess());
	}
	return might_match;
}

TEST_CASE("Tail checks skip sequences whose later element cannot follow the prefix", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	auto &helper = grammar->GetKeywordHelper();
	auto &table = helper.GetLiteralTable();

	auto keyword_grammar = ParsedGrammar::Parse("Program <- '.' '(' ')' ','");
	auto keyword_rules = CompileTestProgramRule(keyword_grammar);
	MatcherAllocator matcher_allocator;
	MatcherFactory factory(matcher_allocator, keyword_grammar, keyword_rules, helper, {});
	auto &keywords = factory.CreateRootMatcher("Program").Cast<ListMatcher>().matchers;
	auto &dot = keywords[0].get();
	auto &open = keywords[1].get();
	auto &close = keywords[2].get();
	auto &comma = keywords[3].get();
	auto &identifier =
	    matcher_allocator.Allocate(make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_COLUMN_NAME, helper));
	auto &string_literal = matcher_allocator.Allocate(make_uniq<StringLiteralMatcher>());
	identifier.SetBuiltIn();
	string_literal.SetBuiltIn();
	auto &number = matcher_allocator.Allocate(make_uniq<NumberLiteralMatcher>());
	number.SetBuiltIn();
	auto Structural = [&](unique_ptr<Matcher> matcher) -> Matcher & {
		matcher->SetStructural();
		return matcher_allocator.Allocate(std::move(matcher));
	};
	// Name <- Identifier ('.' Identifier)?
	auto &qualification = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {dot, identifier}));
	auto &optional_qualification = Structural(make_uniq<OptionalMatcher>(qualification));
	auto &name = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {identifier, optional_qualification}));
	// Modifiers <- '(' Identifier ')'
	auto &modifiers = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {open, identifier, close}));
	auto &optional_modifiers = Structural(make_uniq<OptionalMatcher>(modifiers));
	// Type <- Name Modifiers?
	auto &type = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {name, optional_modifiers}));
	// TypeLiteral <- Type StringLiteral
	auto &type_literal = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {type, string_literal}));
	// Unbalanced <- Name ')' NumberLiteral: a lone bracket makes the prefix unsafe
	auto &unbalanced = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {name, close, number}));
	// Overlapping <- Type Identifier: the element can start where the prefix ends
	auto &overlapping = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {type, identifier}));
	// Led <- (Identifier ',' Identifier / '.') StringLiteral: the second token depends on the alternative
	auto &pair = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {identifier, comma, identifier}));
	auto &lead = Structural(make_uniq<ChoiceMatcher>(vector<reference<Matcher>> {pair, dot}));
	auto &led = Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {lead, string_literal}));
	// Dotted <- Identifier '.' Identifier '.' Identifier: every element consumes exactly one token
	auto &dotted =
	    Structural(make_uniq<ListMatcher>(vector<reference<Matcher>> {identifier, dot, identifier, dot, identifier}));
	auto &root = Structural(make_uniq<ChoiceMatcher>(
	    vector<reference<Matcher>> {type_literal, unbalanced, overlapping, led, dotted, name}));
	ComputeFirstSets(root, table);
	Tokenizer tokenizer(helper);
	matcher_allocator.InitializeSequenceChecks(table, tokenizer);

	REQUIRE(type_literal.first_set.sequence_check_index != 0);
	REQUIRE_FALSE(type_literal.first_set.first_suffices);
	REQUIRE(unbalanced.first_set.sequence_check_index == 0);
	REQUIRE(overlapping.first_set.sequence_check_index == 0);
	REQUIRE(name.first_set.sequence_check_index == 0);
	REQUIRE(led.first_set.sequence_check_index != 0);
	REQUIRE(dotted.first_set.sequence_check_index != 0);

	idx_t rejected_until = 0;
	SECTION("The first token the prefix cannot consume has to start the element") {
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo 'x'", rejected_until));
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo . bar 'x'", rejected_until));
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo . bar , 1", rejected_until));
		REQUIRE(rejected_until == 3);
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo . bar", rejected_until));
		REQUIRE(rejected_until == 3);
	}
	SECTION("Balanced brackets are skipped") {
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo ( bar ) 'x'", rejected_until));
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo ( 1 , 2 ) 'x'", rejected_until));
		REQUIRE_FALSE(
		    TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo ( bar ) , 1", rejected_until));
		REQUIRE(rejected_until == 4);
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo . bar )", rejected_until));
		REQUIRE(rejected_until == 3);
		// an unterminated bracket is never rejected
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, type_literal, "foo ( bar", rejected_until));
	}
	SECTION("A leading choice is checked per alternative") {
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, led, "foo , bar 'x'", rejected_until));
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, led, ". 'x'", rejected_until));
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, led, "foo 'x'", rejected_until));
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, led, ". foo", rejected_until));
		// the merged second-token sets accept a string after any alternative
		CheckFirstSet(*grammar, led, "foo 'x'", true);
		CheckFirstSet(*grammar, led, ". foo", false);
	}
	SECTION("Leading single-token elements fix the later tokens") {
		REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, dotted, "a . b . c", rejected_until));
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, dotted, "a . b , c", rejected_until));
		REQUIRE(rejected_until == 3);
		REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, dotted, "a . 1 . c", rejected_until));
		REQUIRE(rejected_until == 2);
		// the merged sets only see the first two tokens
		CheckFirstSet(*grammar, dotted, "a . b , c", true);
	}
	SECTION("Without the grammar's tail checks the lookahead stops at the second token") {
		CheckFirstSet(*grammar, type_literal, "foo . bar , 1", true);
		CheckFirstSet(*grammar, type_literal, "foo , 1", false);
	}
	SECTION("The autocomplete cursor can stand for any token") {
		vector<MatcherToken> tokens {MatcherToken("foo", 0, TokenType::IDENTIFIER),
		                             MatcherToken(".", 3, TokenType::OPERATOR),
		                             MatcherToken("", 4, TokenType::END_OF_INPUT_AUTOCOMPLETE)};
		TokenIterator iterator(tokens);
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator allocator;
		idx_t max_token_index = 0;
		ArenaAllocator process_allocator(Allocator::DefaultAllocator());
		MatchContext context(suggestions, allocator, process_allocator, max_token_index);
		context.sequence_checks = matcher_allocator.GetSequenceChecks();
		MatchState state(iterator, context);
		REQUIRE(type_literal.first_set.MightMatch(state));
	}
}

//! An atomic matcher that says nothing about the tokens it consumes
class UnknownTokensMatcher : public AtomicMatcher {
public:
	explicit UnknownTokensMatcher(bool consumes_brackets_p)
	    : AtomicMatcher(MatcherType::VARIABLE), consumes_brackets(consumes_brackets_p) {
	}
	MatcherResult MatchAtomic(MatchState &state) const override {
		return MatcherResult::Failure();
	}
	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return SuggestionType::MANDATORY;
	}
	string ToString() const override {
		return "UNKNOWN_TOKENS";
	}
	bool ConsumesBrackets() const override {
		return consumes_brackets;
	}

private:
	bool consumes_brackets;
};

TEST_CASE("Tail checks only need balanced brackets from what a bracket pair encloses", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	auto &helper = grammar->GetKeywordHelper();
	auto &table = helper.GetLiteralTable();

	auto keyword_grammar = ParsedGrammar::Parse("Program <- '(' ')'");
	auto keyword_rules = CompileTestProgramRule(keyword_grammar);
	MatcherAllocator matcher_allocator;
	MatcherFactory factory(matcher_allocator, keyword_grammar, keyword_rules, helper, {});
	auto &keywords = factory.CreateRootMatcher("Program").Cast<ListMatcher>().matchers;
	auto &open = keywords[0].get();
	auto &close = keywords[1].get();
	auto &identifier =
	    matcher_allocator.Allocate(make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_COLUMN_NAME, helper));
	auto &string_literal = matcher_allocator.Allocate(make_uniq<StringLiteralMatcher>());
	identifier.SetBuiltIn();
	string_literal.SetBuiltIn();
	auto &no_brackets = matcher_allocator.Allocate(make_uniq<UnknownTokensMatcher>(false));
	auto &maybe_brackets = matcher_allocator.Allocate(make_uniq<UnknownTokensMatcher>(true));
	auto Structural = [&](unique_ptr<Matcher> matcher) -> Matcher & {
		matcher->SetStructural();
		return matcher_allocator.Allocate(std::move(matcher));
	};
	auto List = [&](vector<reference<Matcher>> children) -> Matcher & {
		return Structural(make_uniq<ListMatcher>(std::move(children)));
	};
	// Enclosed <- Identifier '(' NoBrackets ')' StringLiteral: the scan skips what the brackets enclose
	auto &enclosed = List({List({identifier, open, no_brackets, close}), string_literal});
	// Unbalanced <- Identifier '(' MaybeBrackets ')' StringLiteral: the enclosed tokens may close the pair early
	auto &unbalanced = List({List({identifier, open, maybe_brackets, close}), string_literal});
	// Bare <- Identifier NoBrackets StringLiteral: outside of brackets the tokens of the prefix have to be known
	auto &bare = List({List({identifier, no_brackets}), string_literal});
	auto &root = Structural(make_uniq<ChoiceMatcher>(vector<reference<Matcher>> {enclosed, unbalanced, bare}));
	ComputeFirstSets(root, table);
	Tokenizer tokenizer(helper);
	matcher_allocator.InitializeSequenceChecks(table, tokenizer);

	REQUIRE(enclosed.first_set.sequence_check_index != 0);
	REQUIRE(unbalanced.first_set.sequence_check_index == 0);
	REQUIRE(bare.first_set.sequence_check_index == 0);

	idx_t rejected_until = 0;
	REQUIRE(TailCheckMightMatch(*grammar, matcher_allocator, enclosed, "foo ( a b ) 'x'", rejected_until));
	REQUIRE_FALSE(TailCheckMightMatch(*grammar, matcher_allocator, enclosed, "foo ( a b ) , 1", rejected_until));
	REQUIRE(rejected_until == 5);
}

TEST_CASE("FIRST sets only reject tokens a matcher cannot start with", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto grammar = CompiledGrammar::Get(*con.context);
	auto &helper = grammar->GetKeywordHelper();

	// keyword matchers created by the factory are matched by literal id
	auto keyword_grammar = ParsedGrammar::Parse("Program <- 'SELECT'");
	auto keyword_rules = CompileTestProgramRule(keyword_grammar);
	MatcherAllocator matcher_allocator;
	MatcherFactory factory(matcher_allocator, keyword_grammar, keyword_rules, helper, {});
	auto &select = factory.CreateRootMatcher("Program").Cast<ListMatcher>().matchers[0].get();
	REQUIRE(select.Type() == MatcherType::KEYWORD);
	// other keyword matchers can have their own semantics
	KeywordMatcher custom_keyword("SELECT", KeywordInfo(), helper);
	IdentifierMatcher identifier(SuggestionState::SUGGEST_COLUMN_NAME, helper);
	IdentifierMatcher table_name(SuggestionState::SUGGEST_TABLE_NAME, helper);
	NumberLiteralMatcher number;
	StringLiteralMatcher string_literal;
	OperatorMatcher generic_operator;
	OperatorMatcher any_operator(OperatorMatcherMode::ALL_OPERATORS);
	ArithmeticOperatorMatcher arithmetic_operator;
	GrammarExtensionTestMatcher custom;

	// SELECT / NUMBER
	ChoiceMatcher choice({select, number});
	// NUMBER? IDENTIFIER
	OptionalMatcher optional_number(number);
	ListMatcher optional_prefix({optional_number, identifier});
	// NUMBER?
	ListMatcher nullable_list({optional_number});
	// STRING*
	RepeatMatcher repeat(string_literal);
	// (SELECT / NUMBER) IDENTIFIER: the identifier is not part of the FIRST set
	ListMatcher sequence({choice, identifier});
	// custom matchers provide no information
	ListMatcher custom_list({custom, number});
	// a list that is not known to run the built-in list semantics
	ListMatcher unmarked_list({number});
	ListMatcher uncomputed_list({number});

	ChoiceMatcher root({choice, optional_prefix, nullable_list, repeat, sequence, custom_list, unmarked_list,
	                    identifier, table_name, string_literal, generic_operator, any_operator, arithmetic_operator,
	                    custom_keyword});
	for (auto matcher : vector<reference<Matcher>> {choice, optional_number, optional_prefix, nullable_list, repeat,
	                                                sequence, custom_list, root}) {
		matcher.get().SetStructural();
	}
	ComputeFirstSets(root, helper.GetLiteralTable());

	SECTION("Atomic matchers") {
		CheckFirstSet(*grammar, identifier, "some_column", true);
		CheckFirstSet(*grammar, identifier, "\"quoted name\"", true);
		// only names that can be given as paths accept string literals
		CheckFirstSet(*grammar, identifier, "'path'", false);
		CheckFirstSet(*grammar, table_name, "'path'", true);
		// keywords are accepted where their category allows it
		CheckFirstSet(*grammar, identifier, "select", false);
		CheckFirstSet(*grammar, identifier, "comment", true);
		CheckFirstSet(*grammar, identifier, "42", false);
		CheckFirstSet(*grammar, identifier, "+", false);
		CheckFirstSet(*grammar, identifier, ";", false);
		CheckFirstSet(*grammar, identifier, "", false);

		CheckFirstSet(*grammar, string_literal, "'str'", true);
		CheckFirstSet(*grammar, string_literal, "E'str'", true);
		CheckFirstSet(*grammar, string_literal, "$$str$$", true);
		CheckFirstSet(*grammar, string_literal, "some_column", false);
		CheckFirstSet(*grammar, string_literal, "42", false);

		CheckFirstSet(*grammar, generic_operator, "+", true);
		CheckFirstSet(*grammar, generic_operator, "<=", false);
		CheckFirstSet(*grammar, generic_operator, "some_column", false);
		CheckFirstSet(*grammar, any_operator, "+", true);
		CheckFirstSet(*grammar, any_operator, "<=", true);
		CheckFirstSet(*grammar, any_operator, "42", false);
		for (auto punctuation : {"(", ")", "[", "]", "{", "}", ",", ":", "::", ":=", "?", "$", "#"}) {
			CheckFirstSet(*grammar, generic_operator, punctuation, false);
			CheckFirstSet(*grammar, any_operator, punctuation, false);
		}
		CheckFirstSet(*grammar, arithmetic_operator, "*", true);
		CheckFirstSet(*grammar, arithmetic_operator, "'str'", false);
	}
	SECTION("Choices merge the FIRST sets of their alternatives") {
		CheckFirstSet(*grammar, choice, "select", true);
		CheckFirstSet(*grammar, choice, "SELECT", true);
		CheckFirstSet(*grammar, choice, "42", true);
		CheckFirstSet(*grammar, choice, "from", false);
		CheckFirstSet(*grammar, choice, "some_column", false);
		CheckFirstSet(*grammar, choice, "'str'", false);
		CheckFirstSet(*grammar, choice, "+", false);
		CheckFirstSet(*grammar, choice, "", false);
	}
	SECTION("Lists look past nullable elements only") {
		CheckFirstSet(*grammar, optional_prefix, "42 some_column", true);
		CheckFirstSet(*grammar, optional_prefix, "some_column", true);
		CheckFirstSet(*grammar, optional_prefix, "+", false);
		CheckFirstSet(*grammar, sequence, "select some_column", true);
		CheckFirstSet(*grammar, sequence, "42 some_column", true);
		CheckFirstSet(*grammar, sequence, "some_column", false);
	}
	SECTION("Nullable matchers are never rejected") {
		REQUIRE(optional_number.first_set.nullable);
		REQUIRE(nullable_list.first_set.nullable);
		REQUIRE_FALSE(optional_prefix.first_set.nullable);
		CheckFirstSet(*grammar, optional_number, "+", true);
		CheckFirstSet(*grammar, nullable_list, "+", true);
		CheckFirstSet(*grammar, nullable_list, "", true);
	}
	SECTION("Repeats start like their element") {
		REQUIRE_FALSE(repeat.first_set.nullable);
		CheckFirstSet(*grammar, repeat, "'a' 'b'", true);
		CheckFirstSet(*grammar, repeat, "some_column", false);
	}
	SECTION("Matchers without FIRST set information are never rejected") {
		REQUIRE(custom_keyword.first_set.any);
		CheckFirstSet(*grammar, custom_keyword, "+", true);
		REQUIRE(custom_list.first_set.any);
		CheckFirstSet(*grammar, custom_list, "+", true);
		REQUIRE(unmarked_list.first_set.any);
		CheckFirstSet(*grammar, unmarked_list, "+", true);
		REQUIRE(root.first_set.any);
		CheckFirstSet(*grammar, root, ";", true);
		REQUIRE_FALSE(uncomputed_list.first_set.computed);
		CheckFirstSet(*grammar, uncomputed_list, "+", true);
	}
	SECTION("Nothing can start past the last token") {
		vector<MatcherToken> tokens;
		TokenIterator iterator(tokens);
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator allocator;
		idx_t max_token_index = 0;
		ArenaAllocator process_allocator(Allocator::DefaultAllocator());
		MatchContext context(suggestions, allocator, process_allocator, max_token_index);
		MatchState state(iterator, context);
		REQUIRE_FALSE(choice.first_set.MightMatch(state));
		REQUIRE(nullable_list.first_set.MightMatch(state));
	}
}

TEST_CASE("Matcher stack supports variable-sized aligned arena processes", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, process_allocator, max_token_index);
	MatchState state(iterator, context);
	MatchProcessLifetimeState lifetime;
	ArenaNestedTestMatcher matcher(lifetime);

	SECTION("Repeated executions preserve process storage and destruction order") {
		MatchStack stack;
		for (idx_t depth :
		     {idx_t(1), idx_t(64), idx_t(65), idx_t(128), idx_t(129), idx_t(130), idx_t(33), idx_t(130)}) {
			process_allocator.Reset();
			lifetime.depth = depth;
			lifetime.started = 0;
			lifetime.destroyed.clear();
			REQUIRE(stack.Execute({matcher, state}).IsSuccess());
			REQUIRE(lifetime.started == depth);
			REQUIRE(lifetime.active == 0);
			REQUIRE(lifetime.storage_valid);
			REQUIRE(lifetime.state_valid);
			REQUIRE(lifetime.destroyed.size() == depth);
			for (idx_t i = 0; i < depth; i++) {
				REQUIRE(lifetime.destroyed[i] == depth - i);
			}
		}
	}

	SECTION("Resume exceptions destroy arena children before their parents") {
		lifetime.throw_at_leaf = true;
	}
	SECTION("Constructor exceptions destroy constructed members and parent processes") {
		lifetime.throw_in_constructor = true;
	}
	SECTION("Siblings preserve process storage while their parent stays alive") {
		lifetime.depth = 65;
		lifetime.root_children = 2;
		MatchStack stack;
		REQUIRE(stack.Execute({matcher, state}).IsSuccess());
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.storage_valid);
		REQUIRE(lifetime.state_valid);
		REQUIRE(lifetime.started == 1 + 2 * (lifetime.depth - 1));
	}
	if (lifetime.throw_at_leaf || lifetime.throw_in_constructor) {
		lifetime.depth = 130;
		{
			MatchStack stack;
			REQUIRE_THROWS_WITH(stack.Execute({matcher, state}),
			                    Catch::Contains(lifetime.throw_in_constructor ? "Nested process constructor failure"
			                                                                  : "Nested matcher test failure"));
		}
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.started == lifetime.depth);
		REQUIRE(lifetime.storage_valid);
		REQUIRE(lifetime.state_valid);
		REQUIRE(lifetime.destroyed.size() == lifetime.depth);
		for (idx_t i = 0; i < lifetime.depth; i++) {
			REQUIRE(lifetime.destroyed[i] == lifetime.depth - i);
		}
	}
}

TEST_CASE("Packrat results outlive reset process arenas", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_results;
	ArenaAllocator packrat_allocator(Allocator::DefaultAllocator());
	ParserPackratCache cache(packrat_allocator);
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, parse_results, process_allocator, max_token_index);
	context.packrat_cache = &cache;
	MatchState state(iterator, context);
	MatchProcessLifetimeState lifetime;
	lifetime.depth = 3;
	lifetime.create_result = true;
	MatcherAllocator matchers;
	auto &matcher = matchers.Allocate(make_uniq<ArenaNestedTestMatcher>(lifetime));
	matcher.SetPackratMemoized();
	MatchStack stack;

	SECTION("Cached successes retain separately allocated parse results") {
	}
	SECTION("Cached failures need no new process") {
		lifetime.fail_at_leaf = true;
	}
	auto first = stack.Execute({matcher, state});
	REQUIRE(first.IsSuccess() == !lifetime.fail_at_leaf);
	REQUIRE(lifetime.started == lifetime.depth);
	REQUIRE(lifetime.active == 0);

	ArenaNestedTestMatcher overwriter(lifetime);
	lifetime.depth = 130;
	lifetime.create_result = false;
	process_allocator.Reset();
	stack.Execute({overwriter, state});
	process_allocator.Reset();
	lifetime.started = 0;
	auto cached = stack.Execute({matcher, state});
	REQUIRE(cached.IsSuccess() == first.IsSuccess());
	REQUIRE(cached.GetParseResult().get() == first.GetParseResult().get());
	REQUIRE(lifetime.started == 0);
	REQUIRE(lifetime.active == 0);
	REQUIRE(lifetime.storage_valid);
	REQUIRE(lifetime.state_valid);
	if (cached.IsSuccess()) {
		REQUIRE(cached.HasParseResult());
		REQUIRE(cached.GetParseResult()->Name() == "nested result");
	}
}

class ObservedNumberLiteralMatcher : public NumberLiteralMatcher {
public:
	explicit ObservedNumberLiteralMatcher(idx_t &attempts) : attempts(attempts) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		attempts++;
		return NumberLiteralMatcher::MatchAtomic(state);
	}

private:
	idx_t &attempts;
};

TEST_CASE("Choice rejection preserves atomic callbacks and alternative indices", "[api][grammar_extension]") {
	idx_t attempts = 0;
	ObservedNumberLiteralMatcher number(attempts);
	ListMatcher rejected({number});
	rejected.SetStructural();
	KeywordMatcher keyword("SELECT", KeywordInfo());
	ChoiceMatcher choice({number, rejected, keyword});
	choice.SetStructural();
	auto grammar = CompiledGrammar::DefaultGrammar();
	ComputeFirstSets(choice, grammar->GetKeywordHelper().GetLiteralTable());
	vector<MatcherToken> tokens {MatcherToken("select", 0, TokenType::KEYWORD)};
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator results;
	ArenaAllocator processes(Allocator::DefaultAllocator());
	idx_t max_position = 0;
	MatchMode mode = MatchMode::BUILD_PARSE_RESULT;
	SECTION("Build results") {
	}
	SECTION("Recognition retains all atomic attempts") {
		mode = MatchMode::RECOGNIZE_ONLY;
	}
	MatchContext context(suggestions, results, processes, max_position, mode);
	MatchState state(iterator, context);
	REQUIRE_FALSE(number.first_set.MightMatch(state));
	REQUIRE_FALSE(rejected.first_set.MightMatch(state));
	auto result = choice.MatchParseResult(state);
	REQUIRE(result.IsSuccess());
	REQUIRE(state.token_iterator.Position() == 1);
	REQUIRE(max_position == 1);
	auto build_results = mode == MatchMode::BUILD_PARSE_RESULT;
	REQUIRE(attempts == (build_results ? 1 : 2));
	REQUIRE(result.HasParseResult() == build_results);
	if (build_results) {
		auto &parsed = result.GetParseResult()->Cast<ChoiceParseResult>();
		REQUIRE(parsed.GetResult().type == ParseResultType::KEYWORD);
		REQUIRE(parsed.ToString().find("CHOICE (idx: 2)") != string::npos);
	}
}

TEST_CASE("Compiled grammar processes use arena ownership", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_results;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext context(suggestions, parse_results, process_allocator, max_token_index);
	MatchState state(iterator, context);
	auto grammar = CompiledGrammar::Create();
	auto process = grammar->TopLevelStatementMatcher().StartMatch(state);
	REQUIRE(process);
	REQUIRE(process_allocator.SizeInBytes() > 0);
	process.reset();
	process_allocator.Reset();
	REQUIRE(process_allocator.SizeInBytes() == 0);
}

TEST_CASE("Grammar changes expose structured metadata", "[api][grammar_extension]") {
	auto add_rule = GrammarChange::AddRule("TrackedRule <- 'tracked'");
	REQUIRE(add_rule.Type() == GrammarChangeType::ADD_RULE);
	REQUIRE(add_rule.RuleName() == "TrackedRule");
	REQUIRE(add_rule.Definition() == "TrackedRule <- 'tracked'");

	auto add_choice = GrammarChange::AddChoice("TrackedRule", "'choice'");
	REQUIRE(add_choice.Type() == GrammarChangeType::ADD_CHOICE);
	REQUIRE(add_choice.RuleName() == "TrackedRule");
	REQUIRE(add_choice.Definition() == "'choice'");
}

TEST_CASE("Grammar choices support cursor placement", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("CursorRule <- 'first' / 'last'");
	grammar.AddChoice("CursorRule", "'second'", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "first";
	});
	grammar.PrependChoice("CursorRule", "'third'", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "last";
	});

	vector<string> choices;
	auto rule = grammar.GetRule("CursorRule");
	REQUIRE(rule);
	for (auto &expression : rule->recipe.expression.children) {
		if (expression.type == PEGExpression::Type::LITERAL) {
			choices.push_back(expression.text.GetString());
		}
	}
	REQUIRE(choices == vector<string> {"first", "second", "third", "last"});
}

TEST_CASE("Grammar choices can be replaced", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("CursorRule <- 'first' / 'second' / 'last'");
	grammar.ReplaceChoice("CursorRule", "'replacement'", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "second";
	});

	auto rule = grammar.GetRule("CursorRule");
	REQUIRE(rule);
	REQUIRE(rule->recipe.expression.type == PEGExpression::Type::CHOICE);
	REQUIRE(rule->recipe.expression.children.size() == 3);
	REQUIRE(rule->recipe.expression.children[0].text.GetString() == "first");
	REQUIRE(rule->recipe.expression.children[1].text.GetString() == "replacement");
	REQUIRE(rule->recipe.expression.children[2].text.GetString() == "last");

	REQUIRE_THROWS(grammar.ReplaceChoice("CursorRule", "'replacement'", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "missing";
	}));

	auto non_choice_grammar = ParsedGrammar::Parse("NonChoiceRule <- 'only'");
	REQUIRE_THROWS(
	    non_choice_grammar.ReplaceChoice("NonChoiceRule", "'replacement'", [](const PEGExpression &expression) {
		    return expression.type == PEGExpression::Type::LITERAL;
	    }));
}

TEST_CASE("Grammar choices can be removed", "[api][grammar_extension]") {
	auto grammar = ParsedGrammar::Parse("CursorRule <- 'first' / 'second' / 'last'");
	grammar.RemoveChoice("CursorRule", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "second";
	});

	auto rule = grammar.GetRule("CursorRule");
	REQUIRE(rule);
	REQUIRE(rule->recipe.expression.type == PEGExpression::Type::CHOICE);
	REQUIRE(rule->recipe.expression.children.size() == 2);
	REQUIRE(rule->recipe.expression.children[0].text.GetString() == "first");
	REQUIRE(rule->recipe.expression.children[1].text.GetString() == "last");

	REQUIRE_THROWS(grammar.RemoveChoice("CursorRule", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "missing";
	}));

	grammar.RemoveChoice("CursorRule", [](const PEGExpression &expression) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == "first";
	});
	REQUIRE(rule->recipe.expression.type == PEGExpression::Type::LITERAL);
	REQUIRE(rule->recipe.expression.text.GetString() == "last");
}

class OverrideDefaultTerminalRule final : public GrammarExtension {
public:
	OverrideDefaultTerminalRule()
	    : GrammarExtension("default_terminal_rule", "Add a terminal rule override for identifier") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddTerminalRuleOverride("identifier", [](const PEGKeywordHelper &) {
			return make_uniq<KeywordMatcher>("replacement", KeywordInfo(0, ' '));
		}));
		return changes;
	}
};

TEST_CASE("Default terminal rule overrides are registered before additions", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	GrammarExtension::Register(*db.instance, make_shared_ptr<OverrideDefaultTerminalRule>());
	REQUIRE_FAIL(con.Query("SET active_grammar_extensions = ['default_terminal_rule']"));
}

TEST_CASE("The parser cache only holds the base grammar", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("SELECT 1"));
	auto base_grammar = CompiledGrammar::Get(*con.context);
	REQUIRE(base_grammar == CompiledGrammar::Get(*con.context));

	RegisterGrammarExtensionTestSyntax(*db.instance);
	REQUIRE(base_grammar == CompiledGrammar::Get(*con.context));
	ActivateGrammarExtensionTestSyntax(con);
	CheckGrammarExtensionTestSyntax(con);
	auto extension_grammar = CompiledGrammar::Get(*con.context);
	REQUIRE(extension_grammar == CompiledGrammar::Get(*con.context));
}

TEST_CASE("Active grammar extensions are cached on their connection", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection enabled(db);
	Connection disabled(db);

	auto base_grammar = CompiledGrammar::Get(*disabled.context);
	ActivateGrammarExtensionTestSyntax(enabled);
	CheckGrammarExtensionTestSyntax(enabled);
	REQUIRE_FAIL(disabled.Query("ANSWER"));
	CheckGrammarExtensionTestSyntax(enabled);
	ActiveGrammarExtensionsSetting::SetLocal(*enabled.context, Value::LIST(LogicalType::VARCHAR, vector<Value> {}));
	REQUIRE_FAIL(enabled.Query("ANSWER"));
	REQUIRE(base_grammar == CompiledGrammar::Get(*enabled.context));
}

TEST_CASE("Parser options retain their compiled grammar", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection con(db);
	ActivateGrammarExtensionTestSyntax(con);

	Parser context_parser(*con.context);
	REQUIRE_NOTHROW(context_parser.ParseQuery("ANSWER"));
	REQUIRE(context_parser.statements.size() == 1);
	auto &context_select = context_parser.statements[0]->Cast<SelectStatement>().node->Cast<SelectNode>();
	REQUIRE(context_select.select_list[0]->GetExpressionClass() == ExpressionClass::CONSTANT);

	auto options = ParserOptions::Builtin();
	options.compiled_grammar = CompiledGrammar::Get(*con.context);
	REQUIRE(options.compiled_grammar == CompiledGrammar::Get(*con.context));
	options.extensions = nullptr;

	Parser parser(std::move(options));
	REQUIRE_NOTHROW(parser.ParseQuery("ANSWER"));
	REQUIRE(parser.statements.size() == 1);

	// Without the extension, a bare ANSWER is not a statement.
	auto base_parser = Parser::GetBuiltinParser();
	REQUIRE_THROWS(base_parser.ParseQuery("ANSWER"));
}

TEST_CASE("Runtime grammar rules get IDs past the built-in range", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	Connection con(db);
	ActivateGrammarExtensionTestSyntax(con);
	auto grammar = CompiledGrammar::Get(*con.context);

	// a built-in rule keeps its generated ID, also when an extension modifies it
	auto select_atom = grammar->GetRule("SelectAtom");
	REQUIRE(select_atom);
	REQUIRE(select_atom->rule_id == PEGRuleId::SelectAtom);
	REQUIRE(grammar->GetRule(PEGRuleId::SelectAtom).get() == select_atom.get());
	REQUIRE(string(PEGRuleIdToString(PEGRuleId::SelectAtom)) == "SelectAtom");
	REQUIRE(PEGRuleIdFromString("selectatom") == PEGRuleId::SelectAtom);

	// rules added at runtime get distinct dynamic IDs that resolve back to the rule
	auto value_rule = grammar->GetRule("GrammarExtensionTestValue");
	auto atom_rule = grammar->GetRule("GrammarExtensionTestAtom");
	REQUIRE(value_rule);
	REQUIRE(atom_rule);
	REQUIRE(value_rule->rule_id >= PEGRuleId::BUILTIN_COUNT);
	REQUIRE(atom_rule->rule_id >= PEGRuleId::BUILTIN_COUNT);
	REQUIRE(value_rule->rule_id != atom_rule->rule_id);
	// runtime IDs follow the rule names, independent of the rule map's iteration order
	REQUIRE(value_rule->rule_id > atom_rule->rule_id);
	auto recompiled = CompiledGrammar::Create(*con.context, {"extension_test_value", "extension_test_atom"});
	REQUIRE(recompiled->GetRule("GrammarExtensionTestValue")->rule_id == value_rule->rule_id);
	REQUIRE(recompiled->GetRule("GrammarExtensionTestAtom")->rule_id == atom_rule->rule_id);
	// parameterized rules are compiled like any other rule
	REQUIRE(grammar->GetRule(PEGRuleId::List));
	REQUIRE(grammar->GetRule(value_rule->rule_id).get() == value_rule.get());
	REQUIRE(grammar->GetRule(atom_rule->rule_id).get() == atom_rule.get());
	REQUIRE(PEGRuleIdToString(value_rule->rule_id) == nullptr);
	REQUIRE(PEGRuleIdFromString("GrammarExtensionTestValue") == PEGRuleId::INVALID);

	// dynamic IDs are only meaningful within the grammar that assigned them
	auto base_grammar = CompiledGrammar::DefaultGrammar();
	REQUIRE(!base_grammar->GetRule("GrammarExtensionTestValue"));
	auto base_rule = base_grammar->GetRule(value_rule->rule_id);
	REQUIRE((!base_rule || base_rule->name != value_rule->name));
	REQUIRE(!base_grammar->GetRule(PEGRuleId::INVALID));
	REQUIRE(!base_grammar->GetRule(static_cast<PEGRuleId>(1u << 30)));
	REQUIRE(base_grammar->GetRule(PEGRuleId::SelectAtom));
}

class AddInvalidGrammarExtensionTestRule final : public GrammarExtension {
public:
	AddInvalidGrammarExtensionTestRule() : GrammarExtension("invalid_grammar_extension", "Invalid grammar extension") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule("GrammarExtensionInvalid <- GrammarExtensionMissingRule"));
		return changes;
	}
};

TEST_CASE("Invalid Grammar extensions fail grammar compilation", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterGrammarExtensionTestSyntax(*db.instance);
	GrammarExtension::Register(*db.instance, make_shared_ptr<AddInvalidGrammarExtensionTestRule>());
	ActivateGrammarExtensionTestSyntax(con);
	auto result = con.Query("SET active_grammar_extensions = ['invalid_grammar_extension']");
	REQUIRE_FAIL(result);
	CheckGrammarExtensionTestSyntax(con);
	auto setting = con.Query("SELECT current_setting('active_grammar_extensions')")->Collection().GetValue(0, 0);
	REQUIRE(ListValue::GetChildren(setting).size() == 2);
}

TEST_CASE("Grammar extensions that fail to compile do not evict cached grammars", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	std::atomic<idx_t> compilations(0);
	for (idx_t i = 0; i < ParserCache::MAX_CACHED_EXTENSION_MATCHERS; i++) {
		GrammarExtension::Register(
		    *db.instance, make_shared_ptr<CountingSevenGrammarExtension>("counted_" + to_string(i), compilations));
	}
	GrammarExtension::Register(*db.instance, make_shared_ptr<AddInvalidGrammarExtensionTestRule>());
	for (idx_t i = 0; i < ParserCache::MAX_CACHED_EXTENSION_MATCHERS; i++) {
		Connection con(db);
		REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['counted_" + to_string(i) + "']"));
	}
	REQUIRE(compilations == ParserCache::MAX_CACHED_EXTENSION_MATCHERS);

	// the cache is full, but the least recently used grammar stays cached when compiling a new one fails
	Connection invalid_con(db);
	REQUIRE_FAIL(invalid_con.Query("SET active_grammar_extensions = ['invalid_grammar_extension']"));
	Connection con(db);
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['counted_0']"));
	RequireSeven(con);
	REQUIRE(compilations == ParserCache::MAX_CACHED_EXTENSION_MATCHERS);
}

class SuppressSuggestionsTestStatement final : public GrammarExtension {
public:
	explicit SuppressSuggestionsTestStatement(bool suppress_suggestions)
	    : GrammarExtension(suppress_suggestions ? "suppressed_test_statement" : "suggested_test_statement",
	                       "Grammar extension test statement"),
	      suppress_suggestions(suppress_suggestions) {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule("GrammarExtensionTestStatement <- 'GRAMMAREXTENSIONTESTKEYWORD'",
		                                         nullptr, suppress_suggestions));
		changes.push_back(GrammarChange::AddChoice("Statement", "GrammarExtensionTestStatement"));
		return changes;
	}

private:
	bool suppress_suggestions;
};

static vector<string> GetStatementSuggestions(ClientContext &context) {
	auto compiled_grammar = CompiledGrammar::Get(context);
	vector<MatcherToken> tokens {MatcherToken("", 0, TokenType::END_OF_INPUT_AUTOCOMPLETE)};
	TokenIterator token_iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator parse_allocator;
	idx_t max_token_index = 0;
	ArenaAllocator process_allocator(Allocator::DefaultAllocator());
	MatchContext match_context(suggestions, parse_allocator, process_allocator, max_token_index,
	                           MatchMode::RECOGNIZE_ONLY, IdentifierCaseMode::PRESERVE_CASE);
	MatchState state(token_iterator, match_context);
	compiled_grammar->ProgramMatcher().MatchParseResult(state);
	vector<string> result;
	for (auto &suggestion : suggestions) {
		result.push_back(StringUtil::Upper(suggestion.keyword.candidate));
	}
	return result;
}

static bool HasSuggestion(const vector<string> &suggestions, const string &keyword) {
	return std::find(suggestions.begin(), suggestions.end(), keyword) != suggestions.end();
}

TEST_CASE("Grammar extension rules can suppress autocomplete suggestions", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<SuppressSuggestionsTestStatement>(false));
	GrammarExtension::Register(*db.instance, make_shared_ptr<SuppressSuggestionsTestStatement>(true));
	Connection con(db);

	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['suggested_test_statement']"));
	auto suggested = GetStatementSuggestions(*con.context);
	REQUIRE(HasSuggestion(suggested, "SELECT"));
	REQUIRE(HasSuggestion(suggested, "GRAMMAREXTENSIONTESTKEYWORD"));

	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['suppressed_test_statement']"));
	auto suppressed = GetStatementSuggestions(*con.context);
	REQUIRE(HasSuggestion(suppressed, "SELECT"));
	REQUIRE_FALSE(HasSuggestion(suppressed, "GRAMMAREXTENSIONTESTKEYWORD"));
}

TEST_CASE("Parse result source positions retain independent optional full-width values", "[api][grammar_extension]") {
	vector<optional_idx> positions {optional_idx(),
	                                idx_t(0),
	                                idx_t(17),
	                                idx_t(QueryLocation::INVALID_OFFSET) - 1,
	                                idx_t(QueryLocation::INVALID_OFFSET),
	                                NumericLimits<idx_t>::Maximum()};
	for (auto offset : positions) {
		for (auto length : positions) {
			ParseResult result(ParseResultType::INVALID, offset, length);
			REQUIRE(result.GetOffset() == offset);
			REQUIRE(result.GetLength() == length);
		}
	}
}

TEST_CASE("Parse result source extents preserve unknown and out-of-range positions", "[api][grammar_extension]") {
	ParseResult child(ParseResultType::INVALID, 20, 5);

	SECTION("Enclosing a child gives an unknown extent a known length") {
		ParseResult parent(ParseResultType::INVALID, 10);
		REQUIRE_FALSE(parent.GetLength().IsValid());
		REQUIRE(parent.GetLocation() == QueryLocation(10, 0));
		parent.EncloseChild(child);
		REQUIRE(parent.GetOffset() == optional_idx(10));
		REQUIRE(parent.GetLength() == optional_idx(15));
		REQUIRE(parent.GetLocation() == QueryLocation(10, 15));
	}
	SECTION("An unknown start is not inferred from a child") {
		ParseResult parent(ParseResultType::INVALID, optional_idx());
		parent.EncloseChild(child);
		REQUIRE_FALSE(parent.GetOffset().IsValid());
		REQUIRE_FALSE(parent.GetLength().IsValid());
		REQUIRE_FALSE(parent.GetLocation().IsValid());
	}
	SECTION("An unrepresentable start retains its full-width value") {
		auto offset = NumericLimits<idx_t>::Maximum();
		ParseResult parent(ParseResultType::INVALID, offset);
		parent.EncloseChild(child);
		REQUIRE(parent.GetOffset() == optional_idx(offset));
		REQUIRE(parent.GetLength() == optional_idx(5));
		REQUIRE_FALSE(parent.GetLocation().IsValid());
	}
	SECTION("An unrepresentable extent can be replaced by an enclosed child") {
		ParseResult parent(ParseResultType::INVALID, 10, NumericLimits<idx_t>::Maximum());
		REQUIRE_FALSE(parent.GetLocation().IsValid());
		parent.EncloseChild(child);
		REQUIRE(parent.GetOffset() == optional_idx(10));
		REQUIRE(parent.GetLength() == optional_idx(5));
		REQUIRE(parent.GetLocation() == QueryLocation(10, 5));
	}
}

class DerivedOptionalTailTestMatcher final : public OptionalMatcher {
public:
	explicit DerivedOptionalTailTestMatcher(Matcher &nominal, idx_t &calls_p)
	    : OptionalMatcher(nominal), child("TAIL", KeywordInfo()), calls(calls_p) {
	}
	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		calls++;
		return state.Make<GrammarExtensionTestMatchProcess>(child, state);
	}

private:
	KeywordMatcher child;
	idx_t &calls;
};

enum class EmptyTailTestVariant {
	ORDINARY,
	NAMED_OPTIONALS,
	NONCOLLAPSIBLE,
	UNNAMED_FIRST,
	EMPTY_FIRST,
	NULLABLE_TAIL,
	REQUIRED_TAIL,
	DERIVED_TAIL,
	LEADING_CHAIN
};

static vector<string> MatchEmptyTailTest(bool structural, EmptyTailTestVariant variant, MatchMode mode,
                                         const string &text, bool cursor) {
	auto grammar = CompiledGrammar::DefaultGrammar();
	CompiledGrammarRule atom_rule("Atom", nullptr), list_rule("List", nullptr), optional_rule("Optional", nullptr),
	    outer_rule("Outer", nullptr);
	KeywordMatcher atom("ANSWER", KeywordInfo());
	NumberLiteralMatcher number;
	OptionalMatcher first_optional(number), tail(number), last(number), nested(tail);
	idx_t override_calls = 0;
	DerivedOptionalTailTestMatcher derived(number, override_calls);
	if (variant != EmptyTailTestVariant::UNNAMED_FIRST) {
		atom.SetRule(atom_rule);
	}
	first_optional.SetRule(atom_rule);
	if (variant == EmptyTailTestVariant::NAMED_OPTIONALS) {
		tail.SetRule(optional_rule);
		last.SetRule(optional_rule);
	}
	if (structural) {
		first_optional.SetStructural();
		tail.SetStructural();
		last.SetStructural();
		nested.SetStructural();
	}
	ListMatcher list;
	list.SetRule(list_rule);
	if (variant != EmptyTailTestVariant::NONCOLLAPSIBLE) {
		list.SetCollapsible();
	}
	list.matchers.push_back(variant == EmptyTailTestVariant::EMPTY_FIRST ? reference<Matcher>(first_optional)
	                                                                     : reference<Matcher>(atom));
	if (variant == EmptyTailTestVariant::NULLABLE_TAIL) {
		list.matchers.push_back(nested);
	} else if (variant == EmptyTailTestVariant::REQUIRED_TAIL) {
		list.matchers.push_back(number);
	} else if (variant == EmptyTailTestVariant::DERIVED_TAIL) {
		list.matchers.push_back(derived);
	} else {
		list.matchers.push_back(tail);
	}
	list.matchers.push_back(last);
	ListMatcher outer({list, last});
	outer.SetRule(outer_rule);
	outer.SetCollapsible();
	if (structural) {
		list.SetStructural();
		outer.SetStructural();
	}
	const Matcher &root = variant == EmptyTailTestVariant::LEADING_CHAIN ? static_cast<const Matcher &>(outer) : list;
	ComputeFirstSets(outer, grammar->GetKeywordHelper().GetLiteralTable());
	list.InitializeListChain();
	outer.InitializeListChain();
	auto tokens = TokenizeFirstSetTestInput(*grammar, text);
	REQUIRE(tokens.back().type == TokenType::END_OF_INPUT);
	if (cursor) {
		tokens.back().type = TokenType::END_OF_INPUT_AUTOCOMPLETE;
	}
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	ArenaAllocator processes(Allocator::DefaultAllocator());
	idx_t max_position = 0;
	MatchContext context(suggestions, allocator, processes, max_position, mode);
	MatchState state(iterator, context);
	auto result = root.MatchParseResult(state);
	REQUIRE(processes.SizeInBytes() == 0);
	vector<string> snapshot {StringUtil::Format("%d:%llu:%llu:%llu", result.IsSuccess(),
	                                            state.token_iterator.Position(), max_position, override_calls)};
	for (auto &suggestion : suggestions) {
		snapshot.push_back(suggestion.keyword.candidate);
	}
	vector<reference<ParseResult>> pending;
	if (result.HasParseResult()) {
		pending.push_back(*result.GetParseResult());
	}
	while (!pending.empty()) {
		auto &node = pending.back().get();
		pending.pop_back();
		auto location = node.GetLocation();
		snapshot.push_back(StringUtil::Format("%s:%s:%s:%d:%llu:%llu", ParseResultToString(node.type), node.Name(),
		                                      node.GetRule() ? node.GetRule()->name : string(), node.collapsed,
		                                      location.offset, location.length));
		if (node.type == ParseResultType::LIST) {
			for (auto &child : node.Cast<ListParseResult>().GetChildren()) {
				pending.push_back(child);
			}
		} else if (node.type == ParseResultType::OPTIONAL) {
			auto &optional = node.Cast<OptionalParseResult>();
			if (optional.HasResult()) {
				pending.push_back(optional.GetResult());
			}
		}
	}
	return snapshot;
}

TEST_CASE("Collapsing known-empty list tails preserves child semantics", "[api][grammar_extension]") {
	for (auto variant :
	     {EmptyTailTestVariant::ORDINARY, EmptyTailTestVariant::NAMED_OPTIONALS, EmptyTailTestVariant::NONCOLLAPSIBLE,
	      EmptyTailTestVariant::UNNAMED_FIRST, EmptyTailTestVariant::EMPTY_FIRST, EmptyTailTestVariant::NULLABLE_TAIL,
	      EmptyTailTestVariant::REQUIRED_TAIL, EmptyTailTestVariant::DERIVED_TAIL,
	      EmptyTailTestVariant::LEADING_CHAIN}) {
		CAPTURE(static_cast<int>(variant));
		for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
			for (auto cursor : {false, true}) {
				for (auto &text :
				     vector<string> {"", "ANSWER", "ANSWER 1", "ANSWER 1 2", "ANSWER TAIL", "ANSWER nope"}) {
					CAPTURE(text);
					CAPTURE(cursor);
					CAPTURE(static_cast<int>(mode));
					auto expected = MatchEmptyTailTest(false, variant, mode, text, cursor);
					auto actual = MatchEmptyTailTest(true, variant, mode, text, cursor);
					REQUIRE(actual == expected);
				}
			}
		}
	}
}

static vector<string> MatchSingleStepTest(const Matcher &matcher, MatchMode mode, const string &text, bool cursor,
                                          bool single_step) {
	vector<MatcherToken> tokens;
	idx_t offset = 0;
	for (auto &word : StringUtil::Split(text, ' ')) {
		if (!word.empty()) {
			tokens.emplace_back(word, offset, TokenType::KEYWORD);
		}
		offset += word.size() + 1;
	}
	tokens.emplace_back("", text.size(), cursor ? TokenType::END_OF_INPUT_AUTOCOMPLETE : TokenType::END_OF_INPUT);
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	ArenaAllocator processes(Allocator::DefaultAllocator());
	idx_t max_position = 0;
	MatchContext context(suggestions, allocator, processes, max_position, mode);
	MatchState state(iterator, context);
	auto result = MatcherResult::Failure();
	if (single_step) {
		state.rule = matcher.GetRule();
		auto process = matcher.StartMatch(state);
		optional<MatcherResult> child_result;
		while (true) {
			auto step = process->Resume(child_result);
			auto child = step.GetChild();
			if (!child) {
				result = step.GetResult();
				break;
			}
			child_result = child->matcher.MatchParseResult(child->state);
		}
	} else {
		result = matcher.MatchParseResult(state);
		REQUIRE(processes.SizeInBytes() == 0);
	}
	vector<string> snapshot {
	    StringUtil::Format("%d:%llu:%llu", result.IsSuccess(), state.token_iterator.Position(), max_position),
	    result.HasParseResult() ? result.GetParseResult()->ToString() : string()};
	for (auto &token : tokens) {
		snapshot.push_back(StringUtil::Format("%d", static_cast<uint8_t>(token.type)));
	}
	for (auto &suggestion : suggestions) {
		snapshot.push_back(StringUtil::Format("%s:%d:%d:%llu", suggestion.keyword.candidate,
		                                      static_cast<uint8_t>(suggestion.type), suggestion.keyword.score_bonus,
		                                      suggestion.keyword.suggestion_pos));
	}
	return snapshot;
}

TEST_CASE("Built-in matchers preserve the public single-step process interface", "[api][grammar_extension]") {
	auto compiled = CompiledGrammar::Create();
	for (auto &definition :
	     vector<string> {"Program <- 'SELECT' 'FROM'", "Program <- ('SELECT' 'FROM') / ('WHERE' 'FROM')",
	                     "Program <- 'SELECT' / 'FROM' / 'WHERE'", "Program <- ('SELECT' 'FROM')?",
	                     "Program <- ('SELECT' 'FROM')+"}) {
		auto grammar = ParsedGrammar::Parse(definition);
		auto rules = CompileTestProgramRule(grammar);
		MatcherAllocator allocator;
		MatcherFactory factory(allocator, grammar, rules, compiled->GetKeywordHelper(), {});
		auto &root = factory.CreateRootMatcher("Program").Cast<ListMatcher>();
		vector<reference<Matcher>> matchers {root};
		for (auto &child : root.matchers) {
			matchers.push_back(child);
		}
		for (auto &matcher : matchers) {
			for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
				for (auto cursor : {false, true}) {
					for (auto &text :
					     vector<string> {"", "SELECT", "SELECT FROM", "SELECT FROM SELECT FROM", "WHERE FROM", "X"}) {
						CAPTURE(definition);
						CAPTURE(text);
						CAPTURE(cursor);
						REQUIRE(MatchSingleStepTest(matcher, mode, text, cursor, true) ==
						        MatchSingleStepTest(matcher, mode, text, cursor, false));
					}
				}
			}
		}
	}
}

class ForwardingListTestMatcher final : public ListMatcher {
public:
	explicit ForwardingListTestMatcher(idx_t &starts_p) : starts(starts_p) {
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override {
		starts++;
		return ListMatcher::StartMatch(state);
	}

private:
	idx_t &starts;
};

TEST_CASE("Derived matchers can forward to built-in processes through deep heap frames", "[api][grammar_extension]") {
	CompiledGrammarRule rule("Forwarded", nullptr);
	MatchProcessLifetimeState lifetime;
	lifetime.depth = 1;
	lifetime.create_result = true;
	NestedTestMatcher leaf(lifetime);
	idx_t starts = 0;
	vector<unique_ptr<ForwardingListTestMatcher>> lists;
	for (idx_t i = 0; i < 4096; i++) {
		auto list = make_uniq<ForwardingListTestMatcher>(starts);
		list->SetRule(rule);
		list->matchers.push_back(lists.empty() ? reference<Matcher>(leaf) : reference<Matcher>(*lists.back()));
		lists.push_back(std::move(list));
	}
	for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
		vector<MatcherToken> tokens;
		TokenIterator iterator(tokens);
		vector<MatcherSuggestion> suggestions;
		ParseResultAllocator allocator;
		ArenaAllocator processes(Allocator::DefaultAllocator());
		reference<uint64_t> guard(*processes.Make<uint64_t>(0x123456789abcdef0));
		auto parent_bytes = processes.SizeInBytes();
		idx_t max_position = 0;
		MatchContext context(suggestions, allocator, processes, max_position, mode);
		MatchState state(iterator, context);
		MatchStack stack;
		lifetime.throw_at_leaf = true;
		starts = 0;
		REQUIRE_THROWS_WITH(stack.Execute({*lists.back(), state}), Catch::Contains("Nested matcher test failure"));
		REQUIRE(starts == lists.size());
		REQUIRE(lifetime.active == 0);
		REQUIRE(processes.SizeInBytes() == parent_bytes);
		REQUIRE(guard.get() == 0x123456789abcdef0);

		lifetime.throw_at_leaf = false;
		starts = 0;
		auto result = stack.Execute({*lists.back(), state});
		REQUIRE(result.IsSuccess());
		REQUIRE(starts == lists.size());
		REQUIRE(lifetime.active == 0);
		REQUIRE(lifetime.state_valid);
		REQUIRE(processes.SizeInBytes() == parent_bytes);
		REQUIRE(guard.get() == 0x123456789abcdef0);
		REQUIRE(result.HasParseResult() == (mode == MatchMode::BUILD_PARSE_RESULT));
		if (result.HasParseResult()) {
			auto node = result.GetParseResult();
			for (idx_t i = 0; i < lists.size(); i++) {
				REQUIRE(node->GetRule().get() == &rule);
				auto children = node->Cast<ListParseResult>().GetChildren();
				REQUIRE(children.size() == 1);
				node = children[0].get();
			}
			REQUIRE(node->Name() == "nested result");
		}
	}
}

TEST_CASE("A root process whose constructor throws leaves the process arena where it was", "[api][grammar_extension]") {
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator allocator;
	idx_t max_token_index = 0;
	ArenaAllocator processes(Allocator::DefaultAllocator());
	MatchContext context(suggestions, allocator, processes, max_token_index);
	MatchState state(iterator, context);
	MatchProcessLifetimeState lifetime;
	lifetime.depth = 1;
	lifetime.throw_in_constructor = true;
	ArenaNestedTestMatcher matcher(lifetime);
	processes.Make<uint64_t>(0);
	auto parent_bytes = processes.SizeInBytes();
	MatchStack stack;
	REQUIRE_THROWS_WITH(stack.Execute({matcher, state}), Catch::Contains("Nested process constructor failure"));
	REQUIRE(lifetime.active == 0);
	REQUIRE(processes.SizeInBytes() == parent_bytes);
}

TEST_CASE("Packrat cache preserves entries across indexed and fallback growth", "[api][grammar_extension]") {
	MatcherAllocator matchers;
	auto &first = matchers.Allocate(make_uniq<NumberLiteralMatcher>());
	auto &second = matchers.Allocate(make_uniq<NumberLiteralMatcher>());
	first.SetPackratMemoized();
	second.SetPackratMemoized();
	ArenaAllocator arena(Allocator::DefaultAllocator());
	ParserPackratCache cache(arena, 100, 1100);
	IdentifierParseResult result("cached", optional_idx(123), optional_idx(6));
	ParserPackratEntry original;
	original.success = true;
	original.token_index_after = NumericLimits<idx_t>::Maximum();
	original.max_token_index_seen = NumericLimits<idx_t>::Maximum() - 1;
	original.result = &result;
	cache.Store(first, 100, original);
	auto pinned = cache.Lookup(first, 100);
	REQUIRE(pinned);

	ParserPackratEntry failure;
	failure.token_index_after = 101;
	failure.max_token_index_seen = 102;
	cache.Store(second, 100, failure);
	for (idx_t position = 0; position < 2200; position++) {
		cache.Store(first, position, failure);
	}
	cache.Store(first, NumericLimits<idx_t>::Maximum(), failure);
	auto retained = cache.Lookup(first, 100);
	REQUIRE(retained.get() == pinned.get());
	REQUIRE(retained->success);
	REQUIRE(retained->token_index_after == original.token_index_after);
	REQUIRE(retained->max_token_index_seen == original.max_token_index_seen);
	REQUIRE(retained->result.get() == &result);
	for (auto position : {idx_t(0), idx_t(99), idx_t(1099), idx_t(1100), NumericLimits<idx_t>::Maximum()}) {
		auto entry = cache.Lookup(first, position);
		REQUIRE(entry);
		REQUIRE_FALSE(entry->success);
		REQUIRE(entry->token_index_after == failure.token_index_after);
		REQUIRE(entry->max_token_index_seen == failure.max_token_index_seen);
		REQUIRE_FALSE(entry->result);
	}
	auto other_matcher = cache.Lookup(second, 100);
	REQUIRE(other_matcher);
	REQUIRE_FALSE(other_matcher->success);
	REQUIRE_FALSE(cache.Lookup(second, 101));
}

TEST_CASE("Packrat cache accepts empty and reversed index ranges", "[api][grammar_extension]") {
	MatcherAllocator matchers;
	auto &matcher = matchers.Allocate(make_uniq<NumberLiteralMatcher>());
	matcher.SetPackratMemoized();
	for (auto range : {pair<idx_t, idx_t> {0, 0}, pair<idx_t, idx_t> {100, 100}, pair<idx_t, idx_t> {200, 100}}) {
		ArenaAllocator arena(Allocator::DefaultAllocator());
		ParserPackratCache cache(arena, range.first, range.second);
		ParserPackratEntry value;
		value.success = true;
		value.token_index_after = NumericLimits<idx_t>::Maximum();
		for (auto position : {idx_t(0), idx_t(100), idx_t(200), NumericLimits<idx_t>::Maximum()}) {
			REQUIRE_FALSE(cache.Lookup(matcher, position));
			cache.Store(matcher, position, value);
			auto entry = cache.Lookup(matcher, position);
			REQUIRE(entry);
			REQUIRE(entry->success);
			REQUIRE(entry->token_index_after == value.token_index_after);
		}
	}
}
class GroupKeywordTestMatcher final : public KeywordMatcher {
public:
	explicit GroupKeywordTestMatcher(const string &word_p) : KeywordMatcher(word_p, KeywordInfo()), word(word_p) {
	}
	void InitializeFirstSet(MatcherFirstSet &first, const GrammarLiteralTable &table) const override {
		auto literal = table.Lookup(word).LiteralId();
		REQUIRE(literal != 0);
		first.AddLiteral(literal);
	}
	MatcherResult MatchAtomic(MatchState &state) const override {
		if (should_throw) {
			throw InvalidInputException("group leaf failure");
		}
		return KeywordMatcher::MatchAtomic(state);
	}

	bool should_throw = false;

private:
	string word;
};

TEST_CASE("Prepared list groups preserve entry boundaries, fallbacks and allocator moves", "[api][grammar_extension]") {
	CompiledGrammarRule atom_rule("Atom", nullptr), inner_rule("Inner", nullptr), middle_rule("Middle", nullptr),
	    outer_rule("Outer", nullptr);
	GroupKeywordTestMatcher atom("SELECT"), b("FROM"), c("WHERE"), d("LIMIT");
	atom.SetRule(atom_rule);
	OptionalMatcher optional_b(b), optional_c(c), optional_d(d);
	for (auto optional : {&optional_b, &optional_c, &optional_d}) {
		optional->SetStructural();
	}
	MatcherAllocator allocator;
	auto &inner = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	auto &middle = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	auto &outer = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	inner.SetRule(inner_rule);
	middle.SetRule(middle_rule);
	outer.SetRule(outer_rule);
	vector<reference<ListMatcher>> lists {inner, middle, outer};
	for (auto &list : lists) {
		list.get().SetStructural();
		list.get().SetCollapsible();
	}
	inner.matchers = {atom, optional_b};
	middle.matchers = {inner, optional_c};
	outer.matchers = {middle, optional_d};
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto &table = grammar->GetKeywordHelper().GetLiteralTable();
	ComputeFirstSets(outer, table);
	auto snapshots = [&]() {
		vector<vector<string>> result;
		for (auto &entry : lists) {
			for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
				for (auto cursor : {false, true}) {
					for (auto single_step : {false, true}) {
						for (auto &text : vector<string> {"", "SELECT", "SELECT FROM", "SELECT WHERE", "SELECT LIMIT",
						                                  "SELECT FROM WHERE LIMIT", "SELECT X", "X"}) {
							result.push_back(MatchSingleStepTest(entry, mode, text, cursor, single_step));
						}
					}
				}
			}
		}
		return result;
	};
	auto expected = snapshots();
	allocator.InitializeListChains();
	REQUIRE(outer.GetPreparedChain());
	REQUIRE(outer.GetPreparedChain() == inner.GetPreparedChain());
	REQUIRE(middle.GetPreparedChain() == inner.GetPreparedChain());
	REQUIRE(outer.GetPreparedChain()->lists.size() == 3);
	REQUIRE(snapshots() == expected);

	auto moved = std::move(allocator);
	REQUIRE(snapshots() == expected);
	moved.InitializeListChains();
	REQUIRE(outer.GetPreparedChain()->lists.size() == 3);
	REQUIRE(snapshots() == expected);

	SECTION("A shared child stays in the group of its longest parent chain") {
		auto &other = moved.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
		other.SetStructural();
		other.SetCollapsible();
		other.matchers = {inner, optional_d};
		ComputeFirstSets(other, table);
		vector<vector<string>> other_expected;
		auto other_snapshots = [&]() {
			vector<vector<string>> result;
			for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
				for (auto &text : vector<string> {"", "SELECT", "SELECT FROM", "SELECT LIMIT", "SELECT FROM LIMIT",
				                                  "SELECT WHERE", "X"}) {
					result.push_back(MatchSingleStepTest(other, mode, text, false, false));
				}
			}
			return result;
		};
		other_expected = other_snapshots();
		moved.InitializeListChains();
		REQUIRE(outer.GetPreparedChain());
		REQUIRE(outer.GetPreparedChain()->lists.size() == 3);
		REQUIRE(inner.GetPreparedChain() == outer.GetPreparedChain());
		// the second parent's chain ends before the shared child
		REQUIRE_FALSE(other.GetPreparedChain());
		REQUIRE(snapshots() == expected);
		REQUIRE(other_snapshots() == other_expected);
	}
	SECTION("Changing a tail invalidates the old group before rebuilding") {
		middle.matchers[1] = c;
		for (auto &list : lists) {
			list.get().InitializeListChain();
		}
		ComputeFirstSets(outer, table);
		expected = snapshots();
		moved.InitializeListChains();
		for (auto &list : lists) {
			REQUIRE_FALSE(list.get().GetPreparedChain());
		}
		REQUIRE(snapshots() == expected);
	}
}

TEST_CASE("Prepared list groups do not collapse to a present named prefix", "[api][grammar_extension]") {
	// Program <- Middle 'WHERE'?   Middle <- 'NOT'? Inner   Inner <- Atom 'FROM'?   Atom <- 'SELECT'
	CompiledGrammarRule atom_rule("Atom", nullptr), prefix_rule("Prefix", nullptr), inner_rule("Inner", nullptr),
	    middle_rule("Middle", nullptr), outer_rule("Program", nullptr);
	GroupKeywordTestMatcher atom("SELECT"), not_keyword("NOT"), from_keyword("FROM"), where_keyword("WHERE");
	atom.SetRule(atom_rule);
	OptionalMatcher optional_not(not_keyword), optional_from(from_keyword), optional_where(where_keyword);
	for (auto optional : {&optional_not, &optional_from, &optional_where}) {
		optional->SetStructural();
	}
	// the prefix carries a rule, so its result passes the named-result guard of the collapse
	optional_not.SetRule(prefix_rule);
	MatcherAllocator allocator;
	auto &inner = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	auto &middle = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	auto &outer = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
	inner.SetRule(inner_rule);
	middle.SetRule(middle_rule);
	outer.SetRule(outer_rule);
	vector<reference<ListMatcher>> lists {inner, middle, outer};
	for (auto &list : lists) {
		list.get().SetStructural();
		list.get().SetCollapsible();
	}
	inner.matchers = {atom, optional_from};
	middle.matchers = {optional_not, inner};
	outer.matchers = {middle, optional_where};
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto &table = grammar->GetKeywordHelper().GetLiteralTable();
	ComputeFirstSets(outer, table);
	auto snapshots = [&]() {
		vector<vector<string>> result;
		for (auto &entry : lists) {
			for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
				for (auto cursor : {false, true}) {
					for (auto single_step : {false, true}) {
						for (auto &text :
						     vector<string> {"", "SELECT", "NOT SELECT", "NOT SELECT FROM", "NOT SELECT WHERE",
						                     "NOT SELECT FROM WHERE", "NOT", "NOT X", "SELECT FROM WHERE", "X"}) {
							result.push_back(MatchSingleStepTest(entry, mode, text, cursor, single_step));
						}
					}
				}
			}
		}
		return result;
	};
	auto expected = snapshots();
	allocator.InitializeListChains();
	REQUIRE(outer.GetPreparedChain());
	REQUIRE(outer.GetPreparedChain()->lists.size() == 3);
	REQUIRE(middle.GetChainChildIndex() == 1);
	// the present prefix must not stand in for the group: both tokens are consumed
	auto prepared = MatchSingleStepTest(outer, MatchMode::BUILD_PARSE_RESULT, "NOT SELECT", false, false);
	REQUIRE(prepared[0] == "1:2:2");
	REQUIRE(snapshots() == expected);
}

TEST_CASE("An optional repetition matches in one frame as it does in two", "[api][grammar_extension]") {
	// Program <- 'SELECT' 'FROM'* 'WHERE'?
	GroupKeywordTestMatcher select("SELECT"), from("FROM"), where("WHERE");
	RepeatMatcher repeat(from);
	repeat.SetStructural();
	OptionalMatcher optional_repeat(repeat), optional_where(where);
	optional_repeat.SetStructural();
	optional_where.SetStructural();
	ListMatcher program;
	program.SetStructural();
	program.matchers = {select, optional_repeat, optional_where};
	auto grammar = CompiledGrammar::DefaultGrammar();
	ComputeFirstSets(program, grammar->GetKeywordHelper().GetLiteralTable());

	for (auto mode : {MatchMode::BUILD_PARSE_RESULT, MatchMode::RECOGNIZE_ONLY}) {
		for (auto cursor : {false, true}) {
			for (auto &text : vector<string> {"", "FROM", "FROM FROM FROM", "WHERE", "FROM WHERE", "X"}) {
				INFO("optional repetition, input '" << text << "', cursor " << cursor);
				// stepping the optional through its process runs the optional and the repetition as two frames
				auto two_frames = MatchSingleStepTest(optional_repeat, mode, text, cursor, true);
				REQUIRE(MatchSingleStepTest(optional_repeat, mode, text, cursor, false) == two_frames);
			}
			for (auto &text : vector<string> {"SELECT", "SELECT FROM", "SELECT FROM FROM WHERE", "SELECT WHERE",
			                                  "SELECT FROM X", "FROM"}) {
				INFO("program, input '" << text << "', cursor " << cursor);
				auto stepped = MatchSingleStepTest(program, mode, text, cursor, true);
				REQUIRE(MatchSingleStepTest(program, mode, text, cursor, false) == stepped);
			}
		}
	}
}

TEST_CASE("Deep prepared list groups keep success and exception state on the heap", "[api][grammar_extension]") {
	CompiledGrammarRule rule("GroupLeaf", nullptr);
	GroupKeywordTestMatcher atom("SELECT");
	atom.SetRule(rule);
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto &table = grammar->GetKeywordHelper().GetLiteralTable();
	ComputeFirstSets(atom, table);
	MatcherAllocator allocator;
	optional_ptr<ListMatcher> root;
	for (idx_t i = 0; i < 4096; i++) {
		auto &list = allocator.Allocate(make_uniq<ListMatcher>()).Cast<ListMatcher>();
		list.SetStructural();
		list.SetCollapsible();
		list.SetRule(rule);
		list.matchers.push_back(root ? reference<Matcher>(*root) : reference<Matcher>(atom));
		// A one-child list has exactly its child's FIRST set; avoid quadratic test setup.
		list.first_set = atom.first_set;
		root = list;
	}
	allocator.InitializeListChains();
	REQUIRE(root->GetPreparedChain());
	REQUIRE(root->GetPreparedChain()->lists.size() == 4096);
	vector<MatcherToken> tokens {MatcherToken("SELECT", 0, TokenType::KEYWORD)};
	TokenIterator iterator(tokens);
	vector<MatcherSuggestion> suggestions;
	ParseResultAllocator results;
	ArenaAllocator processes(Allocator::DefaultAllocator());
	auto &guard = *processes.Make<uint64_t>(0x123456789abcdef0);
	auto parent_bytes = processes.SizeInBytes();
	idx_t max_position = 0;
	MatchContext context(suggestions, results, processes, max_position);
	MatchStack stack;
	for (auto fail : {true, false}) {
		atom.should_throw = fail;
		MatchState state(iterator, context);
		if (fail) {
			REQUIRE_THROWS_WITH(stack.Execute({*root, state}), Catch::Contains("group leaf failure"));
		} else {
			auto result = stack.Execute({*root, state});
			REQUIRE(result.IsSuccess());
			REQUIRE(result.HasParseResult());
			REQUIRE(result.GetParseResult()->GetRule().get() == &rule);
			REQUIRE(result.GetParseResult()->collapsed);
			REQUIRE(state.token_iterator.Position() == 1);
		}
		REQUIRE(processes.SizeInBytes() == parent_bytes);
		REQUIRE(guard == 0x123456789abcdef0);
	}
}

TEST_CASE("Generated list finalization validates its tree before consuming child results", "[api][grammar_extension]") {
	static const TransformFrameOps ops {"NameListValidation", [](PEGTransformer &, GeneratedTransformProcess &) {},
	                                    PEGTransformerFactory::FinalizeNameListTrampoline};
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto options = ParserOptions::Builtin();
	vector<MatcherToken> tokens;
	TokenIterator iterator(tokens);
	ArenaAllocator transform_results(Allocator::DefaultAllocator());
	PEGTransformer transformer(transform_results, iterator, options, *grammar);
#ifdef DUCKDB_CRASH_ON_ASSERT
	// Malformed trees intentionally raise InternalException, which aborts in this mode.
	constexpr idx_t shape_count = 2;
#else
	constexpr idx_t shape_count = 6;
#endif
	for (idx_t shape = 0; shape < shape_count; shape++) {
		INFO("List shape: " << shape);
		ParseResultAllocator results;
		ArenaAllocator temporary(Allocator::DefaultAllocator());
		auto children = [&](std::initializer_list<reference<ParseResult>> input) {
			arena_vector<reference<ParseResult>> collected(temporary);
			for (auto &child : input) {
				collected.push_back(child);
			}
			return results.MakeChildren(collected);
		};
		auto list = [&](std::initializer_list<reference<ParseResult>> input) -> ParseResult & {
			return *results.Make<ListParseResult>(children(input), nullptr, optional_idx());
		};
		IdentifierParseResult first("alpha", optional_idx()), second("beta", optional_idx());
		const string comma = ",";
		KeywordParseResult punctuation(comma, optional_idx());
		OptionalParseResult absent;
		auto &pair = shape == 3 ? list({punctuation}) : list({punctuation, second});
		auto repeated_child = shape == 2 ? reference<ParseResult>(second) : reference<ParseResult>(pair);
		auto repeat = results.Make<RepeatParseResult>(children({repeated_child}), optional_idx());
		OptionalParseResult tail(repeat, optional_idx());
		auto &body = shape == 4   ? list({first})
		             : shape == 5 ? list({first, second})
		             : shape == 0 ? list({first, absent})
		                          : list({first, tail});
		auto &parens = list({punctuation, body, punctuation});
		auto &root = list({parens});
		GeneratedTransformProcess process(transformer, {root}, ops);
		process.ReserveChildSlots(2);
		process.SetChildResult(0, transformer.MakeResult<Identifier>("alpha"));
		process.SetChildResult(1, transformer.MakeResult<Identifier>("beta"));
		if (shape >= 2) {
			REQUIRE_THROWS_WITH(PEGTransformerFactory::FinalizeNameListTrampoline(transformer, process),
			                    Catch::Contains("Failed to cast parse result") ||
			                        Catch::Contains("Child index out of bounds"));
			REQUIRE(process.GetResult<Identifier>(0) == Identifier("alpha"));
			REQUIRE(process.GetResult<Identifier>(1) == Identifier("beta"));
		} else {
			auto finalized = PEGTransformerFactory::FinalizeNameListTrampoline(transformer, process);
			auto values = TryGetTransformResult<vector<string>>(*finalized);
			REQUIRE(values);
			vector<string> expected {"alpha"};
			if (shape == 1) {
				expected.push_back("beta");
			}
			REQUIRE(*values == expected);
		}
	}
}

//! SOURCE_TEXT (<select>) returns the select's text as written, which only the query text itself still contains.
class SourceTextTransformProcess final : public TransformProcess {
public:
	SourceTextTransformProcess(PEGTransformer &transformer_p, ParseResult &parse_result_p)
	    : transformer(transformer_p), parse_result(parse_result_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		auto source = transformer.token_iterator.Source();
		if (!source) {
			throw InternalException("SOURCE_TEXT needs the query text");
		}
		auto &list = parse_result.Cast<ListParseResult>();
		auto open = list.GetChild(1).GetOffset().GetIndex() + 1;
		auto close = list.GetChild(3).GetOffset().GetIndex();
		auto select_node = make_uniq<SelectNode>();
		select_node->select_list.push_back(ConstantExpression::String(source->substr(open, close - open)));
		select_node->from_table = make_uniq<EmptyTableRef>();
		unique_ptr<SQLStatement> statement = make_uniq<SelectStatement>();
		statement->Cast<SelectStatement>().node = std::move(select_node);
		return TransformStep::Complete(transformer.MakeResult<unique_ptr<SQLStatement>>(std::move(statement)));
	}

private:
	PEGTransformer &transformer;
	ParseResult &parse_result;
};

class SourceTextGrammarExtension final : public GrammarExtension {
public:
	SourceTextGrammarExtension() : GrammarExtension("source_text", "SOURCE_TEXT (<select>)") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule(
		    "SourceTextStatement <- 'SOURCE_TEXT' '(' SelectStatementInternal ')'",
		    [](PEGTransformer &transformer, ParseResult &parse_result) -> arena_ptr<TransformProcess> {
			    return transformer.MakeProcess<SourceTextTransformProcess>(transformer, parse_result);
		    }));
		changes.push_back(GrammarChange::PrependChoice("Statement", "SourceTextStatement"));
		return changes;
	}
};

TEST_CASE("Grammar extension transforms can read the query text", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	GrammarExtension::Register(*db.instance, make_shared_ptr<SourceTextGrammarExtension>());
	REQUIRE_NO_FAIL(*con.Query("SET active_grammar_extensions = ['source_text']"));

	const string body = "SELECT 42 /* kept */\n-- also kept\n";
	auto result = con.Query("/* leading */ SOURCE_TEXT (" + body + ")");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0) == Value(body));
}

TEST_CASE("The parser's tokens keep the literal info the tokenizer cached", "[api][grammar_extension]") {
	auto grammar = CompiledGrammar::DefaultGrammar();
	auto &table = grammar->GetKeywordHelper().GetLiteralTable();
	const string sql = "SELECT a.b, 42, 'text', \"quoted\" FROM tbl WHERE x <= 1.5e3 AND y::INT IN (1, 2);";
	// the owning iterator is what Parser::ParseQuery matches on: a word the tokenizer looked up is not looked up again
	ParserTokenizerBehavior behavior(sql);
	grammar->GetTokenizer().TokenizeInput(behavior);
	TokenIterator iterator(behavior);
	REQUIRE(iterator.Size() > 20);
	idx_t words = 0;
	for (idx_t i = 0; i < iterator.Size(); i++) {
		auto &token = iterator.GetToken(i);
		const bool quoted = !token.text.empty() && token.text[0] == '"';
		if (token.type != TokenType::KEYWORD && (token.type != TokenType::IDENTIFIER || quoted)) {
			continue;
		}
		INFO("token " << i << ": " << token.text);
		REQUIRE(token.HasLiteralInfo(table));
		words++;
	}
	REQUIRE(words == 11);
	// a borrowed token vector may have been edited by its owner, so its cache is dropped
	auto borrowed = TokenizeFirstSetTestInput(*grammar, sql);
	TokenIterator borrowing_iterator(borrowed);
	REQUIRE_FALSE(borrowing_iterator.GetToken(0).HasLiteralInfo(table));
	REQUIRE(borrowed[0].GetLiteralInfo(table).LiteralId() == table.Lookup("SELECT").LiteralId());
}

class MemoryLimitGrammarExtension final : public GrammarExtension {
public:
	MemoryLimitGrammarExtension() : GrammarExtension("memory_limit_test", "ARENA_MEMORY") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(GrammarChange::AddRule(
		    "ArenaMemoryStatement <- 'ARENA_MEMORY'",
		    [this](PEGTransformer &transformer, ParseResult &) -> arena_ptr<TransformProcess> {
			    transform_calls++;
			    auto &buffer_manager = transformer.options.context->GetBufferManager();
			    transformer.GetAllocator().Allocate(buffer_manager.GetMaxMemory());
			    throw InternalException("Transform arena allocation unexpectedly exceeded the memory limit");
		    }));
		changes.push_back(GrammarChange::PrependChoice("Statement", "ArenaMemoryStatement"));
		return changes;
	}

	mutable idx_t transform_calls = 0;
};

TEST_CASE("Top-level transform arenas honor the database memory limit", "[api][grammar_extension]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto extension = make_shared_ptr<MemoryLimitGrammarExtension>();
	GrammarExtension::Register(*db.instance, extension);
	REQUIRE_NO_FAIL(con.Query("SET active_grammar_extensions=['memory_limit_test']"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='16MB'"));
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
	const auto memory_before = buffer_manager.GetUsedMemory();
	for (idx_t attempt = 0; attempt < 2; attempt++) {
		auto result = con.Query("ARENA_MEMORY");
		REQUIRE(result->HasError());
		REQUIRE(result->GetErrorType() == ExceptionType::OUT_OF_MEMORY);
		REQUIRE(extension->transform_calls == attempt + 1);
		REQUIRE(buffer_manager.GetUsedMemory() == memory_before);
		REQUIRE_NO_FAIL(con.Query("SELECT 42"));
	}
	Parser parser(*con.context);
	REQUIRE_THROWS_MATCHES(
	    parser.ParseQuery("ARENA_MEMORY"), std::exception,
	    ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("While parsing SQL: failed to allocate data")));
}

//===--------------------------------------------------------------------===//
// Sequence checks of grammar extensions
//===--------------------------------------------------------------------===//
namespace {

class SequenceCheckTestTransformProcess final : public TransformProcess {
public:
	explicit SequenceCheckTestTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		auto statement = make_uniq<SelectStatement>();
		auto select_node = make_uniq<SelectNode>();
		select_node->select_list.push_back(ConstantExpression::Integer(42));
		select_node->from_table = make_uniq<EmptyTableRef>();
		statement->node = std::move(select_node);
		return TransformStep::Complete(transformer.MakeResult<unique_ptr<SelectStatement>>(std::move(statement)));
	}

private:
	PEGTransformer &transformer;
};

arena_ptr<TransformProcess> StartSequenceCheckTestTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<SequenceCheckTestTransformProcess>(transformer);
}

//! Consumes an identifier, '.' and a number, and describes its first two tokens accurately
class IdentifierDotNumberMatcher final : public AtomicMatcher {
public:
	IdentifierDotNumberMatcher() : AtomicMatcher(MatcherType::VARIABLE) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto first = state.token_iterator.Current();
		auto second = state.token_iterator.Peek(1);
		auto third = state.token_iterator.Peek(2);
		if (!first || !second || !third || !(first->token_class & MatcherTokenClass::IDENTIFIER) ||
		    second->text != "." || !(third->token_class & MatcherTokenClass::NUMBER)) {
			return MatcherResult::Failure();
		}
		auto start_offset = optional_idx(first->offset);
		auto length = optional_idx(third->offset + third->length - first->offset);
		state.token_iterator.Advance(3);
		return state.AllocateParseResult<IdentifierParseResult>(string("triple"), start_offset, length);
	}
	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return SuggestionType::MANDATORY;
	}
	string ToString() const override {
		return "IDENTIFIER_DOT_NUMBER";
	}
	void InitializeFirstSet(MatcherFirstSet &first_set, const GrammarLiteralTable &table) const override {
		first_set.class_mask = MatcherTokenClass::IDENTIFIER;
		first_set.one = MatcherTokenSet();
		first_set.second = MatcherTokenSet();
		first_set.second.AddLiteral(table.Lookup(".").LiteralId());
	}
};

//! Consumes the tokens the predicates accept, one each
template <class... PREDICATES>
MatcherResult MatchProbeTokens(MatchState &state, PREDICATES... predicates) {
	const vector<std::function<bool(const MatcherToken &)>> accepts {predicates...};
	auto start_offset = state.token_iterator.Current() ? state.token_iterator.Current()->offset : 0;
	idx_t end_offset = start_offset;
	for (idx_t i = 0; i < accepts.size(); i++) {
		auto token = state.token_iterator.Peek(i);
		if (!token || !accepts[i](*token)) {
			return MatcherResult::Failure();
		}
		end_offset = token->offset + token->length;
	}
	state.token_iterator.Advance(accepts.size());
	state.UpdateMaxTokenIndex();
	return state.AllocateParseResult<IdentifierParseResult>(string("probe"), optional_idx(start_offset),
	                                                        optional_idx(end_offset - start_offset));
}

std::function<bool(const MatcherToken &)> HasProbeClass(uint8_t token_class) {
	return [=](const MatcherToken &token) {
		return (token.token_class & token_class) != 0;
	};
}

std::function<bool(const MatcherToken &)> HasProbeText(const string &text) {
	return [=](const MatcherToken &token) {
		return token.text == text;
	};
}

//! Derived from a built-in matcher, consumes an identifier, '.' and a number
class DerivedIdentifierMatcher final : public IdentifierMatcher {
public:
	explicit DerivedIdentifierMatcher(const PEGKeywordHelper &helper)
	    : IdentifierMatcher(SuggestionState::SUGGEST_COLUMN_NAME, helper) {
	}
	MatcherResult MatchAtomic(MatchState &state) const override {
		return MatchProbeTokens(state, HasProbeClass(MatcherTokenClass::IDENTIFIER), HasProbeText("."),
		                        HasProbeClass(MatcherTokenClass::NUMBER));
	}
	void InitializeFirstSet(MatcherFirstSet &first_set, const GrammarLiteralTable &table) const override {
		first_set.class_mask = MatcherTokenClass::IDENTIFIER;
		first_set.second.AddLiteral(table.Lookup(".").LiteralId());
	}
};

//! Derived from a built-in matcher, keeps its sets and consumes two strings and a number
class DerivedStringMatcher final : public StringLiteralMatcher {
public:
	MatcherResult MatchAtomic(MatchState &state) const override {
		return MatchProbeTokens(state, HasProbeClass(MatcherTokenClass::STRING),
		                        HasProbeClass(MatcherTokenClass::STRING), HasProbeClass(MatcherTokenClass::NUMBER));
	}
};

//! Derived from a built-in matcher, keeps its sets and consumes a number and a string
class DerivedNumberMatcher final : public NumberLiteralMatcher {
public:
	MatcherResult MatchAtomic(MatchState &state) const override {
		return MatchProbeTokens(state, HasProbeClass(MatcherTokenClass::NUMBER),
		                        HasProbeClass(MatcherTokenClass::STRING));
	}
};

//! Derived from a built-in matcher, keeps its sets and consumes an identifier and ')'
class DerivedDottedNameMatcher final : public DottedNameMatcher {
public:
	MatcherResult MatchAtomic(MatchState &state) const override {
		return MatchProbeTokens(state, HasProbeClass(MatcherTokenClass::IDENTIFIER), HasProbeText(")"));
	}
};

enum class ProbeToken { OPEN_BRACKET, OPTIONAL_PARENTHESIS };

//! Consumes one token: '(' or '[', or a '(' when there is one
class SingleTokenProbeMatcher final : public AtomicMatcher {
public:
	explicit SingleTokenProbeMatcher(ProbeToken probe_token_p)
	    : AtomicMatcher(MatcherType::VARIABLE), probe_token(probe_token_p) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto token = state.token_iterator.Current();
		if (!token) {
			return MatcherResult::Failure();
		}
		bool matches = false;
		switch (probe_token) {
		case ProbeToken::OPEN_BRACKET:
			matches = token->text == "(" || token->text == "[";
			break;
		case ProbeToken::OPTIONAL_PARENTHESIS:
			matches = token->text == "(";
			break;
		}
		auto start_offset = optional_idx(token->offset);
		if (!matches) {
			if (probe_token != ProbeToken::OPTIONAL_PARENTHESIS) {
				return MatcherResult::Failure();
			}
			return state.AllocateParseResult<IdentifierParseResult>(string("probe"), start_offset, optional_idx(0));
		}
		auto length = optional_idx(token->length);
		state.token_iterator.Advance(1);
		return state.AllocateParseResult<IdentifierParseResult>(string("probe"), start_offset, length);
	}
	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return SuggestionType::MANDATORY;
	}
	string ToString() const override {
		return "SINGLE_TOKEN_PROBE";
	}
	void InitializeFirstSet(MatcherFirstSet &first_set, const GrammarLiteralTable &table) const override {
		switch (probe_token) {
		case ProbeToken::OPEN_BRACKET:
			first_set.AddLiteral(table.Lookup("(").LiteralId());
			first_set.AddLiteral(table.Lookup("[").LiteralId());
			break;
		case ProbeToken::OPTIONAL_PARENTHESIS:
			first_set.AddLiteral(table.Lookup("(").LiteralId());
			first_set.nullable = true;
			break;
		}
		first_set.SetSingleToken();
	}
	bool FirstSetsListAllTokens() const override {
		return true;
	}

private:
	ProbeToken probe_token;
};

//! Adds rules and makes the last one the first alternative of SelectAtom; the statement it matches is SELECT 42.
//! The first rule is matched by custom_matcher when there is one, and unreserved_keyword becomes one if it is not empty
class SequenceCheckTestExtension final : public GrammarExtension {
public:
	SequenceCheckTestExtension(vector<string> rules_p, terminal_rule_matcher_factory_t custom_matcher_p,
	                           string unreserved_keyword_p)
	    : GrammarExtension("sequence_check_test", "Sequence check test"), rules(std::move(rules_p)),
	      custom_matcher(std::move(custom_matcher_p)), unreserved_keyword(std::move(unreserved_keyword_p)) {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		for (auto &rule : rules) {
			changes.push_back(GrammarChange::AddRule(rule, StartSequenceCheckTestTransform));
		}
		if (custom_matcher) {
			auto &terminal = rules.front();
			changes.push_back(
			    GrammarChange::AddTerminalRuleOverride(terminal.substr(0, terminal.find(' ')), custom_matcher));
		}
		if (!unreserved_keyword.empty()) {
			changes.push_back(GrammarChange::AddChoice("UnreservedKeyword", "'" + unreserved_keyword + "'"));
		}
		auto &atom = rules.back();
		changes.push_back(GrammarChange::PrependChoice("SelectAtom", atom.substr(0, atom.find(' '))));
		return changes;
	}

private:
	vector<string> rules;
	terminal_rule_matcher_factory_t custom_matcher;
	string unreserved_keyword;
};

unique_ptr<Matcher> CreateTripleMatcher(const PEGKeywordHelper &) {
	return make_uniq<IdentifierDotNumberMatcher>();
}

unique_ptr<Matcher> CreateDerivedIdentifierMatcher(const PEGKeywordHelper &helper) {
	return make_uniq<DerivedIdentifierMatcher>(helper);
}

unique_ptr<Matcher> CreateDerivedStringMatcher(const PEGKeywordHelper &) {
	return make_uniq<DerivedStringMatcher>();
}

unique_ptr<Matcher> CreateDerivedNumberMatcher(const PEGKeywordHelper &) {
	return make_uniq<DerivedNumberMatcher>();
}

unique_ptr<Matcher> CreateDerivedDottedNameMatcher(const PEGKeywordHelper &) {
	return make_uniq<DerivedDottedNameMatcher>();
}

unique_ptr<Matcher> CreateOpenBracketMatcher(const PEGKeywordHelper &) {
	return make_uniq<SingleTokenProbeMatcher>(ProbeToken::OPEN_BRACKET);
}

unique_ptr<Matcher> CreateOptionalParenthesisMatcher(const PEGKeywordHelper &) {
	return make_uniq<SingleTokenProbeMatcher>(ProbeToken::OPTIONAL_PARENTHESIS);
}

//! The value the statement returns with the rules active, or its error
string QueryWithSequenceCheckTestRules(vector<string> rules, const string &sql,
                                       terminal_rule_matcher_factory_t custom_matcher = nullptr,
                                       const string &unreserved_keyword = "") {
	DuckDB db(nullptr);
	GrammarExtension::Register(*db.instance, make_shared_ptr<SequenceCheckTestExtension>(
	                                             std::move(rules), std::move(custom_matcher), unreserved_keyword));
	Connection con(db);
	auto set_result = con.Query("SET active_grammar_extensions = ['sequence_check_test']");
	if (set_result->HasError()) {
		return set_result->GetError();
	}
	auto result = con.Query(sql);
	if (result->HasError()) {
		return result->GetError();
	}
	return result->Collection().GetValue(0, 0).ToString();
}

} // namespace

TEST_CASE("Sequence checks accept the statements of grammar extensions", "[api][grammar_extension]") {
	SECTION("A string that a failed alternative matched as a name is still a string") {
		REQUIRE(
		    QueryWithSequenceCheckTestRules({"ProbeStrGood <- 'PROBESTR' ReservedIdentifier StringLiteral 'PROBEEND'",
		                                     "ProbeStrAttempt <- 'PROBESTR' TableName TableName EndOfInput",
		                                     "ProbeStrAtom <- ProbeStrAttempt / ProbeStrGood"},
		                                    "PROBESTR foo 'x' PROBEEND") == "42");
	}
	SECTION("A matcher of an extension can consume tokens its FIRST and SECOND sets do not list") {
		REQUIRE(QueryWithSequenceCheckTestRules(
		            {"ProbeTriple <- 'PROBETRIPLE'", "ProbeAtAtom <- 'PROBEAT' ProbeTriple StringLiteral"},
		            "PROBEAT a . 42 'x'", CreateTripleMatcher) == "42");
	}
	SECTION("A literal that is a number is not consumed as a number of the prefix") {
		REQUIRE(QueryWithSequenceCheckTestRules(
		            {"ProbeNumPrefix <- 'PROBENUM' NumberLiteral", "ProbeNumAtom <- ProbeNumPrefix '1'"},
		            "PROBENUM 2 1") == "42");
	}
	SECTION("A bracket of another kind inside a bracket pair") {
		REQUIRE(QueryWithSequenceCheckTestRules(
		            {"ProbeBrPrefix <- 'PROBEBR' '(' ']' ')'", "ProbeBrAtom <- ProbeBrPrefix StringLiteral"},
		            "PROBEBR ( ] ) 'x'") == "42");
	}
	SECTION("Brackets of two kinds that nest are skipped as one pair") {
		const vector<string> rules {"ProbeNestPrefix <- 'PROBENEST' '(' '[' Identifier ']' ')'",
		                            "ProbeNestAtom <- ProbeNestPrefix StringLiteral"};
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBENEST ( [ foo ] ) 'x'") == "42");
		REQUIRE_THAT(QueryWithSequenceCheckTestRules(rules, "PROBENEST ( [ foo ] ) 1"),
		             Catch::Contains("syntax error at or near \"1\""));
	}
	SECTION("A matcher that consumes a bracket of either kind") {
		const vector<string> rules {"ProbeOpen <- 'PROBEOPEN'", "ProbeOpenDecoy <- 'PROBEOB' 'PROBEOBX'? '(' 'DECOY'",
		                            "ProbeOpenSeq <- 'PROBEOB' ProbeOpen StringLiteral 'PROBEEND'",
		                            "ProbeOpenChoice <- ProbeOpenDecoy / ProbeOpenSeq"};
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEOB ( 'x' PROBEEND", CreateOpenBracketMatcher) == "42");
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEOB [ 'x' PROBEEND", CreateOpenBracketMatcher) == "42");
	}
	SECTION("A matcher that consumes a bracket only when there is one") {
		const vector<string> rules {"ProbeNOpen <- 'PROBENOPEN'", "ProbeNDecoy <- 'PROBEO' 'DECOY'",
		                            "ProbeNSeq <- 'PROBEO' ProbeNOpen Identifier ')' StringLiteral",
		                            "ProbeNChoice <- ProbeNDecoy / ProbeNSeq"};
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEO foo ) 'x'", CreateOptionalParenthesisMatcher) == "42");
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEO ( foo ) 'x'", CreateOptionalParenthesisMatcher) == "42");
	}
	SECTION("A literal that is a quoted identifier is consumed as an identifier of the prefix") {
		REQUIRE(QueryWithSequenceCheckTestRules({"ProbeQuoteSel <- 'SELECT' ColId '\"foo\"' 'FROM' ColId"},
		                                        "SELECT bar \"foo\" FROM t") == "42");
	}
	SECTION("A literal that is a dollar-quoted string is consumed as a string of the prefix") {
		REQUIRE(QueryWithSequenceCheckTestRules(
		            {"ProbeDollarDecoy <- 'PROBED' 'PROBEDX'? StringLiteral StringLiteral 'DECOY'",
		             "ProbeDollarSeq <- 'PROBED' StringLiteral '$$x$$' NumberLiteral",
		             "ProbeDollarChoice <- ProbeDollarDecoy / ProbeDollarSeq"},
		            "PROBED 'one' $$x$$ 1") == "42");
	}
	SECTION("Rules that refer back to themselves never match") {
		REQUIRE(QueryWithSequenceCheckTestRules({"ProbeDead <- ProbeDead"}, "SELECT 1") == "1");
		REQUIRE(QueryWithSequenceCheckTestRules({"ProbeCycA <- ProbeCycB", "ProbeCycB <- ProbeCycA"}, "SELECT 1") ==
		        "1");
		REQUIRE(QueryWithSequenceCheckTestRules({"ProbeLeft <- ProbeLeft 'PROBEX'"}, "SELECT 1") == "1");
	}
	SECTION("A leading choice with an alternative that refers back to its rule") {
		const vector<string> rules {"ProbeCycOk <- ('PROBEX' / ProbeCycOk / 'PROBEX' 'PROBEY') 'PROBEZ'",
		                            "ProbeCycOther <- 'PROBEX' 'PROBEY' 'PROBEW'",
		                            "ProbeCycOkAtom <- ProbeCycOk / ProbeCycOther"};
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEX PROBEY PROBEW") == "42");
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEX PROBEZ") == "42");
	}
	SECTION("Leading choices of two rules that refer to each other") {
		const vector<string> rules {"ProbeMutA <- ('PROBEX' / ProbeMutB / 'PROBEX' 'PROBEY') 'PROBEZ'",
		                            "ProbeMutB <- ('PROBEX' / ProbeMutA / 'PROBEX' 'PROBEY') 'PROBEV'",
		                            "ProbeMutOther <- 'PROBEX' 'PROBEY' 'PROBEW'",
		                            "ProbeMutAtom <- ProbeMutA / ProbeMutOther"};
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEX PROBEY PROBEW") == "42");
		REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBEX PROBEZ") == "42");
	}
	SECTION("The error of a statement is where it is without the checks") {
		// the tail check skips the sequence at the number, the sequence itself fails at the second name
		REQUIRE_THAT(
		    QueryWithSequenceCheckTestRules({"ProbeStrAtom <- 'PROBESTR' ReservedIdentifier StringLiteral 'PROBEEND'"},
		                                    "PROBESTR foo bar 1 'x' PROBEEND"),
		    Catch::Contains("syntax error at or near \"bar\""));
	}
}

TEST_CASE("A matcher derived from a built-in one can consume tokens the built-in one does not",
          "[api][grammar_extension]") {
	CHECK(QueryWithSequenceCheckTestRules(
	          {"ProbeTriple <- 'PROBETRIPLE'", "ProbeAtDecoy <- 'PROBEAT' Identifier '.' NumberLiteral EndOfInput",
	           "ProbeAtSeq <- 'PROBEAT' ProbeTriple StringLiteral", "ProbeAtChoice <- ProbeAtDecoy / ProbeAtSeq"},
	          "PROBEAT a . 42 'x'", CreateDerivedIdentifierMatcher) == "42");
	CHECK(QueryWithSequenceCheckTestRules(
	          {"ProbeDStr <- 'PROBEDSTR'", "ProbeDDecoy <- 'PROBEDERIVED' StringLiteral StringLiteral EndOfInput",
	           "ProbeDSeq <- 'PROBEDERIVED' ProbeDStr 'PROBEEND'", "ProbeDChoice <- ProbeDDecoy / ProbeDSeq"},
	          "PROBEDERIVED 'a' 'b' 42 PROBEEND", CreateDerivedStringMatcher) == "42");
	CHECK(QueryWithSequenceCheckTestRules(
	          {"ProbeDP <- 'PROBEDPRULE'", "ProbeDPDecoy <- 'PROBEDP' '(' Identifier ')' ')' EndOfInput",
	           "ProbeDPSeq <- 'PROBEDP' '(' ProbeDP ')' 'PROBEX'", "ProbeDPChoice <- ProbeDPDecoy / ProbeDPSeq"},
	          "PROBEDP ( a ) ) PROBEX", CreateDerivedDottedNameMatcher) == "42");
}

TEST_CASE("A matcher derived from a one-token matcher can consume more tokens", "[api][grammar_extension]") {
	const string sql = "PROBEN 7 'x' PROBEEND";
	// in a leading choice
	CHECK(QueryWithSequenceCheckTestRules({"ProbeNumX <- 'PROBENUMX'",
	                                       "ProbeNInner <- (ProbeNumX / 'PROBEA' StringLiteral) 'PROBEEND'",
	                                       "ProbeNSeq <- 'PROBEN' ProbeNInner"},
	                                      sql, CreateDerivedNumberMatcher) == "42");
	// among the leading elements that fix the later tokens
	CHECK(QueryWithSequenceCheckTestRules(
	          {"ProbeNumX <- 'PROBENUMX'", "ProbeNDecoy <- 'PROBEN' NumberLiteral StringLiteral EndOfInput",
	           "ProbeNSeq <- 'PROBEN' ProbeNumX 'PROBEEND'", "ProbeNChoice <- ProbeNDecoy / ProbeNSeq"},
	          sql, CreateDerivedNumberMatcher) == "42");
}

TEST_CASE("A keyword that is spelled like a number is consumed as a number", "[api][grammar_extension]") {
	const vector<string> rules {"ProbeNumKwPrefix <- 'PROBENUM' NumberLiteral",
	                            "ProbeNumKwDecoy <- 'PROBENUM' NumberLiteral NumberLiteral EndOfInput",
	                            "ProbeNumKwGood <- ProbeNumKwPrefix '1' StringLiteral",
	                            "ProbeNumKwAtom <- ProbeNumKwDecoy / ProbeNumKwGood"};
	REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBENUM 2 1 'x'") == "42");
	REQUIRE(QueryWithSequenceCheckTestRules(rules, "PROBENUM 2 1 'x'", nullptr, "1") == "42");
}

TEST_CASE("Nested leading choices that share alternatives", "[api][grammar_extension]") {
	auto NestedRules = [](idx_t levels) {
		vector<string> rules {"ProbeR0 <- 'PROBEX' 'PROBEY' 'PROBEV'"};
		for (idx_t level = 1; level <= levels; level++) {
			auto below = "ProbeR" + to_string(level - 1);
			rules.push_back("ProbeR" + to_string(level) + " <- (" + below + " / " + below + ") 'PROBEZ'");
		}
		auto top = "ProbeR" + to_string(levels);
		rules.push_back("ProbeDagAtom <- (" + top + " / 'PROBEX' 'PROBEQ' / 'PROBEX' 'PROBEY') 'PROBEW'");
		return rules;
	};
	// one evaluation per path through the levels would never finish
	REQUIRE(QueryWithSequenceCheckTestRules(NestedRules(40), "PROBEX PROBEQ PROBEW") == "42");
	// the third token rejects the shared alternative, at more levels than one check evaluates
	REQUIRE(QueryWithSequenceCheckTestRules(NestedRules(8), "PROBEX PROBEY PROBEW") == "42");
	REQUIRE(QueryWithSequenceCheckTestRules(NestedRules(2), "PROBEX PROBEY PROBEV PROBEZ PROBEZ PROBEW") == "42");
}

TEST_CASE("A name that a failed alternative matched is still a part of a dotted name", "[api][grammar_extension]") {
	REQUIRE(QueryWithSequenceCheckTestRules(
	            {"ProbeB1 <- 'PROBEK' ColumnName EndOfInput 'PROBEX'", "ProbeB2 <- 'PROBEK' Identifier 'PROBEX'",
	             "ProbeB3 <- 'PROBEK' DottedName", "ProbeBAtom <- ProbeB1 / ProbeB2 / ProbeB3"},
	            "PROBEK foo.bar") == "42");
	REQUIRE(QueryWithSequenceCheckTestRules({"ProbeKTry <- 'PROBEK' ColumnName EndOfInput",
	                                         "ProbeKDot <- 'PROBEK' DottedName", "ProbeKAtom <- ProbeKTry / ProbeKDot"},
	                                        "PROBEK foo.bar") == "42");
}

TEST_CASE("A string that a failed alternative matched as a name continues a string", "[api][grammar_extension]") {
	REQUIRE(QueryWithSequenceCheckTestRules({"ProbeCTry <- 'PROBEC' TableName TableName EndOfInput",
	                                         "ProbeCStr <- 'PROBEC' StringLiteral 'PROBEEND'",
	                                         "ProbeCAtom <- ProbeCTry / ProbeCStr"},
	                                        "PROBEC 'a'\n'b' PROBEEND") == "42");
}
