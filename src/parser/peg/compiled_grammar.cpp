#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/parser/peg/matcher_factory.hpp"
#include "duckdb/parser/peg/keyword_helper/parsed_grammar_keyword_helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/parser/grammar_extension.hpp"

#include <algorithm>

namespace duckdb {

CompiledGrammar::CompiledGrammar(MatcherAllocator &&allocator_p, unique_ptr<PEGKeywordHelper> &&keyword_helper_p,
                                 unique_ptr<Tokenizer> &&tokenizer_p, compiled_rules_map_t &&rules_p,
                                 const Matcher &program_matcher, const Matcher &top_level_statement_matcher)
    : allocator(std::move(allocator_p)), keyword_helper(std::move(keyword_helper_p)), tokenizer(std::move(tokenizer_p)),
      rules(std::move(rules_p)), program_matcher(program_matcher),
      top_level_statement_matcher(top_level_statement_matcher) {
	rules_by_id.resize(static_cast<idx_t>(PEGRuleId::BUILTIN_COUNT));
	vector<reference<CompiledGrammarRule>> runtime_rules;
	for (auto &entry : rules) {
		auto &rule = *entry.second;
		rule.rule_id = PEGRuleIdFromString(rule.name);
		if (rule.rule_id == PEGRuleId::INVALID) {
			runtime_rules.push_back(rule);
			continue;
		}
		rules_by_id[static_cast<idx_t>(rule.rule_id)] = rule;
	}
	// the rule map has no stable order, so sort by name to assign the same runtime IDs to the same rule set
	std::sort(runtime_rules.begin(), runtime_rules.end(),
	          [](const reference<CompiledGrammarRule> &a, const reference<CompiledGrammarRule> &b) {
		          return StringUtil::CILessThan(a.get().name, b.get().name);
	          });
	for (auto &rule : runtime_rules) {
		rule.get().rule_id = static_cast<PEGRuleId>(rules_by_id.size());
		rules_by_id.push_back(rule.get());
	}
}

static void ValidateParsedGrammarRoots(const ParsedGrammar &grammar) {
	if (!grammar.GetRule("Program")) {
		throw InvalidInputException("Grammar is missing required root rule 'Program'");
	}
	if (!grammar.GetRule("TopLevelStatement")) {
		throw InvalidInputException("Grammar is missing required root rule 'TopLevelStatement'");
	}
}

static void CheckReference(const ParsedGrammar &grammar, const ParsedGrammarRule &parsed_rule,
                           const PEGExpression &expression) {
	do {
		if (expression.type != PEGExpression::Type::REFERENCE &&
		    expression.type != PEGExpression::Type::FUNCTION_CALL) {
			break;
		}
		if (expression.type == PEGExpression::Type::REFERENCE && parsed_rule.recipe.parameters.count(expression.text)) {
			break;
		}
		if (StringUtil::CIEquals(expression.text.GetString(), "EndOfInput")) {
			break;
		}
		if (!grammar.GetRule(expression.text.GetString())) {
			throw InvalidInputException("Grammar rule '%s' references missing rule '%s'", parsed_rule.name,
			                            expression.text.GetString());
		}
	} while (false);
	for (auto &child : expression.children) {
		CheckReference(grammar, parsed_rule, child);
	}
}

terminal_rule_overrides_t ParsedGrammar::BuildTerminalRuleOverrides(const PEGKeywordHelper &keyword_helper) const {
	terminal_rule_overrides_t overrides;
	//===--------------------------------------------------------------------===//
	// START GENERATED RULE OVERRIDES
	//===--------------------------------------------------------------------===//
	AddTerminalRuleOverride(overrides, "Identifier",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedIdentifier",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(overrides, "BareColLabel",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_BARE_LABEL, keyword_helper));
	AddTerminalRuleOverride(overrides, "CatalogName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_CATALOG_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "SchemaName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_SCHEMA_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedSchemaName",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_SCHEMA_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "TableName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_TABLE_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedTableName",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_TABLE_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "ColumnName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_COLUMN_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedColumnName",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_COLUMN_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "IndexName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedIndexName",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(overrides, "SequenceName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(
	    overrides, "FunctionName",
	    make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME, keyword_helper));
	AddTerminalRuleOverride(
	    overrides, "ReservedFunctionName",
	    make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedKeyword",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(overrides, "TableFunctionName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_TABLE_FUNCTION_NAME, keyword_helper));
	AddTerminalRuleOverride(
	    overrides, "ReservedTableFunctionName",
	    make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_TABLE_FUNCTION_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "TypeName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_TYPE_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "ReservedTypeName",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_TYPE_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "PragmaName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_PRAGMA_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "SettingName",
	                        make_uniq<IdentifierMatcher>(SuggestionState::SUGGEST_SETTING_NAME, keyword_helper));
	AddTerminalRuleOverride(overrides, "CopyOptionName",
	                        make_uniq<ReservedIdentifierMatcher>(SuggestionState::SUGGEST_VARIABLE, keyword_helper));
	AddTerminalRuleOverride(overrides, "NumberLiteral", make_uniq<NumberLiteralMatcher>());
	AddTerminalRuleOverride(overrides, "DottedName", make_uniq<DottedNameMatcher>());
	AddTerminalRuleOverride(overrides, "StringLiteral", make_uniq<StringLiteralMatcher>());
	AddTerminalRuleOverride(overrides, "OperatorLiteral", make_uniq<OperatorMatcher>());
	AddTerminalRuleOverride(overrides, "AnyOperatorLiteral",
	                        make_uniq<OperatorMatcher>(OperatorMatcherMode::ALL_OPERATORS));
	//===--------------------------------------------------------------------===//
	// END GENERATED RULE OVERRIDES
	//===--------------------------------------------------------------------===//

	AddTerminalRuleOverride(overrides, "EndOfInput", make_uniq<EndOfInputMatcher>());
	for (auto &callback : terminal_rule_override_callbacks) {
		callback(keyword_helper, overrides);
	}
	return overrides;
}

//! Compiles the grammar. `matcher_names` are rules whose matchers are returned in `named_matchers`.
shared_ptr<CompiledGrammar> CompiledGrammar::Compile(ParsedGrammar &grammar, const vector<string> &matcher_names,
                                                     vector<reference<const Matcher>> &named_matchers) {
	ValidateParsedGrammarRoots(grammar);
	for (auto &entry : grammar.rules) {
		auto &parsed_rule = *entry.second;
		auto &expression = entry.second->recipe.expression;
		CheckReference(grammar, parsed_rule, expression);
	}

	auto keyword_helper = make_uniq<ParsedGrammarKeywordHelper>(grammar);
	auto tokenizer = make_uniq<Tokenizer>(*keyword_helper);
	compiled_rules_map_t rules;
	for (auto &entry : grammar.rules) {
		auto &rule = *entry.second;
		rules.emplace(rule.name, make_uniq<CompiledGrammarRule>(rule.name, rule.transform_process, rule.collapsible,
		                                                        rule.expression_depth, rule.suppress_suggestions));
	}

	MatcherAllocator allocator;
	auto terminal_rule_overrides = grammar.BuildTerminalRuleOverrides(*keyword_helper);
	MatcherFactory factory(allocator, grammar, rules, *keyword_helper, std::move(terminal_rule_overrides));

	auto &program_matcher = factory.CreateRootMatcher("Program");
	auto &top_level_statement_matcher = factory.GetMatcher("TopLevelStatement");
	for (auto &name : matcher_names) {
		named_matchers.push_back(factory.GetMatcher(name));
	}
	ComputeFirstSets(program_matcher, keyword_helper->GetLiteralTable());
	allocator.InitializeListChains();

	auto new_matcher = shared_ptr<CompiledGrammar>(new CompiledGrammar(std::move(allocator), std::move(keyword_helper),
	                                                                   std::move(tokenizer), std::move(rules),
	                                                                   program_matcher, top_level_statement_matcher));
	return new_matcher;
}

shared_ptr<CompiledGrammar> CompiledGrammar::Create(const vector<reference<GrammarExtension>> &grammar_extensions) {
	auto grammar = ParsedGrammar::CreateDefault();
	vector<GrammarChange> grammar_changes;
	for (auto &extension : grammar_extensions) {
		auto changes = extension.get().GetChanges();
		for (auto &change : changes) {
			change.Apply(grammar);
			grammar_changes.push_back(change);
		}
	}
	vector<reference<const Matcher>> named_matchers;
	auto result = Compile(grammar, {}, named_matchers);
	// the recovery rules are not compiled here: they are only needed once a statement fails to parse
	result->has_recovery_rules = !grammar.RecoveryRules().empty();
	result->grammar_changes = std::move(grammar_changes);
	return result;
}

namespace {

struct RecoveryRuleDefinition {
	string name;
	string message;
	//! The elements of the pattern and the index of the first element of the offending span
	vector<string> elements;
	idx_t span_begin = 0;
	bool at_statement_start = false;
	bool fallback = false;
	//! The literals the pattern can start with, if it starts with literals
	vector<string> first_literals;
	//! A helper rule has no message: it is a rule for recovery rules to reference
	bool is_helper = false;
};

//! The position of `search` in `text` outside of quoted literals
optional_idx FindUnquoted(const string &text, const string &search, idx_t start = 0) {
	bool quoted = false;
	for (idx_t i = start; i < text.size(); i++) {
		if (text[i] == '\'') {
			quoted = !quoted;
		} else if (!quoted && text.compare(i, search.size(), search) == 0) {
			return optional_idx(i);
		}
	}
	return optional_idx();
}

//! The elements of a pattern: the parts separated by spaces outside of literals and brackets. A pattern with a
//! choice at the top level is a single element.
vector<string> SplitPatternElements(const string &pattern) {
	vector<string> result;
	string current;
	idx_t depth = 0;
	bool quoted = false;
	for (auto c : pattern) {
		if (c == '\'') {
			quoted = !quoted;
		} else if (!quoted && c == '(') {
			depth++;
		} else if (!quoted && c == ')' && depth > 0) {
			depth--;
		}
		if (!quoted && depth == 0 && StringUtil::CharacterIsSpace(c)) {
			if (!current.empty()) {
				result.push_back(current);
				current.clear();
			}
			continue;
		}
		if (!quoted && depth == 0 && c == '/') {
			return {pattern};
		}
		current += c;
	}
	if (!current.empty()) {
		result.push_back(current);
	}
	return result;
}

//! The literals an element can start with, if every alternative of it starts with a literal
vector<string> ElementLiterals(string element) {
	vector<string> result;
	if (element.size() > 2 && element.front() == '(' && element.back() == ')') {
		element = element.substr(1, element.size() - 2);
	}
	idx_t start = 0;
	while (start <= element.size()) {
		auto slash = FindUnquoted(element, "/", start);
		auto end = slash.IsValid() ? slash.GetIndex() : element.size();
		auto alternative = element.substr(start, end - start);
		StringUtil::Trim(alternative);
		auto close = alternative.size() > 1 && alternative[0] == '\'' ? alternative.find('\'', 1) : string::npos;
		if (close == string::npos || close < 2) {
			return {};
		}
		// an optional or repeated literal does not have to be there
		if (close + 1 < alternative.size() && !StringUtil::CharacterIsSpace(alternative[close + 1])) {
			return {};
		}
		result.push_back(alternative.substr(1, close - 1));
		start = end + 1;
	}
	return result;
}

//! Name <- context @ offending span => "message", or Name <- pattern for a helper rule
RecoveryRuleDefinition ParseRecoveryRule(const string &definition) {
	auto arrow = FindUnquoted(definition, "<-");
	if (!arrow.IsValid()) {
		throw InvalidInputException("Recovery rule \"%s\" must have the form Name <- pattern => \"message\"",
		                            definition);
	}
	RecoveryRuleDefinition result;
	result.name = definition.substr(0, arrow.GetIndex());
	StringUtil::Trim(result.name);
	if (StringUtil::StartsWith(result.name, "fallback ")) {
		result.fallback = true;
		result.name = result.name.substr(9);
		StringUtil::Trim(result.name);
	}
	auto message_arrow = FindUnquoted(definition, "=>", arrow.GetIndex());
	string pattern;
	if (!message_arrow.IsValid()) {
		result.is_helper = true;
		pattern = definition.substr(arrow.GetIndex() + 2);
	} else {
		pattern = definition.substr(arrow.GetIndex() + 2, message_arrow.GetIndex() - arrow.GetIndex() - 2);
		auto message = definition.substr(message_arrow.GetIndex() + 2);
		StringUtil::Trim(message);
		if (message.size() < 2 || message.front() != '"' || message.back() != '"') {
			throw InvalidInputException("Recovery rule \"%s\": the message must be double-quoted", result.name);
		}
		result.message = message.substr(1, message.size() - 2);
	}
	StringUtil::Trim(pattern);
	if (result.name.empty() || pattern.empty()) {
		throw InvalidInputException("Recovery rule \"%s\" has no name or no pattern", definition);
	}
	if (result.is_helper) {
		result.elements.push_back(pattern);
		return result;
	}
	if (pattern[0] == '^') {
		result.at_statement_start = true;
		pattern = pattern.substr(1);
	}
	string context;
	string span = pattern;
	auto marker = FindUnquoted(pattern, "@");
	if (marker.IsValid()) {
		context = pattern.substr(0, marker.GetIndex());
		span = pattern.substr(marker.GetIndex() + 1);
	}
	StringUtil::Trim(context);
	StringUtil::Trim(span);
	if (span.empty()) {
		throw InvalidInputException("Recovery rule \"%s\" has no offending span", result.name);
	}
	auto context_elements = SplitPatternElements(context);
	auto span_elements = SplitPatternElements(span);
	auto &first_element = context_elements.empty() ? span_elements[0] : context_elements[0];
	result.first_literals = ElementLiterals(first_element);
	if (result.message.find('{') == string::npos) {
		// nothing refers to the parts: the context and the span are matched as a whole
		if (!context.empty()) {
			result.elements.push_back(context);
		}
		result.span_begin = result.elements.size();
		result.elements.push_back(span);
	} else {
		result.elements = context_elements;
		result.span_begin = result.elements.size();
		result.elements.insert(result.elements.end(), span_elements.begin(), span_elements.end());
	}
	return result;
}

} // namespace

optional_ptr<const RecoveryGrammar> CompiledGrammar::GetRecoveryGrammar() const {
	lock_guard<mutex> guard(recovery_lock);
	if (recovery_initialized) {
		return recovery_grammar.get();
	}
	recovery_initialized = true;
	if (!has_recovery_rules) {
		return nullptr;
	}
	try {
		// the same grammar, plus one rule per element of a recovery rule, reachable from the root so that it is
		// compiled like any other rule. This grammar is never used to parse statements.
		auto grammar = ParsedGrammar::CreateDefault();
		for (auto &change : grammar_changes) {
			change.Apply(grammar);
		}
		auto result = make_uniq<RecoveryGrammar>();
		vector<string> matcher_names;
		vector<idx_t> element_counts;
		for (auto &definition : grammar.RecoveryRules()) {
			auto parsed = ParseRecoveryRule(definition);
			if (parsed.is_helper) {
				grammar.AddRule(parsed.name + " <- " + parsed.elements[0]);
				continue;
			}
			RecoveryRule rule;
			rule.name = parsed.name;
			rule.message = parsed.message;
			rule.span_begin = parsed.span_begin;
			rule.at_statement_start = parsed.at_statement_start;
			rule.fallback = parsed.fallback;
			auto rule_index = result->rules.size();
			for (idx_t i = 0; i < parsed.elements.size(); i++) {
				auto element_name = parsed.name + "RecoveryElement" + to_string(i);
				grammar.AddRule(element_name + " <- " + parsed.elements[i]);
				matcher_names.push_back(element_name);
			}
			if (parsed.at_statement_start) {
				result->statement_start_rules.push_back(rule_index);
			} else if (parsed.first_literals.empty()) {
				result->unindexed_rules.push_back(rule_index);
			} else {
				for (auto &literal : parsed.first_literals) {
					result->rules_by_first_literal[literal].push_back(rule_index);
				}
			}
			result->rules.push_back(std::move(rule));
			element_counts.push_back(parsed.elements.size());
		}
		string root = "RecoveryRules <- ";
		for (auto &name : matcher_names) {
			if (root.back() != ' ') {
				root += " / ";
			}
			root += name;
		}
		grammar.AddRule(root);
		grammar.ReplaceRule("Program <- TopLevelStatement* RecoveryRules*");
		vector<reference<const Matcher>> matchers;
		result->grammar = Compile(grammar, matcher_names, matchers);
		idx_t matcher_index = 0;
		for (idx_t i = 0; i < result->rules.size(); i++) {
			for (idx_t k = 0; k < element_counts[i]; k++) {
				result->rules[i].elements.push_back(matchers[matcher_index++]);
			}
		}
		recovery_grammar = std::move(result);
	} catch (std::exception &ex) {
		// A recovery rule that does not compile must not turn a syntax error into a different error for users, but
		// it must not go unnoticed either: debug builds throw, and RecoveryGrammarError() reports it.
		recovery_grammar.reset();
		recovery_error = ErrorData(ex).Message();
#ifdef DEBUG
		throw InternalException("The recovery rules of the grammar do not compile: %s", recovery_error);
#endif
	}
	return recovery_grammar.get();
}

shared_ptr<CompiledGrammar> CompiledGrammar::DefaultGrammar() {
	static const NoDestructor<shared_ptr<CompiledGrammar>> grammar(Create());
	return *grammar;
}

shared_ptr<CompiledGrammar> CompiledGrammar::Create() {
	return Create({});
}

optional_ptr<const CompiledGrammarRule> CompiledGrammar::GetRule(PEGRuleId rule_id) const {
	auto index = static_cast<idx_t>(rule_id);
	if (index >= rules_by_id.size()) {
		return nullptr;
	}
	return rules_by_id[index];
}

optional_ptr<const CompiledGrammarRule> CompiledGrammar::GetRule(const string &rule_name) const {
	auto entry = rules.find(rule_name);
	if (entry == rules.end()) {
		return nullptr;
	}
	return *entry->second;
}

} // namespace duckdb
