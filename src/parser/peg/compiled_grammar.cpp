#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/parser/peg/matcher_factory.hpp"
#include "duckdb/parser/peg/keyword_helper/parsed_grammar_keyword_helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/parser/grammar_extension.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/parser/peg/matcher/list.hpp"
#include "duckdb/parser/peg/matcher/end_of_input_matcher.hpp"
#include "duckdb/parser/peg/matcher/keyword_matcher.hpp"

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

namespace {

//! Finds the clause keywords of the grammar: see CompiledGrammar::IsClauseKeyword.
//! A scope is what a clause can be moved within: a statement, or what a pair of brackets encloses (a subquery, a
//! window definition). For every scope the finder collects the literals it can start with and the keywords that
//! start an optional clause in it - without entering nested brackets, which are scopes of their own, repeated
//! elements, or the rules that make up an expression: what an operator or CASE is made of are not clauses.
class ClauseKeywordFinder {
public:
	explicit ClauseKeywordFinder(const ParsedGrammar &grammar_p) : grammar(grammar_p) {
		auto statement = grammar.GetRule("Statement");
		if (statement) {
			// every rule the statement rule refers to directly is a kind of statement
			CollectReferences(statement->recipe.expression, roots);
		}
		// the rules of an expression: what Expression refers to outside of brackets, up to a statement (a subquery)
		statement_rules.insert("Statement");
		statement_rules.insert(roots.begin(), roots.end());
		auto expression = grammar.GetRule("Expression");
		if (expression) {
			expression_rules.insert("Expression");
			CollectExpressionRules(*expression, expression->recipe.expression);
		}
	}

	//! The literals a statement can start with
	void FindStatementStarts(case_insensitive_set_t &statement_starts) {
		for (auto &root : roots) {
			auto root_rule = grammar.GetRule(root);
			if (root_rule) {
				case_insensitive_set_t active;
				FirstLiterals(*root_rule, root_rule->recipe.expression, statement_starts, active, 0);
			}
		}
	}

	//! The clause keywords of the scopes that can begin with `scope_start`: of the statements (`result`), and of what
	//! a pair of brackets encloses (`bracket_result`). The scopes that begin with something else are not looked at:
	//! a statement only asks about the scope its failing clause is in.
	void Find(const vector<string> &rule_names, const string &scope_start, case_insensitive_set_t &result,
	          case_insensitive_set_t &bracket_result) {
		for (auto &root : roots) {
			auto root_rule = grammar.GetRule(root);
			if (root_rule) {
				AddScope(*root_rule, root_rule->recipe.expression, scope_start, result);
			}
		}
		for (auto &name : rule_names) {
			auto rule = grammar.GetRule(name);
			if (rule) {
				FindBracketScopes(*rule, rule->recipe.expression, scope_start, bracket_result);
			}
		}
	}

private:
	static constexpr idx_t MAX_DEPTH = 64;

	static bool IsWord(const string &literal) {
		return !literal.empty() && (StringUtil::CharacterIsAlpha(literal[0]) || literal[0] == '_');
	}

	static bool IsLiteral(const PEGExpression &expression, const char *text) {
		return expression.type == PEGExpression::Type::LITERAL && expression.text.GetString() == text;
	}

	//! Parens(D), the rule with parameters that encloses its argument in parentheses
	bool IsBracketCall(const PEGExpression &expression) const {
		if (expression.type != PEGExpression::Type::FUNCTION_CALL) {
			return false;
		}
		auto rule = grammar.GetRule(expression.text.GetString());
		if (!rule || rule->recipe.expression.type != PEGExpression::Type::SEQUENCE) {
			return false;
		}
		auto &children = rule->recipe.expression.children;
		return children.size() >= 2 && IsLiteral(children[0], "(") && IsLiteral(children.back(), ")");
	}

	void CollectExpressionRules(const ParsedGrammarRule &rule, const PEGExpression &expression) {
		if (IsBracketCall(expression)) {
			return;
		}
		if (expression.type == PEGExpression::Type::LITERAL && IsWord(expression.text.GetString())) {
			expression_keywords.insert(expression.text.GetString());
		}
		if ((expression.type == PEGExpression::Type::REFERENCE ||
		     expression.type == PEGExpression::Type::FUNCTION_CALL) &&
		    !IsParameter(rule, expression)) {
			auto name = expression.text.GetString();
			auto referenced = grammar.GetRule(name);
			if (referenced && !statement_rules.count(name) && expression_rules.insert(name).second) {
				CollectExpressionRules(*referenced, referenced->recipe.expression);
			}
		}
		idx_t depth = 0;
		for (auto &child : expression.children) {
			if (expression.type == PEGExpression::Type::SEQUENCE) {
				if (IsLiteral(child, "(")) {
					depth++;
				} else if (IsLiteral(child, ")") && depth > 0) {
					depth--;
				}
				if (depth > 0) {
					continue;
				}
			}
			CollectExpressionRules(rule, child);
		}
	}

	static bool ContainsRepetition(const PEGExpression &expression) {
		if (expression.type == PEGExpression::Type::REPEAT || expression.type == PEGExpression::Type::OPTIONAL_REPEAT) {
			return true;
		}
		for (auto &child : expression.children) {
			if (ContainsRepetition(child)) {
				return true;
			}
		}
		return false;
	}

	//! child*, child+ or a rule with parameters that repeats its argument (List(D))
	bool IsRepetition(const PEGExpression &expression) const {
		if (expression.type == PEGExpression::Type::REPEAT || expression.type == PEGExpression::Type::OPTIONAL_REPEAT) {
			return true;
		}
		if (expression.type != PEGExpression::Type::FUNCTION_CALL) {
			return false;
		}
		auto rule = grammar.GetRule(expression.text.GetString());
		return rule && ContainsRepetition(rule->recipe.expression);
	}

	static void CollectReferences(const PEGExpression &expression, vector<string> &result) {
		if (expression.type == PEGExpression::Type::REFERENCE) {
			result.push_back(expression.text.GetString());
		}
		for (auto &child : expression.children) {
			CollectReferences(child, result);
		}
	}

	bool IsParameter(const ParsedGrammarRule &rule, const PEGExpression &expression) const {
		return expression.type == PEGExpression::Type::REFERENCE && rule.recipe.parameters.count(expression.text) > 0;
	}

	void AddScope(const ParsedGrammarRule &rule, const PEGExpression &expression, const string &scope_start,
	              case_insensitive_set_t &result) {
		// Many scopes are a reference to the same rule (a subquery in parentheses): what such a scope adds depends on
		// that rule only, so it is added once per result
		if (expression.type == PEGExpression::Type::REFERENCE && !IsParameter(rule, expression) &&
		    !added_references[&result].insert(expression.text.GetString()).second) {
			return;
		}
		case_insensitive_set_t first;
		case_insensitive_set_t active;
		FirstLiterals(rule, expression, first, active, 0);
		if (!first.count(scope_start)) {
			return;
		}
		ScopeClauses clauses;
		VisitExpression(rule, expression, clauses, false);
		for (auto &clause : clauses.clauses) {
			bool only_clause = true;
			auto items = clauses.item_clauses.find(clause.first);
			if (items != clauses.item_clauses.end()) {
				for (auto &item_rule : items->second) {
					only_clause = only_clause && clause.second.count(item_rule) > 0;
				}
			}
			if (only_clause) {
				result.insert(clause.first);
			}
		}
	}

	//! What is enclosed in brackets anywhere in the rule is a scope
	void FindBracketScopes(const ParsedGrammarRule &rule, const PEGExpression &expression, const string &scope_start,
	                       case_insensitive_set_t &result) {
		if (IsBracketCall(expression)) {
			for (auto &child : expression.children) {
				AddScope(rule, child, scope_start, result);
			}
		}
		if (expression.type == PEGExpression::Type::SEQUENCE) {
			auto &children = expression.children;
			for (idx_t i = 0; i + 2 < children.size(); i++) {
				if (!IsLiteral(children[i], "(")) {
					continue;
				}
				// '(' content ')': the content is a sequence of its own
				PEGExpression content(PEGExpression::Type::SEQUENCE);
				for (idx_t k = i + 1; k < children.size() && !IsLiteral(children[k], ")"); k++) {
					content.children.push_back(CopyExpression(children[k]));
				}
				AddScope(rule, content, scope_start, result);
			}
		}
		for (auto &child : expression.children) {
			FindBracketScopes(rule, child, scope_start, result);
		}
	}

	static PEGExpression CopyExpression(const PEGExpression &expression) {
		PEGExpression result(expression.type, expression.text);
		for (auto &child : expression.children) {
			result.children.push_back(CopyExpression(child));
		}
		return result;
	}

	//! The literals `expression` can start with. Returns whether it can match nothing.
	bool FirstLiterals(const ParsedGrammarRule &rule, const PEGExpression &expression, case_insensitive_set_t &result,
	                   case_insensitive_set_t &active, idx_t depth) {
		if (depth > MAX_DEPTH) {
			return false;
		}
		switch (expression.type) {
		case PEGExpression::Type::LITERAL:
			result.insert(expression.text.GetString());
			return false;
		case PEGExpression::Type::REFERENCE:
		case PEGExpression::Type::FUNCTION_CALL: {
			if (IsParameter(rule, expression)) {
				return false;
			}
			auto name = expression.text.GetString();
			auto referenced = grammar.GetRule(name);
			// a scope that starts with an expression can start with anything
			if (!referenced || expression_rules.count(name) || !active.insert(name).second) {
				return false;
			}
			bool nullable = FirstLiterals(*referenced, referenced->recipe.expression, result, active, depth + 1);
			active.erase(name);
			// the arguments of a rule with parameters (List(D)) can start it as well
			for (auto &child : expression.children) {
				FirstLiterals(rule, child, result, active, depth + 1);
			}
			return nullable;
		}
		case PEGExpression::Type::SEQUENCE:
			for (auto &child : expression.children) {
				if (!FirstLiterals(rule, child, result, active, depth + 1)) {
					return false;
				}
			}
			return true;
		case PEGExpression::Type::CHOICE: {
			bool nullable = false;
			for (auto &child : expression.children) {
				nullable = FirstLiterals(rule, child, result, active, depth + 1) || nullable;
			}
			return nullable;
		}
		case PEGExpression::Type::OPTIONAL:
		case PEGExpression::Type::OPTIONAL_REPEAT:
			for (auto &child : expression.children) {
				FirstLiterals(rule, child, result, active, depth + 1);
			}
			return true;
		case PEGExpression::Type::REPEAT:
			return expression.children.empty() ? false
			                                   : FirstLiterals(rule, expression.children[0], result, active, depth + 1);
		default:
			return false;
		}
	}

	//! The keywords a rule made of keywords only starts with (UsingSample <- 'USING' 'SAMPLE', Framing <- 'ROWS' /
	//! 'RANGE' / 'GROUPS')
	void KeywordRuleStart(const string &rule_name, vector<string> &result) const {
		auto rule = grammar.GetRule(rule_name);
		if (!rule) {
			return;
		}
		auto &expression = rule->recipe.expression;
		if (expression.type == PEGExpression::Type::LITERAL) {
			result.push_back(expression.text.GetString());
			return;
		}
		if ((expression.type != PEGExpression::Type::SEQUENCE && expression.type != PEGExpression::Type::CHOICE) ||
		    expression.children.empty()) {
			return;
		}
		for (auto &child : expression.children) {
			if (child.type != PEGExpression::Type::LITERAL) {
				return;
			}
		}
		if (expression.type == PEGExpression::Type::SEQUENCE) {
			result.push_back(expression.children[0].text.GetString());
			return;
		}
		for (auto &child : expression.children) {
			result.push_back(child.text.GetString());
		}
	}

	//! The literals an expression that is written in place starts with, not following references
	static void InlineStart(const PEGExpression &expression, vector<string> &result) {
		switch (expression.type) {
		case PEGExpression::Type::LITERAL:
			result.push_back(expression.text.GetString());
			break;
		case PEGExpression::Type::OPTIONAL:
		case PEGExpression::Type::SEQUENCE:
			if (!expression.children.empty()) {
				InlineStart(expression.children[0], result);
			}
			break;
		case PEGExpression::Type::CHOICE:
			for (auto &child : expression.children) {
				InlineStart(child, result);
			}
			break;
		default:
			break;
		}
	}

	//! The keywords that start the clause rule `rule_name`: the rule is a keyword followed by the content of the
	//! clause, or a choice between such rules. A rule that is only a keyword (ASC, DESC) is a modifier, not a clause.
	void ClauseStart(const string &rule_name, case_insensitive_map_t<case_insensitive_set_t> &result,
	                 idx_t depth) const {
		auto rule = grammar.GetRule(rule_name);
		if (!rule || depth > 4 || !rule->recipe.parameters.empty() || expression_rules.count(rule_name)) {
			return;
		}
		auto &expression = rule->recipe.expression;
		switch (expression.type) {
		case PEGExpression::Type::REFERENCE:
			ClauseStart(expression.text.GetString(), result, depth + 1);
			break;
		case PEGExpression::Type::CHOICE:
			for (auto &child : expression.children) {
				if (child.type != PEGExpression::Type::REFERENCE) {
					return;
				}
			}
			for (auto &child : expression.children) {
				ClauseStart(child.text.GetString(), result, depth + 1);
			}
			break;
		case PEGExpression::Type::SEQUENCE: {
			if (expression.children.size() < 2) {
				return;
			}
			auto &first = expression.children[0];
			vector<string> keywords;
			if (first.type == PEGExpression::Type::LITERAL) {
				keywords.push_back(first.text.GetString());
			} else if (first.type == PEGExpression::Type::REFERENCE) {
				KeywordRuleStart(first.text.GetString(), keywords);
				if (keywords.empty()) {
					// LimitOffsetClause <- LimitClause OffsetClause?
					ClauseStart(first.text.GetString(), result, depth + 1);
					return;
				}
			}
			for (auto &keyword : keywords) {
				if (IsWord(keyword)) {
					result[keyword].insert(rule_name);
				}
			}
			break;
		}
		default:
			break;
		}
	}

	//! The keywords that start a clause of a scope, with the rules they start, and the keywords that belong to an
	//! item: they start an optional part of an item inside a repetition (NULLS FIRST of a sort key) or follow an
	//! expression (the AS of a select list alias). A keyword that items use outside of the rules that make it a
	//! clause is not treated as a clause: moved elsewhere it could end up belonging to a different item.
	struct ScopeClauses {
		case_insensitive_map_t<case_insensitive_set_t> clauses;
		case_insensitive_map_t<case_insensitive_set_t> item_clauses;
		case_insensitive_set_t visited;
		case_insensitive_set_t visited_items;
	};

	void VisitRule(const string &rule_name, ScopeClauses &clauses, bool in_repetition) {
		// what is inside an expression is not a clause of the statement, and a statement inside a statement
		// (EXPLAIN ..., PREPARE ... AS ...) has its own clauses
		auto &visited = in_repetition ? clauses.visited_items : clauses.visited;
		if (expression_rules.count(rule_name) || StringUtil::CIEquals(rule_name, "Statement") ||
		    !visited.insert(rule_name).second) {
			return;
		}
		auto rule = grammar.GetRule(rule_name);
		if (!rule) {
			return;
		}
		VisitExpression(*rule, rule->recipe.expression, clauses, in_repetition);
	}

	void VisitExpression(const ParsedGrammarRule &rule, const PEGExpression &expression, ScopeClauses &clauses,
	                     bool in_repetition) {
		if (IsBracketCall(expression)) {
			// a scope of its own
			return;
		}
		in_repetition = in_repetition || IsRepetition(expression);
		if (in_repetition && expression.type == PEGExpression::Type::OPTIONAL) {
			// an optional part of an item that is written in place (the AS of a select list alias)
			vector<string> keywords;
			InlineStart(expression, keywords);
			for (auto &keyword : keywords) {
				if (IsWord(keyword)) {
					clauses.item_clauses[keyword].insert("(" + rule.name + ")");
				}
			}
		}
		if (expression.type == PEGExpression::Type::OPTIONAL && expression.children.size() == 1 &&
		    expression.children[0].type == PEGExpression::Type::REFERENCE &&
		    !IsParameter(rule, expression.children[0])) {
			ClauseStart(expression.children[0].text.GetString(), in_repetition ? clauses.item_clauses : clauses.clauses,
			            0);
		}
		if ((expression.type == PEGExpression::Type::REFERENCE ||
		     expression.type == PEGExpression::Type::FUNCTION_CALL) &&
		    !IsParameter(rule, expression)) {
			VisitRule(expression.text.GetString(), clauses, in_repetition);
		}
		if (expression.type == PEGExpression::Type::SEQUENCE) {
			// a keyword that follows an expression continues it (the AS of a select list alias)
			for (idx_t i = 1; i < expression.children.size(); i++) {
				auto &previous = expression.children[i - 1];
				auto &child = expression.children[i];
				if (child.type == PEGExpression::Type::LITERAL && IsWord(child.text.GetString()) &&
				    previous.type == PEGExpression::Type::REFERENCE &&
				    expression_rules.count(previous.text.GetString())) {
					clauses.item_clauses[child.text.GetString()].insert("(" + rule.name + ")");
				}
			}
		}
		idx_t depth = 0;
		for (auto &child : expression.children) {
			if (expression.type == PEGExpression::Type::SEQUENCE) {
				// skip what is written between brackets in the sequence
				if (IsLiteral(child, "(")) {
					depth++;
				} else if (IsLiteral(child, ")") && depth > 0) {
					depth--;
				}
				if (depth > 0) {
					continue;
				}
			}
			VisitExpression(rule, child, clauses, in_repetition);
		}
	}

	const ParsedGrammar &grammar;
	//! The kinds of statement: the rules the statement rule refers to
	vector<string> roots;
	//! Per result of AddScope: the rules that a scope which only refers to a rule was added for
	unordered_map<const case_insensitive_set_t *, case_insensitive_set_t> added_references;
	case_insensitive_set_t statement_rules;
	case_insensitive_set_t expression_rules;

public:
	//! The keywords that the rules of an expression use outside of brackets (AND, BETWEEN, IS, CASE, ...)
	case_insensitive_set_t expression_keywords;
};

} // namespace

bool CompiledGrammar::IsClauseKeyword(const string &keyword, const string &scope_start, bool in_brackets) const {
	lock_guard<mutex> guard(recovery_lock);
	auto &grammar_clauses = GetClauses(scope_start);
	auto &keywords = in_brackets ? grammar_clauses.bracket_clause_keywords : grammar_clauses.clause_keywords;
	auto entry = keywords.find(scope_start);
	return entry != keywords.end() && entry->second.count(keyword) > 0;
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

const GrammarClauses &CompiledGrammar::GetClauses(optional_ptr<const string> scope_start) const {
	if (!clauses) {
		clauses = make_uniq<GrammarClauses>();
	}
	const bool find_scope = scope_start && !clauses->clause_keywords.count(*scope_start);
	if (clauses->initialized && !find_scope) {
		return *clauses;
	}
	case_insensitive_set_t scope_clauses;
	case_insensitive_set_t bracket_scope_clauses;
	try {
		// derived from the rules of the grammar, which are not kept once it is compiled
		auto grammar = ParsedGrammar::CreateDefault();
		for (auto &change : grammar_changes) {
			change.Apply(grammar);
		}
		ClauseKeywordFinder finder(grammar);
		if (!clauses->initialized) {
			finder.FindStatementStarts(clauses->statement_starts);
			clauses->expression_keywords = finder.expression_keywords;
		}
		if (find_scope) {
			vector<string> rule_names;
			for (auto &entry : grammar.rules) {
				rule_names.push_back(entry.first);
			}
			finder.Find(rule_names, *scope_start, scope_clauses, bracket_scope_clauses);
		}
	} catch (std::exception &) { // NOLINT
		// without the clauses of the grammar no clause is reported as misplaced
		scope_clauses.clear();
		bracket_scope_clauses.clear();
	}
	clauses->initialized = true;
	if (find_scope) {
		clauses->clause_keywords[*scope_start] = std::move(scope_clauses);
		clauses->bracket_clause_keywords[*scope_start] = std::move(bracket_scope_clauses);
	}
	return *clauses;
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
	// the built-in recovery rules are added when they are compiled (see GetRecoveryGrammar)
	result->has_recovery_rules = true;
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
	vector<RecoveryReplacement> replacements;
	vector<vector<string>> required_literals;
};

//! The literals of an element that is a literal or a choice of literals in parentheses, nothing else
vector<string> LiteralElement(const string &element) {
	string body = element;
	if (body.size() > 2 && body.front() == '(' && body.back() == ')') {
		body = body.substr(1, body.size() - 2);
	}
	vector<string> result;
	idx_t position = 0;
	while (position < body.size()) {
		while (position < body.size() && StringUtil::CharacterIsSpace(body[position])) {
			position++;
		}
		if (position >= body.size() || body[position] != '\'') {
			return {};
		}
		auto close = body.find('\'', position + 1);
		if (close == string::npos) {
			return {};
		}
		result.push_back(body.substr(position + 1, close - position - 1));
		position = close + 1;
		while (position < body.size() && StringUtil::CharacterIsSpace(body[position])) {
			position++;
		}
		if (position < body.size()) {
			if (body[position] != '/') {
				return {};
			}
			position++;
		}
	}
	return result;
}

//! Reads a double-quoted text at `position` (after spaces) and moves `position` behind it
bool ReadQuotedText(const string &definition, idx_t &position, string &result) {
	while (position < definition.size() && StringUtil::CharacterIsSpace(definition[position])) {
		position++;
	}
	if (position >= definition.size() || definition[position] != '"') {
		return false;
	}
	auto close = definition.find('"', position + 1);
	if (close == string::npos) {
		return false;
	}
	result = definition.substr(position + 1, close - position - 1);
	position = close + 1;
	return true;
}

//! Reads what follows the message of a recovery rule: -> "text" | ->* "text" +> "text" ...
void ParseRecoveryReplacements(const string &definition, idx_t position, RecoveryRuleDefinition &result) {
	auto skip_spaces = [&]() {
		while (position < definition.size() && StringUtil::CharacterIsSpace(definition[position])) {
			position++;
		}
	};
	skip_spaces();
	while (position < definition.size()) {
		RecoveryReplacement replacement;
		if (definition.compare(position, 3, "->*") == 0) {
			replacement.whole_match = true;
			position += 3;
		} else if (definition.compare(position, 2, "->") == 0) {
			position += 2;
		} else {
			throw InvalidInputException("Recovery rule \"%s\": expected -> or ->* after the message", result.name);
		}
		if (!ReadQuotedText(definition, position, replacement.text)) {
			throw InvalidInputException("Recovery rule \"%s\": a replacement must be double-quoted", result.name);
		}
		skip_spaces();
		if (definition.compare(position, 2, "+>") == 0) {
			position += 2;
			replacement.has_append = true;
			if (!ReadQuotedText(definition, position, replacement.append)) {
				throw InvalidInputException("Recovery rule \"%s\": a replacement must be double-quoted", result.name);
			}
			skip_spaces();
		}
		result.replacements.push_back(std::move(replacement));
		if (position < definition.size()) {
			if (definition[position] != '|') {
				throw InvalidInputException("Recovery rule \"%s\": alternatives are separated by |", result.name);
			}
			position++;
			skip_spaces();
		}
	}
}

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
		idx_t position = message_arrow.GetIndex() + 2;
		if (!ReadQuotedText(definition, position, result.message)) {
			throw InvalidInputException("Recovery rule \"%s\": the message must be double-quoted", result.name);
		}
		ParseRecoveryReplacements(definition, position, result);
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
	for (auto &elements : {context_elements, span_elements}) {
		for (auto &element : elements) {
			auto literals = LiteralElement(element);
			if (!literals.empty()) {
				result.required_literals.push_back(std::move(literals));
			}
		}
	}
	auto &first_element = context_elements.empty() ? span_elements[0] : context_elements[0];
	result.first_literals = ElementLiterals(first_element);
	bool has_placeholders = result.message.find('{') != string::npos;
	for (auto &replacement : result.replacements) {
		has_placeholders = has_placeholders || replacement.text.find('{') != string::npos ||
		                   replacement.append.find('{') != string::npos;
	}
	if (!has_placeholders) {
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

bool CompiledGrammar::IsExpressionKeyword(const string &keyword) const {
	lock_guard<mutex> guard(recovery_lock);
	return GetClauses().expression_keywords.count(keyword) > 0;
}

bool CompiledGrammar::IsStatementStart(const string &text) const {
	lock_guard<mutex> guard(recovery_lock);
	return GetClauses().statement_starts.count(text) > 0;
}

//! Builds the matchers of recovery rules on top of a compiled grammar: a reference to a rule of the grammar resolves
//! to the matcher statements are parsed with, and only the elements of the recovery rules and their helper rules are
//! built. Without `with_grammar_rules` the builder knows the rules of the grammar by their matchers only, which costs
//! nothing to set up. An element that calls a rule with parameters, or refers to a rule the grammar has no matcher
//! for, needs the rules themselves.
class RecoveryMatcherBuilder {
public:
	RecoveryMatcherBuilder(const CompiledGrammar &compiled, const vector<GrammarChange> &grammar_changes,
	                       const vector<string> &helper_rules, bool with_grammar_rules_p)
	    : keyword_helper(compiled.GetKeywordHelper()), with_grammar_rules(with_grammar_rules_p) {
		terminal_rule_overrides_t terminal_rules;
		if (with_grammar_rules) {
			grammar = ParsedGrammar::CreateDefault();
			for (auto &change : grammar_changes) {
				change.Apply(grammar);
			}
			terminal_rules = grammar.BuildTerminalRuleOverrides(keyword_helper);
		} else {
			terminal_rules.emplace("EndOfInput", make_uniq<EndOfInputMatcher>());
		}
		CollectRuleMatchers(compiled.ProgramMatcher(), existing);
		for (auto &entry : grammar.rules) {
			if (!existing.count(entry.second->name)) {
				AddRuleData(*entry.second);
			}
		}
		for (auto &helper_rule : helper_rules) {
			AddRule(helper_rule);
		}
		factory = make_uniq<MatcherFactory>(allocator, grammar, rules, keyword_helper, std::move(terminal_rules));
		factory->UseExistingMatchers(existing);
	}

	//! The matchers of the rules `names[i] <- texts[i]`
	vector<reference<Matcher>> Build(const vector<string> &names, const vector<string> &texts) {
		for (idx_t i = 0; i < names.size(); i++) {
			AddRule(names[i] + " <- " + texts[i]);
		}
		auto result = factory->CreateMatchers(names);
		// the matchers of the grammar have their FIRST sets and keep them
		ExtendFirstSets(result, keyword_helper.GetLiteralTable());
		return result;
	}

private:
	//! The matchers of the named rules of the compiled grammar, found by walking it from its root. A rule with
	//! parameters has a matcher per use and is left out.
	void CollectRuleMatchers(const Matcher &root, case_insensitive_map_t<reference<Matcher>> &result) const {
		reference_set_t<const Matcher> seen;
		vector<reference<const Matcher>> pending;
		case_insensitive_set_t several;
		pending.push_back(root);
		seen.insert(root);
		auto visit = [&](const Matcher &child) {
			if (seen.insert(child).second) {
				pending.push_back(child);
			}
		};
		while (!pending.empty()) {
			auto &matcher = pending.back().get();
			pending.pop_back();
			auto rule = matcher.GetRule();
			if (rule) {
				// the matchers are only referenced by what is built on top of them, never changed
				auto &rule_matcher = const_cast<Matcher &>(matcher); // NOLINT
				if (!result.emplace(rule->name, rule_matcher).second) {
					several.insert(rule->name);
				}
			}
			if (!matcher.IsStructural()) {
				continue;
			}
			switch (matcher.Type()) {
			case MatcherType::LIST:
				for (auto &child : matcher.Cast<ListMatcher>().matchers) {
					visit(child.get());
				}
				break;
			case MatcherType::CHOICE:
				for (auto &child : matcher.Cast<ChoiceMatcher>().matchers) {
					visit(child.get());
				}
				break;
			case MatcherType::OPTIONAL:
				visit(matcher.Cast<OptionalMatcher>().GetChildMatcher());
				break;
			case MatcherType::REPEAT:
				visit(matcher.Cast<RepeatMatcher>().GetChildMatcher());
				break;
			default:
				break;
			}
		}
		for (auto &name : several) {
			result.erase(name);
		}
		if (with_grammar_rules) {
			for (auto &entry : grammar.rules) {
				if (!entry.second->recipe.parameters.empty()) {
					result.erase(entry.second->name);
				}
			}
		}
	}

	void AddRuleData(const ParsedGrammarRule &rule) {
		rules.emplace(rule.name, make_uniq<CompiledGrammarRule>(rule.name, rule.transform_process, rule.collapsible,
		                                                        rule.expression_depth, rule.suppress_suggestions));
	}

	void AddRule(const string &definition) {
		auto name = definition.substr(0, definition.find("<-"));
		StringUtil::Trim(name);
		grammar.AddRule(definition);
		auto rule = grammar.GetRule(name);
		if (!rule) {
			throw InvalidInputException("Recovery rule \"%s\" has no name", definition);
		}
		if (with_grammar_rules) {
			CheckReference(grammar, *rule, rule->recipe.expression);
		} else {
			CheckKnownReference(*rule, rule->recipe.expression);
		}
		AddRuleData(*rule);
	}

	//! Without the rules of the grammar, an element can refer to a rule that has a matcher and to a helper rule
	void CheckKnownReference(const ParsedGrammarRule &rule, const PEGExpression &expression) const {
		if (expression.type == PEGExpression::Type::FUNCTION_CALL) {
			throw InvalidInputException("Grammar rule '%s' calls rule '%s'", rule.name, expression.text.GetString());
		}
		if (expression.type == PEGExpression::Type::REFERENCE) {
			auto name = expression.text.GetString();
			if (!existing.count(name) && !grammar.GetRule(name) && !StringUtil::CIEquals(name, "EndOfInput")) {
				throw InvalidInputException("Grammar rule '%s' references rule '%s', which has no matcher", rule.name,
				                            name);
			}
		}
		for (auto &child : expression.children) {
			CheckKnownReference(rule, child);
		}
	}

private:
	const PEGKeywordHelper &keyword_helper;
	const bool with_grammar_rules;
	ParsedGrammar grammar;
	case_insensitive_map_t<reference<Matcher>> existing;
	//! The rules of the elements and of the helper rules
	compiled_rules_map_t rules;
	//! Owns the matchers that are built
	MatcherAllocator allocator;
	unique_ptr<MatcherFactory> factory;
};

RecoveryGrammar::RecoveryGrammar() = default;

RecoveryGrammar::~RecoveryGrammar() = default;

static void AddStartLiteral(RecoveryElementStart &start, idx_t literal_id) {
	auto word = literal_id / 64;
	if (word >= start.literals.size()) {
		start.literals.resize(word + 1, 0);
	}
	start.literals[word] |= uint64_t(1) << (literal_id % 64);
}

//! Adds the tokens `matcher` can start with to `start`. Returns false if they are not known, or if the matcher can
//! match nothing. The FIRST set of a matcher says it for the literals of the grammar; a literal that only the
//! recovery rules have, and the end of the input, are found in the matcher itself.
static bool AddStartTokens(const Matcher &matcher, const RecoveryGrammar &recovery, RecoveryElementStart &start,
                           idx_t depth) {
	static constexpr idx_t MAX_DEPTH = 8;
	if (matcher.Type() == MatcherType::END_OF_INPUT) {
		start.class_mask |= RecoveryElementStart::END_OF_INPUT;
		return true;
	}
	auto &first_set = matcher.first_set;
	if (first_set.computed && !first_set.any && !first_set.nullable) {
		// the FIRST set names literals of the grammar, which keep their ids
		start.class_mask |= first_set.class_mask;
		if (first_set.literals.size() > start.literals.size()) {
			start.literals.resize(first_set.literals.size(), 0);
		}
		for (idx_t i = 0; i < first_set.literals.size(); i++) {
			start.literals[i] |= first_set.literals[i];
		}
		return true;
	}
	if (first_set.nullable || depth > MAX_DEPTH) {
		return false;
	}
	if (matcher.Type() == MatcherType::KEYWORD) {
		auto literal_id = recovery.LiteralId(matcher.Cast<KeywordMatcher>().GetKeyword());
		if (!literal_id) {
			return false;
		}
		AddStartLiteral(start, literal_id);
		return true;
	}
	if (!matcher.IsStructural()) {
		return false;
	}
	switch (matcher.Type()) {
	case MatcherType::LIST: {
		// what the first element starts with, which is not nullable if it says so
		auto &children = matcher.Cast<ListMatcher>().matchers;
		return !children.empty() && AddStartTokens(children[0].get(), recovery, start, depth + 1);
	}
	case MatcherType::CHOICE:
		for (auto &child : matcher.Cast<ChoiceMatcher>().matchers) {
			if (!AddStartTokens(child.get(), recovery, start, depth + 1)) {
				return false;
			}
		}
		return true;
	case MatcherType::REPEAT:
		return AddStartTokens(matcher.Cast<RepeatMatcher>().GetChildMatcher(), recovery, start, depth + 1);
	default:
		return false;
	}
}

//! The tokens an element of a recovery rule starts with (see RecoveryElementStart)
static RecoveryElementStart ElementStart(const string &text, const Matcher &matcher, const RecoveryGrammar &recovery) {
	RecoveryElementStart result;
	if (AddStartTokens(matcher, recovery, result, 0)) {
		result.known = true;
		return result;
	}
	// every alternative of the element starts with a literal
	result = RecoveryElementStart();
	for (auto &literal : ElementLiterals(text)) {
		auto literal_id = recovery.LiteralId(literal);
		if (!literal_id) {
			return RecoveryElementStart();
		}
		AddStartLiteral(result, literal_id);
		result.known = true;
	}
	return result;
}

optional_ptr<const RecoveryRuleMatchers> RecoveryGrammar::GetMatchers(idx_t rule_index) const {
	lock_guard<mutex> guard(lock);
	if (attempted[rule_index]) {
		return matchers[rule_index].get();
	}
	attempted[rule_index] = true;
	auto &rule = rules[rule_index];
	vector<string> names;
	for (idx_t i = 0; i < rule.elements.size(); i++) {
		names.push_back(rule.name + "RecoveryElement" + to_string(i));
	}
	vector<reference<Matcher>> built;
	try {
		bool needs_grammar_rules = builder_failed;
		if (!needs_grammar_rules) {
			try {
				if (!builder) {
					builder =
					    make_uniq<RecoveryMatcherBuilder>(*grammar, grammar->grammar_changes, helper_rules, false);
				}
				built = builder->Build(names, rule.elements);
			} catch (std::exception &) { // NOLINT
				// a helper rule or this rule needs the rules of the grammar
				builder_failed = builder_failed || !builder;
				needs_grammar_rules = true;
			}
		}
		if (needs_grammar_rules) {
			if (!grammar_builder) {
				grammar_builder =
				    make_uniq<RecoveryMatcherBuilder>(*grammar, grammar->grammar_changes, helper_rules, true);
			}
			try {
				built = grammar_builder->Build(names, rule.elements);
			} catch (std::exception &) { // NOLINT
				// what it was building may be left unfinished: later rules get a new builder, and the matchers it
				// built before stay alive
				retired_builders.push_back(std::move(grammar_builder));
				throw;
			}
		}
	} catch (std::exception &ex) {
		// A recovery rule that does not compile must not turn a syntax error into a different error for users, in
		// any build: an extension can add rules. The rule is left out, and RecoveryGrammarError() reports it.
		error += (error.empty() ? "" : "\n") + ("Recovery rule " + rule.name + ": " + ErrorData(ex).Message());
		return nullptr;
	}
	auto result = make_uniq<RecoveryRuleMatchers>();
	for (idx_t i = 0; i < built.size(); i++) {
		result->elements.push_back(built[i].get());
		result->element_starts.push_back(ElementStart(rule.elements[i], built[i].get(), *this));
	}
	matchers[rule_index] = std::move(result);
	return matchers[rule_index].get();
}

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
		// Only the texts of the rules are read here, to index them by the literals they need. The matchers of a rule
		// are built when a statement has those literals (see RecoveryGrammar::GetMatchers).
		ParsedGrammar definitions;
		definitions.AddBuiltinRecoveryRules();
		for (auto &change : grammar_changes) {
			if (change.Type() == GrammarChangeType::ADD_RECOVERY_RULE) {
				change.Apply(definitions);
			}
		}
		auto result = make_uniq<RecoveryGrammar>();
		auto &grammar_literals = keyword_helper->GetLiteralTable();
		result->grammar = this;
		result->grammar_literals = grammar_literals;
		grammar_literals.ForEachLiteral([&](const LiteralInfo &info) {
			result->grammar_literal_count = MaxValue<idx_t>(result->grammar_literal_count, info.LiteralId());
		});
		vector<vector<string>> first_literals;
		vector<vector<vector<string>>> required_literals;
		// the literals of the rules that are not literals of the grammar: they get a table of their own
		case_insensitive_set_t known_literals;
		string rule_literals;
		auto add_literal = [&](const string &literal) {
			if (grammar_literals.Lookup(literal).LiteralId() || literal.find('\'') != string::npos ||
			    literal.find('\\') != string::npos || !known_literals.insert(literal).second) {
				return;
			}
			rule_literals += (rule_literals.empty() ? "'" : " / '") + literal + "'";
		};
		for (auto &definition : definitions.RecoveryRules()) {
			auto parsed = ParseRecoveryRule(definition);
			if (parsed.is_helper) {
				result->helper_rules.push_back(parsed.name + " <- " + parsed.elements[0]);
				continue;
			}
			RecoveryRule rule;
			rule.name = parsed.name;
			rule.message = parsed.message;
			rule.span_begin = parsed.span_begin;
			rule.at_statement_start = parsed.at_statement_start;
			rule.fallback = parsed.fallback;
			rule.replacements = parsed.replacements;
			rule.elements = std::move(parsed.elements);
			rule.starts_with_token = !LiteralElement(rule.elements[0]).empty();
			auto rule_index = result->rules.size();
			if (parsed.at_statement_start) {
				result->statement_start_rules.push_back(rule_index);
				parsed.first_literals.clear();
			} else if (parsed.first_literals.empty()) {
				result->unindexed_rules.push_back(rule_index);
			}
			// every literal of the pattern gets an id
			for (auto &element : rule.elements) {
				for (idx_t position = element.find('\''); position != string::npos;) {
					auto close = element.find('\'', position + 1);
					if (close == string::npos) {
						break;
					}
					add_literal(element.substr(position + 1, close - position - 1));
					position = element.find('\'', close + 1);
				}
			}
			first_literals.push_back(std::move(parsed.first_literals));
			required_literals.push_back(std::move(parsed.required_literals));
			result->rules.push_back(std::move(rule));
		}
		ParsedGrammar rule_literal_grammar;
		if (!rule_literals.empty()) {
			rule_literal_grammar.AddRule("RecoveryRuleLiterals <- " + rule_literals);
		}
		result->rule_literals =
		    make_uniq<GrammarLiteralTable>(rule_literal_grammar, case_insensitive_map_t<LiteralInfo>());
		result->literal_count = result->grammar_literal_count + known_literals.size() + 1;
		for (idx_t i = 0; i < result->rules.size(); i++) {
			// A statement is searched by the literal ids of its tokens. A literal that has no id leaves the rule
			// without that shortcut.
			// The rule is filed under the literals of one group it cannot match without: the group whose literals
			// are least likely to be in a statement - words that are not literals of the grammar statements are
			// parsed with (TOP, NOLOCK), then the group with the fewest literals.
			auto &rule = result->rules[i];
			optional_idx filed_under;
			idx_t fewest_known = 0;
			for (auto &group : required_literals[i]) {
				vector<uint16_t> literal_ids;
				idx_t known = 0;
				for (auto &literal : group) {
					literal_ids.push_back(result->LiteralId(literal));
					known += grammar_literals.Lookup(literal).LiteralId() ? 1 : 0;
				}
				if (std::find(literal_ids.begin(), literal_ids.end(), 0) != literal_ids.end()) {
					continue;
				}
				if (!filed_under.IsValid() || known < fewest_known ||
				    (known == fewest_known &&
				     literal_ids.size() < rule.required_literals[filed_under.GetIndex()].size())) {
					filed_under = rule.required_literals.size();
					fewest_known = known;
				}
				rule.required_literals.push_back(std::move(literal_ids));
			}
			for (auto &literal : first_literals[i]) {
				rule.first_literals.push_back(result->LiteralId(literal));
			}
			if (std::find(rule.first_literals.begin(), rule.first_literals.end(), 0) != rule.first_literals.end()) {
				// tried at every token
				rule.first_literals.clear();
				result->unindexed_rules.push_back(i);
			}
			if (!filed_under.IsValid()) {
				result->rules_without_required_literal.push_back(i);
				continue;
			}
			for (auto literal_id : rule.required_literals[filed_under.GetIndex()]) {
				if (literal_id >= result->rules_by_required_literal.size()) {
					result->rules_by_required_literal.resize(literal_id + 1);
				}
				auto &filed = result->rules_by_required_literal[literal_id];
				if (filed.empty() || filed.back() != i) {
					filed.push_back(i);
				}
			}
		}
		result->matchers.resize(result->rules.size());
		result->attempted.assign(result->rules.size(), false);
		recovery_grammar = std::move(result);
	} catch (std::exception &ex) {
		// Recovery rules that cannot be read must not turn a syntax error into a different error for users, in any
		// build: an extension can add rules. It does not go unnoticed either: RecoveryGrammarError() reports it, and
		// the built-in rules are checked by inline_grammar.py and by a test.
		recovery_grammar.reset();
		recovery_error = ErrorData(ex).Message();
	}
	return recovery_grammar.get();
}

bool CompiledGrammar::CompileRecoveryRules() const {
	auto recovery = GetRecoveryGrammar();
	if (!recovery) {
		return false;
	}
	bool compiled = true;
	for (idx_t i = 0; i < recovery->rules.size(); i++) {
		compiled = recovery->GetMatchers(i) && compiled;
	}
	return compiled;
}

string CompiledGrammar::RecoveryGrammarError() const {
	lock_guard<mutex> guard(recovery_lock);
	if (!recovery_grammar) {
		return recovery_error;
	}
	lock_guard<mutex> rule_guard(recovery_grammar->lock);
	return recovery_grammar->error;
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
