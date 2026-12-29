//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/register_function_list_helper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/config.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

static void FillFunctionParameters(FunctionDescription &function_description, const char *function_name,
                                   vector<string> &parameters, vector<string> &descriptions) {
	for (string &parameter : parameters) {
		vector<string> parameter_name_type = StringUtil::Split(parameter, "::");
		if (parameter_name_type.size() == 1) {
			function_description.parameter_names.push_back(std::move(parameter_name_type[0]));
			function_description.parameter_types.push_back(LogicalType::ANY);
		} else if (parameter_name_type.size() == 2) {
			function_description.parameter_names.push_back(std::move(parameter_name_type[0]));
			function_description.parameter_types.push_back(DBConfig::ParseLogicalType(parameter_name_type[1]));
		} else {
			throw InternalException("Ill formed function variant for function '%s'", function_name);
		}
	}
}

static bool IsIdentifierCharacter(char c) {
	return StringUtil::CharacterIsAlphaNumeric(c) || c == '_';
}

//! Whether `name` occurs in `text` at `pos` as a whole name, i.e. not as part of a longer name
static bool IsWholeNameAt(const string &text, const string &name, idx_t pos) {
	auto end = pos + name.size();
	return (pos == 0 || !IsIdentifierCharacter(text[pos - 1])) &&
	       (end == text.size() || !IsIdentifierCharacter(text[end]));
}

//! Whether the first non-whitespace character in `text` at or after `pos` is an opening parenthesis
static bool IsFollowedByParenthesis(const string &text, idx_t pos) {
	while (pos < text.size() && StringUtil::CharacterIsSpace(text[pos])) {
		pos++;
	}
	return pos < text.size() && text[pos] == '(';
}

//! Replaces every call of the function `name` in `text` by a call of `replacement`, comparing case-insensitively
//! Only whole names followed by an opening parenthesis are replaced, so the name is left unchanged in string literals
//! Returns whether anything was replaced
static bool ReplaceFunctionCall(string &text, const string &name, const string &replacement) {
	auto lower_name = StringUtil::Lower(name);
	auto lower_text = StringUtil::Lower(text);
	string result;
	idx_t copied = 0;
	bool replaced = false;
	for (auto pos = lower_text.find(lower_name); pos != string::npos; pos = lower_text.find(lower_name, pos + 1)) {
		if (pos < copied || !IsWholeNameAt(lower_text, lower_name, pos) ||
		    !IsFollowedByParenthesis(lower_text, pos + lower_name.size())) {
			continue;
		}
		result += text.substr(copied, pos - copied) + replacement;
		copied = pos + name.size();
		replaced = true;
	}
	if (replaced) {
		text = result + text.substr(copied);
	}
	return replaced;
}

static vector<string> GetExamplesForFunctionAlias(const Identifier &function_name, const Identifier &alias_of,
                                                  vector<string> &all_examples) {
	vector<string> filtered_examples;
	auto &function_name_str = function_name.GetIdentifierName();
	auto &alias_of_str = alias_of.GetIdentifierName();
	bool is_operator = (!function_name_str.empty() && !(function_name_str[0] >= 'a' && function_name_str[0] <= 'z') &&
	                    !(function_name_str[0] >= 'A' && function_name_str[0] <= 'Z'));
	bool alias_of_is_operator = (!alias_of_str.empty() && !(alias_of_str[0] >= 'a' && alias_of_str[0] <= 'z') &&
	                             !(alias_of_str[0] >= 'A' && alias_of_str[0] <= 'Z'));
	// select examples that start with the function name (as a whole name, in any case), or contain the operator
	for (string &example : all_examples) {
		if ((!is_operator && StringUtil::CIStartsWith(example, function_name_str) &&
		     IsWholeNameAt(example, function_name_str, 0)) ||
		    (is_operator && example.find(function_name_str) != string::npos)) {
			filtered_examples.emplace_back(std::move(example));
		}
	}
	// fallback 1: create fitting examples by replacing calls of the canonical name by calls of function_name
	if (filtered_examples.empty() && !alias_of.empty() && !alias_of_is_operator && !is_operator) {
		for (string &example : all_examples) {
			string alias_example = example;
			if (ReplaceFunctionCall(alias_example, alias_of_str, function_name_str)) {
				filtered_examples.emplace_back(std::move(alias_example));
			}
		}
	}
	// fallback 2: use available examples anyway
	if (filtered_examples.empty()) {
		filtered_examples = all_examples;
	}
	return filtered_examples;
}

// StringUtil::Split drops a trailing empty field, so the last variant gets a delimiter too
static vector<string> SplitVariantFields(const string &str) {
	return str.empty() ? vector<string>() : StringUtil::Split(str + '\1', '\1');
}

template <class FunctionDefinition, class T>
static void FillFunctionDescriptions(const FunctionDefinition &function, T &info) {
	vector<string> variants = SplitVariantFields(function.parameters);
	vector<string> descriptions = SplitVariantFields(function.description);
	vector<string> examples = SplitVariantFields(function.example);
	vector<string> categories = SplitVariantFields(function.categories);

	// add single variant for functions that take no arguments
	if (variants.empty()) {
		variants.push_back("");
	}

	for (idx_t variant_index = 0; variant_index < variants.size(); variant_index++) {
		FunctionDescription function_description;
		// parameter_names and parameter_types
		vector<string> parameters = StringUtil::SplitWithParentheses(variants[variant_index], ',');
		FillFunctionParameters(function_description, function.name, parameters, descriptions);
		// description
		if (descriptions.size() == variants.size()) {
			function_description.description = descriptions[variant_index];
		} else if (descriptions.size() == 1) {
			function_description.description = descriptions[0];
		} else if (!descriptions.empty()) {
			throw InternalException("Incorrect number of function descriptions for function '%s'", function.name);
		}
		// examples
		duckdb::vector<string> variant_examples;
		if (examples.size() == variants.size()) {
			variant_examples = StringUtil::Split(examples[variant_index], '\2');
		} else if (examples.size() == 1) {
			variant_examples = StringUtil::Split(examples[0], '\2');
		} else if (!examples.empty()) {
			throw InternalException("Incorrect number of function examples for function '%s'", function.name);
		}
		function_description.examples = GetExamplesForFunctionAlias(function.name, info.alias_of, variant_examples);
		// categories
		if (variant_index < categories.size()) {
			function_description.categories = StringUtil::Split(categories[variant_index], ',');
		} else if (categories.size() == 1) {
			function_description.categories = StringUtil::Split(categories[0], ',');
		}
		info.descriptions.push_back(std::move(function_description));
	}
}

} // namespace duckdb
