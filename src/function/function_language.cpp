#include "duckdb/function/function_language.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/parser.hpp"

namespace duckdb {

ScalarFunctionCallReplaceInput::ScalarFunctionCallReplaceInput(
    ClientContext &context, optional_ptr<ScalarFunctionInfo> function_info, const QualifiedName &function_name,
    idx_t member_index, const string &language, const string &source, const vector<Identifier> &parameter_names,
    vector<LanguageTypeView> parameter_types_p, LanguageTypeView return_type_p, idx_t argument_count,
    LanguageCallArgumentReader argument_reader, const vector<CatalogSearchEntry> &search_path)
    : context(context), function_info(function_info), function_name(function_name), member_index(member_index),
      language(language), source(source), parameter_names(parameter_names),
      parameter_types(std::move(parameter_types_p)), return_type(std::move(return_type_p)), search_path(search_path),
      argument_count(argument_count), argument_reader(std::move(argument_reader)) {
}

idx_t ScalarFunctionCallReplaceInput::ArgumentCount() const {
	return argument_count;
}

static void CheckArgumentIndex(const char *accessor, idx_t argument_idx, idx_t argument_count) {
	if (argument_idx >= argument_count) {
		throw InvalidInputException("%s: argument index %llu is out of range", accessor, argument_idx);
	}
}

const LanguageArgumentSyntax &ScalarFunctionCallReplaceInput::GetArgumentSyntax(idx_t argument_idx) {
	CheckArgumentIndex("GetArgumentSyntax", argument_idx, argument_count);
	return argument_reader.syntax(argument_idx);
}

const LanguageArgumentProbe &ScalarFunctionCallReplaceInput::ProbeArgument(idx_t argument_idx) {
	CheckArgumentIndex("ProbeArgument", argument_idx, argument_count);
	return argument_reader.probe(argument_idx);
}

optional_ptr<const LanguageValueView> ScalarFunctionCallReplaceInput::EvaluateArgument(idx_t argument_idx) {
	CheckArgumentIndex("EvaluateArgument", argument_idx, argument_count);
	return argument_reader.evaluate(argument_idx);
}

void ScalarFunctionCallReplaceInput::SetReplacement(string sql) {
	replacement_expression.reset();
	replacement_sql = std::move(sql);
}

void ScalarFunctionCallReplaceInput::SetReplacement(unique_ptr<ParsedExpression> expression) {
	replacement_sql.reset();
	replacement_expression = std::move(expression);
}

void ScalarFunctionCallReplaceInput::SetParameterNames(vector<Identifier> names) {
	if (names.size() != parameter_names.size()) {
		throw InvalidInputException("SetParameterNames expects %llu names, got %llu", parameter_names.size(),
		                            names.size());
	}
	identifier_set_t seen;
	for (auto &name : names) {
		if (!name.IsSet()) {
			throw InvalidInputException("SetParameterNames: a parameter name is not set");
		}
		if (!seen.insert(name).second) {
			throw InvalidInputException("SetParameterNames: duplicate parameter name %s", name);
		}
	}
	replacement_parameter_names = std::move(names);
}

void ScalarFunctionCallReplaceInput::SetErrorNote(string note) {
	error_note = std::move(note);
}

bool ScalarFunctionCallReplaceInput::HasReplacement() const {
	return replacement_sql.has_value() || replacement_expression;
}

unique_ptr<ParsedExpression> ScalarFunctionCallReplaceInput::TakeReplacement() {
	if (replacement_expression) {
		return std::move(replacement_expression);
	}
	if (!replacement_sql.has_value()) {
		throw InternalException("TakeReplacement called without a replacement");
	}
	auto &sql = replacement_sql.value();
	// generated code must not depend on the session's parser settings
	Parser parser(ParserOptions::Builtin());
	vector<unique_ptr<ParsedExpression>> expressions;
	try {
		expressions = parser.ParseExpressionList(sql);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw BinderException("The replacement for %s returned by language \"%s\" does not parse: %s",
		                      function_name.Name(), language, error.RawMessage());
	}
	if (expressions.size() != 1) {
		throw BinderException("The replacement for %s returned by language \"%s\" must be exactly one expression, "
		                      "with nothing after it",
		                      function_name.Name(), language);
	}
	// the expression list parse accepts and drops what may follow a select list, e.g. a FROM or a named WINDOW clause.
	// Within parentheses only an expression parses, which tells such a clause apart from FROM inside an expression
	try {
		parser.ParseExpressionList("(\n" + sql + "\n)");
	} catch (std::exception &) {
		throw BinderException("The replacement for %s returned by language \"%s\" must be exactly one expression, "
		                      "with nothing after it",
		                      function_name.Name(), language);
	}
	return std::move(expressions[0]);
}

const vector<Identifier> &ScalarFunctionCallReplaceInput::GetReplacementParameterNames() const {
	return replacement_parameter_names.empty() ? parameter_names : replacement_parameter_names;
}

const string &ScalarFunctionCallReplaceInput::GetErrorNote() const {
	return error_note;
}

LanguageTypeView::LanguageTypeView(LogicalType type_p) : type(std::move(type_p)) {
}

string LanguageTypeView::ToString() const {
	return type.ToString();
}

LogicalTypeId LanguageTypeView::GetId() const {
	return type.id();
}

string LanguageTypeView::GetAlias() const {
	return type.HasAlias() ? type.GetAlias() : string();
}

idx_t LanguageTypeView::GetChildCount() const {
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::UNION:
		return StructType::GetChildCount(type) - (type.id() == LogicalTypeId::UNION ? 1 : 0);
	case LogicalTypeId::MAP:
		return 2;
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
		return 1;
	default:
		return 0;
	}
}

string LanguageTypeView::GetChildName(idx_t child_idx) const {
	if (child_idx >= GetChildCount()) {
		throw InvalidInputException("GetChildName: child index %llu is out of range", child_idx);
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		return StructType::GetChildName(type, child_idx).GetIdentifierName();
	case LogicalTypeId::UNION:
		return UnionType::GetMemberName(type, child_idx).GetIdentifierName();
	case LogicalTypeId::MAP:
		return child_idx == 0 ? "key" : "value";
	default:
		return string();
	}
}

LanguageTypeView LanguageTypeView::GetChild(idx_t child_idx) const {
	if (child_idx >= GetChildCount()) {
		throw InvalidInputException("GetChild: child index %llu is out of range", child_idx);
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		return LanguageTypeView(StructType::GetChildType(type, child_idx));
	case LogicalTypeId::UNION:
		return LanguageTypeView(UnionType::GetMemberType(type, child_idx));
	case LogicalTypeId::MAP:
		return LanguageTypeView(child_idx == 0 ? MapType::KeyType(type) : MapType::ValueType(type));
	case LogicalTypeId::LIST:
		return LanguageTypeView(ListType::GetChildType(type));
	default:
		return LanguageTypeView(ArrayType::GetChildType(type));
	}
}

LanguageValueView::LanguageValueView(Value value_p) : value(std::move(value_p)) {
}

bool LanguageValueView::IsNull() const {
	return value.IsNull();
}

LanguageTypeView LanguageValueView::GetType() const {
	return LanguageTypeView(value.type());
}

string LanguageValueView::ToString() const {
	return value.ToString();
}

string LanguageValueView::ToSQLString() const {
	return value.ToSQLString();
}

ScalarFunctionCreateValidateInput::ScalarFunctionCreateValidateInput(ClientContext &context,
                                                                     const QualifiedName &function_name,
                                                                     const string &statement_text,
                                                                     vector<LanguageMemberView> members_p,
                                                                     vector<vector<LogicalType>> description_types_p,
                                                                     ScalarFunctionCreateValidateOutput &output)
    : context(context), function_name(function_name), statement_text(statement_text), members(std::move(members_p)),
      description_types(std::move(description_types_p)), output(output) {
	D_ASSERT(description_types.size() == members.size());
	output.member_sources.resize(members.size());
	output.descriptions.resize(members.size());
}

void ScalarFunctionCreateValidateInput::SetMemberSource(idx_t member_idx, string source) {
	if (member_idx >= members.size()) {
		throw InvalidInputException("SetMemberSource: member index %llu is out of range", member_idx);
	}
	output.member_sources[member_idx] = std::move(source);
}

void ScalarFunctionCreateValidateInput::AddDescription(idx_t member_idx, FunctionDescription description) {
	if (member_idx >= members.size()) {
		throw InvalidInputException("AddDescription: member index %llu is out of range", member_idx);
	}
	auto &member = members[member_idx];
	description.parameter_names.clear();
	for (auto &name : member.parameter_names) {
		description.parameter_names.push_back(name.GetIdentifierName());
	}
	description.parameter_types = description_types[member_idx];
	output.descriptions[member_idx].push_back(std::move(description));
}

optional_ptr<ScalarFunctionCatalogEntry> TryGetLanguageFunction(ClientContext &context, const string &language) {
	// only the system catalog: a user object named like the language cannot capture member calls
	QualifiedName name(Identifier::SystemCatalog(), Identifier::DefaultSchema(), Identifier(language));
	EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, name);
	auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		return nullptr;
	}
	if (entry->type != CatalogType::SCALAR_FUNCTION_ENTRY ||
	    !entry->Cast<ScalarFunctionCatalogEntry>().functions.IsLanguage()) {
		throw BinderException("Function %s is not a function language", Identifier(language));
	}
	return &entry->Cast<ScalarFunctionCatalogEntry>();
}

} // namespace duckdb
