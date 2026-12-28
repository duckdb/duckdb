//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/function_language.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"
#include "duckdb/parser/qualified_name.hpp"

#include <functional>

namespace duckdb {

class ClientContext;
class ParsedExpression;
class ScalarFunctionCatalogEntry;
struct ScalarFunctionInfo;

//! A function language is a ScalarFunctionSet declared with ScalarFunctionSet::DeclareLanguage(). Its overloads can
//! carry a call_replace callback that returns the SQL a member call is replaced with, and the set can carry a
//! create_validate callback that checks the members of a CREATE. Register the declared set before any other overload
//! of the language: see DeclareLanguage for the registration rules the catalog applies

//! A read-only view of a type a language callback inspects: a member's declared type or an argument's bound type. It
//! exposes the rendered type and its parts, but no handle to the type, so a callback cannot change the metadata a
//! stored signature or a bound expression shares. Each accessor maps onto a function over an opaque type handle
class LanguageTypeView {
public:
	explicit LanguageTypeView(LogicalType type = LogicalType::UNKNOWN);

	//! The type as SQL text. UNKNOWN for an untyped parameter or an undeclared RETURNS type
	string ToString() const;
	LogicalTypeId GetId() const;
	//! The alias of a user type, empty when there is none
	string GetAlias() const;
	//! The fields of a STRUCT or UNION, the element of a LIST or ARRAY, and the key and value of a MAP
	idx_t GetChildCount() const;
	//! The name of a STRUCT or UNION field, "key" and "value" for a MAP, empty for a LIST or ARRAY element
	string GetChildName(idx_t child_idx) const;
	LanguageTypeView GetChild(idx_t child_idx) const;

private:
	LogicalType type;
};

//! A read-only view of a constant argument: its rendering, its scalar content and a view of its type. A value's type
//! is the bound expression's, so the view hands out neither
class LanguageValueView {
public:
	explicit LanguageValueView(Value value);

	bool IsNull() const;
	LanguageTypeView GetType() const;
	string ToString() const;
	//! The value as a SQL literal
	string ToSQLString() const;
	//! The value as a C++ scalar, e.g. int64_t, double or string
	template <class T>
	T GetValue() const {
		static_assert(!std::is_same<T, Value>::value, "a value view does not hand out the value");
		return value.GetValue<T>();
	}

private:
	Value value;
};

//! The syntax of one argument of a call to a language member. Reading it does not bind the argument
struct LanguageArgumentSyntax {
	//! The argument as SQL text (before the parameter cast), for diagnostics and lambda detection only. It does
	//! not round-trip in every case and must not be re-parsed: the substitution carries the real expression
	string sql;
	//! The argument is the parameter's default
	bool is_default = false;
	//! Aggregates are found by name: an aggregate behind a macro call makes the argument fail to bind instead
	bool has_aggregate = false;
	bool has_window = false;
	bool has_subquery = false;
};

//! One argument bound on its own, in a binder that sees only the catalog and the statement's prepared parameters, so a
//! probe never changes the calling query. Only a self-contained argument is bound: one without an aggregate or a
//! window call, without a column, star or positional reference outside its own subqueries (a lambda's own parameters
//! aside), without a table reference in its subqueries naming a CTE visible at the call, and without a call of a macro
//! or language member that is not built in. An argument calling such a macro is UNKNOWN, also when the macro's body is
//! self-contained, and so is an argument whose bind reaches a table or view named like a call-site CTE, e.g. through
//! a table function's replacement, or a function named like a WITH clause macro visible at the call, which the probe's
//! binder does not see. Any other argument is bound only by the replacement, in the caller's scope. What a
//! probe uses counts for the statement: the catalogs it reads, so a prepared statement binds again when one of them
//! changes, the catalog entries it uses, as dependencies of a view, and folded values that must be bound again on
//! every execution. A probe that fails makes the statement bind again on every execution, since what it did not find
//! can appear, and fails an index key. In an index key, an argument with a subquery or a call of a built-in macro,
//! whose body can hold one, is not probed
struct LanguageArgumentProbe {
	//! The bound type: the declared type of a typed parameter, the column's type for an argument that is exactly a
	//! column of the call's own query (looked up, not bound: the column need not be bindable at the call, e.g. under a
	//! GROUP BY that does not group it), UNKNOWN when the argument is not bound on its own
	LanguageTypeView type;
	//! Why a self-contained argument does not bind on its own (e.g. a lambda, a bare table name, or a subquery that
	//! references the calling query), empty otherwise
	string bind_error;
	//! The argument references a column of the calling query outside its subqueries, also inside an aggregate or a
	//! window call
	bool references_columns = false;
	bool is_volatile = false;
	//! The argument can be evaluated to a constant
	bool is_foldable = false;
};

//! How core answers a callback's reads of an argument, each at most once per call
struct LanguageCallArgumentReader {
	std::function<const LanguageArgumentSyntax &(idx_t)> syntax;
	std::function<const LanguageArgumentProbe &(idx_t)> probe;
	std::function<optional_ptr<const LanguageValueView>(idx_t)> evaluate;
};

//! The input of a language's call_replace callback: a call of a member written in the language. Every input is a
//! plain value or a read-only view owned by core, valid for the duration of the callback.
//! The callback returns a replacement expression written in terms of the parameter names, like a macro body. Core
//! substitutes the arguments for the parameter references and binds the result in the caller's scope. Without a
//! replacement, the call expands to <language>('<source>', <arguments>...).
//! The replacement binds in the caller's scope, so its unqualified names resolve there like a macro body's: a language
//! that wants its relations isolated from call-site CTEs qualifies them. The callback itself observes call-site CTEs
//! only through the arguments it reads.
//! The callback runs on every bind of a call. A language that caches its output keys it on every input it reads:
//! the source and the member's signature, the names it emits for parameters, the search path, and each argument it
//! reads. The expected pattern compiles per (source, argument types, search path) and specializes on constant
//! argument values separately.
class ScalarFunctionCallReplaceInput {
public:
	ScalarFunctionCallReplaceInput(ClientContext &context, optional_ptr<ScalarFunctionInfo> function_info,
	                               const QualifiedName &function_name, idx_t member_index, const string &language,
	                               const string &source, const vector<Identifier> &parameter_names,
	                               vector<LanguageTypeView> parameter_types, LanguageTypeView return_type,
	                               idx_t argument_count, LanguageCallArgumentReader argument_reader,
	                               const vector<CatalogSearchEntry> &search_path);

	ClientContext &context;
	//! The extra info of the language function's selected overload. This is how a callback reaches its own state:
	//! call_replace takes no user data, so a binding stores it, for example a C callback and its data, in the
	//! overload's function info
	optional_ptr<ScalarFunctionInfo> function_info;
	//! The called function, catalog-qualified
	const QualifiedName &function_name;
	//! The index of the called member in the function's overload set
	idx_t member_index;
	const string &language;
	const string &source;
	const vector<Identifier> &parameter_names;
	//! The declared parameter types, UNKNOWN for an untyped parameter
	const vector<LanguageTypeView> parameter_types;
	//! The declared RETURNS type, UNKNOWN when none is declared. Core casts the replacement's result to it
	const LanguageTypeView return_type;
	//! The effective search path at the call site, where the replacement binds
	const vector<CatalogSearchEntry> &search_path;

public:
	//! The number of arguments, one per parameter
	idx_t ArgumentCount() const;
	//! The syntax of an argument, without binding it
	const LanguageArgumentSyntax &GetArgumentSyntax(idx_t argument_idx);
	//! Bind a self-contained argument on its own, once per call. A probed argument the replacement uses is bound again
	//! with the replacement, so a callback probes only the arguments it depends on. An argument the language overload
	//! selection already probed is not probed again. The argument itself is not executed, but binding evaluates
	//! constant subexpressions as every bind does: a function folds its constant arguments to check them for NULL, and
	//! bind callbacks read constant arguments, so a foldable call nested in the argument can run during the probe
	const LanguageArgumentProbe &ProbeArgument(idx_t argument_idx);
	//! Evaluate an argument to a constant, once per call. Probes the argument first. Null when the argument is not
	//! foldable or its evaluation fails
	optional_ptr<const LanguageValueView> EvaluateArgument(idx_t argument_idx);
	//! Set the replacement as SQL text of one expression, parsed with the builtin parser options
	void SetReplacement(string sql);
	//! Set the replacement as a parsed expression
	void SetReplacement(unique_ptr<ParsedExpression> expression);
	//! Rename the parameters as the replacement references them, one name per parameter
	void SetParameterNames(vector<Identifier> names);
	//! A note core appends to a binder, conversion or catalog error raised while binding the replacement
	void SetErrorNote(string note);

	bool HasReplacement() const;
	//! The replacement as set by the callback, parsed if it was set as SQL text
	unique_ptr<ParsedExpression> TakeReplacement();
	const vector<Identifier> &GetReplacementParameterNames() const;
	const string &GetErrorNote() const;

private:
	idx_t argument_count;
	LanguageCallArgumentReader argument_reader;
	optional<string> replacement_sql;
	unique_ptr<ParsedExpression> replacement_expression;
	vector<Identifier> replacement_parameter_names;
	string error_note;
};

//! One member of a definition under CREATE-time validation, as copies and read-only type views
struct LanguageMemberView {
	string language;
	string source;
	vector<Identifier> parameter_names;
	//! UNKNOWN for an untyped parameter
	vector<LanguageTypeView> parameter_types;
	//! The default as SQL text, empty for a parameter without a default
	vector<string> parameter_defaults;
	//! UNKNOWN when no RETURNS type is declared
	LanguageTypeView return_type;
};

//! What a create_validate callback publishes: owned and read by core, the callback only writes it through its input
struct ScalarFunctionCreateValidateOutput {
	//! The rewritten source of each member, if any
	vector<optional<string>> member_sources;
	//! The descriptions published for each member
	vector<vector<FunctionDescription>> descriptions;
};

//! The input of a language's create_validate callback. The members are copies with read-only type views, so the
//! callback cannot change a stored signature. What it publishes goes to output core owns and reads after the callback
class ScalarFunctionCreateValidateInput {
public:
	ScalarFunctionCreateValidateInput(ClientContext &context, const QualifiedName &function_name,
	                                  const string &statement_text, vector<LanguageMemberView> members,
	                                  vector<vector<LogicalType>> description_types,
	                                  ScalarFunctionCreateValidateOutput &output);

	ClientContext &context;
	//! The function being created, catalog-qualified
	const QualifiedName &function_name;
	//! The CREATE statement text the definition was parsed from, empty for a definition built programmatically
	const string &statement_text;
	const vector<LanguageMemberView> members;

public:
	//! Rewrite the stored source of a member
	void SetMemberSource(idx_t member_idx, string source);
	//! Publish documentation for a member. Core sets the description's parameter names and types to the member's
	//! signature, ANY for untyped parameters, so it is released with the member when the member is replaced or dropped
	void AddDescription(idx_t member_idx, FunctionDescription description);

private:
	//! The documented parameter types of each member, ANY for untyped parameters
	vector<vector<LogicalType>> description_types;
	ScalarFunctionCreateValidateOutput &output;
};

//! The scalar function set implementing a language, looked up in the system catalog with autoload by name. Returns
//! nullptr when no function of that name exists, and throws when the function is not declared as a language
optional_ptr<ScalarFunctionCatalogEntry> TryGetLanguageFunction(ClientContext &context, const string &language);

} // namespace duckdb
