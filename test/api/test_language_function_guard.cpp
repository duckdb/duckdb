#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/function/function_language.hpp"
#include "duckdb/function/language_macro_function.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parsed_data/alter_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parsed_data/alter_scalar_function_info.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// SQL cannot reach the invariants below: it cannot create an internal macro entry, the stock grammar never nests an
// unresolved type inside a container, CREATE FUNCTION ... LANGUAGE carries one member per statement, an undeclared
// RETURNS type with metadata needs a hand-built member, the validator's type views are a C++ interface over types
// with extension metadata only programmatic types carry, and ClientContext::RegisterFunction is a C++ registration
// path. The SQL-observable behavior stays in test/sql/function/language_function.

namespace {

static void ConstantCallReplace(ScalarFunctionCallReplaceInput &input) {
	input.SetReplacement(ConstantExpression::FromValue(Value(input.source)));
}

static void DirectCallUnsupported(DataChunk &args, ExpressionState &state, Vector &result) {
	throw InvalidInputException("test language functions cannot be called directly");
}

//! Register a function language whose members return their source, the way an extension registers a function
static void RegisterTestLanguage(DatabaseInstance &db, const string &language,
                                 scalar_function_create_validate_t validate = nullptr) {
	ScalarFunction function(Identifier(language), vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                        DirectCallUnsupported, nullptr, nullptr, nullptr, LogicalType::ANY);
	function.SetCallReplaceCallback(ConstantCallReplace);
	ScalarFunctionSet set {Identifier(language)};
	set.AddFunction(std::move(function));
	set.DeclareLanguage();
	set.SetCreateValidateCallback(validate);
	CreateScalarFunctionInfo info(std::move(set));
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateFunction(data, info);
}

} // namespace

static unique_ptr<MacroFunction> DateMember() {
	auto member = make_uniq<LanguageMacroFunction>("intlang", "date member");
	member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
	member->types.push_back(LogicalType::DATE);
	return std::move(member);
}

TEST_CASE("Member mutations respect internal entry protection", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterTestLanguage(*db.instance, "intlang");

	// register an internal two-member language entry in the system catalog, the way an extension
	// registering functions does
	CreateMacroInfo info(CatalogType::MACRO_ENTRY);
	info.SetFunctionName(Identifier("internal_fun"));
	info.internal = true;
	auto int_member = make_uniq<LanguageMacroFunction>("intlang", "int member");
	int_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
	int_member->types.push_back(LogicalType::INTEGER);
	info.macros.push_back(std::move(int_member));
	auto varchar_member = make_uniq<LanguageMacroFunction>("intlang", "varchar member");
	varchar_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
	varchar_member->types.push_back(LogicalType::VARCHAR);
	info.macros.push_back(std::move(varchar_member));
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	auto &schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	schema.CreateFunction(data, info);

	// member-granular drop from SQL is an alter, which the generic binder refuses for system catalog entries
	auto result = con.Query("DROP FUNCTION internal_fun(INTEGER)");
	REQUIRE_FAIL(result);
	REQUIRE(StringUtil::Contains(result->GetError(), "System Catalog"));

	// a CREATE from SQL resolves into the user catalog and creates a shadowing entry there, it
	// never merges into the system entry
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION internal_fun(x DATE) LANGUAGE intlang AS 'date member'"));
	result = con.Query("SELECT count(*) FROM duckdb_functions() WHERE function_name = 'internal_fun' AND "
	                   "database_name = 'memory'");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE_NO_FAIL(con.Query("DROP FUNCTION internal_fun"));

	// a direct CREATE on the schema never merges into the existing entry, even with internal authority
	CreateMacroInfo create_info(CatalogType::MACRO_ENTRY);
	create_info.SetFunctionName(Identifier("internal_fun"));
	create_info.internal = true;
	create_info.macros.push_back(DateMember());
	auto create_data = CatalogTransaction::GetSystemTransaction(*db.instance);
	REQUIRE_THROWS_WITH(schema.CreateFunction(create_data, create_info), Catch::Matchers::Contains("already exists"));

	// an overload add is an alter of the entry, and the internal protection applies to it
	AlterEntryData add_data(QualifiedName(Identifier(), Identifier::DefaultSchema(), Identifier("internal_fun")),
	                        OnEntryNotFound::THROW_EXCEPTION);
	AddMacroOverloadInfo add_info(add_data, DateMember(), OnCreateConflict::ERROR_ON_CONFLICT);
	auto add_transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
	REQUIRE_THROWS_WITH(schema.Alter(add_transaction, add_info), Catch::Matchers::Contains("internal system entry"));

	// the entry is untouched and still callable
	result = con.Query("SELECT internal_fun(1), internal_fun('a'::VARCHAR)");
	REQUIRE(CHECK_COLUMN(result, 0, {"int member"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"varchar member"}));

	// the drop guard directly: a member drop without authority is rejected ...
	AlterEntryData drop_data(QualifiedName(Identifier(), Identifier::DefaultSchema(), Identifier("internal_fun")),
	                         OnEntryNotFound::THROW_EXCEPTION);
	RemoveMacroOverloadInfo drop_info(drop_data, CatalogType::MACRO_ENTRY, {LogicalType::INTEGER});
	con.BeginTransaction();
	REQUIRE_THROWS_WITH(schema.Alter(schema.GetCatalogTransaction(*con.context), drop_info),
	                    Catch::Matchers::Contains("internal system entry"));
	con.Rollback();

	// an extension registering internal members one at a time adds them as overload alters that carry
	// the authority the guard checks, like function overloads
	AddMacroOverloadInfo readd_info(add_data, DateMember(), OnCreateConflict::ERROR_ON_CONFLICT);
	readd_info.allow_internal = true;
	auto readd_transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
	schema.Alter(readd_transaction, readd_info);
	result = con.Query("SELECT internal_fun(DATE '2020-01-01'), internal_fun('a'::VARCHAR)");
	REQUIRE(CHECK_COLUMN(result, 0, {"date member"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"varchar member"}));
}

static LogicalType UnresolvedUserType(const string &name) {
	vector<unique_ptr<ParsedExpression>> no_children;
	return LogicalType::UNBOUND(make_uniq<TypeExpression>(Identifier(name), std::move(no_children)));
}

TEST_CASE("Nested unbound member types resolve at CREATE", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterTestLanguage(*db.instance, "nestlang");
	REQUIRE_NO_FAIL(con.Query("CREATE TYPE mood AS ENUM ('happy', 'sad')"));

	// a dialect transformer may emit a concrete container around an unresolved user type, unlike
	// the stock grammar, which wraps the whole unresolved type at the top level
	auto info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	info->SetFunctionName(Identifier("nested_fun"));
	auto list_member = make_uniq<LanguageMacroFunction>("nestlang", "arg:0");
	list_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
	list_member->types.push_back(LogicalType::LIST(UnresolvedUserType("mood")));
	list_member->return_type = LogicalType::LIST(UnresolvedUserType("mood"));
	info->macros.push_back(std::move(list_member));
	auto struct_member = make_uniq<LanguageMacroFunction>("nestlang", "struct member");
	struct_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
	struct_member->types.push_back(LogicalType::STRUCT({{"m", UnresolvedUserType("mood")}}));
	info->macros.push_back(std::move(struct_member));
	auto statement = make_uniq<CreateStatement>();
	statement->info = std::move(info);
	unique_ptr<SQLStatement> sql_statement = std::move(statement);
	auto result = con.Query(std::move(sql_statement));
	REQUIRE_NO_FAIL(*result);

	// the stored signatures are fully resolved: overload matching selects by the nested user type,
	// the RETURNS cast applies, and introspection shows resolved types
	auto call = con.Query("SELECT typeof(nested_fun(['happy'::mood])), nested_fun({'m': 'happy'::mood})");
	REQUIRE(CHECK_COLUMN(call, 0, {"ENUM('happy', 'sad')[]"}));
	REQUIRE(CHECK_COLUMN(call, 1, {"struct member"}));
	auto types = con.Query("SELECT bool_and(parameter_types[1] NOT LIKE '%mood%') "
	                       "FROM duckdb_functions() WHERE function_name = 'nested_fun'");
	REQUIRE(CHECK_COLUMN(types, 0, {true}));

	// bound sibling subtrees keep their aliases: two members whose aliased payloads differ must
	// stay distinct signatures when the unresolved sibling is bound
	auto alias_info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	alias_info->SetFunctionName(Identifier("aliased_sibling"));
	for (auto payload_alias : {"payload_a", "payload_b"}) {
		auto member = make_uniq<LanguageMacroFunction>("nestlang", payload_alias);
		member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
		child_list_t<LogicalType> fields;
		fields.emplace_back("payload", LogicalType::LIST(LogicalType::INTEGER).WithAlias(payload_alias));
		fields.emplace_back("m", UnresolvedUserType("mood"));
		member->types.push_back(LogicalType::STRUCT(std::move(fields)));
		alias_info->macros.push_back(std::move(member));
	}
	auto alias_statement = make_uniq<CreateStatement>();
	alias_statement->info = std::move(alias_info);
	unique_ptr<SQLStatement> alias_sql = std::move(alias_statement);
	auto alias_result = con.Query(std::move(alias_sql));
	REQUIRE_NO_FAIL(*alias_result);
	auto alias_types = con.Query("SELECT count(*), bool_and(parameter_types[1] LIKE '%payload_a%' OR "
	                             "parameter_types[1] LIKE '%payload_b%') "
	                             "FROM duckdb_functions() WHERE function_name = 'aliased_sibling'");
	REQUIRE(CHECK_COLUMN(alias_types, 0, {2}));
	REQUIRE(CHECK_COLUMN(alias_types, 1, {true}));
}

TEST_CASE("Batch member creation follows the overload identity", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterTestLanguage(*db.instance, "batchlang");

	// a dialect may submit several members in one CREATE: the set must satisfy the same conflict
	// identity as incremental creation, or EXPORT emits a set IMPORT cannot re-create
	auto make_member = [](const string &source, bool with_default) {
		auto member = make_uniq<LanguageMacroFunction>("batchlang", source);
		member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("a")));
		member->types.push_back(LogicalType::INTEGER);
		if (with_default) {
			auto default_expr = make_uniq<ConstantExpression>(Literal(LiteralKind::INTEGER, "5"));
			default_expr->SetAlias(Identifier("c"));
			member->default_parameters[Identifier("c")] = std::move(default_expr);
			member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("c")));
			member->types.push_back(LogicalType::INTEGER);
		}
		return member;
	};

	auto info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	info->SetFunctionName(Identifier("batch_fun"));
	info->macros.push_back(make_member("fixed", false));
	info->macros.push_back(make_member("ranged", true));
	auto statement = make_uniq<CreateStatement>();
	statement->info = std::move(info);
	unique_ptr<SQLStatement> sql_statement = std::move(statement);
	auto result = con.Query(std::move(sql_statement));
	REQUIRE_FAIL(result);
	REQUIRE(StringUtil::Contains(result->GetError(), "conflicting overload members"));

	// the identity is compared on the resolved signatures: an unresolved spelling of the same
	// type must not slip past the pairwise check
	auto spelled_info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	spelled_info->SetFunctionName(Identifier("batch_fun"));
	auto spelled_member = make_uniq<LanguageMacroFunction>("batchlang", "fixed");
	spelled_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("a")));
	spelled_member->types.push_back(UnresolvedUserType("integer"));
	spelled_info->macros.push_back(std::move(spelled_member));
	spelled_info->macros.push_back(make_member("ranged", true));
	auto spelled_statement = make_uniq<CreateStatement>();
	spelled_statement->info = std::move(spelled_info);
	unique_ptr<SQLStatement> spelled_sql = std::move(spelled_statement);
	auto spelled_result = con.Query(std::move(spelled_sql));
	REQUIRE_FAIL(spelled_result);
	REQUIRE(StringUtil::Contains(spelled_result->GetError(), "conflicting overload members"));

	// a pairwise valid batch is accepted
	auto valid_info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	valid_info->SetFunctionName(Identifier("batch_fun"));
	valid_info->macros.push_back(make_member("fixed", false));
	auto varchar_member = make_uniq<LanguageMacroFunction>("batchlang", "varchar ranged");
	varchar_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("a")));
	varchar_member->types.push_back(LogicalType::VARCHAR);
	auto default_expr = make_uniq<ConstantExpression>(Literal(LiteralKind::INTEGER, "5"));
	default_expr->SetAlias(Identifier("c"));
	varchar_member->default_parameters[Identifier("c")] = std::move(default_expr);
	varchar_member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("c")));
	varchar_member->types.push_back(LogicalType::INTEGER);
	valid_info->macros.push_back(std::move(varchar_member));
	auto valid_statement = make_uniq<CreateStatement>();
	valid_statement->info = std::move(valid_info);
	unique_ptr<SQLStatement> valid_sql = std::move(valid_statement);
	auto valid_result = con.Query(std::move(valid_sql));
	REQUIRE_NO_FAIL(*valid_result);
	auto count = con.Query("SELECT count(*) FROM duckdb_functions() WHERE function_name = 'batch_fun'");
	REQUIRE(CHECK_COLUMN(count, 0, {2}));
}

//! A zero-parameter language member whose undeclared RETURNS type carries extension metadata
static unique_ptr<LanguageMacroFunction> UndeclaredReturnsMetadataMember(const string &language) {
	auto ext_info = make_uniq<ExtensionTypeInfo>();
	ext_info->modifiers.emplace_back(Value::INTEGER(1));
	auto member = make_uniq<LanguageMacroFunction>(language, "x");
	member->return_type = LogicalType(LogicalTypeId::UNKNOWN).WithExtensionInfo(std::move(ext_info));
	return member;
}

TEST_CASE("Metadata on an undeclared RETURNS type is rejected at the catalog boundary", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	// an undeclared RETURNS type serializes as its bare default, so attached metadata would
	// silently vanish on reopen: the rejection sits at the catalog boundary every producer funnels
	// through, not only in the CREATE binder
	RegisterTestLanguage(*db.instance, "unkretlang");

	auto info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	info->SetFunctionName(Identifier("unk_ret_fun"));
	info->macros.push_back(UndeclaredReturnsMetadataMember("unkretlang"));
	auto statement = make_uniq<CreateStatement>();
	statement->info = std::move(info);
	auto result = con.Query(std::move(statement));
	REQUIRE_FAIL(result);
	REQUIRE(StringUtil::Contains(result->GetError(), "metadata to an undeclared RETURNS type"));

	// the direct registration path an extension uses bypasses the CREATE binder and is rejected too
	CreateMacroInfo direct_info(CatalogType::MACRO_ENTRY);
	direct_info.SetFunctionName(Identifier("unk_ret_direct"));
	direct_info.macros.push_back(UndeclaredReturnsMetadataMember("unkretlang"));
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	auto &schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	REQUIRE_THROWS_WITH(schema.CreateFunction(data, direct_info),
	                    Catch::Matchers::Contains("attaches type metadata to an undeclared RETURNS type"));
}

TEST_CASE("The catalog API creates a language member in a database that needs legacy CASE normalization", "[api]") {
	// SQL rejects a language member for this storage version before normalization: CREATE, the overload add and COPY
	// FROM DATABASE gate it first. The catalog API creates entries without that gate
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("language_legacy_case.db");
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS legacy (STORAGE_VERSION 'v2.0.0')"));
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	// marks the database modified, as a statement creating the entry would
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE legacy.main.marker(i INTEGER)"));
	CreateMacroInfo info(CatalogType::MACRO_ENTRY);
	info.SetQualifiedName(QualifiedName(Identifier("legacy"), Identifier::DefaultSchema(), Identifier("legacy_fun")));
	auto member = make_uniq<LanguageMacroFunction>("legacylang", "body");
	member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("x")));
	info.macros.push_back(std::move(member));
	auto &catalog = Catalog::GetCatalog(*con.context, "legacy");
	auto &schema = catalog.GetSchema(*con.context, Identifier::DefaultSchema());
	// legacy CASE normalization rewrites macro bodies, a language member has a source instead of one
	REQUIRE(schema.CreateFunction(catalog.GetCatalogTransaction(*con.context), info));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
}

static void CreateMembers(Connection &con, const string &name, vector<unique_ptr<LanguageMacroFunction>> members) {
	auto info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	info->SetFunctionName(Identifier(name));
	for (auto &member : members) {
		info->macros.push_back(std::move(member));
	}
	auto statement = make_uniq<CreateStatement>();
	statement->info = std::move(info);
	REQUIRE_NO_FAIL(con.Query(std::move(statement)));
}

// the view gives the validator no handle to a stored type: every accessor returns a value or another view
static_assert(!std::is_convertible<LanguageTypeView, LogicalType>::value, "a view must not convert to a type");
static_assert(std::is_same<decltype(std::declval<const LanguageTypeView &>().GetChild(0)), LanguageTypeView>::value,
              "a child is a view by value");
static_assert(std::is_same<decltype(std::declval<const LanguageTypeView &>().ToString()), string>::value,
              "the rendering is a copy");
static_assert(
    std::is_same<decltype(std::declval<const LanguageMemberView &>().parameter_types), vector<LanguageTypeView>>::value,
    "parameter types are views");

// the call inputs are views too, so are a probed argument's type and an evaluated argument's value
static_assert(std::is_same<decltype(std::declval<const ScalarFunctionCallReplaceInput &>().parameter_types),
                           const vector<LanguageTypeView>>::value,
              "declared parameter types are views");
static_assert(std::is_same<decltype(std::declval<const ScalarFunctionCallReplaceInput &>().return_type),
                           const LanguageTypeView>::value,
              "the declared return type is a view");
static_assert(std::is_same<decltype(std::declval<const LanguageArgumentProbe &>().type), LanguageTypeView>::value,
              "a probed type is a view");
static_assert(!std::is_convertible<LanguageValueView, Value>::value, "a value view must not convert to a value");
static_assert(std::is_same<decltype(std::declval<const LanguageValueView &>().GetType()), LanguageTypeView>::value,
              "a value's type is a view");

// a validator publishes descriptions and sources but cannot read them back: they carry the stored signature types
template <class T, class = void>
struct HasTakeDescriptions : std::false_type {};
template <class T>
struct HasTakeDescriptions<T, decltype(void(std::declval<T &>().TakeDescriptions()))> : std::true_type {};
template <class T, class = void>
struct HasGetMemberSource : std::false_type {};
template <class T>
struct HasGetMemberSource<T, decltype(void(std::declval<T &>().GetMemberSource(0)))> : std::true_type {};
static_assert(!HasTakeDescriptions<ScalarFunctionCreateValidateInput>::value, "descriptions are core-only output");
static_assert(!HasGetMemberSource<ScalarFunctionCreateValidateInput>::value, "sources are core-only output");

static string received_rendering;
static string received_out_of_range;

//! Renders a member's types through the view
static string RenderView(const LanguageTypeView &view) {
	string result = view.ToString() + "|" + EnumUtil::ToString(view.GetId()) + "|" + view.GetAlias();
	for (idx_t i = 0; i < view.GetChildCount(); i++) {
		result += "|" + view.GetChildName(i) + ":" + view.GetChild(i).ToString();
	}
	return result;
}

//! The errors of reading the child past the last one of a view
static string RenderOutOfRange(const LanguageTypeView &view) {
	string result;
	try {
		view.GetChildName(view.GetChildCount());
	} catch (std::exception &ex) {
		result += ErrorData(ex).RawMessage() + "\n";
	}
	try {
		view.GetChild(view.GetChildCount());
	} catch (std::exception &ex) {
		result += ErrorData(ex).RawMessage();
	}
	return result;
}

static void RecordViews(ScalarFunctionCreateValidateInput &input) {
	received_rendering.clear();
	for (auto &type : input.members[0].parameter_types) {
		received_rendering += RenderView(type) + "\n";
	}
	received_rendering += RenderView(input.members[0].return_type);
	received_out_of_range = RenderOutOfRange(input.members[0].parameter_types[1]);
}

TEST_CASE("A validator reads member types through read-only views", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterTestLanguage(*db.instance, "viewlang", RecordViews);
	// the view keeps the stored identity: a BLOB aliased as GEOMETRY stays one, where a storage round trip would
	// migrate it to the native geometry type
	auto metadata = make_uniq<ExtensionTypeInfo>();
	metadata->modifiers.emplace_back(Value::INTEGER(1));
	auto geometry_alias = LogicalType(LogicalTypeId::BLOB).WithAlias("GEOMETRY").WithExtensionInfo(std::move(metadata));
	auto member = make_uniq<LanguageMacroFunction>("viewlang", "x");
	for (auto name : {"g", "s", "m", "l", "a", "n", "u"}) {
		member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier(name)));
	}
	member->types.push_back(geometry_alias);
	member->types.push_back(LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}));
	member->types.push_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::BIGINT));
	member->types.push_back(LogicalType::LIST(LogicalType::DOUBLE));
	member->types.push_back(LogicalType::ARRAY(LogicalType::INTEGER, 3));
	member->types.push_back(LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}));
	member->types.push_back(LogicalType::UNKNOWN);
	vector<unique_ptr<LanguageMacroFunction>> members;
	members.push_back(std::move(member));
	CreateMembers(con, "view_fun", std::move(members));
	REQUIRE(received_rendering == "GEOMETRY(1)|BLOB|GEOMETRY\n"
	                              "STRUCT(a INTEGER, b VARCHAR)|STRUCT||a:INTEGER|b:VARCHAR\n"
	                              "MAP(VARCHAR, BIGINT)|MAP||key:VARCHAR|value:BIGINT\n"
	                              "DOUBLE[]|LIST||:DOUBLE\n"
	                              "INTEGER[3]|ARRAY||:INTEGER\n"
	                              "UNION(a INTEGER, b VARCHAR)|UNION||a:INTEGER|b:VARCHAR\n"
	                              "UNKNOWN|UNKNOWN|\n"
	                              "UNKNOWN|UNKNOWN|");
	// reading past the last child is an error, not a read out of bounds
	REQUIRE(received_out_of_range ==
	        "GetChildName: child index 2 is out of range\nGetChild: child index 2 is out of range");

	// the stored type is unchanged, metadata included
	con.BeginTransaction();
	auto &entry =
	    Catalog::GetEntry(*con.context, CatalogType::MACRO_ENTRY,
	                      QualifiedName(Identifier("memory"), Identifier::DefaultSchema(), Identifier("view_fun")));
	auto &stored = entry.Cast<ScalarMacroCatalogEntry>().macros[0]->types[0];
	REQUIRE(stored.id() == LogicalTypeId::BLOB);
	REQUIRE(stored.GetAlias() == "GEOMETRY");
	REQUIRE(stored.GetTypeInfo().extension_info->modifiers.size() == 1);
	con.Rollback();
	received_rendering.clear();
}

static string received_call_rendering;

static void RecordCallViews(ScalarFunctionCallReplaceInput &input) {
	received_call_rendering = RenderView(input.parameter_types[0]) + "\n" + RenderView(input.return_type) + "\n" +
	                          RenderView(input.ProbeArgument(0).type) + "\n";
	auto value = input.EvaluateArgument(0);
	REQUIRE(value);
	received_call_rendering += RenderView(value->GetType()) + "|" + value->ToString();
	input.SetReplacement(ConstantExpression::FromValue(Value(input.source)));
}

TEST_CASE("A call_replace callback reads declared, probed and folded types through read-only views", "[api]") {
	// only programmatic types carry extension metadata, and the views are a C++ interface
	DuckDB db(nullptr);
	Connection con(db);
	ScalarFunction function(Identifier("callviewlang"), vector<LogicalType> {LogicalType::VARCHAR},
	                        LogicalType::VARCHAR, DirectCallUnsupported, nullptr, nullptr, nullptr, LogicalType::ANY);
	function.SetCallReplaceCallback(RecordCallViews);
	ScalarFunctionSet set {Identifier("callviewlang")};
	set.AddFunction(std::move(function));
	set.DeclareLanguage();
	CreateScalarFunctionInfo info(std::move(set));
	Catalog::GetSystemCatalog(*db.instance)
	    .CreateFunction(CatalogTransaction::GetSystemTransaction(*db.instance), info);

	// the declared RETURNS type keeps the stored identity, a BLOB aliased as GEOMETRY with its metadata. A call cannot
	// pass an argument of a type only programmatic types carry, so the parameter is a plain INTEGER
	auto metadata = make_uniq<ExtensionTypeInfo>();
	metadata->modifiers.emplace_back(Value::INTEGER(1));
	auto geometry_alias = LogicalType(LogicalTypeId::BLOB).WithAlias("GEOMETRY").WithExtensionInfo(std::move(metadata));
	auto member = make_uniq<LanguageMacroFunction>("callviewlang", "called");
	member->parameters.push_back(make_uniq<ColumnRefExpression>(Identifier("g")));
	member->types.push_back(LogicalType::INTEGER);
	member->return_type = geometry_alias;
	vector<unique_ptr<LanguageMacroFunction>> members;
	members.push_back(std::move(member));
	CreateMembers(con, "call_view_fun", std::move(members));
	auto result = con.Query("SELECT call_view_fun(42)::VARCHAR");
	REQUIRE(CHECK_COLUMN(result, 0, {"called"}));
	REQUIRE(received_call_rendering == "INTEGER|INTEGER|\n"
	                                   "GEOMETRY(1)|BLOB|GEOMETRY\n"
	                                   "INTEGER|INTEGER|\n"
	                                   "INTEGER|INTEGER||42");

	// the stored type is unchanged, metadata included
	con.BeginTransaction();
	auto &entry = Catalog::GetEntry(
	    *con.context, CatalogType::MACRO_ENTRY,
	    QualifiedName(Identifier("memory"), Identifier::DefaultSchema(), Identifier("call_view_fun")));
	auto &stored = entry.Cast<ScalarMacroCatalogEntry>().macros[0]->return_type;
	REQUIRE(stored.id() == LogicalTypeId::BLOB);
	REQUIRE(stored.GetAlias() == "GEOMETRY");
	REQUIRE(stored.GetTypeInfo().extension_info->modifiers.size() == 1);
	con.Rollback();
}

static void NoDirectCall(DataChunk &args, ExpressionState &state, Vector &result) {
	throw InvalidInputException("no direct call");
}

static void RejectInvalid(ScalarFunctionCreateValidateInput &input) {
	if (input.members[0].source == "invalid") {
		throw BinderException("ctxlang: rejected");
	}
}

TEST_CASE("Registering overloads through the client context keeps the language declaration", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterTestLanguage(*db.instance, "ctxlang", RejectInvalid);
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION ctx_fun() LANGUAGE ctxlang AS 'before'"));

	// an ordinary overload added to the language function through the client context
	CreateScalarFunctionInfo overload_info(
	    ScalarFunction("ctxlang", vector<LogicalType> {LogicalType::INTEGER}, LogicalType::INTEGER, NoDirectCall));
	con.context->RegisterFunction(overload_info);

	auto result = con.Query("SELECT ctx_fun()");
	REQUIRE(CHECK_COLUMN(result, 0, {"before"}));
	REQUIRE_FAIL(con.Query("CREATE FUNCTION ctx_rejected() LANGUAGE ctxlang AS 'invalid'"));

	// a declared language registered for another schema is rejected: member calls only look in the main schema
	ScalarFunction schema_function("ctx_schema_lang", vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                               NoDirectCall, nullptr, nullptr, nullptr, LogicalType::ANY);
	ScalarFunctionSet schema_set {Identifier("ctx_schema_lang")};
	schema_set.AddFunction(std::move(schema_function));
	schema_set.DeclareLanguage();
	CreateScalarFunctionInfo schema_info(std::move(schema_set));
	schema_info.SetQualifiedName(QualifiedName(Identifier(), Identifier("pg_catalog"), Identifier("ctx_schema_lang")));
	REQUIRE_THROWS_WITH(con.context->RegisterFunction(schema_info),
	                    Catch::Matchers::Contains("must be registered in the main schema of the system catalog"));
	// ... and accepted in the main schema
	schema_info.SetQualifiedName(
	    QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("ctx_schema_lang")));
	con.context->RegisterFunction(schema_info);
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION ctx_schema_fun() LANGUAGE ctx_schema_lang AS 'body'"));

	// an undeclared set added to a language inherits its declaration: the check runs on the merged set, and the
	// existing function is looked up under the whole path, so the nested schema does not find system.main's language
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto schema_data = CatalogTransaction::GetSystemTransaction(*db.instance);
	CreateSchemaInfo outer_schema;
	outer_schema.SetQualifiedName(QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier()}));
	outer_schema.internal = true;
	system_catalog.CreateSchema(schema_data, outer_schema);
	CreateSchemaInfo nested_schema;
	nested_schema.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier::DefaultSchema(), Identifier()}));
	nested_schema.internal = true;
	system_catalog.CreateSchema(schema_data, nested_schema);
	CreateScalarFunctionInfo inherit_info(
	    ScalarFunction("ctxlang", vector<LogicalType> {LogicalType::VARCHAR, LogicalType::INTEGER},
	                   LogicalType::VARCHAR, NoDirectCall));
	inherit_info.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier("main"), Identifier("ctxlang")}));
	con.context->RegisterFunction(inherit_info);
	REQUIRE_FALSE(inherit_info.functions.IsLanguage());
	// ... while registering the same set at system.main inherits the declaration and is accepted
	CreateScalarFunctionInfo inherit_main_info(
	    ScalarFunction("ctxlang", vector<LogicalType> {LogicalType::VARCHAR, LogicalType::INTEGER},
	                   LogicalType::VARCHAR, NoDirectCall));
	con.context->RegisterFunction(inherit_main_info);
	REQUIRE(inherit_main_info.functions.IsLanguage());
	result = con.Query("SELECT ctx_fun()");
	REQUIRE(CHECK_COLUMN(result, 0, {"before"}));
}

//! A builtin entry of the system catalog's main schema
template <class T>
static T &GetSystemEntry(DatabaseInstance &db, const string &name) {
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto &schema = Catalog::GetSystemCatalog(db).GetSchema(data, Identifier::DefaultSchema());
	auto entry = schema.GetEntry(data, T::Type, Identifier(name));
	REQUIRE(entry);
	return entry->template Cast<T>();
}

//! The scalar function entry of that name in a schema of the system catalog, if there is one
static optional_ptr<ScalarFunctionCatalogEntry>
TryGetSystemFunction(DatabaseInstance &db, const vector<Identifier> &schema_path, const string &name) {
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto schema = Catalog::GetSystemCatalog(db).GetSchema(data, schema_path, OnEntryNotFound::RETURN_NULL);
	if (!schema) {
		return nullptr;
	}
	auto entry = schema->GetEntry(data, CatalogType::SCALAR_FUNCTION_ENTRY, Identifier(name));
	if (!entry) {
		return nullptr;
	}
	return &entry->Cast<ScalarFunctionCatalogEntry>();
}

static ScalarFunctionCatalogEntry &GetSystemFunction(DatabaseInstance &db, const vector<Identifier> &schema_path,
                                                     const string &name) {
	auto entry = TryGetSystemFunction(db, schema_path, name);
	REQUIRE(entry);
	return *entry;
}

TEST_CASE("The catalog keeps a function language in the main schema on every registration path", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	// Catalog::CreateFunction directly, as the C API V2 registration does, applies the rules the client context used
	// to apply on its own: a declared language for a schema named main nested in another schema is rejected, and one
	// for system.main is created there
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	CreateSchemaInfo outer_schema;
	outer_schema.SetQualifiedName(QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier()}));
	outer_schema.internal = true;
	system_catalog.CreateSchema(data, outer_schema);
	CreateSchemaInfo nested_schema;
	nested_schema.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier::DefaultSchema(), Identifier()}));
	nested_schema.internal = true;
	system_catalog.CreateSchema(data, nested_schema);

	ScalarFunction function("nestedlang", vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                        DirectCallUnsupported, nullptr, nullptr, nullptr, LogicalType::ANY);
	function.SetCallReplaceCallback(ConstantCallReplace);
	ScalarFunctionSet set {Identifier("nestedlang")};
	set.AddFunction(std::move(function));
	set.DeclareLanguage();
	CreateScalarFunctionInfo info(std::move(set));
	info.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier("main"), Identifier("nestedlang")}));
	REQUIRE_THROWS_WITH(system_catalog.CreateFunction(data, info),
	                    Catch::Matchers::Contains("must be registered in the main schema of the system catalog"));
	info.SetQualifiedName(QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("nestedlang")));
	system_catalog.CreateFunction(data, info);
	auto schemas = con.Query("SELECT schema_name FROM duckdb_functions() WHERE function_name = 'nestedlang'");
	REQUIRE(CHECK_COLUMN(schemas, 0, {"main"}));
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION nested_member() LANGUAGE nestedlang AS 'body'"));
	auto result = con.Query("SELECT nested_member()");
	REQUIRE(CHECK_COLUMN(result, 0, {"body"}));

	// an overload registered for the main schema without the declaration joins the language and keeps it
	CreateScalarFunctionInfo overload(ScalarFunction("nestedlang", vector<LogicalType> {LogicalType::INTEGER},
	                                                 LogicalType::VARCHAR, DirectCallUnsupported));
	overload.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	system_catalog.CreateFunction(data, overload);
	auto &language = GetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "nestedlang");
	REQUIRE(language.functions.IsLanguage());
	REQUIRE(language.functions.Size() == 2);
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION nested_member_two() LANGUAGE nestedlang AS 'two'"));
}

static CreateScalarFunctionInfo PlacementLanguage(const string &name, bool declare,
                                                  vector<LogicalType> arguments = {LogicalType::VARCHAR}) {
	ScalarFunction function(Identifier(name), std::move(arguments), LogicalType::VARCHAR, DirectCallUnsupported,
	                        nullptr, nullptr, nullptr, LogicalType::ANY);
	function.SetCallReplaceCallback(ConstantCallReplace);
	ScalarFunctionSet set {Identifier(name)};
	set.AddFunction(std::move(function));
	if (declare) {
		set.DeclareLanguage();
	}
	return CreateScalarFunctionInfo(std::move(set));
}

TEST_CASE("The catalog entry enforces the placement of a function language on every creation API", "[api]") {
	// SQL cannot create a scalar function: the creation APIs, the overload alter and catalogs other than the system
	// catalog are C++ entry points
	DuckDB db(nullptr);
	Connection con(db);
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	CreateSchemaInfo outer_schema;
	outer_schema.SetQualifiedName(QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier()}));
	outer_schema.internal = true;
	system_catalog.CreateSchema(data, outer_schema);
	CreateSchemaInfo nested_schema;
	nested_schema.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier::DefaultSchema(), Identifier()}));
	nested_schema.internal = true;
	system_catalog.CreateSchema(data, nested_schema);
	auto nested_path = vector<Identifier> {Identifier("x"), Identifier::DefaultSchema()};
	auto nested_name = [&](const string &name) {
		return QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier("main"), Identifier(name)});
	};
	auto nested = system_catalog.GetSchema(data, nested_path, OnEntryNotFound::RETURN_NULL);
	REQUIRE(nested);
	REQUIRE(nested->GetSchemaPath() == nested_path);
	auto rejected = Catch::Matchers::Contains("must be registered in the main schema of the system catalog");

	// Catalog::CreateFunction with the schema given, and SchemaCatalogEntry::CreateFunction, reject the declared
	// language in system.x.main: only the final name of that schema is main
	auto with_schema = PlacementLanguage("schema_api_lang", true);
	with_schema.SetQualifiedName(nested_name("schema_api_lang"));
	REQUIRE_THROWS_WITH(system_catalog.CreateFunction(data, *nested, with_schema), rejected);
	auto on_schema = PlacementLanguage("schema_entry_lang", true);
	on_schema.SetQualifiedName(nested_name("schema_entry_lang"));
	REQUIRE_THROWS_WITH(nested->CreateFunction(data, on_schema), rejected);

	// an undeclared ordinary function of that name is accepted there
	auto ordinary = PlacementLanguage("schema_api_lang", false);
	ordinary.SetQualifiedName(nested_name("schema_api_lang"));
	REQUIRE(system_catalog.CreateFunction(data, *nested, ordinary));

	// an overload alter that would turn it into a language in that schema is rejected, the function stays as it was
	auto declaring = PlacementLanguage("schema_api_lang", true, {LogicalType::VARCHAR, LogicalType::INTEGER});
	declaring.SetQualifiedName(nested_name("schema_api_lang"));
	AddScalarFunctionOverloadInfo alter(
	    AlterEntryData(nested_name("schema_api_lang"), OnEntryNotFound::THROW_EXCEPTION),
	    unique_ptr_cast<CreateInfo, CreateScalarFunctionInfo>(declaring.Copy()));
	REQUIRE_THROWS_WITH(system_catalog.Alter(data, alter), rejected);
	auto &unchanged = GetSystemFunction(*db.instance, nested_path, "schema_api_lang");
	REQUIRE_FALSE(unchanged.functions.IsLanguage());
	REQUIRE(unchanged.functions.Size() == 1);

	// a declared language outside the system catalog is rejected, an ordinary function there is accepted
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	// the creation below writes to the database without a statement marking it as modified
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE placement_marker(i INTEGER)"));
	auto &memory_catalog = Catalog::GetCatalog(*con.context, "memory");
	auto in_memory = PlacementLanguage("memory_lang", true);
	in_memory.internal = false;
	in_memory.SetQualifiedName(
	    QualifiedName(Identifier("memory"), Identifier::DefaultSchema(), Identifier("memory_lang")));
	REQUIRE_THROWS_WITH(memory_catalog.CreateFunction(*con.context, in_memory), rejected);
	auto memory_ordinary = PlacementLanguage("memory_lang", false);
	memory_ordinary.internal = false;
	memory_ordinary.SetQualifiedName(
	    QualifiedName(Identifier("memory"), Identifier::DefaultSchema(), Identifier("memory_lang")));
	REQUIRE(memory_catalog.CreateFunction(*con.context, memory_ordinary));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	// every creation API accepts the declared language in system.main, where its members bind
	auto &main_schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	auto main_language = PlacementLanguage("main_placed_lang", true);
	main_language.SetQualifiedName(
	    QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("main_placed_lang")));
	REQUIRE(main_schema.CreateFunction(data, main_language));
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION main_placed() LANGUAGE main_placed_lang AS 'placed'"));
	auto result = con.Query("SELECT main_placed()");
	REQUIRE(CHECK_COLUMN(result, 0, {"placed"}));

	// the extension loader keeps an explicit nested schema path instead of flattening it to its default schema, so
	// the entry rejects a declared language for system.x.main and creates no main.loader_nested_lang
	ExtensionLoader loader(*db.instance, "nestext");
	auto loader_nested = PlacementLanguage("loader_nested_lang", true);
	loader_nested.SetQualifiedName(nested_name("loader_nested_lang"));
	REQUIRE_THROWS_WITH(loader.RegisterFunction(std::move(loader_nested)), rejected);
	REQUIRE_FALSE(TryGetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "loader_nested_lang"));
	// ... and an undeclared function for system.x.main keeps that qualification
	auto loader_ordinary = PlacementLanguage("loader_nested_fun", false);
	loader_ordinary.SetQualifiedName(nested_name("loader_nested_fun"));
	loader.RegisterFunction(std::move(loader_ordinary));
	REQUIRE(TryGetSystemFunction(*db.instance, nested_path, "loader_nested_fun"));
	REQUIRE_FALSE(TryGetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "loader_nested_fun"));

	// the same for a nested schema whose final name is an extension's dedicated schema
	ExtensionLoader schema_loader(*db.instance, "nestschemaext");
	schema_loader.UseDedicatedSchemaForExtension("nest_ext_schema");
	CreateSchemaInfo nested_ext_schema;
	nested_ext_schema.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("x"), Identifier("nest_ext_schema"), Identifier()}));
	nested_ext_schema.internal = true;
	system_catalog.CreateSchema(data, nested_ext_schema);
	auto nested_ext_path = vector<Identifier> {Identifier("x"), Identifier("nest_ext_schema")};
	auto ext_nested = PlacementLanguage("ext_nested_lang", true);
	ext_nested.SetQualifiedName(QualifiedName::FromPath(
	    {Identifier("system"), Identifier("x"), Identifier("nest_ext_schema"), Identifier("ext_nested_lang")}));
	REQUIRE_THROWS_WITH(schema_loader.RegisterFunction(std::move(ext_nested)), rejected);
	REQUIRE_FALSE(TryGetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "ext_nested_lang"));
	auto ext_nested_ordinary = PlacementLanguage("ext_nested_fun", false);
	ext_nested_ordinary.SetQualifiedName(QualifiedName::FromPath(
	    {Identifier("system"), Identifier("x"), Identifier("nest_ext_schema"), Identifier("ext_nested_fun")}));
	schema_loader.RegisterFunction(std::move(ext_nested_ordinary));
	REQUIRE(TryGetSystemFunction(*db.instance, nested_ext_path, "ext_nested_fun"));

	// a default-schema registration is still placed: an ordinary function in the extension's top-level schema, a
	// declared language in main
	schema_loader.RegisterFunction(PlacementLanguage("ext_default_fun", false));
	REQUIRE(TryGetSystemFunction(*db.instance, {Identifier("nest_ext_schema")}, "ext_default_fun"));
	schema_loader.RegisterFunction(PlacementLanguage("ext_default_lang", true));
	REQUIRE(TryGetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "ext_default_lang"));
	REQUIRE_FALSE(TryGetSystemFunction(*db.instance, {Identifier("nest_ext_schema")}, "ext_default_lang"));

	// every kind of function registration keeps an explicit nested path and places a default-schema one in the
	// extension's schema: aggregates, table functions and macros
	auto has_entry = [&](const vector<Identifier> &path, CatalogType type, const string &name) {
		auto entry_schema = system_catalog.GetSchema(data, path, OnEntryNotFound::RETURN_NULL);
		return entry_schema && entry_schema->GetEntry(data, type, Identifier(name));
	};
	auto aggregate = [&](const string &name) {
		auto &sum = GetSystemEntry<AggregateFunctionCatalogEntry>(*db.instance, "sum");
		AggregateFunctionSet set = sum.functions;
		set.name = Identifier(name);
		return CreateAggregateFunctionInfo(std::move(set));
	};
	auto table_function = [&](const string &name) {
		TableFunction function(Identifier(name), vector<LogicalType> {}, nullptr);
		return CreateTableFunctionInfo(TableFunctionSet(std::move(function)));
	};
	auto macro = [&](const string &name) {
		auto info = make_uniq<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
		info->SetFunctionName(Identifier(name));
		info->internal = true;
		info->macros.push_back(make_uniq<ScalarMacroFunction>(ConstantExpression::FromValue(Value::INTEGER(1))));
		return info;
	};
	auto nested_agg = aggregate("ext_nested_agg");
	nested_agg.SetQualifiedName(nested_name("ext_nested_agg"));
	schema_loader.RegisterFunction(std::move(nested_agg));
	REQUIRE(has_entry(nested_path, CatalogType::AGGREGATE_FUNCTION_ENTRY, "ext_nested_agg"));
	REQUIRE_FALSE(has_entry({Identifier("nest_ext_schema")}, CatalogType::AGGREGATE_FUNCTION_ENTRY, "ext_nested_agg"));
	schema_loader.RegisterFunction(aggregate("ext_default_agg"));
	REQUIRE(has_entry({Identifier("nest_ext_schema")}, CatalogType::AGGREGATE_FUNCTION_ENTRY, "ext_default_agg"));

	auto nested_table = table_function("ext_nested_tf");
	nested_table.SetQualifiedName(nested_name("ext_nested_tf"));
	schema_loader.RegisterFunction(std::move(nested_table));
	REQUIRE(has_entry(nested_path, CatalogType::TABLE_FUNCTION_ENTRY, "ext_nested_tf"));
	REQUIRE_FALSE(has_entry({Identifier("nest_ext_schema")}, CatalogType::TABLE_FUNCTION_ENTRY, "ext_nested_tf"));
	schema_loader.RegisterFunction(table_function("ext_default_tf"));
	REQUIRE(has_entry({Identifier("nest_ext_schema")}, CatalogType::TABLE_FUNCTION_ENTRY, "ext_default_tf"));

	auto nested_macro = macro("ext_nested_macro");
	nested_macro->SetQualifiedName(nested_name("ext_nested_macro"));
	schema_loader.RegisterFunction(*nested_macro);
	REQUIRE(has_entry(nested_path, CatalogType::MACRO_ENTRY, "ext_nested_macro"));
	REQUIRE_FALSE(has_entry({Identifier("nest_ext_schema")}, CatalogType::MACRO_ENTRY, "ext_nested_macro"));
	auto default_macro = macro("ext_default_macro");
	schema_loader.RegisterFunction(*default_macro);
	REQUIRE(has_entry({Identifier("nest_ext_schema")}, CatalogType::MACRO_ENTRY, "ext_default_macro"));
}

static void OverloadIntegerCallReplace(ScalarFunctionCallReplaceInput &input) {
	input.SetReplacement(ConstantExpression::FromValue(Value("integer: " + input.source)));
}

static void OverloadDoubleCallReplace(ScalarFunctionCallReplaceInput &input) {
	input.SetReplacement(ConstantExpression::FromValue(Value("double: " + input.source)));
}

static ScalarFunctionSet OverloadSet(vector<LogicalType> arguments, scalar_function_call_replace_t callback,
                                     bool declare) {
	ScalarFunction function(Identifier("ovlang"), std::move(arguments), LogicalType::VARCHAR, DirectCallUnsupported);
	function.SetCallReplaceCallback(callback);
	ScalarFunctionSet set {Identifier("ovlang")};
	set.AddFunction(std::move(function));
	if (declare) {
		set.DeclareLanguage();
	}
	return set;
}

TEST_CASE("AddFunctionOverload hands a function to the extension whose overloads declare it a language", "[api]") {
	// the extension loader is a C++ registration API. All registrations stay on its system transaction path
	DuckDB db(nullptr);
	Connection con(db);
	ExtensionLoader loader_a(*db.instance, "ext_a");
	loader_a.RegisterFunction(OverloadSet({LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, false));

	// extension B turns A's plain function into a language: it owns the language from then on, so its later
	// undeclared overload joins the language in main instead of staying in B's schema
	ExtensionLoader loader_b(*db.instance, "ext_b");
	loader_b.UseDedicatedSchemaForExtension("ext_b_schema");
	loader_b.AddFunctionOverload(
	    OverloadSet({LogicalType::VARCHAR, LogicalType::INTEGER}, OverloadIntegerCallReplace, true));
	loader_b.RegisterFunction(
	    OverloadSet({LogicalType::VARCHAR, LogicalType::DOUBLE}, OverloadDoubleCallReplace, false));
	auto &language = GetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "ovlang");
	REQUIRE(language.functions.IsLanguage());
	REQUIRE(language.extension_name == "ext_b");
	REQUIRE(language.functions.Size() == 3);
	REQUIRE_FALSE(TryGetSystemFunction(*db.instance, {Identifier("ext_b_schema")}, "ovlang"));
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION ov_int(x INTEGER) LANGUAGE ovlang AS 'i'"));
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION ov_double(x DOUBLE) LANGUAGE ovlang AS 'd'"));
	auto result = con.Query("SELECT ov_int(1), ov_double(1.5)");
	REQUIRE(CHECK_COLUMN(result, 0, {"integer: i"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"double: d"}));

	// declared overloads added to a function that already is a language do not take it over
	ExtensionLoader loader_c(*db.instance, "ext_c");
	loader_c.AddFunctionOverload(
	    OverloadSet({LogicalType::VARCHAR, LogicalType::BIGINT}, OverloadIntegerCallReplace, true));
	REQUIRE(GetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "ovlang").extension_name == "ext_b");
}

TEST_CASE("AddFunctionOverload rejects a declaration after the extension's own undeclared overloads", "[api]") {
	// the extension loader is a C++ registration API
	DuckDB db(nullptr);
	Connection con(db);
	ExtensionLoader loader_a(*db.instance, "ext_a");
	loader_a.RegisterFunction(OverloadSet({LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr, false));
	ExtensionLoader loader_b(*db.instance, "ext_b");
	loader_b.UseDedicatedSchemaForExtension("ext_b_schema");
	// an undeclared overload of extension B goes to B's schema, since main holds A's plain function
	loader_b.RegisterFunction(
	    OverloadSet({LogicalType::VARCHAR, LogicalType::BIGINT}, OverloadIntegerCallReplace, false));
	REQUIRE(TryGetSystemFunction(*db.instance, {Identifier("ext_b_schema")}, "ovlang"));
	// declaring the language afterwards fails like RegisterFunction of the declared set: member calls would never
	// select the overload in B's schema
	auto declared = OverloadSet({LogicalType::VARCHAR, LogicalType::INTEGER}, OverloadDoubleCallReplace, true);
	REQUIRE_THROWS_WITH(loader_b.AddFunctionOverload(declared),
	                    Catch::Matchers::Contains("before registering its overloads"));
	REQUIRE_THROWS_WITH(loader_b.RegisterFunction(std::move(declared)),
	                    Catch::Matchers::Contains("before registering its overloads"));
	// the function in main is unchanged
	auto &existing = GetSystemFunction(*db.instance, {Identifier::DefaultSchema()}, "ovlang");
	REQUIRE_FALSE(existing.functions.IsLanguage());
	REQUIRE(existing.functions.Size() == 1);
}

static void OwnerDeclaredCallReplace(ScalarFunctionCallReplaceInput &input) {
	input.SetReplacement(ConstantExpression::FromValue(Value("declared: " + input.source)));
}

static void OwnerContextCallReplace(ScalarFunctionCallReplaceInput &input) {
	input.SetReplacement(ConstantExpression::FromValue(Value("context: " + input.source)));
}

static ScalarFunctionSet OwnerLanguageOverload(vector<LogicalType> arguments, scalar_function_call_replace_t callback,
                                               bool declare) {
	ScalarFunction function(Identifier("ownerlang"), std::move(arguments), LogicalType::VARCHAR, DirectCallUnsupported);
	function.SetCallReplaceCallback(callback);
	ScalarFunctionSet set {Identifier("ownerlang")};
	set.AddFunction(std::move(function));
	if (declare) {
		set.DeclareLanguage();
	}
	return set;
}

TEST_CASE("A function language keeps its owner when the client context adds an overload", "[api]") {
	// the extension loader and ClientContext::RegisterFunction are C++ registration APIs, SQL cannot interleave them
	DuckDB db(nullptr);
	Connection con(db);
	ExtensionLoader loader(*db.instance, "ownerext");
	loader.UseDedicatedSchemaForExtension("owner_schema");
	loader.RegisterFunction(OwnerLanguageOverload({LogicalType::VARCHAR}, OwnerDeclaredCallReplace, true));

	// an overload added through the client context rewrites the entry with REPLACE, which keeps the language's owner
	// and declaration instead of taking the incoming overload's empty owner
	CreateScalarFunctionInfo context_overload(
	    OwnerLanguageOverload({LogicalType::VARCHAR, LogicalType::INTEGER}, OwnerContextCallReplace, false));
	con.context->RegisterFunction(context_overload);
	con.BeginTransaction();
	auto language = Catalog::GetEntry<ScalarFunctionCatalogEntry>(
	    *con.context, QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("ownerlang")),
	    OnEntryNotFound::RETURN_NULL);
	REQUIRE(language);
	REQUIRE(language->functions.Size() == 2);
	REQUIRE(language->functions.IsLanguage());
	REQUIRE(language->extension_name == "ownerext");
	con.Rollback();
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION owner_text() LANGUAGE ownerlang AS 'a'"));
	REQUIRE_NO_FAIL(con.Query("CREATE FUNCTION owner_int(x INTEGER) LANGUAGE ownerlang AS 'b'"));
	auto result = con.Query("SELECT owner_text(), owner_int(1)");
	REQUIRE(CHECK_COLUMN(result, 0, {"declared: a"}));
	REQUIRE(CHECK_COLUMN(result, 1, {"context: b"}));
}
