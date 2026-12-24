#include "duckdb/function/cast/cast_function_set.hpp"
#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/planner/sql_export_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include <cmath>
#include <cstring>
#include "bound_expression_sql_export_test_helpers.hpp"

using namespace duckdb;

namespace bound_expression_sql_export_test {

TEST_CASE("Bound constant SQL export discards display metadata", "[sql_export][bound_expression_sql_export]") {
	BoundExpressionSQLExportContext context;
	BoundConstantExpression metadata_expression(Value::INTEGER(1), Identifier("display_only"), optional_idx(17));
	auto metadata_result = BoundExpressionSQLExporter::Export(metadata_expression, context);
	REQUIRE(metadata_result.IsSuccess());
	REQUIRE_FALSE(metadata_result.GetValue()->HasAlias());
	REQUIRE_FALSE(metadata_result.GetValue()->HasQueryLocation());
	REQUIRE_FALSE(metadata_result.GetValue()->Cast<CastExpression>().Child().HasAlias());
	REQUIRE_FALSE(metadata_result.GetValue()->Cast<CastExpression>().Child().HasQueryLocation());
}

TEST_CASE("SQL export type admission follows DuckDB value types", "[sql_export][bound_expression_sql_export]") {
	auto types = LogicalType::AllTypes();
	for (idx_t value = 0; value <= NumericLimits<uint8_t>::Maximum(); value++) {
		auto id = static_cast<LogicalTypeId>(value);
		bool admitted = id == LogicalTypeId::SQLNULL || id == LogicalTypeId::TYPE;
		for (auto &type : types) {
			admitted |= type.id() == id;
		}
		REQUIRE(SQLExportHelpers::IsSQLExportType(id) == admitted);
	}
	types.push_back(LogicalType::SQLNULL);
	types.push_back(LogicalType::TYPE());
	types.push_back(LogicalType::POINTER);
	types.push_back(LogicalType::ANY);
	types.push_back(LogicalType::INVALID);
	auto binding = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	LogicalPlanVerificationPath path;
	path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
	for (auto &type : types) {
		const bool admitted = SQLExportHelpers::IsSQLExportType(type.id()) && type.IsComplete();
		for (auto &candidate : vector<LogicalType> {type, LogicalType::LIST(type)}) {
			REQUIRE(SQLExportHelpers::IsSQLRepresentableType(candidate) == admitted);
			REQUIRE(SQLExportHelpers::IsSQLValueType(candidate) == admitted);
			BoundColumnRefExpression expression(candidate, binding);
			auto context = ResolveBinding(binding, {Identifier("value")}, candidate);
			auto result = BoundExpressionSQLExporter::Export(expression, context);
			if (admitted) {
				REQUIRE(result.IsValid());
				REQUIRE(result.IsSuccess());
				REQUIRE(result.GetValue());
			} else {
				RequireIssue(result, LogicalPlanVerificationIssueCode::INTERNAL_INVARIANT, path);
			}
		}
	}
	auto tuple = LogicalType::TUPLE(vector<LogicalType> {LogicalType::INTEGER});
	REQUIRE(SQLExportHelpers::IsSQLRepresentableType(tuple));
	REQUIRE_FALSE(SQLExportHelpers::IsSQLRepresentableType(LogicalType::TUPLE(vector<LogicalType> {})));
	REQUIRE(SQLExportHelpers::IsSQLValueType(tuple));
	REQUIRE(SQLExportHelpers::IsSQLValueType(LogicalType::LIST(tuple)));
	REQUIRE_FALSE(SQLExportHelpers::IsSQLValueType(LogicalType::TUPLE(vector<LogicalType> {LogicalType::POINTER})));
}

TEST_CASE("SQL export distinguishes inherited and unrepresented collations",
          "[sql_export][bound_expression_sql_export]") {
	const auto collated = LogicalType::VARCHAR_COLLATION("nocase");
	const ColumnBinding binding(TableIndex(1), ProjectionIndex(0));
	LogicalPlanVerificationPath path;
	path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
	for (const auto &type :
	     {collated, LogicalType::LIST(collated), LogicalType::ARRAY(collated, 2),
	      LogicalType::LIST(LogicalType::LIST(collated)), LogicalType::STRUCT({{Identifier("s"), collated}}),
	      LogicalType::MAP(LogicalType::INTEGER, collated)}) {
		CAPTURE(type.ToString());
		auto plain = TypeVisitor::VisitReplace(type, [](const LogicalType &child) {
			return child.id() == LogicalTypeId::VARCHAR ? LogicalType::VARCHAR : child;
		});
		REQUIRE(type == plain);
		REQUIRE_FALSE(type.EqualsIncludingCollation(plain));
		REQUIRE_FALSE(plain.EqualsIncludingCollation(type));
		REQUIRE(type.EqualsIncludingCollation(type));
		BoundColumnRefExpression column(type, binding);
		auto matching = ResolveBinding(binding, {Identifier("v")}, type);
		auto exported = BoundExpressionSQLExporter::Export(column, matching);
		REQUIRE(exported.IsSuccess());
		REQUIRE(exported.GetValue()->GetExpressionClass() == ExpressionClass::COLUMN_REF);
		auto changed = ResolveBinding(binding, {Identifier("v")}, plain);
		auto replacement = BoundExpressionSQLExporter::Export(column, changed);
		if (type.id() == LogicalTypeId::VARCHAR) {
			REQUIRE(replacement.IsSuccess());
			REQUIRE(replacement.GetValue()->GetExpressionClass() == ExpressionClass::COLLATE);
		} else {
			// a nested type takes its collations from the witness of a cast_to_type call
			REQUIRE(replacement.IsSuccess());
			REQUIRE(replacement.GetValue()->GetExpressionClass() == ExpressionClass::FUNCTION);
		}
		BoundColumnRefExpression reset(plain, binding);
		auto reset_result = BoundExpressionSQLExporter::Export(reset, matching);
		if (type.id() == LogicalTypeId::VARCHAR) {
			RequireIssue(reset_result, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE, path);
			REQUIRE(reset_result.GetIssues()[0].construct ==
			        LogicalPlanVerificationConstructIdentity::ExportFeature("column_collation_reset"));
		} else {
			REQUIRE(reset_result.IsSuccess());
			REQUIRE(reset_result.GetValue()->GetExpressionClass() == ExpressionClass::FUNCTION);
		}
	}
}

TEST_CASE("Nested SQL cast reconstruction distinguishes collation and error semantics",
          "[sql_export][bound_expression_sql_export]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	BoundExpressionSQLExportContext context;
	context.client_context = connection.context.get();
	LogicalPlanVerificationPath path;
	path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
	const auto target = LogicalType::LIST(LogicalType::VARCHAR_COLLATION("nocase"));
	GetCastFunctionInput input(*connection.context);
	for (bool same_type : {false, true}) {
		for (bool try_cast : {false, true}) {
			CAPTURE(same_type, try_cast);
			const auto source =
			    same_type ? LogicalType::LIST(LogicalType::VARCHAR) : LogicalType::LIST(LogicalType::INTEGER);
			auto cast_info = CastFunctionSet::Get(*connection.context).GetCastFunction(source, target, input);
			auto expression = BoundCastExpression::Create(make_uniq<BoundConstantExpression>(Value(source)), target,
			                                              std::move(cast_info), try_cast);
			vector<unique_ptr<Expression>> variants;
			variants.push_back(expression->Copy());
			variants.push_back(BinaryRoundTrip(*connection.context, *expression));
			variants.push_back(std::move(expression));
			for (auto &variant : variants) {
				auto exported = BoundExpressionSQLExporter::Export(*variant, context);
				if (same_type) {
					RequireIssue(exported, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE, path);
					REQUIRE(exported.GetIssues()[0].construct ==
					        LogicalPlanVerificationConstructIdentity::ExportFeature("nested_result_collation"));
				} else {
					REQUIRE(exported.IsSuccess());
					// cast_to_type has no TRY form: a cast that can fail is written to the text of its type
					auto sql = exported.GetValue()->ToString();
					REQUIRE(StringUtil::Contains(sql, "TRY_CAST(") == try_cast);
					REQUIRE(StringUtil::Contains(sql, "cast_to_type(") != try_cast);
					auto rebound = connection.Query("SELECT " + exported.GetValue()->ToString());
					REQUIRE_NO_FAIL(*rebound);
					REQUIRE(rebound->GetTypes()[0].EqualsIncludingCollation(target));
					REQUIRE(rebound->Collection().GetValue(0, 0).IsNull());
				}
			}
		}
	}
	// The binder elides a cast between two lists of one child type, whatever the name of either, so no statement
	// holds such a cast. Its text would bind to the type of the operand, without the name and the collation.
	const auto named = target.WithAlias("ci_list");
	const vector<std::pair<LogicalType, LogicalType>> elided_casts = {
	    {LogicalType::LIST(LogicalType::VARCHAR), named}, {target, named}, {named, target}};
	for (auto &elided : elided_casts) {
		REQUIRE(elided.first != elided.second);
		REQUIRE(BoundCastExpression::CastIsElided(elided.first, elided.second));
		for (bool try_cast : {false, true}) {
			CAPTURE(elided.first.ToString(), elided.second.ToString(), try_cast);
			auto cast_info =
			    CastFunctionSet::Get(*connection.context).GetCastFunction(elided.first, elided.second, input);
			auto expression = BoundCastExpression::Create(make_uniq<BoundConstantExpression>(Value(elided.first)),
			                                              elided.second, std::move(cast_info), try_cast);
			auto exported = BoundExpressionSQLExporter::Export(*expression, context);
			RequireIssue(exported, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE, path);
			REQUIRE(exported.GetIssues()[0].construct ==
			        LogicalPlanVerificationConstructIdentity::ExportFeature("nested_result_collation"));
		}
	}
	// An aggregate state has no type name, so no statement casts to one. A CAST to a list of states that hold a
	// collation is written over a witness. A TRY_CAST to it has no text.
	auto states = connection.Query("SELECT [min(x COLLATE nocase) EXPORT_STATE] FROM (VALUES ('a')) t(x)");
	REQUIRE_NO_FAIL(*states);
	const auto state_list = states->GetTypes()[0];
	const auto source = LogicalType::LIST(LogicalType::INTEGER);
	for (bool try_cast : {false, true}) {
		CAPTURE(try_cast);
		auto cast_info = CastFunctionSet::Get(*connection.context).GetCastFunction(source, state_list, input);
		auto expression = BoundCastExpression::Create(make_uniq<BoundConstantExpression>(Value(source)), state_list,
		                                              std::move(cast_info), try_cast);
		auto exported = BoundExpressionSQLExporter::Export(*expression, context);
		if (try_cast) {
			RequireIssue(exported, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE, path);
			REQUIRE(exported.GetIssues()[0].construct ==
			        LogicalPlanVerificationConstructIdentity::ExportFeature("nested_result_collation"));
		} else {
			REQUIRE(exported.IsSuccess());
			auto rebound = connection.Query("SELECT " + exported.GetValue()->ToString());
			REQUIRE_NO_FAIL(*rebound);
			REQUIRE(rebound->GetTypes()[0].EqualsIncludingCollation(state_list));
		}
	}
	connection.Rollback();
}

//! The statement and the text EXPLAIN (SQL) gives for it return the same types and rows
static void RequireStatementRoundTrip(Connection &connection, const string &query, const string &first_row) {
	CAPTURE(query);
	auto native = connection.Query(query);
	REQUIRE_NO_FAIL(*native);
	REQUIRE(native->Collection().GetValue(native->ColumnCount() - 1, 0).ToString() == first_row);
	auto explained = connection.Query("EXPLAIN (SQL) " + query);
	REQUIRE_NO_FAIL(*explained);
	auto text = explained->Collection().GetValue(1, 0).ToString();
	CAPTURE(text);
	auto rebound = connection.Query(text);
	REQUIRE_NO_FAIL(*rebound);
	REQUIRE(rebound->GetTypes() == native->GetTypes());
	REQUIRE(rebound->ToString() == native->ToString());
}

//! The statement runs and EXPLAIN (SQL) refuses it with the message
static void RequireStatementRefused(Connection &connection, const string &query, const string &message) {
	CAPTURE(query);
	REQUIRE_NO_FAIL(connection.Query(query));
	auto explained = connection.Query("EXPLAIN (SQL) " + query);
	REQUIRE(explained->HasError());
	CAPTURE(explained->GetError());
	REQUIRE(StringUtil::Contains(explained->GetError(), "EXPLAIN (SQL) cannot render this query: " + message));
}

static void RegisterNamedType(DuckDB &db, const string &name, const LogicalType &type) {
	CreateTypeInfo info(name, type.WithAlias(name));
	info.temporary = true;
	info.internal = true;
	Catalog::GetSystemCatalog(*db.instance).CreateType(CatalogTransaction::GetSystemTransaction(*db.instance), info);
}

// SQL gives a type no name of its own: a column declared under a CREATE TYPE name is of the type the name stands
// for. A type keeps its name only when it is registered with one.
TEST_CASE("The typed NULL of a named nested type binds to the name", "[sql_export][bound_expression_sql_export]") {
	DuckDB db(nullptr);
	Connection connection(db);
	RegisterNamedType(db, "ci_list", LogicalType::LIST(LogicalType::VARCHAR_COLLATION("nocase")));
	RegisterNamedType(db, "ci_text", LogicalType::VARCHAR_COLLATION("nocase"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE named(k INTEGER, v ci_list, t ci_text, s VARCHAR)"));
	// a list literal is no cast to the named list for the binder either, a string is
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO named VALUES (1, '[a]', 'a', 'a'), (2, '[A]', 'A', 'A'), "
	                                 "(3, NULL, NULL, NULL)"));
	// each expression is restated over a witness of a type that holds the named list
	RequireStatementRoundTrip(connection, "SELECT k, {'a': v} FROM named ORDER BY k", "{'a': [a]}");
	RequireStatementRoundTrip(connection, "SELECT k, coalesce(v, v) FROM named ORDER BY k", "[a]");
	RequireStatementRoundTrip(connection, "SELECT k, CAST(v AS UNION(item ci_list)) FROM named ORDER BY k", "[a]");
	// A TRY_CAST answers NULL where its operand binds to the list without its name. A column is no such operand.
	RequireStatementRoundTrip(connection, "SELECT k, TRY_CAST(v AS UNION(item ci_list)) FROM named ORDER BY k", "[a]");
	RequireStatementRoundTrip(connection,
	                          "SELECT k, TRY_CAST({'a': v} AS STRUCT(a UNION(item ci_list))) FROM named ORDER BY k",
	                          "{'a': [a]}");
	RequireStatementRoundTrip(connection,
	                          "SELECT k, TRY_CAST(coalesce(v, v) AS UNION(item ci_list)) FROM named ORDER BY k", "[a]");
	RequireStatementRoundTrip(connection, "SELECT k, TRY_CAST([v] AS UNION(item ci_list)[]) FROM named ORDER BY k",
	                          "[[a]]");
	// a typed NULL beside the column, and inside a constant that is not NULL
	RequireStatementRoundTrip(connection, "SELECT k, CASE WHEN k < 2 THEN v END FROM named ORDER BY k", "[a]");
	RequireStatementRoundTrip(connection, "SELECT k, {'a': CAST(NULL AS ci_list), 'b': 1} FROM named ORDER BY k",
	                          "{'a': NULL, 'b': 1}");

	// The DEFAULT of a column without one is the typed NULL of its type. The binder expands it through the same
	// text, and the constructor cast to the name left a value of the list without its name in the named column.
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE named_defaults(k INTEGER, v ci_list)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO named_defaults VALUES (3, DEFAULT)"));
	auto defaults = connection.Query("SELECT k, v IS NULL FROM named_defaults");
	REQUIRE(CHECK_COLUMN(defaults, 0, {3}));
	REQUIRE(CHECK_COLUMN(defaults, 1, {Value::BOOLEAN(true)}));

	// The binder elides the cast of a list constructor to the name of a list of the same child type, so that text
	// binds to the list without its name. A value of the named list that is not NULL is written as an array cast to
	// the name, a cast the binder keeps: the text binds to the named list, as the typed NULL beside it does.
	auto constant = connection.Query("EXPLAIN (SQL) SELECT k, CAST('[z, NULL]' AS ci_list) FROM named");
	REQUIRE_NO_FAIL(*constant);
	REQUIRE(StringUtil::Contains(constant->Collection().GetValue(1, 0).ToString(),
	                             "CAST(\"system\".main.array_value('z' COLLATE nocase, "));
	const vector<std::pair<string, string>> constants = {
	    {"CAST('[z]' AS ci_list)", "[z]"},
	    {"CAST('[z, NULL, y]' AS ci_list)", "[z, NULL, y]"},
	    {"CAST('[NULL]' AS ci_list)", "[NULL]"},
	    {"CAST('[]' AS ci_list)", "[]"},
	    {"CASE WHEN k > 1 THEN CAST('[z]' AS ci_list) ELSE CAST('[y]' AS ci_list) END", "[y]"},
	    {"CASE WHEN k > 0 THEN CAST('[z]' AS ci_list) END", "[z]"},
	    {"TRY_CAST(CASE WHEN k > 0 THEN CAST('[z]' AS ci_list) END AS UNION(item ci_list))", "[z]"},
	    {"CASE WHEN k > 1 THEN v ELSE CAST('[z]' AS ci_list) END", "[z]"},
	    {"coalesce(v, CAST('[z]' AS ci_list))", "[a]"},
	    {"nullif(v, CAST('[a]' AS ci_list))", "NULL"},
	    {"CASE WHEN k > 0 THEN {'a': CAST('[z]' AS ci_list)} END", "{'a': [z]}"},
	    {"CASE WHEN k > 0 THEN CAST(CAST('[z]' AS ci_list) AS UNION(item ci_list)) END", "[z]"},
	    {"CASE WHEN k > 0 THEN MAP {1: [CAST('[z]' AS ci_list)]} END", "{1=[[z]]}"},
	    {"[CAST('[z]' AS ci_list), NULL]", "[[z], NULL]"},
	    // a predicate over the column does not read the type of the constant
	    {"v = CAST('[a]' AS ci_list)", "true"},
	    {"v IN (CAST('[a]' AS ci_list), CAST('[b]' AS ci_list))", "true"},
	    {"v IS NOT DISTINCT FROM CAST('[a]' AS ci_list)", "true"},
	    {"v >= CAST('[a]' AS ci_list) AND v <= CAST('[a]' AS ci_list)", "true"},
	    {"CASE WHEN v = CAST('[a]' AS ci_list) THEN 1 ELSE 0 END", "1"}};
	for (auto &entry : constants) {
		RequireStatementRoundTrip(connection, StringUtil::Format("SELECT k, %s FROM named ORDER BY k", entry.first),
		                          entry.second);
	}
	RequireStatementRoundTrip(connection, "SELECT k FROM named WHERE v = CAST('[a]' AS ci_list) ORDER BY k LIMIT 1",
	                          "1");
	RequireStatementRoundTrip(connection, "SELECT x FROM (VALUES (CAST('[z]' AS ci_list)), (NULL)) t(x)", "[z]");

	// A named list without a collation has another constructor path and is written the same way. Its typed NULL was
	// a cast to the name before, so a CASE over a value and no ELSE tripped the same assertion.
	RegisterNamedType(db, "int_list", LogicalType::LIST(LogicalType::INTEGER));
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE numbers(k INTEGER, il int_list)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO numbers VALUES (1, '[1]')"));
	for (auto &entry : vector<std::pair<string, string>> {
	         {"CAST('[7, NULL]' AS int_list)", "[7, NULL]"},
	         {"CASE WHEN k > 0 THEN CAST('[7]' AS int_list) END", "[7]"},
	         {"CASE WHEN k > 1 THEN CAST('[7]' AS int_list) ELSE CAST('[8]' AS int_list) END", "[8]"},
	         {"coalesce(il, CAST('[7]' AS int_list))", "[1]"},
	         {"{'a': CAST('[7]' AS int_list), 'b': 'x' COLLATE nocase}", "{'a': [7], 'b': x}"},
	         {"il IN (CAST('[1]' AS int_list), CAST('[2]' AS int_list))", "true"}}) {
		RequireStatementRoundTrip(connection, StringUtil::Format("SELECT k, %s FROM numbers", entry.first),
		                          entry.second);
	}

	// The multi-file reader binds the default of a schema column through the same text. The list constructor bound to
	// the list without its name, and the constant vector of the named column refused that value. COLLATE over the
	// cast to a named VARCHAR did not bind.
	if (db.ExtensionIsLoaded("parquet")) {
		auto file = Value(TestCreatePath("sql_export_named_default.parquet")).ToSQLString();
		REQUIRE_NO_FAIL(connection.Query("COPY (SELECT 1 AS k) TO " + file + " (FORMAT parquet, FIELD_IDS 'auto')"));
		for (auto &entry : vector<vector<string>> {{"int_list", "[1, 2]", "[1, 2]"},
		                                           {"ci_list", "['a', 'B']", "[a, B]"},
		                                           {"ci_text", "'a'", "a"},
		                                           {"ci_text[1]", "['a']", "[a]"}}) {
			auto read =
			    connection.Query(StringUtil::Format("SELECT k, x, typeof(x) FROM read_parquet(%s, schema = MAP {"
			                                        "0: {name: 'k', type: 'INTEGER', default_value: NULL}, "
			                                        "1: {name: 'x', type: '%s', default_value: %s}})",
			                                        file, entry[0], entry[1]));
			REQUIRE_NO_FAIL(*read);
			REQUIRE(CHECK_COLUMN(read, 0, {1}));
			REQUIRE(read->Collection().GetValue(1, 0).ToString() == entry[2]);
			REQUIRE(CHECK_COLUMN(read, 2, {Value(entry[0])}));
		}
	}

	// An array holds no more than its maximum size. A longer value of the named list has the list constructor alone,
	// whose cast to the name the binder elides, and is refused. Binding the text of the longest array is slow
	// in a build with assertions, so the constructor is read from the text.
	connection.BeginTransaction();
	BoundExpressionSQLExportContext context;
	context.client_context = connection.context.get();
	LogicalPlanVerificationPath path;
	path.root = LogicalPlanVerificationPathRoot::STANDALONE_EXPRESSION;
	const auto element = LogicalType::VARCHAR_COLLATION("nocase");
	const auto named_list = LogicalType::LIST(element).WithAlias("ci_list");
	for (idx_t size : {idx_t(ArrayType::MAX_ARRAY_SIZE), idx_t(ArrayType::MAX_ARRAY_SIZE) + 1}) {
		CAPTURE(size);
		const auto value = Value::LIST(element, vector<Value>(size, Value("a").WithType(element))).WithType(named_list);
		// the value alone and inside each nested type the refusal walks into
		const vector<std::pair<string, Value>> holders = {
		    {"plain", value},
		    {"struct", Value::STRUCT({{"a", value}})},
		    {"list", Value::LIST(named_list, {value})},
		    {"array", Value::ARRAY(named_list, {value})},
		    {"map", Value::MAP(LogicalType::INTEGER, named_list, {Value::INTEGER(1)}, {value})},
		    {"union", Value::UNION({{"item", named_list}}, 0, value)}};
		for (auto &holder : holders) {
			CAPTURE(holder.first);
			BoundConstantExpression expression(holder.second);
			auto exported = BoundExpressionSQLExporter::Export(expression, context);
			if (size > ArrayType::MAX_ARRAY_SIZE) {
				RequireIssue(exported, LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE, path);
				REQUIRE(exported.GetIssues()[0].construct ==
				        LogicalPlanVerificationConstructIdentity::ExportFeature("constant_value"));
				REQUIRE(StringUtil::Contains(exported.GetIssues()[0].message,
				                             "A constant of a named list type longer than an array"));
				continue;
			}
			REQUIRE(exported.IsSuccess());
			auto sql = exported.GetValue()->ToString();
			REQUIRE(StringUtil::Contains(sql, "CAST(\"system\".main.array_value('a' COLLATE nocase, "));
			REQUIRE(!StringUtil::Contains(sql, "list_value('a' COLLATE nocase, "));
		}
		// A named list without a collation needs no constructor to state its type. The longer value is not refused:
		// it keeps the list constructor and binds to the list without its name.
		const auto numbers = Value::LIST(LogicalType::INTEGER, vector<Value>(size, Value::INTEGER(1)))
		                         .WithType(LogicalType::LIST(LogicalType::INTEGER).WithAlias("int_list"));
		BoundConstantExpression expression(numbers);
		auto exported = BoundExpressionSQLExporter::Export(expression, context);
		REQUIRE(exported.IsSuccess());
		auto sql = exported.GetValue()->ToString();
		const bool array = size <= ArrayType::MAX_ARRAY_SIZE;
		REQUIRE(StringUtil::Contains(sql, "CAST(\"system\".main.array_value(1, ") == array);
		REQUIRE(StringUtil::Contains(sql, "\"system\".main.list_value(1, ") == !array);
	}
	connection.Rollback();

	// COLLATE does not bind over a VARCHAR registered under a name, and the text of an expression of such a VARCHAR
	// states no COLLATE: it binds to the name by itself. A TRY_CAST over an operand that holds one is written like
	// any other. A one member union tells the operand of the name from one of another VARCHAR, which casts to NULL.
	for (auto &entry : vector<std::pair<string, string>> {
	         {"TRY_CAST(coalesce(t, t) AS UNION(item ci_text))", "a"},
	         {"TRY_CAST(t AS UNION(item ci_text))", "a"},
	         {"TRY_CAST(CAST(s AS ci_text) AS UNION(item ci_text))", "a"},
	         {"TRY_CAST(s AS UNION(item ci_text))", "NULL"},
	         {"TRY_CAST([t] AS ci_text[1])", "[a]"},
	         {"TRY_CAST({'a': t} AS STRUCT(a UNION(item ci_text)))", "{'a': a}"},
	         {"TRY_CAST([CAST(coalesce(t, t) AS VARCHAR)] AS VARCHAR('nocase')[1])", "[a]"},
	         {"TRY_CAST([s, t] AS VARCHAR('nocase')[2])", "[a, a]"},
	         {"CASE WHEN k > 0 THEN TRY_CAST(coalesce(t, t) AS UNION(item ci_text)) END", "a"}}) {
		RequireStatementRoundTrip(connection, StringUtil::Format("SELECT k, %s FROM named ORDER BY k", entry.first),
		                          entry.second);
	}
	auto computed =
	    connection.Query("EXPLAIN (SQL) SELECT k, TRY_CAST(coalesce(t, t) AS UNION(item ci_text)) FROM named");
	REQUIRE_NO_FAIL(*computed);
	REQUIRE(!StringUtil::Contains(computed->Collection().GetValue(1, 0).ToString(), "COLLATE"));
	RequireStatementRoundTrip(connection, "SELECT k, TRY_CAST([s] AS ci_text[1]) FROM named ORDER BY k", "[a]");
	// inside a CASE the result is restated over a witness that holds the typed NULL of the name
	RequireStatementRoundTrip(
	    connection, "SELECT k, CASE WHEN k > 0 THEN TRY_CAST([s] AS ci_text[1]) END FROM named ORDER BY k", "[a]");
	RequireStatementRoundTrip(connection, "SELECT k, TRY_CAST([k] AS ci_text[]) FROM named ORDER BY k", "[1]");

	// No collation function binds over the named VARCHAR, so no statement groups by it. The planner does: it
	// eliminates the duplicates of the column a subquery is correlated on. GROUP BY over that key does not bind, and
	// the statement is refused at the key, with a TRY_CAST over the name or without one.
	const string group = "A group key of a named collated type requires a SQL representation";
	for (auto expression : {"(SELECT t)", "(SELECT [t])", "TRY_CAST((SELECT t) AS UNION(item ci_text))",
	                        "(SELECT TRY_CAST([t] AS ci_text[1]))"}) {
		RequireStatementRefused(connection, StringUtil::Format("SELECT k, %s FROM named ORDER BY k", expression),
		                        group);
	}
	// The key of another type keeps its text, and so does a key that holds the name where the binder collates
	// nothing: inside a map.
	RequireStatementRoundTrip(connection, "SELECT k, (SELECT [s]) FROM named ORDER BY k", "[a]");
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE keyed(k INTEGER, m MAP(INTEGER, ci_text))"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO keyed SELECT k, MAP {k: t} FROM named"));
	RequireStatementRoundTrip(connection, "SELECT k, (SELECT m) FROM keyed ORDER BY k", "{1=a}");
	// The binary collation has no function, so the binder collates nothing over a VARCHAR registered with it and a
	// statement groups by one: with GROUP BY, with a DISTINCT ON that keeps the input order, and with the duplicate
	// elimination of a correlated subquery. Each text binds.
	RegisterNamedType(db, "bin_text", LogicalType::VARCHAR_COLLATION("binary"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE bin_named(k INTEGER, b bin_text, l bin_text[])"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO bin_named SELECT k, s, [s] FROM named"));
	RequireStatementRoundTrip(connection, "SELECT count(*), b FROM bin_named GROUP BY b ORDER BY b", "A");
	RequireStatementRoundTrip(connection, "SELECT * FROM (SELECT DISTINCT ON (b) k, b FROM bin_named) ORDER BY k", "a");
	RequireStatementRoundTrip(connection, "SELECT * FROM (SELECT DISTINCT ON (l) k, l FROM bin_named) ORDER BY k",
	                          "[a]");
	RequireStatementRoundTrip(connection, "SELECT k, (SELECT b) FROM bin_named ORDER BY k", "a");
	RequireStatementRoundTrip(connection, "SELECT k, (SELECT [b]) FROM bin_named ORDER BY k", "[a]");

	// A constant of the named VARCHAR is the cast to its name, without COLLATE. A CASE or a coalesce restates its
	// result over a witness that holds the typed NULL of the name, a list or a struct holds the constant itself.
	// A nested expression over the column of the name is restated over the same witness.
	for (auto &entry : vector<std::pair<string, string>> {
	         {"[t]", "[a]"},
	         {"{'a': t}", "{'a': a}"},
	         {"CAST(t AS UNION(item ci_text))", "a"},
	         {"coalesce(TRY_CAST([s] AS ci_text[1]), TRY_CAST([s] AS ci_text[1]))", "[a]"},
	         {"CASE WHEN k > 0 THEN TRY_CAST([k] AS ci_text[]) END", "[1]"},
	         {"CASE WHEN k > 0 THEN TRY_CAST({'a': s} AS STRUCT(a ci_text)) END", "{'a': a}"},
	         {"CASE WHEN k > 0 THEN TRY_CAST(s AS UNION(item ci_text)) END", "NULL"},
	         {"[TRY_CAST([s] AS ci_text[1]), NULL]", "[[a], NULL]"},
	         {"CAST([s] AS ci_text[1])", "[a]"},
	         {"CASE WHEN k > 0 THEN CAST([s] AS ci_text[1]) END", "[a]"},
	         {"coalesce(CAST([s] AS ci_text[1]), CAST([s] AS ci_text[1]))", "[a]"},
	         {"CAST(['z'] AS ci_text[1])", "[z]"},
	         {"CASE WHEN k > 0 THEN CAST(['z'] AS ci_text[1]) END", "[z]"},
	         {"[CAST('z' AS ci_text)]", "[z]"},
	         {"{'a': CAST('z' AS ci_text)}", "{'a': z}"},
	         {"{'a': CAST(NULL AS ci_text), 'b': 1}", "{'a': NULL, 'b': 1}"}}) {
		RequireStatementRoundTrip(connection, StringUtil::Format("SELECT k, %s FROM named ORDER BY k", entry.first),
		                          entry.second);
	}
	RequireStatementRoundTrip(connection, "SELECT x FROM (VALUES (CAST('z' AS ci_text)), (NULL)) t(x)", "z");
	auto witness = connection.Query(
	    "EXPLAIN (SQL) SELECT k, CASE WHEN k > 0 THEN TRY_CAST([s] AS ci_text[1]) END FROM named ORDER BY k");
	REQUIRE_NO_FAIL(*witness);
	REQUIRE(StringUtil::Contains(witness->Collection().GetValue(1, 0).ToString(),
	                             "array_value(CAST(CAST(NULL AS VARCHAR) AS ci_text))"));

	// The binder expands the DEFAULT of a column through the same text
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TEMP TABLE text_defaults(k INTEGER, t ci_text, w ci_text[2], u STRUCT(a ci_text))"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO text_defaults VALUES (3, DEFAULT, DEFAULT, DEFAULT)"));
	auto text_defaults = connection.Query("SELECT k, t IS NULL, w IS NULL, u IS NULL FROM text_defaults");
	REQUIRE(CHECK_COLUMN(text_defaults, 0, {3}));
	REQUIRE(CHECK_COLUMN(text_defaults, 1, {Value::BOOLEAN(true)}));
	REQUIRE(CHECK_COLUMN(text_defaults, 2, {Value::BOOLEAN(true)}));
	REQUIRE(CHECK_COLUMN(text_defaults, 3, {Value::BOOLEAN(true)}));
}

static bool CastToListOfNinetyNine(Vector &, Vector &result, idx_t count, CastParameters &) {
	auto value = Value::LIST(LogicalType::INTEGER, {Value::INTEGER(99)});
	result.Reference(value.WithType(result.GetType()), count_t(count));
	return true;
}

static BoundCastInfo DefaultCastBinding(BindCastInput &input, const LogicalType &source, const LogicalType &target) {
	return DefaultCasts::GetDefaultCastFunction(input, source, target);
}

// No statement registers a type name or a cast function. The constant of a named list is written as an array cast to
// the name. The plan holds the value and no cast, so a cast registered from the array to the name runs in the text
// alone.
TEST_CASE("A constant of a named list is refused under a registered cast from its array",
          "[sql_export][bound_expression_sql_export]") {
	DuckDB db(nullptr);
	Connection connection(db);
	const string message =
	    "A constant of a named list type with a custom cast from its array requires a SQL representation";
	RegisterNamedType(db, "int_list", LogicalType::LIST(LogicalType::INTEGER));
	RegisterNamedType(db, "other_list", LogicalType::LIST(LogicalType::INTEGER));
	// a cast from INTEGER[1] to int_list that does not keep the values
	CastFunctionSet::Get(*db.instance)
	    .RegisterCastFunction(LogicalType::ARRAY(LogicalType::INTEGER, 1),
	                          LogicalType::LIST(LogicalType::INTEGER).WithAlias("int_list"),
	                          BoundCastInfo(CastToListOfNinetyNine));
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE numbers(k INTEGER, il int_list, ol other_list)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO numbers VALUES (1, '[1]', '[1]'), (2, '[2]', '[2]')"));
	// the text would answer false: its array of one value goes through the registered cast
	for (auto &expression :
	     {"il = CAST('[1]' AS int_list)", "{'a': CAST('[1]' AS int_list)}", "[CAST('[1]' AS int_list)]",
	      "MAP {k: CAST('[1]' AS int_list)}", "CASE WHEN k > 0 THEN CAST('[1]' AS int_list) END"}) {
		RequireStatementRefused(connection, StringUtil::Format("SELECT k, %s FROM numbers ORDER BY k", expression),
		                        message);
	}
	// an array of another size, a value without an array and another name do not reach the registered cast
	for (auto &entry : vector<std::pair<string, string>> {{"il = CAST('[1, 1]' AS int_list)", "false"},
	                                                      {"il = CAST('[]' AS int_list)", "false"},
	                                                      {"il = CAST(NULL AS int_list)", "NULL"},
	                                                      {"coalesce(il, CAST('[7, 8]' AS int_list))", "[1]"},
	                                                      {"ol = CAST('[1]' AS other_list)", "true"},
	                                                      {"{'a': CAST('[1]' AS other_list)}", "{'a': [1]}"}}) {
		RequireStatementRoundTrip(connection, StringUtil::Format("SELECT k, %s FROM numbers ORDER BY k", entry.first),
		                          entry.second);
	}

	// A cast registered for an array of any child type and size covers every array. This one is the default cast:
	// the refusal reads the registration, not the values.
	RegisterNamedType(db, "ci_list", LogicalType::LIST(LogicalType::VARCHAR_COLLATION("nocase")));
	REQUIRE_NO_FAIL(connection.Query("CREATE TEMP TABLE named(k INTEGER, v ci_list)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO named VALUES (1, '[a]'), (2, '[A, b]')"));
	RequireStatementRoundTrip(connection, "SELECT k, v = CAST('[a]' AS ci_list) FROM named ORDER BY k", "true");
	CastFunctionSet::Get(*db.instance)
	    .RegisterCastFunction(LogicalType::ARRAY(LogicalType::ANY, optional_idx()),
	                          LogicalType::LIST(LogicalType::VARCHAR_COLLATION("nocase")).WithAlias("ci_list"),
	                          DefaultCastBinding);
	for (auto &expression : {"v = CAST('[a]' AS ci_list)", "v = CAST('[a, b]' AS ci_list)",
	                         "CASE WHEN k > 0 THEN {'a': CAST('[z]' AS ci_list)} END"}) {
		RequireStatementRefused(connection, StringUtil::Format("SELECT k, %s FROM named ORDER BY k", expression),
		                        message);
	}
	RequireStatementRoundTrip(connection, "SELECT k, coalesce(v, CAST('[]' AS ci_list)) FROM named ORDER BY k", "[a]");
	RequireStatementRoundTrip(connection, "SELECT k, CASE WHEN k > 0 THEN v END FROM named ORDER BY k", "[a]");
}

static BoundCastInfo CastThatReadsTargetCollation(BindCastInput &input, const LogicalType &source,
                                                  const LogicalType &target) {
	if (StringType::GetCollation(target).empty()) {
		return BoundCastInfo(DefaultCasts::TryVectorNullCast);
	}
	return DefaultCasts::GetDefaultCastFunction(input, source, target);
}

// No statement registers a cast function. One that reads the collation of its target answers differently when the
// text casts to the type without its collations first.
TEST_CASE("A TRY_CAST to a nested collated type binds to the cast of the plan",
          "[sql_export][bound_expression_sql_export]") {
	DuckDB db(nullptr);
	Connection connection(db);
	CastFunctionSet::Get(*db.instance)
	    .RegisterCastFunction(LogicalType::INTEGER, LogicalType::VARCHAR, CastThatReadsTargetCollation);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE integers AS SELECT 1 AS i"));
	RequireStatementRoundTrip(connection, "SELECT TRY_CAST([i] AS VARCHAR('nocase')[]) FROM integers", "[1]");
	RequireStatementRoundTrip(connection, "SELECT TRY_CAST([i] AS VARCHAR[]) FROM integers", "[NULL]");
}

} // namespace bound_expression_sql_export_test
