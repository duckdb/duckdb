#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// ClientContext::RegisterFunction is a C++ registration API, and SQL cannot create schemas in the system catalog

static void ReturnInteger(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(Value::INTEGER(1), count_t(args.size()));
}

static idx_t OverloadCount(Connection &con, const QualifiedName &name) {
	con.BeginTransaction();
	auto &entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(*con.context, name);
	auto count = entry.functions.Size();
	con.Rollback();
	return count;
}

TEST_CASE("ClientContext::RegisterFunction merges with the function under the whole schema path", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	CreateSchemaInfo outer_schema;
	outer_schema.SetQualifiedName(QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier()}));
	outer_schema.internal = true;
	system_catalog.CreateSchema(data, outer_schema);
	CreateSchemaInfo nested_schema;
	nested_schema.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier::DefaultSchema(), Identifier()}));
	nested_schema.internal = true;
	system_catalog.CreateSchema(data, nested_schema);

	CreateScalarFunctionInfo main_info(
	    ScalarFunction("ctx_fun", vector<LogicalType> {LogicalType::INTEGER}, LogicalType::INTEGER, ReturnInteger));
	con.context->RegisterFunction(main_info);

	// a set registered in system.s.main is merged with the function there, not with system.main's function of that
	// name, whose schema is also called main
	CreateScalarFunctionInfo nested_info(
	    ScalarFunction("ctx_fun", vector<LogicalType> {LogicalType::VARCHAR}, LogicalType::INTEGER, ReturnInteger));
	nested_info.SetQualifiedName(
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier("main"), Identifier("ctx_fun")}));
	con.context->RegisterFunction(nested_info);
	const auto nested_name =
	    QualifiedName::FromPath({Identifier("system"), Identifier("s"), Identifier("main"), Identifier("ctx_fun")});
	const auto main_name = QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("ctx_fun"));
	REQUIRE(OverloadCount(con, nested_name) == 1);
	REQUIRE(OverloadCount(con, main_name) == 1);

	// a second overload for system.main merges with the existing one there
	CreateScalarFunctionInfo main_overload(
	    ScalarFunction("ctx_fun", vector<LogicalType> {LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::INTEGER,
	                   ReturnInteger));
	con.context->RegisterFunction(main_overload);
	REQUIRE(OverloadCount(con, main_name) == 2);
	REQUIRE(OverloadCount(con, nested_name) == 1);
	auto result = con.Query("SELECT ctx_fun(1), ctx_fun(1::BIGINT, 2::BIGINT)");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));
}

TEST_CASE("Lambda binding follows registered scalar function signatures", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SELECT list_transform([4], lambda x: x + 1)"));
	auto &system_catalog = Catalog::GetSystemCatalog(*db.instance);
	auto data = CatalogTransaction::GetSystemTransaction(*db.instance);
	CreateSchemaInfo schema;
	schema.SetQualifiedName(QualifiedName(Identifier("system"), Identifier("lambda_probe"), Identifier()));
	schema.internal = true;
	system_catalog.CreateSchema(data, schema);

	auto copy_function = [&](const Identifier &source) {
		INFO(source.GetIdentifierName());
		con.BeginTransaction();
		auto entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(*con.context, source, OnEntryNotFound::RETURN_NULL);
		REQUIRE(entry);
		auto function = *entry->functions.functions.front();
		con.Rollback();
		return function;
	};
	auto register_function = [&](ScalarFunction function, const QualifiedName &target) {
		function.name = target.Name();
		CreateScalarFunctionInfo info(std::move(function));
		info.SetQualifiedName(target);
		REQUIRE_NOTHROW(con.context->RegisterFunction(info));
	};

	auto pair = copy_function(Identifier("invoke"));
	vector<FunctionParameter> parameters;
	parameters.emplace_back(Identifier("lambda"), LogicalType::LAMBDA);
	parameters.emplace_back(Identifier("first"), LogicalType::ANY);
	parameters.emplace_back(Identifier("second"), LogicalType::ANY);
	pair.GetSignature() = FunctionSignature(std::move(parameters), LogicalType::ANY);
	register_function(std::move(pair),
	                  QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("invoke_pair")));
	auto receiver_path = TestCreatePath("lambda_receiver.db");
	TestDeleteFile(receiver_path);
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + receiver_path + "' AS d (STORAGE_VERSION 'v2.0.0')"));
	auto receiver =
	    con.Query("CREATE MACRO d.pair_call(callback, x) AS callback.invoke_pair(second := x + 1, first := 1)");
	REQUIRE_FAIL(receiver);
	CHECK(StringUtil::Contains(receiver->GetError(), "different legacy argument mapping"));
	auto typed = con.Query("CREATE MACRO d.typed(callback INTEGER) AS callback.invoke_pair(second := 2, first := 1)");
	REQUIRE_FAIL(typed);
	CHECK(StringUtil::Contains(typed->GetError(), "No function matches"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE MACRO d.ordered(callback, x) AS callback.invoke_pair(first := 1, second := x + 1)"));
	REQUIRE_NO_FAIL(con.Query("DETACH d"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + receiver_path + "' AS d"));
	auto ordered = con.Query("SELECT d.ordered(lambda l, r: 10 * l + r, 1)");
	REQUIRE_NO_FAIL(*ordered);
	CHECK(CHECK_COLUMN(ordered, 0, {12}));
	REQUIRE_NO_FAIL(con.Query("DETACH d"));
	TestDeleteFile(receiver_path);

	auto invoke = copy_function(Identifier("invoke"));
	invoke.GetSignature().GetParameter(1).SetDefaultValue(Value::INTEGER(4));
	register_function(std::move(invoke),
	                  QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("signature_invoke")));
	register_function(copy_function(Identifier("list_transform")),
	                  QualifiedName(Identifier("system"), Identifier("lambda_probe"), Identifier("invoke")));

	for (const auto &sql : {"SELECT signature_invoke(lambda x: x + 1, 4)", "SELECT signature_invoke(lambda x: x + 1)",
	                        "SELECT signature_invoke(arg1 := 4, \"lambda\" := lambda x: x + 1)",
	                        "SELECT system.lambda_probe.invoke([4], lambda x: x + 1)[1]",
	                        "SELECT system.lambda_probe.invoke(\"lambda\" := lambda x: x + 1, list := [4])[1]"}) {
		INFO(sql);
		auto result = con.Query(sql);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {5}));
	}

	const QualifiedName mixed_lambda(Identifier("system"), Identifier::DefaultSchema(), Identifier("mixed_lambda"));
	register_function(copy_function(Identifier("list_transform")), mixed_lambda);
	register_function(ScalarFunction("mixed_lambda", {LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::INTEGER,
	                                 ReturnInteger),
	                  mixed_lambda);
	auto ordinary_result = con.Query("SELECT mixed_lambda(1, 2)");
	REQUIRE_NO_FAIL(*ordinary_result);
	REQUIRE(CHECK_COLUMN(ordinary_result, 0, {1}));
	auto lambda_result = con.Query("SELECT mixed_lambda([4], lambda x: x + 1)[1]");
	REQUIRE_NO_FAIL(*lambda_result);
	REQUIRE(CHECK_COLUMN(lambda_result, 0, {5}));

	REQUIRE_NO_FAIL(con.Query("SET lambda_syntax = 'ENABLE_SINGLE_ARROW'"));
	if (db.ExtensionIsLoaded("json")) {
		const QualifiedName json_or_lambda(Identifier("system"), Identifier::DefaultSchema(),
		                                   Identifier("json_or_lambda"));
		register_function(
		    ScalarFunction("json_or_lambda", {LogicalType::ANY, LogicalType::ANY}, LogicalType::INTEGER, ReturnInteger),
		    json_or_lambda);
		register_function(copy_function(Identifier("list_transform")), json_or_lambda);
		for (const auto &operand : {"pow(x := 1, 2)", "abs(pow(x := 1, 2))"}) {
			auto invalid = con.Query(
			    StringUtil::Format("SELECT json_or_lambda(%s, j -> 'a') FROM (VALUES ('{}'::JSON)) t(j)", operand));
			REQUIRE_FAIL(invalid);
			INFO(invalid->GetError());
			CHECK(StringUtil::Contains(invalid->GetError(), "cannot follow named arguments"));
		}
		string nested = "[4]";
		for (idx_t i = 0; i < 32; i++) {
			nested = "json_or_lambda(" + nested + ", x -> 'a')";
		}
		auto nested_result = con.Query("SELECT " + nested + "::VARCHAR");
		REQUIRE_NO_FAIL(*nested_result);
		CHECK(CHECK_COLUMN(nested_result, 0, {"[a]"}));

		auto shadowed =
		    con.Query("SELECT json_or_lambda([4], x -> 'a')::VARCHAR FROM (VALUES ('{\"a\":9}'::JSON)) t(x)");
		REQUIRE_NO_FAIL(*shadowed);
		REQUIRE(CHECK_COLUMN(shadowed, 0, {"[a]"}));

		auto correlated = con.Query("SELECT (SELECT max(json_or_lambda([4], x -> 'a')))::VARCHAR "
		                            "FROM (VALUES ('{\"a\":9}'::JSON), ('{\"a\":8}'::JSON)) t(x)");
		REQUIRE_NO_FAIL(*correlated);
		REQUIRE(correlated->RowCount() == 2);
		REQUIRE(CHECK_COLUMN(correlated, 0, {"[a]", "[a]"}));

		for (const auto &syntax : {"DEFAULT", "ENABLE_SINGLE_ARROW"}) {
			INFO(syntax);
			REQUIRE_NO_FAIL(con.Query(StringUtil::Format("SET lambda_syntax = '%s'", syntax)));
			vector<string> cases {"[4], t.x -> 'a'", "1, x -> 'a'", "1 + 1, x -> 'a'", "CAST(1 AS INTEGER), x -> 'a'",
			                      "abs(1), x -> 'a'"};
			if (string(syntax) == "DEFAULT") {
				cases.emplace_back("CASE WHEN true THEN 1 END, x -> 'a'");
			}
			for (const auto &args : cases) {
				INFO(args);
				auto json = con.Query(StringUtil::Format("SELECT (SELECT max(json_or_lambda(%s))) "
				                                         "FROM (VALUES ('{\"a\":9}'::JSON), ('{\"a\":8}'::JSON)) t(x)",
				                                         args));
				REQUIRE_NO_FAIL(*json);
				CHECK(json->RowCount() == 1);
				CHECK(CHECK_COLUMN(json, 0, {1}));
			}
		}

		auto path = TestCreatePath("mixed_lambda.db");
		TestDeleteFile(path);
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS saved (STORAGE_VERSION 'v1.5.0')"));
		REQUIRE_NO_FAIL(con.Query("RESET lambda_syntax"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.ownership AS
		    SELECT (SELECT max(json_or_lambda(CASE WHEN true THEN 1 END, x -> 'a'))) AS r
		    FROM (VALUES ('{"a":9}'::JSON), ('{"a":8}'::JSON)) t(x))"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.derived AS
		    SELECT COLUMNS('->') AS r FROM (
		        SELECT json_or_lambda(CASE WHEN true THEN 1 END, x -> 'a')
		        FROM (VALUES ('{"a":9}'::JSON)) t(x)))"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE MACRO saved.owner_rows() AS TABLE
		    SELECT (SELECT max(json_or_lambda(CASE WHEN true THEN 1 END, x -> 'a'))) AS r
		    FROM (VALUES ('{"a":9}'::JSON), ('{"a":8}'::JSON)) t(x))"));
		auto check_ownership = [&](const string &view) {
			auto rows = con.Query("SELECT r FROM " + view);
			REQUIRE_NO_FAIL(*rows);
			CHECK(rows->RowCount() == 1);
			CHECK(CHECK_COLUMN(rows, 0, {1}));
		};
		check_ownership("saved.ownership");
		check_ownership("saved.owner_rows()");
		REQUIRE_NO_FAIL(con.Query("SET lambda_syntax = 'ENABLE_SINGLE_ARROW'"));
		REQUIRE_NO_FAIL(con.Query("SET VARIABLE dim = 1"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.dimension AS
		    SELECT json_or_lambda(xs, x -> 'a')::VARCHAR AS r
		    FROM (SELECT [4] AS xs, '{}'::JSON AS x), range(array_length([1], getvariable('dim')::BIGINT)))"));
		REQUIRE_NO_FAIL(con.Query("CREATE VIEW saved.v AS SELECT json_or_lambda([i], x -> 'a') AS r "
		                          "FROM (VALUES (4, '{\"a\":9}'::JSON)) t(i, x)"));
		REQUIRE_NO_FAIL(con.Query("CREATE VIEW saved.list_view AS SELECT json_or_lambda(xs, x -> 'a')::VARCHAR AS r "
		                          "FROM (VALUES ([4], '{\"a\":9}'::JSON)) t(xs, x)"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE saved.checked_list (xs INTEGER[], x JSON, "
		                          "CHECK (json_or_lambda(xs, x -> 'a')::VARCHAR = '[a]'))"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE VIEW saved.json_view AS SELECT json_or_lambda(CAST(1 AS INTEGER), x -> 'a') AS r "
		              "FROM (VALUES ('{\"a\":9}'::JSON)) t(x)"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE TABLE saved.checked (i INTEGER, x JSON CHECK (json_or_lambda(i, x -> 'a') = 1))"));
		auto source = TestCreatePath("lambda_source.csv");
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT [4] AS xs, '{}'::JSON AS x) TO '" + source + "'"));
		REQUIRE_NO_FAIL(con.Query("CREATE VIEW saved.missing_source AS SELECT json_or_lambda(xs, x -> 'a') AS r "
		                          "FROM read_csv('" +
		                          source + "', columns={'xs':'INTEGER[]','x':'JSON'})"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE saved.items(j INTEGER, x JSON)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO saved.items VALUES (1, '{}')"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE saved.cte_items AS SELECT [j] AS xs, j, x FROM saved.items"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.reordered_ctes AS
		    SELECT (WITH a AS (SELECT json_or_lambda(xs, x -> 'a') AS r FROM saved.cte_items),
		                 b AS (SELECT json_or_lambda(j, x -> 'a') AS r FROM saved.cte_items)
		            SELECT a.r::VARCHAR || b.r::VARCHAR FROM a, b) AS r
		    ORDER BY (WITH b AS (SELECT json_or_lambda(j, x -> 'a') AS r FROM saved.cte_items),
		                   a AS (SELECT json_or_lambda(xs, x -> 'a') AS r FROM saved.cte_items)
		              SELECT a.r::VARCHAR || b.r::VARCHAR FROM a, b))"));
		REQUIRE_NO_FAIL(con.Query("SET VARIABLE n = 1"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.bad_range AS
		    SELECT json_or_lambda(xs, x -> 'a')::VARCHAR AS r
		    FROM (SELECT [4] AS xs, '{}'::JSON AS x), range(CAST(getvariable('n') AS BIGINT)))"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.folded AS
		    SELECT 1 AS r FROM saved.items t
		    GROUP BY json_or_lambda(j, x -> 'a'), json_or_lambda(t.j, x -> 'a'))"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.repeated_subquery AS
		    SELECT (SELECT json_or_lambda(j, x -> 'a') FROM saved.items) AS r
		    ORDER BY (SELECT json_or_lambda(j, x -> 'a') FROM saved.items))"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.union_order AS
		    SELECT json_or_lambda(j, x -> 'a') AS r FROM saved.items GROUP BY json_or_lambda(j, x -> 'a')
		    UNION ALL SELECT 2 ORDER BY json_or_lambda(j, x -> 'a'))"));
		REQUIRE_NO_FAIL(con.Query("CREATE VIEW saved.qualified AS SELECT json_or_lambda(items.j, x -> 'a') AS r "
		                          "FROM saved.items GROUP BY json_or_lambda(j, x -> 'a')"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE VIEW saved.joined AS SELECT json_or_lambda(t.j, x -> 'a') AS r "
		              "FROM saved.items t CROSS JOIN (SELECT 42 AS k) u GROUP BY json_or_lambda(j, x -> 'a')"));
		REQUIRE_NO_FAIL(con.Query("CREATE VIEW saved.grouped AS SELECT json_or_lambda(i, x -> 'a') AS r "
		                          "FROM (VALUES (1, '{\"a\":9}'::JSON)) t(i, x) GROUP BY json_or_lambda(i, x -> 'a') "
		                          "HAVING json_or_lambda(i, x -> 'a') = 1 ORDER BY json_or_lambda(i, x -> 'a')"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE VIEW saved.group_list AS SELECT json_or_lambda(i, x -> 'a')::VARCHAR AS r "
		              "FROM (VALUES ([4], '{\"a\":9}'::JSON)) t(i, x) GROUP BY json_or_lambda(t.i, x -> 'a') "
		              "HAVING json_or_lambda(i, x -> 'a')::VARCHAR = '[a]' ORDER BY json_or_lambda(i, x -> 'a')"));
		// The outer list and the inner integer share a name, but select different overloads.
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.sorted AS
		    SELECT json_or_lambda(i, x -> 'a') AS r,
		           list_transform([1], lambda i: json_or_lambda(i, x -> 'a')) AS nested
		    FROM (VALUES ([1, 2, 3], '{"a":9}'::JSON), ([1], '{"a":8}'::JSON)) t(i, x)
		    ORDER BY json_or_lambda(i, x -> 'a') LIMIT 1)"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.shadowed AS
		    SELECT list_transform([1], lambda i: struct_pack(
		        b := json_or_lambda(t.i, x -> 'a'), a := json_or_lambda(i, x -> 'a'))) AS r
		    FROM (VALUES ([1, 2, 3], '{"a":9}'::JSON), ([1], '{"a":8}'::JSON)) t(i, x)
		    ORDER BY list_transform([1], lambda i: struct_pack(
		        b := json_or_lambda(t.i, x -> 'a'), a := json_or_lambda(i, x -> 'a'))) LIMIT 1)"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE VIEW saved.repeated AS
		    SELECT list_transform([1], lambda i: json_or_lambda(i, x -> 'a')) AS r
		    FROM (VALUES ('{"a":9}'::JSON)) t(x)
		    ORDER BY list_transform([1], lambda i: json_or_lambda(i, x -> 'a')))"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE saved.src(xs INTEGER[], x JSON)"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE VIEW saved.invalidated AS SELECT json_or_lambda(xs, x -> 'a') AS r FROM saved.src"));
		REQUIRE_NO_FAIL(
		    con.Query("CREATE VIEW saved.scoped AS SELECT json_or_lambda(i, x -> 'a')::VARCHAR AS r "
		              "FROM (VALUES (1, '{\"a\":9}'::JSON)) t(i, x) UNION ALL "
		              "SELECT json_or_lambda(i, x -> 'a')::VARCHAR FROM (VALUES ([4], '{\"a\":9}'::JSON)) t(i, x)"));
		REQUIRE_NO_FAIL(con.Query("CREATE VIEW saved.unused AS WITH u AS (SELECT json_or_lambda(i, x -> 'a') "
		                          "FROM (VALUES (1, '{\"a\":9}'::JSON)) t(i, x)) SELECT 42 AS r"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE saved.defaults (r VARCHAR DEFAULT json_or_lambda(CASE WHEN true THEN "
		                          "range(3) END, x -> 'a')::VARCHAR)"));
		REQUIRE_NO_FAIL(con.Query("CREATE INDEX mixed_idx ON saved.checked ((json_or_lambda(i, x -> 'a')))"));
		REQUIRE_NO_FAIL(con.Query("CREATE MACRO saved.unknown_arrow(xs) AS json_or_lambda(xs, x -> 'a')"));
		REQUIRE_NO_FAIL(con.Query(R"(CREATE MACRO saved.by_argument(xs) AS TABLE
		    SELECT json_or_lambda(xs, x -> 'a')::VARCHAR AS r FROM (VALUES ('{"a":9}'::JSON)) t(x))"));
		auto check_argument = [&]() {
			auto rows = con.Query("SELECT r FROM saved.by_argument(1) UNION ALL SELECT r FROM saved.by_argument([4])");
			REQUIRE_NO_FAIL(*rows);
			CHECK(CHECK_COLUMN(rows, 0, {"1", "[a]"}));
		};
		check_argument();
		REQUIRE_NO_FAIL(con.Query("DETACH saved"));
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS saved"));
		REQUIRE_NO_FAIL(con.Query("RESET lambda_syntax"));
		check_ownership("saved.ownership");
		check_ownership("saved.owner_rows()");
		check_argument();
		REQUIRE_NO_FAIL(con.Query("DROP MACRO TABLE saved.by_argument"));
		check_ownership("saved.derived");
		auto stored_body = con.Query("SELECT contains(macro_definition, 'json_extract')::INT FROM duckdb_functions() "
		                             "WHERE database_name = 'saved' AND function_name = 'owner_rows'");
		REQUIRE_NO_FAIL(*stored_body);
		CHECK(CHECK_COLUMN(stored_body, 0, {1}));
		auto ctes = con.Query(R"(SELECT (length(regexp_extract_all(sql, 'lambda x:')) = 2
		                         AND NOT contains(sql, 'json_or_lambda(j, (lambda'))::INT
		                         FROM duckdb_views() WHERE view_name = 'reordered_ctes' )");
		REQUIRE_NO_FAIL(*ctes);
		CHECK(CHECK_COLUMN(ctes, 0, {1}));
		auto rendered_check = con.Query("SELECT contains(expression, '->')::INT "
		                                "FROM duckdb_constraints() WHERE table_name = 'checked_list'");
		REQUIRE_NO_FAIL(*rendered_check);
		CHECK(CHECK_COLUMN(rendered_check, 0, {0}));
		auto rendered_default = con.Query("SELECT contains(column_default, '->')::INT FROM duckdb_columns() "
		                                  "WHERE table_name = 'defaults'");
		REQUIRE_NO_FAIL(*rendered_default);
		CHECK(CHECK_COLUMN(rendered_default, 0, {0}));
		auto pragma_default =
		    con.Query("SELECT contains(dflt_value, '->')::INT FROM pragma_table_info('saved.defaults')");
		REQUIRE_NO_FAIL(*pragma_default);
		CHECK(CHECK_COLUMN(pragma_default, 0, {0}));
		REQUIRE_NO_FAIL(con.Query("SET VARIABLE n = 'x'"));
		con.BeginTransaction();
		auto fallback = con.Query("SELECT contains(sql, '->')::INT FROM sqlite_master WHERE name = 'bad_range'");
		REQUIRE_NO_FAIL(*fallback);
		CHECK(CHECK_COLUMN(fallback, 0, {1}));
		REQUIRE_NO_FAIL(con.Query("SELECT 42"));
		con.Commit();
		REQUIRE_NO_FAIL(con.Query("DROP VIEW saved.bad_range"));
		TestDeleteFile(source);
		con.BeginTransaction();
		auto listing =
		    con.Query("SELECT contains(sql, '->')::INT FROM duckdb_views() WHERE view_name = 'missing_source'");
		REQUIRE_NO_FAIL(*listing);
		CHECK(CHECK_COLUMN(listing, 0, {1}));
		REQUIRE_NO_FAIL(con.Query("SELECT sql FROM sqlite_master WHERE name = 'missing_source'"));
		REQUIRE_NO_FAIL(con.Query("SELECT 42"));
		con.Commit();
		REQUIRE_NO_FAIL(con.Query("DROP VIEW saved.missing_source"));
		auto check_shadowed = [&](const string &view) {
			auto result = con.Query("SELECT len(r[1].b), r[1].a FROM " + view);
			REQUIRE_NO_FAIL(*result);
			CHECK(CHECK_COLUMN(result, 0, {1}));
			CHECK(CHECK_COLUMN(result, 1, {1}));
		};
		check_shadowed("saved.shadowed");
		auto check_sorted = [&](const string &view) {
			auto sorted = con.Query("SELECT r::VARCHAR, nested::VARCHAR FROM " + view);
			REQUIRE_NO_FAIL(*sorted);
			CHECK(CHECK_COLUMN(sorted, 0, {"[a]"}));
			CHECK(CHECK_COLUMN(sorted, 1, {"[1]"}));
		};
		check_sorted("saved.sorted");
		auto reopened = con.Query("SELECT r::VARCHAR FROM saved.v UNION ALL SELECT r FROM saved.list_view");
		REQUIRE_NO_FAIL(*reopened);
		REQUIRE(CHECK_COLUMN(reopened, 0, {"[a]", "[a]"}));
		auto rendered = con.Query("SELECT contains(sql, '->')::INT FROM duckdb_views() WHERE database_name = 'saved' "
		                          "AND view_name = 'json_view'");
		REQUIRE_NO_FAIL(*rendered);
		CHECK(CHECK_COLUMN(rendered, 0, {1}));
		REQUIRE_NO_FAIL(con.Query("DROP TABLE saved.src"));
		auto invalidated = con.Query("SELECT contains(sql, '->')::INT FROM duckdb_views() WHERE database_name = "
		                             "'saved' AND view_name = 'invalidated'");
		REQUIRE_NO_FAIL(*invalidated);
		CHECK(CHECK_COLUMN(invalidated, 0, {1}));
		REQUIRE_NO_FAIL(con.Query("DROP VIEW saved.invalidated"));
		auto ddl =
		    con.Query("SELECT sql FROM duckdb_views() WHERE database_name = 'saved' AND view_name = 'list_view'");
		REQUIRE_NO_FAIL(*ddl);
		REQUIRE(ddl->RowCount() == 1);
		REQUIRE_NO_FAIL(con.Query(ddl->Fetch()->GetValue(0, 0).ToString()));
		auto recreated = con.Query("SELECT r FROM list_view");
		REQUIRE_NO_FAIL(*recreated);
		CHECK(CHECK_COLUMN(recreated, 0, {"[a]"}));
		REQUIRE_NO_FAIL(con.Query("DROP VIEW list_view"));
		auto export_path = TestCreatePath("mixed_lambda_export");
		REQUIRE_NO_FAIL(con.Query("USE saved"));
		auto rejected = con.Query("EXPORT DATABASE '" + export_path + "'");
		REQUIRE_FAIL(rejected);
		CHECK(StringUtil::Contains(rejected->GetError(), "stored arrow binding is unknown"));
		TestDeleteDirectory(export_path);
		REQUIRE_NO_FAIL(con.Query("DROP MACRO unknown_arrow"));
		REQUIRE_NO_FAIL(con.Query("SET VARIABLE dim = 2"));
		auto failed_export = con.Query("EXPORT DATABASE '" + export_path + "'");
		REQUIRE_FAIL(failed_export);
		CHECK(StringUtil::Contains(failed_export->GetError(), "array_length for lists with dimensions other than 1"));
		TestDeleteDirectory(export_path);
		REQUIRE_NO_FAIL(con.Query("SET VARIABLE dim = 1"));
		REQUIRE_NO_FAIL(con.Query("EXPORT DATABASE '" + export_path + "'"));
		REQUIRE_NO_FAIL(con.Query("USE memory"));
		REQUIRE_NO_FAIL(con.Query("DETACH saved"));
		TestDeleteFile(path);
		REQUIRE_NO_FAIL(con.Query("IMPORT DATABASE '" + export_path + "'"));
		check_ownership("ownership");
		check_ownership("owner_rows()");
		check_ownership("derived");
		auto imported_views = con.Query("SELECT r FROM reordered_ctes UNION ALL SELECT r FROM dimension");
		REQUIRE_NO_FAIL(*imported_views);
		CHECK(CHECK_COLUMN(imported_views, 0, {"[a]1", "[a]"}));
		auto folded = con.Query("SELECT r FROM folded UNION ALL SELECT r FROM repeated_subquery");
		REQUIRE_NO_FAIL(*folded);
		CHECK(CHECK_COLUMN(folded, 0, {1, 1}));
		auto ordered = con.Query("SELECT r FROM union_order");
		REQUIRE_NO_FAIL(*ordered);
		CHECK(CHECK_COLUMN(ordered, 0, {1, 2}));
		check_sorted("sorted");
		check_shadowed("shadowed");
		auto qualified = con.Query("SELECT r FROM qualified UNION ALL SELECT r FROM joined");
		REQUIRE_NO_FAIL(*qualified);
		CHECK(CHECK_COLUMN(qualified, 0, {1, 1}));
		auto repeated = con.Query("SELECT r::VARCHAR FROM repeated");
		REQUIRE_NO_FAIL(*repeated);
		CHECK(CHECK_COLUMN(repeated, 0, {"[1]"}));
		auto group_list = con.Query("SELECT r FROM group_list");
		REQUIRE_NO_FAIL(*group_list);
		CHECK(CHECK_COLUMN(group_list, 0, {"[a]"}));
		auto grouped = con.Query("SELECT r FROM grouped UNION ALL SELECT r FROM unused ORDER BY r");
		REQUIRE_NO_FAIL(*grouped);
		CHECK(CHECK_COLUMN(grouped, 0, {1, 42}));
		auto scoped = con.Query("SELECT r FROM scoped ORDER BY r");
		REQUIRE_NO_FAIL(*scoped);
		CHECK(CHECK_COLUMN(scoped, 0, {"1", "[a]"}));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO defaults DEFAULT VALUES"));
		auto defaults = con.Query("SELECT r FROM defaults");
		REQUIRE_NO_FAIL(*defaults);
		CHECK(CHECK_COLUMN(defaults, 0, {"[a, a, a]"}));
		auto restored = con.Query("SELECT r FROM json_view");
		REQUIRE_NO_FAIL(*restored);
		REQUIRE(CHECK_COLUMN(restored, 0, {1}));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO checked VALUES (1, '{\"a\":9}')"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO checked_list VALUES ([4], '{\"a\":9}')"));
		auto imported_lambda = con.Query("SELECT r::VARCHAR FROM v UNION ALL SELECT r FROM list_view");
		REQUIRE_NO_FAIL(*imported_lambda);
		REQUIRE(CHECK_COLUMN(imported_lambda, 0, {"[a]", "[a]"}));
		TestDeleteDirectory(export_path);
		REQUIRE_NO_FAIL(con.Query("SET lambda_syntax = 'ENABLE_SINGLE_ARROW'"));

		for (const auto &sql : {"SELECT json_or_lambda(1, j -> 'x') FROM (VALUES ('{\"x\":1}'::JSON)) t(j)",
		                        "SELECT 1 FROM (VALUES ('{\"x\":1}'::JSON)) t(j) WHERE json_or_lambda(1, j -> 'x') = 1",
		                        "SELECT json_or_lambda([4], t.j -> 'x') FROM (VALUES ('{\"x\":1}'::JSON)) t(j)"}) {
			INFO(sql);
			auto result = con.Query(sql);
			REQUIRE_NO_FAIL(*result);
			REQUIRE(CHECK_COLUMN(result, 0, {1}));
		}
	}
	const QualifiedName ordinary_first(Identifier("system"), Identifier::DefaultSchema(), Identifier("ordinary_first"));
	register_function(ScalarFunction("ordinary_first", {LogicalType::INTEGER, LogicalType::INTEGER},
	                                 LogicalType::INTEGER, ReturnInteger),
	                  ordinary_first);
	register_function(copy_function(Identifier("list_transform")), ordinary_first);
	for (const auto &sql : {"SELECT ordinary_first([4], x -> x + 1)[1]", "SELECT mixed_lambda([4], x -> x + 1)[1]"}) {
		INFO(sql);
		auto result = con.Query(sql);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {5}));
	}

	for (const auto &name : {"unary_first", "unary_last"}) {
		const QualifiedName target(Identifier("system"), Identifier::DefaultSchema(), Identifier(name));
		ScalarFunction unary(name, {LogicalType::ANY}, LogicalType::INTEGER, ReturnInteger);
		auto transform = copy_function(Identifier("list_transform"));
		if (string(name) == "unary_first") {
			std::swap(unary, transform);
		}
		register_function(std::move(transform), target);
		register_function(std::move(unary), target);
		auto result = con.Query(StringUtil::Format("SELECT %s(lambda x: x)", name));
		REQUIRE_FAIL(result);
		CHECK(result->GetErrorType() == ExceptionType::BINDER);
		INFO(result->GetError());
		CHECK(StringUtil::Contains(result->GetError(), "No function matches"));
	}

	auto default_lambda = copy_function(Identifier("list_transform"));
	default_lambda.GetSignature().GetParameter(1).SetDefaultValue(Value());
	register_function(std::move(default_lambda),
	                  QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("default_lambda")));
	auto default_result = con.Query("SELECT default_lambda([4], lambda x: x + 1)");
	REQUIRE_FAIL(default_result);
	REQUIRE(default_result->GetErrorType() == ExceptionType::BINDER);
	REQUIRE(StringUtil::Contains(default_result->GetError(), "must have one required lambda parameter"));

	const QualifiedName conflicting_lambda(Identifier("system"), Identifier::DefaultSchema(),
	                                       Identifier("conflicting_lambda"));
	auto first = copy_function(Identifier("invoke"));
	auto second = first;
	auto &signature = second.GetSignature();
	std::swap(signature.GetParameter(0), signature.GetParameter(1));
	register_function(std::move(first), conflicting_lambda);
	register_function(std::move(second), conflicting_lambda);
	auto conflict_result = con.Query("SELECT conflicting_lambda(lambda x: x + 1, 4)");
	REQUIRE_FAIL(conflict_result);
	REQUIRE(conflict_result->GetErrorType() == ExceptionType::BINDER);
	REQUIRE(
	    StringUtil::Contains(conflict_result->GetError(), "Matching scalar overloads disagree on the lambda binding"));
}

TEST_CASE("A matching ordinary overload preserves legacy lambda argument order", "[api]") {
	if (STANDARD_VECTOR_SIZE != 2048) {
		return;
	}
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SELECT list_reduce([1, 2], lambda a, b: a + b)"));
	auto register_ordinary = [&](const LogicalType &type) {
		ScalarFunction ordinary(
		    "list_reduce", {}, LogicalType::INTEGER,
		    [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
		ordinary.GetSignature()
		    .AddParameter(Identifier("list"), LogicalType::INTEGER)
		    .AddParameter(Identifier("lambda"), type)
		    .AddParameter(Identifier("initial_value"), LogicalType::INTEGER);
		CreateScalarFunctionInfo info(std::move(ordinary));
		info.SetQualifiedName(
		    QualifiedName(Identifier("system"), Identifier::DefaultSchema(), Identifier("list_reduce")));
		con.context->RegisterFunction(info);
	};
	register_ordinary(LogicalType::INTEGER);

	auto path = TestCreatePath("forward_overload.db");
	TestDeleteFile(path);
	auto restore_fixture = [&]() {
		VirtualFileSystem fs;
		FileOpenFlags flags(FileFlags::FILE_FLAGS_READ);
		flags.SetCompression(FileCompressionType::GZIP);
		auto input = fs.OpenFile(TestServicesContext(), OpenFileInfo("data/storage/lambda_forward_v20.db.gz"), flags);
		auto output = fs.OpenFile(TestServicesContext(), OpenFileInfo(path),
		                          FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
		char buffer[8192];
		while (auto count = input->Read(buffer, sizeof(buffer))) {
			REQUIRE(output->Write(buffer, NumericCast<idx_t>(count)) == count);
		}
	};
	restore_fixture();
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS saved"));
	auto result = con.Query("SELECT saved.fwd([1, 2], lambda a, b: list_append(a, b), [10, 20])::VARCHAR");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {"[1, 2, 10, 20]"}));
	auto direct = con.Query(R"(SELECT list_reduce(initial_value := init, "lambda" := f, list := l)
	                           FROM (VALUES (11, 22, 33)) t(l, f, init)
	                           GROUP BY list_reduce(initial_value := init, "lambda" := f, list := l))");
	REQUIRE_NO_FAIL(*direct);
	CHECK(CHECK_COLUMN(direct, 0, {11}));
	auto grouped = con.Query(R"(SELECT saved.fwd(l, f, init) FROM (VALUES (11, 22, 33)) t(l, f, init)
	                            GROUP BY list_reduce(initial_value := init, "lambda" := f, list := l))");
	REQUIRE_NO_FAIL(*grouped);
	CHECK(CHECK_COLUMN(grouped, 0, {11}));
	auto positional = con.Query(R"(SELECT saved.fwd([1, 2], lambda a, b: list_append(a, b), [10, 20])::VARCHAR
	                               GROUP BY list_reduce(initial_value := [10, 20],
	                                                    "lambda" := lambda a, b: list_append(a, b), list := [1, 2]))");
	REQUIRE_NO_FAIL(*positional);
	CHECK(CHECK_COLUMN(positional, 0, {"[1, 2, 10, 20]"}));
	auto require_mapping_error = [&](const string &sql) {
		auto write = con.Query(sql);
		REQUIRE_FAIL(write);
		CHECK(StringUtil::Contains(write->GetError(), "Named lambda calls with a different legacy argument mapping"));
	};
	require_mapping_error(R"(CREATE MACRO saved.reordered(l, f, init) AS
	                         list_reduce(initial_value := init, "lambda" := f, list := l))");
	// The positional slot is typed, but the named slot can still forward a lambda.
	require_mapping_error(R"(CREATE MACRO saved.moved(l, f, init INTEGER) AS
	                         list_reduce("lambda" := f, initial_value := init, list := l))");
	REQUIRE_NO_FAIL(con.Query(R"(CREATE MACRO saved.same_order(l, f, init) AS
	                             list_reduce(list := l, "lambda" := f, initial_value := init))"));
	// A typed parameter cannot forward a lambda, so the ordinary overload uses its argument names.
	REQUIRE_NO_FAIL(con.Query(R"(CREATE MACRO saved.typed(l, f INTEGER, init) AS
	                             list_reduce(initial_value := init, "lambda" := f, list := l))"));
	auto check_typed = [&]() {
		auto typed = con.Query("SELECT saved.typed(11, 22, 33)");
		REQUIRE_NO_FAIL(*typed);
		CHECK(CHECK_COLUMN(typed, 0, {11}));
	};
	check_typed();
	REQUIRE_NO_FAIL(con.Query("DETACH saved"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS saved (READ_ONLY)"));
	check_typed();
	auto same = con.Query("SELECT saved.same_order([1, 2], lambda a, b: list_append(a, b), [10, 20])::VARCHAR");
	REQUIRE_NO_FAIL(*same);
	CHECK(CHECK_COLUMN(same, 0, {"[10, 20, 1, 2]"}));

	// A forwarded argument can select either overload. Plain SQL cannot preserve both mappings.
	auto export_path = TestCreatePath("forward_overload_export");
	REQUIRE_NO_FAIL(con.Query("USE saved"));
	auto rejected = con.Query("EXPORT DATABASE '" + export_path + "'");
	REQUIRE_FAIL(rejected);
	CHECK(StringUtil::Contains(rejected->GetError(), "a forwarded argument can change function binding"));
	TestDeleteDirectory(export_path);

	// The remaining macros have an unambiguous SQL representation.
	REQUIRE_NO_FAIL(con.Query("USE memory"));
	REQUIRE_NO_FAIL(con.Query("DETACH saved"));
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS saved"));
	REQUIRE_NO_FAIL(con.Query("USE saved"));
	REQUIRE_NO_FAIL(con.Query("DROP MACRO fwd"));
	REQUIRE_NO_FAIL(con.Query("DROP MACRO TABLE tfwd"));
	REQUIRE_NO_FAIL(con.Query("EXPORT DATABASE '" + export_path + "'"));
	REQUIRE_NO_FAIL(con.Query("USE memory"));
	REQUIRE_NO_FAIL(con.Query("DETACH saved"));
	TestDeleteFile(path);
	REQUIRE_NO_FAIL(con.Query("IMPORT DATABASE '" + export_path + "'"));
	TestDeleteDirectory(export_path);
	auto imported =
	    con.Query("SELECT typed(11, 22, 33), same_order([1, 2], lambda a, b: list_append(a, b), [10, 20])::VARCHAR");
	REQUIRE_NO_FAIL(*imported);
	CHECK(CHECK_COLUMN(imported, 0, {11}));
	CHECK(CHECK_COLUMN(imported, 1, {"[10, 20, 1, 2]"}));

	// Pre-v2 storage also binds ordinary arguments positionally on reopen.
	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS old (STORAGE_VERSION 'v1.5.0')"));
	require_mapping_error(R"(CREATE MACRO old.typed(l, f INTEGER, init) AS
	                         list_reduce(initial_value := init, "lambda" := f, list := l))");
	REQUIRE_NO_FAIL(con.Query("DETACH old"));
	TestDeleteFile(path);

	// Register the JSON overload separately so untyped macro definitions still have a unique ordinary overload.
	if (db.ExtensionIsLoaded("json")) {
		register_ordinary(LogicalType::JSON());
		restore_fixture();
		REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS saved"));
		auto explicit_call = con.Query(R"(SELECT list_reduce(initial_value := init, "lambda" := t.f -> 'a', list := l)
		    FROM (VALUES (11, '{"a":22}'::JSON, 33)) t(l, f, init)
		    GROUP BY list_reduce(initial_value := init, "lambda" := t.f -> 'a', list := l))");
		REQUIRE_NO_FAIL(*explicit_call);
		CHECK(CHECK_COLUMN(explicit_call, 0, {11}));
		auto json = con.Query(R"(SELECT saved.fwd(l, t.f -> 'a', init)
		    FROM (VALUES (11, '{"a":22}'::JSON, 33)) t(l, f, init)
		    GROUP BY list_reduce(initial_value := init, "lambda" := t.f -> 'a', list := l))");
		REQUIRE_NO_FAIL(*json);
		CHECK(CHECK_COLUMN(json, 0, {11}));
		REQUIRE_NO_FAIL(con.Query("DETACH saved"));
		TestDeleteFile(path);
	}
}
