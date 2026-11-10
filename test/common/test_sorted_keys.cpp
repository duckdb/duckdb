#include "catch.hpp"
#include "test_helpers.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"

namespace duckdb {

namespace {

static ColumnList SortedKeyColumns() {
	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("id"), LogicalType::BIGINT));
	columns.AddColumn(ColumnDefinition(Identifier("ts"), LogicalType::TIMESTAMP));
	columns.AddColumn(ColumnDefinition(Identifier("label"), LogicalType::VARCHAR));
	return columns;
}

static BoundSortKeys BindSortedKeys(Connection &con, const ColumnList &columns, const vector<string> &sql) {
	BoundSortKeys result;
	con.context->RunFunctionInTransaction([&]() { result = BindSortKeySQL(*con.context, columns, sql); });
	return result;
}

static string DeepSortedArithmetic(const string &leaf, idx_t depth = 128) {
	auto expression = "(" + leaf + ")";
	for (idx_t i = 0; i < depth; i++) {
		expression += "+1";
	}
	return expression;
}

static void NegateSortedInput(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, int64_t>(args.data[0], result, args.size(), [](int64_t value) { return -value; });
}

static unique_ptr<Expression> RewriteSortedKeyBind(FunctionBindExpressionInput &input) {
	return std::move(input.children[0]);
}

} // namespace

TEST_CASE("Sorted keys use native column bindings and reusable SQL", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto parser = Parser::GetBuiltinParser();
	auto parsed = parser.ParseExpressionList(
	    "CAST(ts AS DATE), id, lower(label), CASE WHEN id < 0 THEN year(ts) ELSE id + id END");
	BoundSortKeys keys;
	con.context->RunFunctionInTransaction([&]() { keys = BindSortKeys(*con.context, columns, parsed); });
	REQUIRE(keys.orders.size() == 4);
	REQUIRE((keys.dependencies == vector<column_t> {0, 1, 2}));
	REQUIRE(keys.orders[0].expression->GetReturnType() == LogicalType::DATE);
	REQUIRE(keys.orders[1].expression->Cast<BoundReferenceExpression>().Index() == 0);
	for (auto &order : keys.orders) {
		REQUIRE(order.type == OrderType::ASCENDING);
		REQUIRE(order.null_order == OrderByNullType::NULLS_LAST);
	}
	auto rebound = BindSortedKeys(con, columns, keys.sql);
	REQUIRE(rebound.sql == keys.sql);
	for (idx_t i = 0; i < keys.orders.size(); i++) {
		REQUIRE(keys.orders[i].Equals(rebound.orders[i]));
	}
	ColumnList reordered;
	for (auto index : {1, 0, 2}) {
		reordered.AddColumn(columns.GetColumn(PhysicalIndex(index)).Copy());
	}
	auto remapped = BindSortedKeys(con, reordered, keys.sql);
	REQUIRE(remapped.sql == keys.sql);
	REQUIRE(remapped.dependencies == keys.dependencies);
	REQUIRE(remapped.orders[1].expression->Cast<BoundReferenceExpression>().Index() == 1);
}

TEST_CASE("Sorted keys reject unsupported expressions without affecting ordinary SQL", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	vector<vector<string>> invalid {{},
	                                {"1"},
	                                {"missing"},
	                                {"id + NULL"},
	                                {"t.id"},
	                                {"sorted.id + 1"},
	                                {"rowid + id"},
	                                {"id", "ID"},
	                                {"id, ts"},
	                                {"random() + id"},
	                                {"current_setting('threads')::BIGINT + id"},
	                                {"(SELECT 1) + id"},
	                                {"sum(id)"},
	                                {"row_number() OVER ()"},
	                                {"$1 + id"},
	                                {"id / id"},
	                                {"id / 0"},
	                                {"id % 0"},
	                                {"CAST(ts AS TIMESTAMPTZ)"},
	                                {"label COLLATE nocase"}};
	for (auto &sql : invalid) {
		INFO(StringUtil::Join(sql, ", "));
		REQUIRE_THROWS(BindSortedKeys(con, columns, sql));
	}
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"id / 2", "year(ts)"}));
	REQUIRE_NO_FAIL(con.Query("SELECT random(), current_setting('threads'), sum(i) FROM range(4) t(i)"));
	con.context->RunFunctionInTransaction([&]() {
		auto parser = Parser::GetBuiltinParser();
		for (const string key : {"id ASC", "id DESC", "id NULLS FIRST", "id NULLS LAST"}) {
			auto orders = parser.ParseOrderList(key);
			REQUIRE_THROWS_MATCHES(BindSortKeys(*con.context, columns, orders), std::exception,
			                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("SORTED BY")));
		}
	});
}

TEST_CASE("Deep sorted expressions preserve binding and execution", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto keys = BindSortedKeys(con, columns, {DeepSortedArithmetic("id", 256)});
	REQUIRE(keys.orders.size() == 1);
	REQUIRE((keys.dependencies == vector<column_t> {0}));
	REQUIRE(keys.orders[0].expression->GetReturnType() == LogicalType::BIGINT);
	auto rebound = BindSortedKeys(con, columns, keys.sql);
	REQUIRE(rebound.sql == keys.sql);
	REQUIRE(rebound.orders[0].Equals(keys.orders[0]));
	REQUIRE(rebound.dependencies == keys.dependencies);
	auto result = con.Query("SELECT " + rebound.sql[0] + " FROM (VALUES (-256::BIGINT), (7), (NULL)) t(id)");
	REQUIRE(CHECK_COLUMN(result, 0, {0, 263, Value()}));
}

TEST_CASE("Deep sorted expressions retain descendant validation", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	for (const string leaf : {"id / id", "id // id", "id % id"}) {
		INFO(leaf);
		REQUIRE_THROWS_WITH(
		    BindSortedKeys(con, columns, {DeepSortedArithmetic(leaf)}),
		    Catch::Matchers::Contains("SORTED BY division and modulo require a nonzero numeric constant divisor"));
	}
	for (const string leaf : {"id / 0", "id // 0", "id % 0", "id / 'Infinity'::DOUBLE", "id % 'NaN'::DOUBLE"}) {
		INFO(leaf);
		REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, {DeepSortedArithmetic(leaf)}),
		                    Catch::Matchers::Contains(
		                        "SORTED BY division and modulo require a finite nonzero numeric constant divisor"));
	}
	for (const string leaf : {"id + random()", "id + current_setting('threads')::BIGINT"}) {
		INFO(leaf);
		REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, {DeepSortedArithmetic(leaf)}),
		                    Catch::Matchers::Contains("Unsupported SORTED BY expression"));
	}
	REQUIRE_THROWS_WITH(
	    BindSortedKeys(con, columns, {DeepSortedArithmetic("year(CAST(CAST(ts AS TIMESTAMPTZ) AS TIMESTAMP))")}),
	    Catch::Matchers::Contains(
	        "SORTED BY expressions require context-independent scalar values and binary comparison"));
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, {DeepSortedArithmetic("id + NULL")}),
	                    Catch::Matchers::Contains("SORTED BY expressions must reference at least one physical column"));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {DeepSortedArithmetic("length(lower(label))")}));
	REQUIRE_NO_FAIL(con.Query("SET default_collation='nocase'"));
	REQUIRE_THROWS_WITH(
	    BindSortedKeys(con, columns, {DeepSortedArithmetic("length(lower(label))")}),
	    Catch::Matchers::Contains("SORTED BY expressions containing VARCHAR require binary default_collation"));
}

TEST_CASE("Sorted bare columns retain nested types and binary collations", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("items"), LogicalType::LIST(LogicalType::INTEGER)));
	columns.AddColumn(ColumnDefinition(Identifier("label"), LogicalType::VARCHAR_COLLATION("POSIX")));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"items", "label"}));
	REQUIRE_NO_FAIL(con.Query("SET default_collation='nocase'"));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"label"}));
	REQUIRE_THROWS_MATCHES(BindSortedKeys(con, columns, {"lower(label)"}), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("SORTED BY")));
	REQUIRE_THROWS_MATCHES(BindSortedKeys(con, columns, {"CASE WHEN label='a' THEN 0 ELSE 1 END"}), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("SORTED BY")));
	REQUIRE(HasUnsupportedSortKeyType(LogicalType::INTERVAL));
	REQUIRE(HasUnsupportedSortKeyType(LogicalType::LIST(LogicalType::INTERVAL)));
	REQUIRE(HasUnsupportedSortKeyType(LogicalType::VARCHAR_COLLATION("nocase")));
}

TEST_CASE("Sorted keys use native function stability and rebind requirements", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	ScalarFunction user_year("year", {LogicalType::BIGINT}, LogicalType::BIGINT, NegateSortedInput);
	bool consistent = true;
	SECTION("consistent function") {
	}
	SECTION("consistent bind rewrite") {
		user_year.SetBindExpressionCallback(RewriteSortedKeyBind);
	}
	SECTION("query stable function") {
		user_year.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
		consistent = false;
	}
	SECTION("query stable bind rewrite") {
		user_year.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
		user_year.SetBindExpressionCallback(RewriteSortedKeyBind);
		consistent = false;
	}
	SECTION("volatile function") {
		user_year.SetVolatile();
		consistent = false;
	}
	CreateScalarFunctionInfo info(std::move(user_year));
	con.context->RegisterFunction(info);
	if (consistent) {
		REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"year(id)"}));
		REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"coalesce(year(NULL::BIGINT), id)"}));
	} else {
		REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, {"year(id)"}),
		                    Catch::Matchers::Contains("context-independent scalar values"));
		REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, {DeepSortedArithmetic("year(id)")}),
		                    Catch::Matchers::Contains("context-independent scalar values"));
	}
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"year(ts)"}));
	REQUIRE_NO_FAIL(con.Query("SELECT year(2::BIGINT)"));
}

TEST_CASE("Sorted keys use registered scalar implementations and reject macros", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"abs(id)"}));
	ScalarFunction replacement("abs", {LogicalType::BIGINT}, LogicalType::BIGINT, NegateSortedInput);
	CreateScalarFunctionInfo info(std::move(replacement));
	info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	con.context->RunFunctionInTransaction(
	    [&]() { Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info); });
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, {"abs(id)"}));
	auto result = con.Query("SELECT abs(2::BIGINT)");
	REQUIRE(CHECK_COLUMN(result, 0, {-2}));
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO year(k) AS k + 1"));
	REQUIRE_THROWS_MATCHES(BindSortedKeys(con, columns, {"year(id)"}), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("SORTED BY")));
}

TEST_CASE("Sorted keys use native core function autoload", "[storage][sorted_keys]") {
	DBConfig config;
	config.options.load_extensions = false;
	config.SetOptionByName("allow_unsigned_extensions", true);
	DuckDB db(nullptr, &config);
	Connection con(db);
	REQUIRE_NOTHROW(BindSortedKeys(con, SortedKeyColumns(), {"year(ts)", "id"}));
}

TEST_CASE("Sorted syntax keeps native expression lists without private fields", "[storage][sorted_keys]") {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery("CREATE TABLE t(ts TIMESTAMP, id BIGINT) SORTED BY (CAST(ts AS DATE), id)");
	auto &info = parser.statements[0]->Cast<CreateStatement>().info->Cast<CreateTableInfo>();
	REQUIRE(info.sort_keys.size() == 2);
	auto copy = info.Copy();
	REQUIRE(copy->Cast<CreateTableInfo>().sort_keys.size() == 2);
	parser.ParseQuery(copy->ToString());
	REQUIRE(parser.statements[0]->Cast<CreateStatement>().info->Cast<CreateTableInfo>().sort_keys.size() == 2);
	REQUIRE_THROWS(parser.ParseQuery("CREATE TABLE t(i INTEGER) SORTED BY(i DESC)"));
	REQUIRE_THROWS(parser.ParseQuery("CREATE TABLE t(i INTEGER) SORTED BY(i NULLS FIRST)"));
	REQUIRE_THROWS(parser.ParseQuery("CREATE TABLE t(i INTEGER) SORTED BY(i ASC)"));
	REQUIRE_THROWS(parser.ParseQuery("CREATE TABLE t(i INTEGER) SORTED BY(i NULLS LAST)"));
}

TEST_CASE("Sorted keys preserve quoted identifiers and reject generated columns", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("a.b"), LogicalType::BIGINT));
	auto parser = Parser::GetBuiltinParser();
	columns.AddColumn(ColumnDefinition(Identifier("generated"), LogicalType::BIGINT,
	                                   parser.ParseSingleExpression("\"a.b\" + 1"), TableColumnType::GENERATED));
	columns.AddColumn(ColumnDefinition(Identifier("two words"), LogicalType::BIGINT));
	auto keys = BindSortedKeys(con, columns, {"\"a.b\"", "\"two words\" + 1"});
	REQUIRE(BindSortedKeys(con, columns, keys.sql).sql == keys.sql);
	REQUIRE((keys.dependencies == vector<column_t> {0, 1}));
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::BIGINT, LogicalType::BIGINT});
	FlatVector::Writer<int64_t>(input.data[0], 1).WriteValue(7);
	FlatVector::Writer<int64_t>(input.data[1], 1).WriteValue(41);
	ExpressionExecutor executor(*con.context, *keys.orders[1].expression);
	Vector output(LogicalType::BIGINT);
	executor.ExecuteExpression(input, output);
	REQUIRE(output.GetValue(0).GetValue<int64_t>() == 42);
	REQUIRE_THROWS_MATCHES(BindSortedKeys(con, columns, {"generated"}), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("SORTED BY")));
	REQUIRE_THROWS_MATCHES(BindSortedKeys(con, columns, {"generated + 1"}), std::exception,
	                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("SORTED BY")));
}

TEST_CASE("Sorted keys bind large dependency sets without dependency slot scans", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	ColumnList columns;
	vector<string> terms;
	for (idx_t i = 0; i < 2048; i++) {
		auto name = "c" + to_string(i);
		columns.AddColumn(ColumnDefinition(Identifier(name), LogicalType::BIGINT));
		terms.push_back(std::move(name));
	}
	while (terms.size() > 1) {
		vector<string> next;
		for (idx_t i = 0; i < terms.size(); i += 2) {
			next.push_back("(" + terms[i] + "+" + terms[i + 1] + ")");
		}
		terms = std::move(next);
	}
	auto keys = BindSortedKeys(con, columns, terms);
	REQUIRE(keys.dependencies.size() == 2048);
	REQUIRE(keys.dependencies.front() == 0);
	REQUIRE(keys.dependencies.back() == 2047);
	REQUIRE(BindSortedKeys(con, columns, keys.sql).sql == keys.sql);
}

} // namespace duckdb
