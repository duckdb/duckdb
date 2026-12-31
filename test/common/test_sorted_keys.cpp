#include "catch.hpp"
#include "test_helpers.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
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

static BoundSortKeys BindSortedKeys(Connection &con, const ColumnList &columns,
                                    const vector<unique_ptr<ParsedExpression>> &expressions, SortKeyBindMode mode) {
	BoundSortKeys result;
	con.context->RunFunctionInTransaction([&]() { result = BindSortKeys(*con.context, columns, expressions, mode); });
	return result;
}

static BoundSortKeys BindSortedKeys(Connection &con, const ColumnList &columns, const string &sql) {
	return BindSortedKeys(con, columns, Parser::GetBuiltinParser().ParseExpressionList(sql), SortKeyBindMode::DECLARE);
}

static void InitializeSortedInput(Connection &con, const ColumnList &columns, DataChunk &input) {
	input.Initialize(*con.context, columns.GetColumnTypes());
	input.data[0].Append(Value::BIGINT(3));
	input.data[1].Append(Value::TIMESTAMP(Timestamp::FromString("2026-01-15 13:00:00", false)));
	input.data[2].Append(Value("AbC"));
}

static Value EvaluateSortKey(Connection &con, const BoundOrderByNode &key, DataChunk &input) {
	ExpressionExecutor executor(*con.context, *key.expression);
	Vector output(key.expression->GetReturnType());
	executor.ExecuteExpression(input, output);
	return output.GetValue(0);
}

static void CheckReboundSortKeys(Connection &con, const BoundSortKeys &original, const BoundSortKeys &rebound,
                                 DataChunk &input) {
	REQUIRE(rebound.dependencies == original.dependencies);
	REQUIRE(rebound.orders.size() == original.orders.size());
	for (idx_t i = 0; i < original.orders.size(); i++) {
		INFO(original.expressions[i]->ToString());
		REQUIRE(original.orders[i].expression->GetReturnType() == rebound.orders[i].expression->GetReturnType());
		REQUIRE(EvaluateSortKey(con, original.orders[i], input) == EvaluateSortKey(con, rebound.orders[i], input));
	}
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

TEST_CASE("Sorted keys rebind exported expressions against physical columns", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto keys = BindSortedKeys(con, columns,
	                           "CAST(ts AS DATE), id, lower(label), CASE WHEN id < 0 THEN year(ts) ELSE id + id END");
	REQUIRE(keys.orders.size() == 4);
	REQUIRE((keys.dependencies == vector<column_t> {0, 1, 2}));
	REQUIRE(keys.orders[0].expression->GetReturnType() == LogicalType::DATE);
	REQUIRE(keys.orders[1].expression->Cast<BoundReferenceExpression>().Index() == 0);
	for (auto &order : keys.orders) {
		REQUIRE(order.type == OrderType::ASCENDING);
		REQUIRE(order.null_order == OrderByNullType::NULLS_LAST);
	}
	DataChunk input;
	InitializeSortedInput(con, columns, input);
	CheckReboundSortKeys(con, keys, BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND), input);
	ColumnList reordered;
	for (auto index : {1, 0, 2}) {
		reordered.AddColumn(columns.GetColumn(PhysicalIndex(index)).Copy());
	}
	auto remapped = BindSortedKeys(con, reordered, keys.expressions, SortKeyBindMode::REBIND);
	REQUIRE(remapped.expressions.empty());
	REQUIRE(remapped.dependencies == keys.dependencies);
	REQUIRE(remapped.orders[1].expression->Cast<BoundReferenceExpression>().Index() == 1);
}

TEST_CASE("Sorted keys reject unsupported expressions without affecting ordinary SQL", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	columns.Finalize();
	vector<unique_ptr<ParsedExpression>> empty;
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, empty, SortKeyBindMode::DECLARE),
	                    Catch::Contains("at least one key"));
	const vector<pair<string, string>> invalid {
	    {"missing", "unqualified physical column"},
	    {"id, 2", "at least one physical column"},
	    {"t.id", "unqualified physical column"},
	    {"sorted.id + 1", "unqualified physical column"},
	    {"rowid", "unqualified physical column"},
	    {"rowid + id", "unqualified physical column"},
	    {"id, ID", "specified more than once"},
	    {"id + 1, ID + 1", "specified more than once"},
	    {"(SELECT 1) + id", "Unsupported SORTED BY expression"},
	    {"sum(id)", "sum"},
	    {"row_number() OVER ()", "Unsupported SORTED BY expression"},
	    {"$1 + id", "Unsupported SORTED BY expression"},
	    {"label COLLATE nocase", "Unsupported SORTED BY expression"},
	    {"id / 0", "finite nonzero numeric constant divisor"},
	    {"mod(id, 0)", "finite nonzero numeric constant divisor"},
	    {"id // id", "nonzero numeric constant divisor"},
	    {"id / 'Infinity'::DOUBLE", "finite nonzero numeric constant divisor"},
	    {"id % 'NaN'::DOUBLE", "finite nonzero numeric constant divisor"},
	    {DeepSortedArithmetic("id / id"), "nonzero numeric constant divisor"},
	    {DeepSortedArithmetic("id + random()"), "random"},
	    {DeepSortedArithmetic("id + current_setting('threads')::BIGINT"), "current_setting"},
	    {DeepSortedArithmetic("year(CAST(CAST(ts AS TIMESTAMPTZ) AS TIMESTAMP))"), "context-independent scalar values"},
	    {DeepSortedArithmetic("id + NULL"), "at least one physical column"}};
	for (auto &entry : invalid) {
		INFO(entry.first);
		REQUIRE_THROWS_MATCHES(BindSortedKeys(con, columns, entry.first), std::exception,
		                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains(entry.second)));
	}
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, "id / 2, year(ts)"));
	REQUIRE_NO_FAIL(con.Query("SELECT random(), current_setting('threads'), sum(i) FROM range(4) t(i)"));
}

TEST_CASE("Sorted key definitions respect the binding depth limit", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	REQUIRE_NO_FAIL(con.Query("SET max_expression_depth=8"));
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, "id + 1"), Catch::Contains("Max expression depth limit"));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, "abs(id)"));
	REQUIRE_NO_FAIL(con.Query("SET max_expression_depth=10"));
	columns.AddColumn(ColumnDefinition(Identifier("amount"), LogicalType::DECIMAL(38, 2)));
	auto keys = BindSortedKeys(con, columns, "id + 1, coalesce(id, 0), amount + amount");
	auto rebound = BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND);
	REQUIRE(rebound.expressions.empty());
	REQUIRE(rebound.orders.size() == 3);
	REQUIRE(rebound.orders[2].expression->GetReturnType() == LogicalType::DECIMAL(39, 2));
}

TEST_CASE("Decimal sort keys keep their types across decimal width settings", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("amount"), LogicalType::DECIMAL(38, 2)));
	DataChunk input;
	input.Initialize(*con.context, columns.GetColumnTypes());
	input.data[0].Append(Value::DECIMAL(hugeint_t(12345), 38, 2));
	const string sql = "amount + 1, amount * 2, CAST(amount + 1 AS DOUBLE)";
	auto original = BindSortedKeys(con, columns, sql);
	REQUIRE(original.orders[0].expression->GetReturnType() == LogicalType::DECIMAL(39, 2));
	REQUIRE(EvaluateSortKey(con, original.orders[0], input).ToString() == "124.45");
	REQUIRE(EvaluateSortKey(con, original.orders[1], input).ToString() == "246.90");
	for (const string setting : {"SET max_decimal_width=38", "SET max_decimal_width=39", "RESET max_decimal_width"}) {
		INFO(setting);
		REQUIRE_NO_FAIL(con.Query(setting));
		CheckReboundSortKeys(con, original, BindSortedKeys(con, columns, sql), input);
		CheckReboundSortKeys(con, original, BindSortedKeys(con, columns, original.expressions, SortKeyBindMode::REBIND),
		                     input);
	}
}

TEST_CASE("Rebinding sort keys only rejects collation-dependent comparisons", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto keys =
	    BindSortedKeys(con, columns, "date_trunc('month', ts), length(label), lower(label), CAST(id AS VARCHAR)");
	DataChunk input;
	InitializeSortedInput(con, columns, input);
	REQUIRE_NO_FAIL(con.Query("SET default_collation='nocase'"));
	CheckReboundSortKeys(con, keys, BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND), input);
	for (const string sql : {"starts_with(label, 'A')", "CASE WHEN label = 'a' THEN 0 ELSE 1 END"}) {
		REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, sql), Catch::Contains("nocase"));
	}
}

TEST_CASE("Sort key aliases rebind to their original values", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto keys = BindSortedKeys(con, columns, "MoD(id, 2), label || 'x', if(id > 1, 0, 1)");
	DataChunk input;
	InitializeSortedInput(con, columns, input);
	auto rebound = BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND);
	CheckReboundSortKeys(con, keys, rebound, input);
	REQUIRE(EvaluateSortKey(con, rebound.orders[0], input) == Value::BIGINT(1));
	REQUIRE(EvaluateSortKey(con, rebound.orders[1], input) == Value("AbCx"));
	REQUIRE(EvaluateSortKey(con, rebound.orders[2], input) == Value::INTEGER(0));
}

TEST_CASE("Deep sorted expressions preserve binding and execution", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto keys = BindSortedKeys(con, columns, DeepSortedArithmetic("id", 256));
	REQUIRE((keys.dependencies == vector<column_t> {0}));
	auto rebound = BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::BIGINT});
	input.data[0].Append(Value::BIGINT(7));
	CheckReboundSortKeys(con, keys, rebound, input);
	REQUIRE(EvaluateSortKey(con, rebound.orders[0], input) == Value::BIGINT(263));
	input.Reset();
	input.data[0].Append(Value(LogicalType::BIGINT));
	REQUIRE(EvaluateSortKey(con, rebound.orders[0], input).IsNull());
}

TEST_CASE("Sorted bare columns retain nested types and binary collations", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("items"), LogicalType::LIST(LogicalType::INTEGER)));
	columns.AddColumn(ColumnDefinition(Identifier("label"), LogicalType::VARCHAR_COLLATION("POSIX")));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, "items, label"));
	REQUIRE_NO_FAIL(con.Query("SET default_collation='nocase'"));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, "label, lower(label), CASE WHEN label='a' THEN 0 ELSE 1 END"));
	columns.AddColumn(ColumnDefinition(Identifier("durations"), LogicalType::LIST(LogicalType::INTERVAL)));
	columns.AddColumn(ColumnDefinition(Identifier("ci"), LogicalType::VARCHAR_COLLATION("nocase")));
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, "durations"), Catch::Contains("unsupported comparison"));
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, "ci"), Catch::Contains("unsupported comparison"));
}

TEST_CASE("Sorted keys respect scalar function stability and bind rewrites", "[storage][sorted_keys]") {
	for (auto stability :
	     {FunctionStability::CONSISTENT, FunctionStability::CONSISTENT_WITHIN_QUERY, FunctionStability::VOLATILE}) {
		DuckDB db(nullptr);
		Connection con(db);
		ScalarFunction user_year("year", {LogicalType::BIGINT}, LogicalType::BIGINT, NegateSortedInput);
		user_year.SetStability(stability);
		if (stability == FunctionStability::CONSISTENT_WITHIN_QUERY) {
			// The function disappears during binding, but its rebind requirement must survive.
			user_year.SetBindExpressionCallback(RewriteSortedKeyBind);
		}
		CreateScalarFunctionInfo info(std::move(user_year));
		con.context->RegisterFunction(info);
		auto columns = SortedKeyColumns();
		if (stability == FunctionStability::CONSISTENT) {
			REQUIRE_NOTHROW(BindSortedKeys(con, columns, "year(id)"));
		} else {
			REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, "year(id)"),
			                    Catch::Contains("context-independent scalar values"));
		}
		REQUIRE_NOTHROW(BindSortedKeys(con, columns, "year(ts)"));
	}
}

TEST_CASE("Sorted keys retain system functions when shadowed by a macro", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto original = BindSortedKeys(con, columns, "year(ts)");
	REQUIRE_NO_FAIL(con.Query("CREATE MACRO year(k) AS k + 1"));
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, "year(id)"), Catch::Contains("system catalog"));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, original.expressions, SortKeyBindMode::REBIND));
}

TEST_CASE("Rebinding sort keys refuses a registered cast override", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto columns = SortedKeyColumns();
	auto keys = BindSortedKeys(con, columns, "CAST(id AS VARCHAR)");
	CastFunctionSet::Get(*con.context)
	    .RegisterCastFunction(LogicalType::BIGINT, LogicalType::VARCHAR,
	                          BoundCastInfo(DefaultCasts::TryVectorNullCast));
	REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND),
	                    Catch::Contains("custom casts"));
	REQUIRE_NOTHROW(BindSortedKeys(con, columns, "CAST(id AS DOUBLE)"));
}

TEST_CASE("Sorted keys use native core function autoload", "[storage][sorted_keys]") {
	DBConfig config;
	config.options.load_extensions = false;
	config.SetOptionByName("autoinstall_known_extensions", false);
	config.SetOptionByName("autoload_known_extensions", true);
	DuckDB db(nullptr, &config);
	if (!ExtensionHelper::CanAutoloadExtension(*db.instance, "core_functions")) {
		return;
	}
	for (auto &extension : DBConfig::GetConfig(*db.instance).linked_extensions) {
		if (extension.load && extension.name == "core_functions") {
			Connection con(db);
			REQUIRE_FALSE(db.ExtensionIsLoaded("core_functions"));
			REQUIRE_NOTHROW(BindSortedKeys(con, SortedKeyColumns(), "year(ts), id"));
			REQUIRE(db.ExtensionIsLoaded("core_functions"));
			return;
		}
	}
}

TEST_CASE("CreateTableInfo preserves implicit casts in sorted keys", "[storage][sorted_keys]") {
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET old_implicit_casting=true"));
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery("CREATE TABLE t(id BIGINT) SORTED BY (lower(id), id)");
	unique_ptr<BoundCreateTableInfo> bound;
	con.context->RunFunctionInTransaction([&]() {
		auto binder = Binder::CreateBinder(*con.context);
		bound = binder->BindCreateTableInfo(std::move(parser.statements[0]->Cast<CreateStatement>().info));
	});
	auto &info = bound->Base();
	auto keys = BindSortedKeys(con, info.columns, info.sort_keys, SortKeyBindMode::DECLARE);
	info.sort_keys = std::move(keys.expressions);
	MemoryStream stream;
	BinarySerializer::Serialize(info, stream);
	stream.Rewind();
	REQUIRE_NO_FAIL(con.Query("SET old_implicit_casting=false"));
	auto restored = BinaryDeserializer::Deserialize<CreateInfo>(stream);
	auto &table = restored->Cast<CreateTableInfo>();
	auto rebound = BindSortedKeys(con, table.columns, table.sort_keys, SortKeyBindMode::REBIND);
	REQUIRE(rebound.orders.size() == 2);
	REQUIRE(rebound.orders[0].expression->GetReturnType() == LogicalType::VARCHAR);
	REQUIRE(rebound.dependencies == keys.dependencies);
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
	auto keys = BindSortedKeys(con, columns, "\"a.b\", \"two words\" + 1");
	auto rebound = BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND);
	REQUIRE((keys.dependencies == vector<column_t> {0, 1}));
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::BIGINT, LogicalType::BIGINT});
	input.data[0].Append(Value::BIGINT(7));
	input.data[1].Append(Value::BIGINT(41));
	CheckReboundSortKeys(con, keys, rebound, input);
	REQUIRE(EvaluateSortKey(con, rebound.orders[1], input) == Value::BIGINT(42));
	for (const string key : {"generated", "generated + 1"}) {
		REQUIRE_THROWS_WITH(BindSortedKeys(con, columns, key), Catch::Contains("generated column"));
	}
	columns.AddColumn(ColumnDefinition(Identifier("rowid"), LogicalType::BIGINT));
	columns.Finalize();
	auto rowid = BindSortedKeys(con, columns, "rowid, rowid + 1");
	REQUIRE((rowid.dependencies == vector<column_t> {2}));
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
	auto keys = BindSortedKeys(con, columns, terms.front());
	REQUIRE(keys.dependencies.size() == 2048);
	REQUIRE(keys.dependencies.front() == 0);
	REQUIRE(keys.dependencies.back() == 2047);
	auto rebound = BindSortedKeys(con, columns, keys.expressions, SortKeyBindMode::REBIND);
	DataChunk input;
	input.Initialize(*con.context, columns.GetColumnTypes());
	for (auto &column : input.data) {
		column.Append(Value::BIGINT(1));
	}
	CheckReboundSortKeys(con, keys, rebound, input);
	REQUIRE(EvaluateSortKey(con, rebound.orders[0], input) == Value::BIGINT(2048));
}

} // namespace duckdb
