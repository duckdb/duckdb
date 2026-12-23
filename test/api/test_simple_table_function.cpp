#include "duckdb/function/table_function_input.hpp"
#include "catch.hpp"
#include "duckdb.h"
#include "duckdb.hpp"
#include "duckdb/function/table/simple_table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "test_helpers.hpp"
#include "duckdb/function/table_function_input.hpp"

using namespace duckdb;

namespace {

void RegisterSimpleFunctions(DuckDB &db) {
	ExtensionInfo extension_info {};
	ExtensionActiveLoad load_info {*db.instance, extension_info, "simple_tf_test", ""};
	ExtensionLoader loader {load_info};

	// fixed columns, no arguments
	loader.RegisterFunction(
	    SimpleTableFunction::Create("simple_things", {{"name", LogicalType::VARCHAR}, {"value", LogicalType::BIGINT}},
	                                [](ClientContext &context, RowAppender &rows) {
		                                rows.Append("a", 1);
		                                rows.Append("b", Value());
		                                rows.Append(Value(), 3);
	                                }));

	// more rows than one vector, to exercise chunking
	loader.RegisterFunction(SimpleTableFunction::Create("simple_numbers", {{"i", LogicalType::BIGINT}},
	                                                    [](ClientContext &context, RowAppender &rows) {
		                                                    for (int64_t i = 0; i < 10000; i++) {
			                                                    rows.Append(i);
		                                                    }
	                                                    }));

	// arguments and named parameters, with bind-time state
	struct RepeatBindData : public SimpleBindData {
		string text;
		int64_t count = 1;

		unique_ptr<FunctionData> Copy() const override {
			return make_uniq<RepeatBindData>(*this);
		}
	};
	loader.RegisterFunction(SimpleTableFunction::Create(
	    "simple_repeat", {LogicalType::VARCHAR}, {{"times", LogicalType::BIGINT}},
	    [](ClientContext &context, TableFunctionBindInput &input, child_list_t<LogicalType> &columns) {
		    columns = {{"text", LogicalType::VARCHAR}};
		    auto result = make_uniq<RepeatBindData>();
		    result->text = input.inputs[0].GetValue<string>();
		    auto entry = input.named_parameters.find("times");
		    if (entry != input.named_parameters.end()) {
			    result->count = entry->second.GetValue<int64_t>();
		    }
		    return unique_ptr_cast<RepeatBindData, SimpleBindData>(std::move(result));
	    },
	    [](ClientContext &context, const SimpleBindData &bind_data_p, RowAppender &rows) {
		    auto &bind_data = bind_data_p.Cast<RepeatBindData>();
		    for (int64_t i = 0; i < bind_data.count; i++) {
			    rows.Append(bind_data.text);
		    }
	    }));
}

} // namespace

TEST_CASE("SimpleTableFunction produces rows, NULLs and chunked results", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterSimpleFunctions(db);

	auto result = con.Query("SELECT name, value FROM simple_things()");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {"a", "b", Value()}));
	REQUIRE(CHECK_COLUMN(result, 1, {1, Value(), 3}));

	// projection: only one column requested
	result = con.Query("SELECT value FROM simple_things()");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {1, Value(), 3}));

	// count over a projected-away result
	result = con.Query("SELECT count(*) FROM simple_things()");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {3}));

	// chunking beyond STANDARD_VECTOR_SIZE
	result = con.Query("SELECT count(*), sum(i) FROM simple_numbers()");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {10000}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BIGINT(49995000)}));
}

TEST_CASE("SimpleTableFunction binds arguments and named parameters", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterSimpleFunctions(db);

	auto result = con.Query("SELECT text FROM simple_repeat('quack', times := 3)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {"quack", "quack", "quack"}));

	result = con.Query("SELECT count(*) FROM simple_repeat('x')");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}
