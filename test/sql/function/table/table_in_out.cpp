#include "duckdb/function/table_function_input.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "test_helpers.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/function/table_function_input.hpp"

using namespace duckdb;

// Dummy TableInOutFunction that:
// - sums all INTEGER values in each row
// - only emits 1 row per call to ThrottlingSum::Function, caching the remainder
// - during flushing of caching operators still emits only 1 row sum per call, meaning that multiple flushes are
// required to correctly process this operator
struct ThrottlingSum {
	struct ThrottlingSumLocalData : public LocalTableFunctionState {
		ThrottlingSumLocalData() {
		}
		duckdb::vector<int> row_sums;
		idx_t current_idx = 0;
	};

	static duckdb::unique_ptr<GlobalTableFunctionState> ThrottlingSumGlobalInit(ClientContext &context,
	                                                                            TableFunctionInitInput &input) {
		return make_uniq<GlobalTableFunctionState>();
	}

	static duckdb::unique_ptr<LocalTableFunctionState> ThrottlingSumLocalInit(ExecutionContext &context,
	                                                                          TableFunctionInitInput &input,
	                                                                          GlobalTableFunctionState *global_state) {
		return make_uniq<ThrottlingSumLocalData>();
	}

	static duckdb::unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                             duckdb::vector<LogicalType> &return_types,
	                                             duckdb::vector<Identifier> &names) {
		return_types.emplace_back(LogicalType::INTEGER);
		names.emplace_back("total");
		return make_uniq<TableFunctionData>();
	}

	static OperatorResultType Function(ExecutionContext &context, TableFunctionInput &data_p, DataChunk &input,
	                                   DataChunk &output) {
		auto &local_state = data_p.local_state->Cast<ThrottlingSum::ThrottlingSumLocalData>();

		for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
			int sum = 0;
			for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
				if (input.data[col_idx].GetType() == LogicalType::INTEGER) {
					sum += input.data[col_idx].GetValue(row_idx).GetValue<int>();
				}
			}
			local_state.row_sums.push_back(sum);
		}

		if (PhysicalOperator::SelectOperatorCachingMode(context) == OperatorCachingMode::UNORDERED) {
			// Caching is allowed
			if (local_state.current_idx < local_state.row_sums.size()) {
				output.data[0].Append(Value(local_state.row_sums[local_state.current_idx++]));
				output.SetChildCardinality(1);
			} else {
				output.SetChildCardinality(0);
			}
		} else {
			// Caching is not allowed, we should emit everything!
			auto to_emit = local_state.row_sums.size() - local_state.current_idx;
			auto &sum_col = output.data[0];
			for (idx_t i = 0; i < to_emit; i++) {
				sum_col.Append(Value(local_state.row_sums[local_state.current_idx + i]));
			}
			local_state.current_idx += to_emit;
			output.SetChildCardinality(to_emit);
		}

		return OperatorResultType::NEED_MORE_INPUT;
	}

	static OperatorFinalizeResultType Finalize(ExecutionContext &context, TableFunctionInput &data_p,
	                                           DataChunk &output) {
		auto &local_state = data_p.local_state->Cast<ThrottlingSum::ThrottlingSumLocalData>();

		if (local_state.current_idx < local_state.row_sums.size()) {
			output.data[0].Append(Value(local_state.row_sums[local_state.current_idx++]));
			output.SetChildCardinality(1);
			return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
		} else {
			return OperatorFinalizeResultType::FINISHED;
		}
	}

	static void Register(Connection &con) {
		// Create our test TableFunction
		con.BeginTransaction();
		auto &client_context = *con.context;
		auto &catalog = Catalog::GetSystemCatalog(client_context);
		TableFunction caching_table_in_out("throttling_sum", {LogicalType::TABLE}, nullptr, ThrottlingSum::Bind,
		                                   ThrottlingSum::ThrottlingSumGlobalInit,
		                                   ThrottlingSum::ThrottlingSumLocalInit);
		caching_table_in_out.in_out_function = ThrottlingSum::Function;
		caching_table_in_out.in_out_function_final = ThrottlingSum::Finalize;
		CreateTableFunctionInfo caching_table_in_out_info(caching_table_in_out);
		catalog.CreateTableFunction(*con.context, caching_table_in_out_info);
		con.Commit();
	}
};

struct LateralStructEcho {
	static duckdb::unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                             duckdb::vector<LogicalType> &return_types,
	                                             duckdb::vector<Identifier> &names) {
		return_types.emplace_back(LogicalType::BIGINT);
		names.emplace_back("outer_i");
		return_types.emplace_back(LogicalType::BIGINT);
		names.emplace_back("limit_value");
		return_types.emplace_back(LogicalType::VARCHAR);
		names.emplace_back("label_value");
		return make_uniq<TableFunctionData>();
	}

	static OperatorResultType Function(ExecutionContext &context, TableFunctionInput &data_p, DataChunk &input,
	                                   DataChunk &output) {
		for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
			auto struct_value = input.data[0].GetValue(row_idx);
			auto &children = StructValue::GetChildren(struct_value);
			output.data[0].Append(children[0]);
			output.data[1].Append(children[1]);
			output.data[2].Append(children[2]);
		}
		output.SetChildCardinality(input.size());
		return OperatorResultType::NEED_MORE_INPUT;
	}

	static void Register(Connection &con) {
		con.BeginTransaction();
		auto &client_context = *con.context;
		auto &catalog = Catalog::GetSystemCatalog(client_context);
		auto struct_type = LogicalType::STRUCT(
		    {{"outer_i", LogicalType::BIGINT}, {"limit", LogicalType::BIGINT}, {"label", LogicalType::VARCHAR}});
		TableFunction lateral_struct_echo("lateral_struct_echo", {struct_type}, nullptr, LateralStructEcho::Bind);
		lateral_struct_echo.in_out_function = LateralStructEcho::Function;
		CreateTableFunctionInfo lateral_struct_echo_info(lateral_struct_echo);
		catalog.CreateTableFunction(*con.context, lateral_struct_echo_info);
		con.Commit();
	}
};

struct FilterPushdownEcho {
	struct GlobalState : public GlobalTableFunctionState {
		GlobalState(optional_ptr<TableFilterSet> filters_p, vector<column_t> column_ids_p,
		            vector<idx_t> projection_ids_p)
		    : filters(filters_p && filters_p->HasFilters() ? filters_p : nullptr), column_ids(std::move(column_ids_p)),
		      projection_ids(std::move(projection_ids_p)), received_filters(filters != nullptr) {
		}

		optional_ptr<TableFilterSet> filters;
		vector<column_t> column_ids;
		vector<idx_t> projection_ids;
		bool received_filters;
	};

	struct LocalState : public LocalTableFunctionState {
		explicit LocalState(bool received_filters_p) : received_filters(received_filters_p) {
		}

		bool received_filters;
	};

	static unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
		return_types.emplace_back(LogicalType::INTEGER);
		names.emplace_back("value");
		return_types.emplace_back(LogicalType::INTEGER);
		names.emplace_back("filter_state");
		return make_uniq<TableFunctionData>();
	}

	static unique_ptr<GlobalTableFunctionState> GlobalInit(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<GlobalState>(input.filters, input.column_ids, input.projection_ids);
	}

	static unique_ptr<LocalTableFunctionState> LocalInit(ExecutionContext &context, TableFunctionInitInput &input,
	                                                     GlobalTableFunctionState *global_state) {
		return make_uniq<LocalState>(input.filters && input.filters->HasFilters());
	}

	static OperatorResultType Function(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
	                                   DataChunk &output) {
		auto &global_state = data.global_state->Cast<GlobalState>();
		auto &local_state = data.local_state->Cast<LocalState>();
		vector<LogicalType> output_types(global_state.column_ids.size(), LogicalType::INTEGER);
		DataChunk candidates;
		candidates.Initialize(context.client, output_types);
		for (idx_t output_idx = 0; output_idx < global_state.column_ids.size(); output_idx++) {
			switch (global_state.column_ids[output_idx]) {
			case 0:
				candidates.data[output_idx].Reference(input.data[0]);
				break;
			case 1: {
				// Bit 0 records global delivery; bit 1 records local delivery.
				auto filter_state = static_cast<int32_t>(global_state.received_filters) +
				                    2 * static_cast<int32_t>(local_state.received_filters);
				candidates.data[output_idx].Reference(Value::INTEGER(filter_state), count_t(input.size()));
				break;
			}
			default:
				throw InternalException("Unexpected filter pushdown test column id");
			}
		}
		candidates.SetChildCardinality(input.size());

		if (global_state.filters) {
			D_ASSERT(!global_state.filters->HasMultiColumnFilters());
			for (const auto &entry : global_state.filters->ColumnFilters()) {
				auto filter_idx = entry.GetIndex().GetIndex();
				auto column = make_uniq<BoundReferenceExpression>(candidates.data[filter_idx].GetType(), filter_idx);
				auto expression = entry.Filter().ToExpression(*column);
				ExpressionExecutor executor(context.client, *expression);
				SelectionVector selection(candidates.size());
				auto count = executor.SelectExpression(candidates, selection);
				candidates.Slice(selection, count);
			}
		}

		auto output_count =
		    global_state.projection_ids.empty() ? candidates.ColumnCount() : global_state.projection_ids.size();
		for (idx_t output_idx = 0; output_idx < output_count; output_idx++) {
			auto source_idx =
			    global_state.projection_ids.empty() ? output_idx : global_state.projection_ids[output_idx];
			output.data[output_idx].Reference(candidates.data[source_idx]);
		}
		output.SetChildCardinality(candidates.size());
		return OperatorResultType::NEED_MORE_INPUT;
	}

	static bool SupportsPushdownType(const FunctionData &bind_data, idx_t column_idx) {
		return column_idx == 0;
	}

	static void Register(Connection &con, const string &name, vector<LogicalType> arguments, bool filter_prune = true,
	                     bool type_filter = false) {
		con.BeginTransaction();
		auto &catalog = Catalog::GetSystemCatalog(*con.context);
		TableFunction function(Identifier(name), std::move(arguments), nullptr, Bind, GlobalInit, LocalInit);
		function.in_out_function = Function;
		function.projection_pushdown = true;
		function.filter_pushdown = true;
		function.filter_prune = filter_prune;
		if (type_filter) {
			function.supports_pushdown_type = SupportsPushdownType;
		}
		CreateTableFunctionInfo info(function);
		catalog.CreateTableFunction(*con.context, info);
		con.Commit();
	}
};

TEST_CASE("Caching TableInOutFunction", "[filter][.]") {
	DuckDB db(nullptr);
	Connection con(db);

	ThrottlingSum::Register(con);

	// Check result
	auto result2 =
	    con.Query("SELECT * FROM throttling_sum((select i::INTEGER, (i+1)::INTEGER as j from range(0,3) tbl(i)));");
	REQUIRE(result2->ColumnCount() == 1);
	REQUIRE(CHECK_COLUMN(result2, 0, {1, 3, 5}));

	// TODO: streaming these is currently unsupported

	// Large result into aggregation
	auto result3 = con.Query(
	    "SELECT sum(total) FROM throttling_sum((select i::INTEGER, (i+1)::INTEGER as j from range(0,130000) tbl(i)));");
	REQUIRE(result3->ColumnCount() == 1);
	REQUIRE(CHECK_COLUMN(result3, 0, {Value::BIGINT(16900000000)}));
}

TEST_CASE("Parallel execution with caching table in out functions", "[filter][.]") {
	DuckDB db(nullptr);
	Connection con(db);

	ThrottlingSum::Register(con);

	auto result = con.Query("CREATE TABLE test_data as select i::INTEGER from range(0,200000) tbl(i);");
	auto result2 = con.Query("SELECT * FROM throttling_sum((select * from test_data));");

	REQUIRE(result2->ColumnCount() == 1);
	REQUIRE(result2->RowCount() == 200000);
	REQUIRE(CHECK_COLUMN(result2, 0, {0, 1, 2, 3, 4, 5}));
}

TEST_CASE("Lateral table in out function preserves constant struct fields", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);

	LateralStructEcho::Register(con);

	auto result = con.Query(R"(
		SELECT echoed.outer_i, echoed.limit_value, echoed.label_value
		FROM range(3) outer_rows(i)
		CROSS JOIN LATERAL lateral_struct_echo({'outer_i': i, 'limit': 1, 'label': 'fixed'}) AS echoed
		ORDER BY echoed.outer_i
	)");
	if (result->HasError()) {
		INFO(result->GetError());
	}
	REQUIRE(!result->HasError());
	REQUIRE(result->ColumnCount() == 3);
	REQUIRE(CHECK_COLUMN(result, 0, {0, 1, 2}));
	REQUIRE(CHECK_COLUMN(result, 1, {1, 1, 1}));
	REQUIRE(CHECK_COLUMN(result, 2, {"fixed", "fixed", "fixed"}));
}

TEST_CASE("Filter pushdown into table in-out functions", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);

	FilterPushdownEcho::Register(con, "filter_pushdown_echo", {LogicalType::TABLE});

	auto filtered = con.Query(R"(
		SELECT value, filter_state
		FROM filter_pushdown_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
		WHERE value = 1
	)");
	REQUIRE_NO_FAIL(*filtered);
	REQUIRE(CHECK_COLUMN(filtered, 0, {1}));
	REQUIRE(CHECK_COLUMN(filtered, 1, {3}));

	auto filter_only_column = con.Query(R"(
		SELECT filter_state
		FROM filter_pushdown_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
		WHERE value > 0 AND value < 2
	)");
	REQUIRE_NO_FAIL(*filter_only_column);
	REQUIRE(CHECK_COLUMN(filter_only_column, 0, {3}));

	FilterPushdownEcho::Register(con, "filter_pushdown_echo_no_prune", {LogicalType::TABLE}, false);
	auto no_filter_pruning = con.Query(R"(
		SELECT filter_state
		FROM filter_pushdown_echo_no_prune((SELECT i::INTEGER AS value FROM range(3) t(i)))
		WHERE value = 1
	)");
	REQUIRE_NO_FAIL(*no_filter_pruning);
	REQUIRE(CHECK_COLUMN(no_filter_pruning, 0, {3}));
}

TEST_CASE("Type-limited filters remain above table in-out functions", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);

	FilterPushdownEcho::Register(con, "type_limited_filter_echo", {LogicalType::TABLE}, false, true);

	auto supported_filter = con.Query(R"(
		SELECT value, filter_state
		FROM type_limited_filter_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
		WHERE value = 1
	)");
	REQUIRE_NO_FAIL(*supported_filter);
	REQUIRE(CHECK_COLUMN(supported_filter, 0, {1}));
	REQUIRE(CHECK_COLUMN(supported_filter, 1, {0}));

	auto unsupported_filter = con.Query(R"(
		SELECT count(*)
		FROM type_limited_filter_echo((SELECT i::INTEGER AS value FROM range(3) t(i)))
		WHERE filter_state = 3
	)");
	REQUIRE_NO_FAIL(*unsupported_filter);
	REQUIRE(CHECK_COLUMN(unsupported_filter, 0, {0}));
}

TEST_CASE("Correlated filters remain above table in-out functions", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);

	FilterPushdownEcho::Register(con, "lateral_filter_pushdown_echo", {LogicalType::INTEGER});

	auto result = con.Query(R"(
		SELECT echoed.value, echoed.filter_state
		FROM range(3) outer_rows(i),
		LATERAL lateral_filter_pushdown_echo(i::INTEGER) echoed
		WHERE echoed.value = outer_rows.i % 2
		ORDER BY echoed.value
	)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {0, 1}));
	REQUIRE(CHECK_COLUMN(result, 1, {0, 0}));

	FilterPushdownEcho::Register(con, "lateral_type_limited_filter_echo", {LogicalType::INTEGER}, true, true);
	auto type_limited_filter = con.Query(R"(
		SELECT outer_rows.i, echoed.value
		FROM range(3) outer_rows(i),
		LATERAL lateral_type_limited_filter_echo(i::INTEGER) echoed
		WHERE echoed.filter_state = 3
		ORDER BY outer_rows.i
	)");
	REQUIRE_NO_FAIL(*type_limited_filter);
	REQUIRE(type_limited_filter->RowCount() == 0);
}

// Emits value = 1..n for every input row n and records whether it received pushed filters.
// Used to verify that WITH ORDINALITY keeps filters above the function and reports unfiltered positions.
struct OrdinalityEcho {
	//! Column count returned by Bind - the binder appends the ordinality column after these
	static constexpr idx_t BOUND_COLUMN_COUNT = 2;

	struct LocalState : public LocalTableFunctionState {
		idx_t offset = 0;
	};

	static unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
		return_types.emplace_back(LogicalType::INTEGER);
		names.emplace_back("value");
		return_types.emplace_back(LogicalType::INTEGER);
		names.emplace_back("filter_state");
		return make_uniq<TableFunctionData>();
	}

	static unique_ptr<GlobalTableFunctionState> GlobalInit(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<FilterPushdownEcho::GlobalState>(input.filters, input.column_ids, input.projection_ids);
	}

	static unique_ptr<LocalTableFunctionState> LocalInit(ExecutionContext &context, TableFunctionInitInput &input,
	                                                     GlobalTableFunctionState *global_state) {
		return make_uniq<LocalState>();
	}

	static OperatorResultType Function(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
	                                   DataChunk &output) {
		auto &global_state = data.global_state->Cast<FilterPushdownEcho::GlobalState>();
		auto &local_state = data.local_state->Cast<LocalState>();
		auto count = NumericCast<idx_t>(input.data[0].GetValue(0).GetValue<int32_t>());
		auto batch_count = MinValue<idx_t>(count - local_state.offset, STANDARD_VECTOR_SIZE);

		vector<LogicalType> candidate_types;
		for (auto column_id : global_state.column_ids) {
			candidate_types.push_back(column_id < BOUND_COLUMN_COUNT ? LogicalType::INTEGER : LogicalType::BIGINT);
		}
		DataChunk candidates;
		candidates.Initialize(context.client, candidate_types);
		for (idx_t output_idx = 0; output_idx < global_state.column_ids.size(); output_idx++) {
			auto &candidate = candidates.data[output_idx];
			switch (global_state.column_ids[output_idx]) {
			case 0: {
				auto writer = FlatVector::Writer<int32_t>(candidate, batch_count);
				for (idx_t i = 0; i < batch_count; i++) {
					writer.WriteValue(NumericCast<int32_t>(local_state.offset + i + 1));
				}
				break;
			}
			case 1:
				candidate.Reference(Value::INTEGER(static_cast<int32_t>(global_state.received_filters)),
				                    count_t(batch_count));
				break;
			default:
				// the ordinality column is filled in by the operator
				candidate.Reference(Value::BIGINT(0), count_t(batch_count));
				break;
			}
		}
		candidates.SetChildCardinality(batch_count);

		auto projected_count =
		    global_state.projection_ids.empty() ? candidates.ColumnCount() : global_state.projection_ids.size();
		for (idx_t output_idx = 0; output_idx < projected_count; output_idx++) {
			auto source_idx =
			    global_state.projection_ids.empty() ? output_idx : global_state.projection_ids[output_idx];
			output.data[output_idx].Reference(candidates.data[source_idx]);
		}
		output.SetChildCardinality(candidates.size());

		local_state.offset += batch_count;
		if (local_state.offset < count) {
			return OperatorResultType::HAVE_MORE_OUTPUT;
		}
		local_state.offset = 0;
		return OperatorResultType::NEED_MORE_INPUT;
	}

	static void PushdownComplexFilter(ClientContext &context, LogicalGet &get,
	                                  optional_ptr<const FunctionData> bind_data,
	                                  vector<unique_ptr<Expression>> &filters) {
		filters.clear();
	}

	static void Register(Connection &con, const string &name, bool complex_filter = false) {
		con.BeginTransaction();
		auto &catalog = Catalog::GetSystemCatalog(*con.context);
		TableFunction function(Identifier(name), {LogicalType::INTEGER}, nullptr, Bind, GlobalInit, LocalInit);
		function.in_out_function = Function;
		function.projection_pushdown = true;
		function.filter_pushdown = true;
		function.filter_prune = true;
		if (complex_filter) {
			function.pushdown_complex_filter = PushdownComplexFilter;
		}
		CreateTableFunctionInfo info(function);
		catalog.CreateTableFunction(*con.context, info);
		con.Commit();
	}
};

TEST_CASE("CTE filters inside an unvisited table-function input", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);
	OrdinalityEcho::Register(con, "complex_cte_input", true);
	auto setup = con.Query("CREATE TABLE src AS SELECT i::INTEGER i FROM range(100) t(i);"
	                       "SET explain_output='optimized_only'");
	REQUIRE_NO_FAIL(*setup);
	const string sql = "SELECT count(*) FROM complex_cte_input("
	                   "(WITH a AS MATERIALIZED (SELECT * FROM src) SELECT i FROM a WHERE i=42))";
	auto result = con.Query(sql);
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {42}));
	auto plan = con.Query("EXPLAIN " + sql);
	REQUIRE_NO_FAIL(*plan);
	REQUIRE(plan->Collection().GetValue(1, 0).ToString().find("Filters: i = 42") != string::npos);
}

TEST_CASE("WITH ORDINALITY reports unfiltered positions for table in-out functions", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);

	OrdinalityEcho::Register(con, "ordinality_echo");
	OrdinalityEcho::Register(con, "complex_ordinality_echo", true);

	// without a filter the function emits 1..5 and is numbered 1..5
	auto unfiltered = con.Query(R"(
		SELECT echoed.value, echoed.ordinality, echoed.filter_state
		FROM range(1) outer_rows(i),
		LATERAL ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
		ORDER BY echoed.value
	)");
	REQUIRE_NO_FAIL(*unfiltered);
	REQUIRE(CHECK_COLUMN(unfiltered, 0, {1, 2, 3, 4, 5}));
	REQUIRE(CHECK_COLUMN(unfiltered, 1, {1, 2, 3, 4, 5}));
	REQUIRE(CHECK_COLUMN(unfiltered, 2, {0, 0, 0, 0, 0}));

	// the filter must not be pushed into the function: the surviving row keeps its original ordinality
	auto filtered = con.Query(R"(
		SELECT echoed.value, echoed.ordinality, echoed.filter_state
		FROM range(1) outer_rows(i),
		LATERAL ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
		WHERE echoed.value = 4
	)");
	REQUIRE_NO_FAIL(*filtered);
	REQUIRE(CHECK_COLUMN(filtered, 0, {4}));
	REQUIRE(CHECK_COLUMN(filtered, 1, {4}));
	REQUIRE(CHECK_COLUMN(filtered, 2, {0}));

	// the ordinality restarts at 1 for every input row
	auto per_row = con.Query(R"(
		SELECT outer_rows.i, echoed.value, echoed.ordinality
		FROM range(1, 4) outer_rows(i),
		LATERAL ordinality_echo(i::INTEGER) WITH ORDINALITY echoed
		WHERE echoed.value >= 2
		ORDER BY outer_rows.i, echoed.value
	)");
	REQUIRE_NO_FAIL(*per_row);
	REQUIRE(CHECK_COLUMN(per_row, 0, {2, 3, 3}));
	REQUIRE(CHECK_COLUMN(per_row, 1, {2, 2, 3}));
	REQUIRE(CHECK_COLUMN(per_row, 2, {2, 2, 3}));

	// a filter on the ordinality column itself is also evaluated above the function
	auto ordinality_filter = con.Query(R"(
		SELECT echoed.value, echoed.ordinality
		FROM range(1) outer_rows(i),
		LATERAL ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
		WHERE echoed.ordinality > 3
		ORDER BY echoed.ordinality
	)");
	REQUIRE_NO_FAIL(*ordinality_filter);
	REQUIRE(CHECK_COLUMN(ordinality_filter, 0, {4, 5}));
	REQUIRE(CHECK_COLUMN(ordinality_filter, 1, {4, 5}));

	// a complex-filter callback must not consume the predicate before ordinality is assigned
	auto complex_filter = con.Query(R"(
		SELECT echoed.value, echoed.ordinality
		FROM range(1) outer_rows(i),
		LATERAL complex_ordinality_echo((5 + outer_rows.i)::INTEGER) WITH ORDINALITY echoed
		WHERE echoed.value = 4
	)");
	REQUIRE_NO_FAIL(*complex_filter);
	REQUIRE(CHECK_COLUMN(complex_filter, 0, {4}));
	REQUIRE(CHECK_COLUMN(complex_filter, 1, {4}));
}

// Passes its input through and reports progress as the fraction of an expected number of rows it has seen
struct ProgressEcho {
	struct Info : public TableFunctionInfo {
		explicit Info(int64_t expected_rows_p) : expected_rows(expected_rows_p) {
		}
		//! A negative value reports unknown progress
		int64_t expected_rows;
	};

	struct BindData : public TableFunctionData {
		explicit BindData(int64_t expected_rows_p) : expected_rows(expected_rows_p) {
		}
		int64_t expected_rows;
	};

	struct GlobalState : public GlobalTableFunctionState {
		atomic<idx_t> processed_rows {0};
	};

	static unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
		for (idx_t i = 0; i < input.input_table_types.size(); i++) {
			return_types.push_back(input.input_table_types[i]);
			names.emplace_back(input.input_table_names[i]);
		}
		return make_uniq<BindData>(input.info->Cast<Info>().expected_rows);
	}

	static unique_ptr<GlobalTableFunctionState> GlobalInit(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<GlobalState>();
	}

	static OperatorResultType Function(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
	                                   DataChunk &output) {
		auto &global_state = data.global_state->Cast<GlobalState>();
		for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
			output.data[col_idx].Reference(input.data[col_idx]);
		}
		output.SetChildCardinality(input.size());
		global_state.processed_rows += input.size();
		return OperatorResultType::NEED_MORE_INPUT;
	}

	static double Progress(ClientContext &context, const FunctionData *bind_data_p,
	                       const GlobalTableFunctionState *global_state_p) {
		auto &bind_data = bind_data_p->Cast<BindData>();
		if (bind_data.expected_rows < 0) {
			return -1;
		}
		auto &global_state = global_state_p->Cast<GlobalState>();
		auto processed = static_cast<double>(global_state.processed_rows.load());
		return MinValue<double>(100.0, processed * 100.0 / static_cast<double>(bind_data.expected_rows));
	}

	static void Register(Connection &con, const string &name, int64_t expected_rows, bool report_progress = true) {
		con.BeginTransaction();
		auto &catalog = Catalog::GetSystemCatalog(*con.context);
		TableFunction function(Identifier(name), {LogicalType::TABLE}, nullptr, Bind, GlobalInit);
		function.in_out_function = Function;
		if (report_progress) {
			function.table_in_out_progress = Progress;
		}
		function.function_info = make_shared_ptr<Info>(expected_rows);
		CreateTableFunctionInfo info(function);
		catalog.CreateTableFunction(*con.context, info);
		con.Commit();
	}
};

TEST_CASE("Table in-out functions can report progress", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);

	ProgressEcho::Register(con, "progress_echo", 200000);
	ProgressEcho::Register(con, "progress_echo_lagging", 400000);
	ProgressEcho::Register(con, "progress_echo_unknown", -1);
	ProgressEcho::Register(con, "progress_echo_none", -1, false);

	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_progress='error'"));
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_progress_ignore=''"));

	// progress that tracks the rows seen by the function is well-formed, monotonic and complete
	auto result = con.Query("SELECT count(*), sum(i) FROM progress_echo((SELECT i FROM range(200000) t(i)))");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {200000}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::HUGEINT(19999900000)}));

	// functions without a progress callback do not affect the pipeline progress
	result = con.Query("SELECT count(*) FROM progress_echo_none((SELECT i FROM range(200000) t(i)))");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {200000}));

	// the pipeline progress is limited by the progress of the function
	result = con.Query("SELECT count(*) FROM progress_echo_lagging((SELECT i FROM range(200000) t(i)))");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "INCOMPLETE"));

	// unknown function progress makes the pipeline progress invalid
	result = con.Query("SELECT count(*) FROM progress_echo_unknown((SELECT i FROM range(200000) t(i)))");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "UNSUPPORTED_SINK"));
}

// Echoes a BIGINT and a VARCHAR input row. It keeps a reference to the input vectors of every third row, and an owning
// copy of the BIGINT input's validity mask of every row (which shares the bitmap, but not the vector buffer). It
// reports whether the kept vectors and the kept mask still hold the earlier row's values once the operator has set up
// the next row, and whether those checks ran. With MUTATE, it also turns its BIGINT input vector into a flat vector, as
// a function may do with its input.
template <bool MUTATE>
struct InputRetainingEcho {
	struct LocalState : public LocalTableFunctionState {
		idx_t row = 0;
		unique_ptr<Vector> kept_value;
		unique_ptr<Vector> kept_label;
		Value expected_value;
		Value expected_label;
		bool has_kept_mask = false;
		bool kept_mask_valid = false;
		ValidityMask kept_mask;
	};

	static unique_ptr<FunctionData> Bind(ClientContext &context, TableFunctionBindInput &input,
	                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
		return_types.emplace_back(LogicalType::BIGINT);
		names.emplace_back("value");
		return_types.emplace_back(LogicalType::VARCHAR);
		names.emplace_back("label");
		return_types.emplace_back(LogicalType::BOOLEAN);
		names.emplace_back("kept_ok");
		return_types.emplace_back(LogicalType::BOOLEAN);
		names.emplace_back("kept_checked");
		return_types.emplace_back(LogicalType::BOOLEAN);
		names.emplace_back("mask_ok");
		return make_uniq<TableFunctionData>();
	}

	static unique_ptr<LocalTableFunctionState> LocalInit(ExecutionContext &context, TableFunctionInitInput &input,
	                                                     GlobalTableFunctionState *global_state) {
		return make_uniq<LocalState>();
	}

	static OperatorResultType Function(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
	                                   DataChunk &output) {
		auto &state = data.local_state->Cast<LocalState>();
		bool kept_ok = true;
		bool kept_checked = false;
		if (state.kept_value) {
			kept_ok = Value::NotDistinctFrom(state.kept_value->GetValue(0), state.expected_value) &&
			          Value::NotDistinctFrom(state.kept_label->GetValue(0), state.expected_label);
			kept_checked = true;
		}
		bool mask_ok = !state.has_kept_mask || state.kept_mask.RowIsValid(0) == state.kept_mask_valid;
		auto value = input.data[0].GetValue(0);
		auto label = input.data[1].GetValue(0);
		output.data[0].Append(value);
		output.data[1].Append(label);
		output.data[2].Append(Value::BOOLEAN(kept_ok));
		output.data[3].Append(Value::BOOLEAN(kept_checked));
		output.data[4].Append(Value::BOOLEAN(mask_ok));
		output.SetChildCardinality(1);

		state.kept_value.reset();
		state.kept_label.reset();
		if (state.row++ % 3 == 1) {
			state.kept_value = make_uniq<Vector>(LogicalType::BIGINT);
			state.kept_value->Reference(input.data[0]);
			state.kept_label = make_uniq<Vector>(LogicalType::VARCHAR);
			state.kept_label->Reference(input.data[1]);
			state.expected_value = value;
			state.expected_label = label;
		}
		state.kept_mask = ConstantVector::Validity(input.data[0]);
		state.kept_mask_valid = !value.IsNull();
		state.has_kept_mask = true;
		if (MUTATE) {
			input.data[0].SetVectorType(VectorType::FLAT_VECTOR);
		}
		return OperatorResultType::NEED_MORE_INPUT;
	}

	static void Register(Connection &con, const string &name) {
		con.BeginTransaction();
		auto &catalog = Catalog::GetSystemCatalog(*con.context);
		TableFunction function(Identifier(name), {LogicalType::BIGINT, LogicalType::VARCHAR}, nullptr, Bind, nullptr,
		                       LocalInit);
		function.in_out_function = Function;
		CreateTableFunctionInfo info(function);
		catalog.CreateTableFunction(*con.context, info);
		con.Commit();
	}
};

TEST_CASE("Lateral table in-out functions may keep references to their input", "[tablefunction]") {
	DuckDB db(nullptr);
	Connection con(db);
	InputRetainingEcho<false>::Register(con, "input_keeping_echo");
	InputRetainingEcho<true>::Register(con, "input_flattening_echo");

	for (auto &function : {"input_keeping_echo", "input_flattening_echo"}) {
		for (auto &threads : {"1", "4"}) {
			REQUIRE_NO_FAIL(con.Query(string("SET threads=") + threads));
			auto result = con.Query(StringUtil::Format(R"(
				SELECT count(*), sum(echoed.value), sum(length(echoed.label)), bool_and(echoed.kept_ok),
				       count(*) FILTER (WHERE echoed.value IS DISTINCT FROM v OR echoed.label IS DISTINCT FROM l),
				       count(*) FILTER (WHERE echoed.kept_checked) > 1000, bool_and(echoed.mask_ok)
				FROM (
					SELECT CASE WHEN i %% 7 = 0 THEN NULL ELSE i END AS v,
					       CASE WHEN i %% 5 = 0 THEN NULL ELSE 'a label longer than twelve ' || i END AS l
					FROM range(5000) t(i)
				) outer_rows,
				LATERAL %s(v, l) echoed
			)",
			                                           function));
			REQUIRE_NO_FAIL(*result);
			REQUIRE(CHECK_COLUMN(result, 0, {5000}));
			REQUIRE(CHECK_COLUMN(result, 1, {Value::HUGEINT(10710715)}));
			REQUIRE(CHECK_COLUMN(result, 2, {Value::HUGEINT(123112)}));
			REQUIRE(CHECK_COLUMN(result, 3, {true}));
			REQUIRE(CHECK_COLUMN(result, 4, {0}));
			REQUIRE(CHECK_COLUMN(result, 5, {true}));
			REQUIRE(CHECK_COLUMN(result, 6, {true}));
		}
	}
}
