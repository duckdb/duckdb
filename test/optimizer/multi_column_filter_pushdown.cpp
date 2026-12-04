#include "catch.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/planner/filter/struct_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/scan_state.hpp"

using namespace duckdb;

namespace {

struct MultiColumnPushdownData : TableFunctionData {
	bool accept = true;
	bool unary_only = false;
	mutable vector<ProjectionIndex> scan_inputs;
	idx_t expected_children = 0;
	mutable idx_t calls = 0;
	mutable vector<idx_t> checked_columns;
};

unique_ptr<ExpressionFilter> MakeMappedComparison(bool optional) {
	auto expression = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
	vector<ProjectionIndex> columns {ProjectionIndex(1), ProjectionIndex(0)};
	if (optional) {
		return ExpressionFilter::CreateOptionalFilter(std::move(expression), std::move(columns));
	}
	return make_uniq<ExpressionFilter>(std::move(expression), std::move(columns));
}

TableFilterSet RoundTripMappedFilters(ClientContext &context, const TableFilterSet &filters,
                                      const StorageCompatibility &compatibility) {
	SerializationOptions options;
	options.storage_compatibility = compatibility;
	MemoryStream stream(Allocator::Get(context));
	BinarySerializer::Serialize(filters, stream, options);
	stream.Rewind();
	bound_parameter_map_t parameters;
	BinaryDeserializer deserializer(stream);
	deserializer.Set<ClientContext &>(context);
	deserializer.Set<bound_parameter_map_t &>(parameters);
	deserializer.Begin();
	auto result = TableFilterSet::Deserialize(deserializer);
	deserializer.End();
	return result;
}

struct RawMappedFilters {
	vector<unique_ptr<TableFilter>> legacy;
	vector<unique_ptr<TableFilter>> current;

	void Serialize(Serializer &serializer) const {
		serializer.WritePropertyWithDefault(101, "multi_column_filters", legacy);
		serializer.WritePropertyWithDefault(102, "mapped_filters", current);
	}
};

TableFilterSet ReadMappedFilters(ClientContext &context, MemoryStream &stream) {
	stream.Rewind();
	bound_parameter_map_t parameters;
	BinaryDeserializer deserializer(stream);
	deserializer.Set<ClientContext &>(context);
	deserializer.Set<bound_parameter_map_t &>(parameters);
	deserializer.Begin();
	auto filters = TableFilterSet::Deserialize(deserializer);
	deserializer.End();
	return filters;
}

} // namespace

#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Optional predicates validate their private argument domain",
          "[optimizer][filter_pushdown][scan_filter_review]") {
	const auto adaptive = GENERATE(false, true);
	const auto nested = GENERATE(false, true);
	const auto mapped = GENERATE(false, true);
	const string invalid = GENERATE("type", "index", "result");
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFunction function;
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr, {LogicalType::INTEGER, LogicalType::INTEGER},
	               {"a", "b"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
	auto expression =
	    adaptive ? CreateSelectivityOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER, 0.5f, 6)
	             : CreateOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER);
	if (nested) {
		expression = CreateOptionalFilterExpression(std::move(expression), LogicalType::INTEGER);
	}
	if (mapped) {
		get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    std::move(expression), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	} else {
		get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(expression)));
	}
	REQUIRE_NOTHROW(get.table_filters.Verify(get));
	auto &filter = mapped
	                   ? get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>()
	                   : get.table_filters.GetFilterByColumnIndexMutable(ProjectionIndex(0)).Cast<ExpressionFilter>();
	auto &outer = filter.expr->Cast<BoundFunctionExpression>();
	auto &wrapper = nested ? outer.BindInfoMutable()
	                             .write()
	                             .Cast<OptionalFilterFunctionData>()
	                             .child_filter_expr->Cast<BoundFunctionExpression>()
	                       : outer;
	auto &private_predicate =
	    adaptive ? wrapper.BindInfoMutable().write().Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr
	             : wrapper.BindInfoMutable().write().Cast<OptionalFilterFunctionData>().child_filter_expr;
	// Keep every visible reference well typed and in range; only the private predicate is malformed.
	REQUIRE(wrapper.GetChildren().size() == 1);
	REQUIRE(wrapper.GetChildren()[0]->GetReturnType() == LogicalType::INTEGER);
	string message;
	if (invalid == "result") {
		private_predicate = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
		message = "Table filter must return BOOLEAN";
	} else {
		auto type = invalid == "type" ? LogicalType::DOUBLE : LogicalType::INTEGER;
		private_predicate = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_GREATERTHAN,
		    make_uniq<BoundReferenceExpression>(type, invalid == "index" ? 1ULL : 0ULL),
		    make_uniq<BoundConstantExpression>(invalid == "type" ? Value::DOUBLE(42) : Value::INTEGER(42)));
		message = invalid == "type" ? "Optional filter predicate input type does not match its argument"
		                            : "Table filter reference does not match its scan inputs";
	}
	REQUIRE_THROWS_MATCHES(get.table_filters.Verify(get), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains(message)));
	if (mapped) {
		RawMappedFilters stored;
		stored.current.push_back(filter.Copy());
		MemoryStream stream(Allocator::Get(*con.context));
		BinarySerializer::Serialize(stored, stream);
		REQUIRE_THROWS_MATCHES(ReadMappedFilters(*con.context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains(message)));
	}
	// Missing private predicates retain the supported no-op behavior.
	private_predicate.reset();
	REQUIRE_NOTHROW(get.table_filters.Verify(get));
	con.Rollback();
}
#endif

TEST_CASE("Generic pushdown uses the declared scan inputs for reader admission", "[optimizer][filter_pushdown]") {
	const auto mode = GENERATE(0, 1, 2, 3, 4);
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &,
	                                  array_ptr<const ProjectionIndex> scan_inputs) {
		auto &data = get.bind_data->Cast<MultiColumnPushdownData>();
		data.calls++;
		data.scan_inputs.clear();
		for (auto input : scan_inputs) {
			data.scan_inputs.push_back(input);
		}
		return data.accept && (!data.unary_only || scan_inputs.size() == 1);
	};
	if (mode == 3) {
		function.pushdown_expression = nullptr;
	} else if (mode == 4) {
		function.supports_pushdown_type = [](const FunctionData &bind_data, idx_t column) {
			bind_data.Cast<MultiColumnPushdownData>().checked_columns.push_back(column);
			return column != 1;
		};
	}
	auto data = make_uniq<MultiColumnPushdownData>();
	data->accept = mode != 2;
	data->unary_only = mode == 0;
	auto struct_type = LogicalType::STRUCT({{"x", LogicalType::INTEGER}});
	auto source = make_uniq<LogicalGet>(TableIndex(42), BoundTableFunction(function), std::move(data),
	                                    vector<LogicalType> {LogicalType::INTEGER, struct_type, LogicalType::INTEGER},
	                                    vector<Identifier> {"unused", "s", "a"});
	auto &get = *source;
	get.AddColumnId(2);
	get.AddColumnId(1);
	auto &field = get.GetMutableColumnIds()[1];
	field.AddChildIndex(ColumnIndex(0));
	field.SetPushdownExtractType(struct_type);
	REQUIRE(get.function.pushdown_expression == function.pushdown_expression);
	auto expression = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN,
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(42), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(42), ProjectionIndex(1))));
	auto upper = make_uniq<LogicalFilter>(std::move(expression));
	upper->children.push_back(std::move(source));
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	FilterPushdown pushdown(optimizer);
	auto plan = pushdown.Rewrite(std::move(upper));
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == (mode < 3 ? 1 : 0));
	if (mode < 3) {
		REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().scan_inputs ==
		        vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	}
	if (mode == 4) {
		REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().checked_columns == vector<idx_t> {2, 1});
	}
	if (mode == 1) {
		REQUIRE(plan.get() == &get);
		REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 1);
		auto &filter = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
		REQUIRE_FALSE(ExpressionFilter::IsOptionalFilter(filter));
		REQUIRE(filter.column_indexes == vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	} else {
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(plan->expressions.size() == 1);
		REQUIRE(plan->children[0].get() == &get);
		REQUIRE_FALSE(get.table_filters.HasFilters());
	}
}

TEST_CASE("Generic admission preserves unary layouts and validates their input bindings",
          "[optimizer][filter_pushdown]") {
	const auto invalid = GENERATE("none", "table", "depth", "type", "range", "physical", "result");
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &,
	                                  array_ptr<const ProjectionIndex> inputs) {
		get.bind_data->Cast<MultiColumnPushdownData>().calls++;
		REQUIRE(inputs.size() == 1);
		REQUIRE(inputs[0] == ProjectionIndex(1));
		return true;
	};
	LogicalGet get(TableIndex(42), BoundTableFunction(function), make_uniq<MultiColumnPushdownData>(),
	               {LogicalType::INTEGER, LogicalType::INTEGER}, {"unused", "a"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	auto column = [&]() {
		return make_uniq<BoundColumnRefExpression>(invalid == string("type") ? LogicalType::DOUBLE
		                                                                     : LogicalType::INTEGER,
		                                           ColumnBinding(TableIndex(invalid == string("table") ? 43 : 42),
		                                                         ProjectionIndex(invalid == string("range") ? 2 : 1)),
		                                           invalid == string("depth") ? 1 : 0);
	};
	unique_ptr<Expression> right = column();
	if (invalid == string("physical")) {
		right = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	}
	unique_ptr<Expression> expression =
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN, column(), std::move(right));
	if (invalid == string("result")) {
		expression = column();
	}
	FilterCombiner combiner(*con.context);
	auto result = combiner.TryPushdownGenericExpression(get, *expression);
	if (invalid == string("none")) {
		REQUIRE(result == FilterPushdownResult::PUSHED_DOWN_FULLY);
		REQUIRE(get.table_filters.ColumnFilterCount() == 1);
		REQUIRE_FALSE(get.table_filters.HasMultiColumnFilters());
		REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == 1);
	} else {
		REQUIRE(result == FilterPushdownResult::NO_PUSHDOWN);
		REQUIRE_FALSE(get.table_filters.HasFilters());
		REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == 0);
	}
}

TEST_CASE("Reader admission preserves repeated and unused declared inputs", "[optimizer][filter_pushdown]") {
	const bool duplicate = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &,
	                                  array_ptr<const ProjectionIndex> inputs) {
		auto &data = get.bind_data->Cast<MultiColumnPushdownData>();
		data.calls++;
		REQUIRE(inputs.size() == 2);
		data.scan_inputs.clear();
		for (auto input : inputs) {
			data.scan_inputs.push_back(input);
		}
		return !data.unary_only;
	};
	LogicalGet get(TableIndex(42), BoundTableFunction(function), make_uniq<MultiColumnPushdownData>(),
	               {LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "unused"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	vector<ProjectionIndex> inputs {ProjectionIndex(0), ProjectionIndex(duplicate ? 0 : 1)};
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0))->expr->Copy(),
	    inputs));
	get.bind_data.write().Cast<MultiColumnPushdownData>().unary_only = true;
	REQUIRE_FALSE(get.CanPushdownMultiColumnFilters(*con.context));
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().scan_inputs == inputs);
	get.bind_data.write().Cast<MultiColumnPushdownData>().unary_only = false;
	REQUIRE(get.CanPushdownMultiColumnFilters(*con.context));
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().scan_inputs == inputs);
	REQUIRE(get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().column_indexes == inputs);
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == 2);
	BoundConstantExpression scalar(Value::BOOLEAN(true));
	auto declared = array_ptr<const ProjectionIndex>(inputs.data(), inputs.size());
	REQUIRE_FALSE(get.CanPushdownExpression(*con.context, scalar, declared.SubArray(0, 0)));
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == 2);
	REQUIRE(get.CanPushdownExpression(*con.context, scalar, declared));
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().scan_inputs == inputs);
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == 3);
}

TEST_CASE("Mapped filter serialization retains row obligations and ordered hints", "[optimizer][serialization]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	const auto legacy = StorageCompatibility::FromString("v2.0.1");
	TableFilterSet hints;
	hints.PushMultiColumnFilter(MakeMappedComparison(true));
	auto legacy_copy = RoundTripMappedFilters(*con.context, hints, legacy);
	auto latest_copy = RoundTripMappedFilters(*con.context, hints, StorageCompatibility::Latest());
	REQUIRE(hints.Equals(legacy_copy));
	REQUIRE(hints.Equals(latest_copy));
	for (bool optional_first : {false, true}) {
		TableFilterSet filters;
		filters.PushMultiColumnFilter(MakeMappedComparison(optional_first));
		filters.PushMultiColumnFilter(MakeMappedComparison(!optional_first));
		auto copied = RoundTripMappedFilters(*con.context, filters, StorageCompatibility::Latest());
		REQUIRE(filters.Equals(copied));
		REQUIRE(ExpressionFilter::IsOptionalFilter(*copied.GetMultiColumnFilters()[0]) == optional_first);
		REQUIRE(ExpressionFilter::IsOptionalFilter(*copied.GetMultiColumnFilters()[1]) != optional_first);
		REQUIRE_THROWS_MATCHES(RoundTripMappedFilters(*con.context, filters, legacy), std::exception,
		                       ExceptionMatches(ExceptionType::NOT_IMPLEMENTED, Catch::Contains("v2.1.0 or later")));
	}
	TableFilterSet required;
	required.PushMultiColumnFilter(MakeMappedComparison(false));
	REQUIRE_THROWS_MATCHES(RoundTripMappedFilters(*con.context, required, legacy), std::exception,
	                       ExceptionMatches(ExceptionType::NOT_IMPLEMENTED, Catch::Contains("v2.1.0 or later")));
	con.Rollback();
}

TEST_CASE("Restored scans readmit required mapped predicates with the receiving binding",
          "[optimizer][serialization]") {
	const auto mode = GENERATE(0, 1, 2, 3, 4, 5, 6, 7);
	const bool optional = GENERATE(false, true);
	const bool with_child = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	auto &context = *con.context;
	TableFunction writer("mapped_rebinding", {LogicalType::BOOLEAN, LogicalType::UBIGINT}, nullptr);
	writer.bind = [](ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
	                 vector<Identifier> &names) -> unique_ptr<FunctionData> {
		types = {LogicalType::INTEGER, LogicalType::INTEGER};
		names = {"a", "b"};
		auto data = make_uniq<MultiColumnPushdownData>();
		data->accept = input.inputs[0].GetValue<bool>();
		data->expected_children = input.inputs[1].GetValue<uint64_t>();
		return std::move(data);
	};
	writer.filter_pushdown = true;
	writer.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression,
	                                array_ptr<const ProjectionIndex> scan_inputs) {
		vector<ProjectionIndex> references;
		vector<Identifier> aliases;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    expression, [&](const BoundColumnRefExpression &ref) {
			    REQUIRE(ref.Depth() == 0);
			    REQUIRE(ref.Binding().table_index == get.table_index);
			    REQUIRE(ref.GetReturnType() == LogicalType::INTEGER);
			    references.push_back(ref.Binding().column_index);
			    aliases.push_back(ref.GetAlias());
		    });
		REQUIRE(references == vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
		REQUIRE(aliases == vector<Identifier> {"b", "a"});
		auto &data = get.bind_data->Cast<MultiColumnPushdownData>();
		REQUIRE(get.children.size() == data.expected_children);
		data.calls++;
		return data.accept;
	};
	auto reader = writer;
	if (mode == 2) {
		reader.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &,
		                                array_ptr<const ProjectionIndex> scan_inputs) {
			return scan_inputs.size() == 1;
		};
	} else if (mode == 3) {
		reader.pushdown_expression = nullptr;
	} else if (mode == 4) {
		reader.filter_pushdown = false;
	} else if (mode == 5) {
		reader.supports_pushdown_type = [](const FunctionData &, idx_t) {
			return true;
		};
	} else if (mode == 7) {
		reader.supports_pushdown_type = [](const FunctionData &, idx_t column) {
			return column != 0;
		};
	}
	CreateTableFunctionInfo info(reader);
	Catalog::GetSystemCatalog(context).CreateFunction(context, info);
	LogicalGet get(TableIndex(42), BoundTableFunction(writer), make_uniq<MultiColumnPushdownData>(),
	               {LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "b"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	if (with_child) {
		get.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(41)));
	}
	if (mode == 6) {
		get.ordinality_idx = 2;
		get.returned_types.push_back(LogicalType::BIGINT);
		get.names.emplace_back("ordinality");
	}
	get.parameters = {Value::BOOLEAN(mode != 1), Value::UBIGINT(with_child ? 1 : 0)};
	get.table_filters.PushMultiColumnFilter(MakeMappedComparison(optional));
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	MemoryStream stream(Allocator::Get(context));
	BinarySerializer::Serialize(get, stream, options);
	stream.Rewind();
	bound_parameter_map_t parameters;
	if (optional || mode == 0 || (mode == 5 && !with_child)) {
		auto copy = BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
		auto &restored = copy->Cast<LogicalGet>();
		REQUIRE(restored.table_filters.Equals(get.table_filters));
		REQUIRE(restored.bind_data->Cast<MultiColumnPushdownData>().calls == (optional ? 0 : 1));
	} else {
		REQUIRE_THROWS_MATCHES(
		    BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters), std::exception,
		    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("serialized multi-column row filter")));
	}
	con.Rollback();
}

TEST_CASE("Supplied plans check the provider against used mapped filter inputs", "[optimizer][filter_pushdown]") {
	const auto used_column = GENERATE(1, 2);
	DuckDB db;
	Connection con(db);
	auto &context = *con.context;
	TableFunction function;
	function.filter_pushdown = true;
	function.supports_pushdown_type = [](const FunctionData &bind_data, idx_t column) {
		bind_data.Cast<MultiColumnPushdownData>().checked_columns.push_back(column);
		return column != 2;
	};
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &,
	                                  array_ptr<const ProjectionIndex> scan_inputs) {
		get.bind_data->Cast<MultiColumnPushdownData>().calls++;
		return true;
	};
	auto get =
	    make_uniq<LogicalGet>(TableIndex(42), BoundTableFunction(function), make_uniq<MultiColumnPushdownData>(),
	                          vector<LogicalType>(3, LogicalType::INTEGER), vector<Identifier> {"a", "b", "unused"});
	get->AddColumnId(0);
	get->AddColumnId(1);
	get->AddColumnId(2);
	auto predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, used_column));
	get->table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    std::move(predicate), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)}));
	get->ResolveOperatorTypes();
	LogicalPlanStatement statement(std::move(get));
	auto binder = Binder::CreateBinder(context);
	auto &sql_statement = static_cast<SQLStatement &>(statement);
	if (used_column == 2) {
		REQUIRE_THROWS_MATCHES(binder->Bind(sql_statement), std::exception,
		                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("multi-column row filter")));
	} else {
		auto plan = binder->Bind(sql_statement);
		const auto &data = plan.plan->Cast<LogicalGet>().bind_data->Cast<MultiColumnPushdownData>();
		REQUIRE(data.checked_columns == vector<idx_t> {0, 1});
		REQUIRE(data.calls == 1);
	}
}

TEST_CASE("Required mapped predicates cannot use optional names to enter the legacy hint encoding",
          "[optimizer][serialization]") {
	DuckDB db;
	Connection con(db);
	ScalarFunction function(OptionalFilterScalarFun::NAME, vector<LogicalType> {LogicalType::INTEGER},
	                        LogicalType::BOOLEAN, nullptr);
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL));
	auto expression = make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments), nullptr);
	REQUIRE_FALSE(ExpressionFilter::IsPruningOnlyExpression(*expression));
	REQUIRE_FALSE(ExpressionFilter::IsOptionalExpression(*expression));
	TableFilterSet filters;
	filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    std::move(expression), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	REQUIRE_THROWS_MATCHES(RoundTripMappedFilters(*con.context, filters, StorageCompatibility::FromString("v2.0.1")),
	                       std::exception,
	                       ExceptionMatches(ExceptionType::NOT_IMPLEMENTED, Catch::Contains("v2.1.0 or later")));
}

TEST_CASE("Mapped filter ingress rejects volatile row predicates and conflicting encodings",
          "[optimizer][serialization]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	auto &context = *con.context;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
#ifndef DUCKDB_CRASH_ON_ASSERT
	SECTION("Volatile row predicates are rejected before deduplication, including on read") {
		const bool adaptive = GENERATE(false, true);
		ScalarFunction function("volatile_mapped_predicate", vector<LogicalType> {LogicalType::INTEGER},
		                        LogicalType::BOOLEAN, nullptr);
		function.SetVolatile();
		CreateScalarFunctionInfo info(function);
		Catalog::GetSystemCatalog(context).CreateFunction(context, info);
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL));
		unique_ptr<Expression> expression =
		    make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments), nullptr);
		if (adaptive) {
			expression =
			    CreateSelectivityOptionalFilterExpression(std::move(expression), LogicalType::INTEGER, 0.5f, 6);
		}
		REQUIRE(expression->IsVolatile());
		auto filter = make_uniq<ExpressionFilter>(std::move(expression),
		                                          vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
		TableFilterSet filters;
		REQUIRE_THROWS_MATCHES(filters.PushMultiColumnFilter(filter->Copy()), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("volatile")));
		RawMappedFilters raw;
		raw.current.push_back(std::move(filter));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadMappedFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("volatile")));
	}
#endif
	SECTION("Two nonempty mapped encodings cannot be combined") {
		RawMappedFilters raw;
		raw.legacy.push_back(MakeMappedComparison(true));
		raw.current.push_back(MakeMappedComparison(false));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadMappedFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("Cannot combine")));
	}
	con.Rollback();
}

TEST_CASE("Native supplied and restored mapped filters respect virtual column capabilities",
          "[optimizer][serialization]") {
	const bool row_number = GENERATE(false, true);
	const bool serialized = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE mapped_virtual AS SELECT i FROM range(10000) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX mapped_virtual_idx ON mapped_virtual(i)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT i FROM mapped_virtual");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto plan = std::move(planner.plan->children[0]);
	auto &get = plan->Cast<LogicalGet>();
	auto column = get.AddColumnId(row_number ? COLUMN_IDENTIFIER_ROW_NUMBER : COLUMN_IDENTIFIER_ROW_ID);
	get.table_filters.PushFilter(
	    ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(42)));
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), column}));
	plan->ResolveOperatorTypes();
	if (serialized) {
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::Latest();
		MemoryStream stream(Allocator::Get(*con.context));
		BinarySerializer::Serialize(*plan, stream, options);
		stream.Rewind();
		bound_parameter_map_t parameters;
		if (row_number) {
			REQUIRE_THROWS_MATCHES(
			    BinaryDeserializer::Deserialize<LogicalOperator>(stream, *con.context, parameters), std::exception,
			    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("serialized multi-column row filter")));
			con.Rollback();
			return;
		}
		plan = BinaryDeserializer::Deserialize<LogicalOperator>(stream, *con.context, parameters);
	}
	LogicalPlanStatement statement(std::move(plan));
	auto binder = Binder::CreateBinder(*con.context);
	auto &sql_statement = static_cast<SQLStatement &>(statement);
	if (row_number) {
		REQUIRE_THROWS_MATCHES(binder->Bind(sql_statement), std::exception,
		                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("multi-column row filter")));
	} else {
		auto bound = binder->Bind(sql_statement);
		PhysicalPlanGenerator generator(*con.context);
		REQUIRE(generator.Plan(std::move(bound.plan)));
	}
	con.Rollback();
}

TEST_CASE("Native scans retain unused virtual mapped inputs when an index is available", "[optimizer][serialization]") {
	const bool row_number = GENERATE(false, true);
	const bool serialized = GENERATE(false, true);
	CAPTURE(row_number, serialized);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE mapped_unused_virtual AS SELECT i, i + 1 AS j FROM range(10000) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX mapped_unused_virtual_idx ON mapped_unused_virtual(i)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT i, j FROM mapped_unused_virtual");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto plan = std::move(planner.plan->children[0]);
	auto &get = plan->Cast<LogicalGet>();
	auto unused = get.AddColumnId(row_number ? COLUMN_IDENTIFIER_ROW_NUMBER : COLUMN_IDENTIFIER_ROW_ID);
	get.table_filters.PushFilter(
	    ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(42)));
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1), unused}));
	plan->ResolveOperatorTypes();
	if (serialized) {
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::Latest();
		MemoryStream stream(Allocator::Get(*con.context));
		BinarySerializer::Serialize(*plan, stream, options);
		stream.Rewind();
		bound_parameter_map_t parameters;
		plan = BinaryDeserializer::Deserialize<LogicalOperator>(stream, *con.context, parameters);
	}
	plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(42));
	REQUIRE(result->Collection().GetValue(1, 0) == Value::BIGINT(43));
	con.Rollback();
}

TEST_CASE("Table filter transformation keeps ownership and validates replacements", "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
	filters.PushMultiColumnFilter(MakeMappedComparison(true));
	filters.PushMultiColumnFilter(MakeMappedComparison(false));
	const auto &hint = *filters.GetMultiColumnFilters()[0];
	const auto &required = *filters.GetMultiColumnFilters()[1];
	idx_t visited = 0;
	filters.TransformFilters([&](const ExpressionFilter &, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &) {
		visited++;
		return true;
	});
	REQUIRE(visited == 3);
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	REQUIRE(&required == filters.GetMultiColumnFilters()[1].get());
	filters.TransformFilters([](const ExpressionFilter &, array_ptr<const ProjectionIndex> columns,
	                            unique_ptr<Expression> &) { return columns.size() != 1; });
	REQUIRE(filters.HasFilters());
	REQUIRE(filters.ColumnFilterCount() == 0);
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);

#ifndef DUCKDB_CRASH_ON_ASSERT
	const auto invalid = GENERATE(0, 1, 2);
	auto change = [&](const ExpressionFilter &filter, array_ptr<const ProjectionIndex>,
	                  unique_ptr<Expression> &replacement) {
		if (ExpressionFilter::IsPruningOnlyExpression(*filter.expr)) {
			return true;
		}
		if (invalid == 0) {
			replacement = make_uniq<BoundConstantExpression>(Value::INTEGER(1));
		} else if (invalid == 1) {
			replacement = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL),
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL));
		} else {
			replacement = filter.expr->Copy();
		}
		return invalid != 2;
	};
	REQUIRE_THROWS_MATCHES(filters.TransformFilters(change), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("filter")));
#endif
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	REQUIRE(&required == filters.GetMultiColumnFilters()[1].get());
	filters.TransformFilters(
	    [](const ExpressionFilter &filter, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &) {
		    return ExpressionFilter::IsPruningOnlyExpression(*filter.expr);
	    });
	REQUIRE(filters.HasFilters());
	REQUIRE(filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	filters.ClearFilters();
	REQUIRE_FALSE(filters.HasFilters());
}

TEST_CASE("Converging mapped filter replacements are deduplicated", "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	filters.PushMultiColumnFilter(MakeMappedComparison(false));
	auto different = MakeMappedComparison(false);
	different->expr = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
	filters.PushMultiColumnFilter(std::move(different));
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);
	auto expected = MakeMappedComparison(false);
	filters.TransformFilters(
	    [&](const ExpressionFilter &, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &replacement) {
		    replacement = expected->expr->Copy();
		    return true;
	    });
	REQUIRE(filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(expected->Equals(filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>()));
}

TEST_CASE("Mapped filter deduplication preserves errors in differently ordered predicates",
          "[optimizer][filter_pushdown]") {
	const string mode = GENERATE("insert", "replace", "remap", "deserialize");
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE dedup_inputs(flag BOOLEAN, txt VARCHAR)"));
	con.BeginTransaction();
	auto &context = *con.context;
	Parser parser(context);
	parser.ParseQuery("SELECT flag OR CAST(txt AS INTEGER)>0, CAST(txt AS INTEGER)>0 OR flag FROM dedup_inputs");
	Planner planner(context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto &get = projection.children[0]->Cast<LogicalGet>();
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	auto inputs = array_ptr<const ProjectionIndex>(columns.data(), columns.size());
	auto first = ExpressionFilter::ToScanExpression(std::move(projection.expressions[0]), get, inputs);
	auto second = ExpressionFilter::ToScanExpression(std::move(projection.expressions[1]), get, inputs);
	REQUIRE(first->Equals(*second));
	REQUIRE(first->CanThrow());
	REQUIRE(second->CanThrow());

	TableFilterSet filters;
	if (mode == "deserialize") {
		RawMappedFilters raw;
		raw.current.push_back(make_uniq<ExpressionFilter>(std::move(first), columns));
		raw.current.push_back(make_uniq<ExpressionFilter>(std::move(second), columns));
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::Latest();
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		filters = ReadMappedFilters(context, stream);
	} else {
		filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(first), columns));
		if (mode == "replace") {
			filters.PushMultiColumnFilter(
			    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), columns));
			filters.TransformFilters([&](const ExpressionFilter &filter, array_ptr<const ProjectionIndex>,
			                             unique_ptr<Expression> &replacement) {
				if (filter.expr->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
					replacement = std::move(second);
				}
				return true;
			});
		} else {
			auto second_columns =
			    mode == "remap" ? vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(3)} : columns;
			filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(second), std::move(second_columns)));
			if (mode == "remap") {
				filters.RemapColumns([](ProjectionIndex index) { return ProjectionIndex(index.GetIndex() % 2); });
			}
		}
	}
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);
	DataChunk input;
	input.Initialize(context, {LogicalType::BOOLEAN, LogicalType::VARCHAR});
	input.data[0].Append(Value::BOOLEAN(true));
	input.data[1].Append(Value("bad"));
	input.CheckCardinality(1);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	ExpressionExecutor first_executor(context, *filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr);
	REQUIRE(first_executor.SelectExpression(input, selected) == 1);
	ExpressionExecutor second_executor(context, *filters.GetMultiColumnFilters()[1]->Cast<ExpressionFilter>().expr);
	REQUIRE_THROWS_MATCHES(second_executor.SelectExpression(input, selected), std::exception,
	                       ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("bad")));
	con.Rollback();
}

TEST_CASE("Mapped adaptive filters retain independent occurrences", "[optimizer][filter_pushdown]") {
	auto filter = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(42));
	filter->column_indexes = {ProjectionIndex(0), ProjectionIndex(1)};
	filter->expr = CreateSelectivityOptionalFilterExpression(std::move(filter->expr), LogicalType::INTEGER, 0.5f, 6);
	REQUIRE_FALSE(filter->expr->CanThrow());
	TableFilterSet filters;
	filters.PushMultiColumnFilter(filter->Copy());
	filters.PushMultiColumnFilter(std::move(filter));
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);
}

TEST_CASE("Logical filter rewrites preserve their declared scan input layout", "[optimizer][filter_pushdown]") {
	TableFunction function;
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr,
	               {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "b", "c"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	get.AddColumnId(2);
	auto filter = MakeMappedComparison(false);
	filter->column_indexes = {ProjectionIndex(2), ProjectionIndex(0), ProjectionIndex(1)};
	auto columns = array_ptr<const ProjectionIndex>(filter->column_indexes.data(), filter->column_indexes.size());
	auto logical = filter->ToExpression(get, columns);
	vector<ProjectionIndex> references;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    *logical, [&](const BoundColumnRefExpression &ref) { references.push_back(ref.Binding().column_index); });
	REQUIRE(references == vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(0)});
	auto rewritten = ExpressionFilter::ToScanExpression(std::move(logical), get, columns);
	REQUIRE(rewritten->Equals(*filter->expr));
	REQUIRE(filter->column_indexes ==
	        vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(0), ProjectionIndex(1)});
#ifndef DUCKDB_CRASH_ON_ASSERT
	const auto invalid = GENERATE(0, 1, 2, 3);
	auto reference = make_uniq<BoundColumnRefExpression>(
	    invalid == 0 ? LogicalType::DOUBLE : LogicalType::INTEGER,
	    ColumnBinding(TableIndex(invalid == 1 ? 43 : 42), ProjectionIndex(invalid == 2 ? 3 : 0)), invalid == 3 ? 1 : 0);
	REQUIRE_THROWS_MATCHES(ExpressionFilter::ToScanExpression(std::move(reference), get, columns), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("Table filter reference")));
#endif
}

TEST_CASE("Optional pruning evidence is not a proof about required rows", "[optimizer][statistics]") {
	DuckDB db;
	Connection con(db);
	auto left = BaseStatistics::FromConstant(Value::INTEGER(3));
	auto right = BaseStatistics::FromConstant(Value::INTEGER(1));
	vector<optional_ptr<const BaseStatistics>> stats {left, right, nullptr};
	auto hint = MakeMappedComparison(true);
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*con.context, *hint->expr, stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(ExpressionFilter::CheckRowStatistics(*con.context, *hint->expr, stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	auto mixed = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, hint->expr->Copy(),
	                                                   make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*con.context, *mixed, stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(ExpressionFilter::CheckRowStatistics(*con.context, *mixed, stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	mixed->GetChildrenMutable()[1] = make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
	REQUIRE(ExpressionFilter::CheckRowStatistics(*con.context, *mixed, stats) ==
	        FilterPropagateResult::FILTER_FALSE_OR_NULL);
	vector<string> names {"right_input", "left_input"};
	auto required = MakeMappedComparison(false);
	REQUIRE(required->ToString(array_ptr<const string>(names.data(), names.size())) == "(right_input < left_input)");
}

TEST_CASE("Mapped predicates retain exception guards across sibling statistics", "[optimizer][statistics]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE guarded_inputs(a INTEGER, b VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO guarded_inputs VALUES (0,'bad'), (1,'1')"));
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_stats=true"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT CASE WHEN a>0 THEN CAST(b AS INTEGER)>0 ELSE FALSE END FROM guarded_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &,
	                                      array_ptr<const ProjectionIndex> scan_inputs) {
		return true;
	};
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
	get.table_filters.PushFilter(
	    ProjectionIndex(0),
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::INTEGER(1)));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	auto &filter = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::VARCHAR});
	input.data[0].Append(Value::INTEGER(0));
	input.data[1].Append(Value("bad"));
	input.data[0].Append(Value::INTEGER(1));
	input.data[1].Append(Value("1"));
	input.CheckCardinality(2);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	// An accepting provider may evaluate mapped predicates before the unary predicates.
	ExpressionExecutor executor(*con.context, *filter.expr);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 1);

	// Inspect a real statistics annotation below an unannotated root across both execution-owner transfers.
	filter.expr->SetVerificationStats(nullptr);
	idx_t annotations = 0;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    *filter.expr, [&](const BoundReferenceExpression &ref) { annotations += ref.GetVerificationStats() ? 1 : 0; });
	REQUIRE(annotations > 0);
	const auto &expression_before_transfer = *filter.expr;
	PhysicalPlanGenerator generator(*con.context);
	auto physical = generator.Plan(std::move(root));
	auto &scan = physical->Root().Cast<PhysicalTableScan>();
	REQUIRE(scan.table_filters->GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr.get() ==
	        &expression_before_transfer);
	auto subject = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL);
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    expression_before_transfer, [&](const BoundReferenceExpression &ref) {
		    if (ref.Index() == 1 && ref.GetVerificationStats()) {
			    subject->SetVerificationStats(ref.GetVerificationStats()->ToUnique());
		    }
	    });
	REQUIRE(subject->GetVerificationStats());
	auto static_unary = make_uniq<ExpressionFilter>(
	    ExpressionFilter::CreateNullCheckExpression(std::move(subject), ExpressionType::OPERATOR_IS_NOT_NULL));
	auto ordinary_copy = static_unary->Copy();
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    *ordinary_copy->expr, [](const BoundReferenceExpression &ref) { REQUIRE_FALSE(ref.GetVerificationStats()); });
	scan.table_filters->PushFilter(ProjectionIndex(1), std::move(static_unary));
	DynamicTableFilterSet dynamic;
	dynamic.PushFilter(
	    scan, ProjectionIndex(0),
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO, Value::INTEGER(1)));
	auto merged = dynamic.GetFinalTableFilters(scan, scan.table_filters.get());
	auto &merged_expression = *merged->GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr;
	REQUIRE_FALSE(merged_expression.GetVerificationStats());
	const auto &merged_unary = merged->GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>();
	idx_t unary_annotations = 0;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(*merged_unary.expr,
	                                                              [&](const BoundReferenceExpression &ref) {
		                                                              REQUIRE(ref.GetVerificationStats());
		                                                              unary_annotations++;
	                                                              });
	REQUIRE(unary_annotations == 1);
	TableScanInput prepared({StorageIndex(0), StorageIndex(1)}, merged.get());
	const auto &prepared_filters = prepared.GetPreparedFilters();
	REQUIRE(prepared_filters);
	REQUIRE(prepared_filters->row_expression);
	REQUIRE_FALSE(prepared_filters->row_expression->GetVerificationStats());
	idx_t prepared_annotations = 0;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    *prepared_filters->row_expression,
	    [&](const BoundReferenceExpression &ref) { prepared_annotations += ref.GetVerificationStats() ? 1 : 0; });
	REQUIRE(prepared_annotations == annotations);
	ExpressionExecutor prepared_executor(*con.context, *prepared_filters->row_expression);
	REQUIRE(prepared_executor.SelectExpression(input, selected) == 1);
	ExpressionExecutor merged_executor(*con.context, merged_expression);
	REQUIRE(merged_executor.SelectExpression(input, selected) == 1);
#ifndef DUCKDB_CRASH_ON_ASSERT
	input.data[0].SetValue(1, Value::INTEGER(2));
	REQUIRE_THROWS_MATCHES(merged_executor.SelectExpression(input, selected), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("Statistics mismatch")));
	REQUIRE_THROWS_MATCHES(prepared_executor.SelectExpression(input, selected), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("Statistics mismatch")));
#endif
	con.Rollback();
}

#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Supplied and restored filters validate scan inputs before statistics evaluation",
          "[optimizer][filter_pushdown][serialization]") {
	const string boundary = GENERATE("supplied", "restored", "statistics", "relation_statistics");
	const bool mapped = GENERATE(false, true);
	const bool optional = GENERATE(false, true);
	const bool in_list = GENERATE(false, true);
	const string invalid = GENERATE("none", "type", "range");
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE filter_inputs(a DOUBLE, unused INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO filter_inputs VALUES (45,1), (50,2)"));
	con.BeginTransaction();
	auto &context = *con.context;
	Parser parser(context);
	parser.ParseQuery("SELECT * FROM filter_inputs");
	Planner planner(context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto type = invalid == "type" ? LogicalType::INTEGER : LogicalType::DOUBLE;
	auto value = invalid == "type" ? Value::INTEGER(42) : Value::DOUBLE(42);
	auto column = make_uniq<BoundReferenceExpression>(type, 0ULL);
	auto predicate = in_list ? ExpressionFilter::CreateInExpression(std::move(column), vector<Value> {std::move(value)})
	                         : BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(column),
	                                                             make_uniq<BoundConstantExpression>(std::move(value)));
	if (mapped) {
		vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(invalid == "range" ? 2 : 1)};
		get.table_filters.PushMultiColumnFilter(
		    optional ? ExpressionFilter::CreateOptionalFilter(std::move(predicate), std::move(columns))
		             : make_uniq<ExpressionFilter>(std::move(predicate), std::move(columns)));
	} else {
		if (optional) {
			predicate = CreateOptionalFilterExpression(std::move(predicate), type);
		}
		get.table_filters.PushFilter(ProjectionIndex(invalid == "range" ? 2 : 0),
		                             make_uniq<ExpressionFilter>(std::move(predicate)));
	}
	planner.plan->ResolveOperatorTypes();
	auto consume = [&]() {
		if (boundary == "supplied") {
			LogicalPlanStatement statement(std::move(planner.plan));
			auto binder = Binder::CreateBinder(context);
			binder->Bind(static_cast<SQLStatement &>(statement));
		} else if (boundary == "restored") {
			SerializationOptions options;
			options.storage_compatibility = StorageCompatibility::Latest();
			MemoryStream stream(Allocator::Get(context));
			BinarySerializer::Serialize(*planner.plan, stream, options);
			stream.Rewind();
			bound_parameter_map_t parameters;
			BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
		} else if (boundary == "statistics") {
			Optimizer optimizer(*planner.binder, context);
			StatisticsPropagator stats(optimizer, planner.plan);
			stats.PropagateStatistics(planner.plan);
		} else {
			RelationStatisticsHelper::ExtractGetStats(get, context, idx_t(2));
		}
	};
	if (invalid == "none") {
		REQUIRE_NOTHROW(consume());
	} else {
		const auto error_type =
		    boundary == "restored" && !mapped ? ExceptionType::SERIALIZATION : ExceptionType::INTERNAL;
		REQUIRE_THROWS_MATCHES(consume(), std::exception, ExceptionMatches(error_type, Catch::Contains("filter")));
	}
	con.Rollback();
}

TEST_CASE("Legacy filter rebinding checks the decoded subject type", "[optimizer][serialization]") {
	const bool in_list = GENERATE(false, true);
	const bool nested = GENERATE(false, true);
	const bool optional = GENERATE(false, true);
	const string type = GENERATE("valid", "mismatch", "mixed_variant", "collated");
	LogicalType column_type = LogicalType::INTEGER;
	auto value = Value::INTEGER(42);
	if (type == "mismatch") {
		column_type = LogicalType::DOUBLE;
	} else if (type == "mixed_variant") {
		column_type = LogicalType::VARIANT();
	} else if (type == "collated") {
		column_type = LogicalType::VARCHAR_COLLATION("nocase");
		value = Value("text");
	}
	unique_ptr<TableFilter> filter;
	if (in_list) {
		filter = make_uniq<LegacyInFilter>(vector<Value> {std::move(value)});
	} else {
		filter = make_uniq<LegacyConstantFilter>(ExpressionType::COMPARE_GREATERTHAN, std::move(value));
	}
	if (nested) {
		column_type = LogicalType::STRUCT({{"v", column_type}});
		filter = make_uniq<LegacyStructFilter>(0, "v", std::move(filter));
	}
	if (optional) {
		filter = make_uniq<LegacyOptionalFilter>(std::move(filter));
	}
	if (type == "mismatch" || type == "mixed_variant") {
		REQUIRE_THROWS_MATCHES(
		    ExpressionFilter::FromTableFilter(*filter, column_type), std::exception,
		    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("does not match column type")));
	} else {
		REQUIRE_NOTHROW(ExpressionFilter::FromTableFilter(*filter, column_type));
	}
}

TEST_CASE("VARIANT SQL filters retain their bound comparison semantics after restoration",
          "[optimizer][serialization]") {
	const bool in_list = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE variant_inputs(a VARIANT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO variant_inputs VALUES (42::VARIANT), (43::VARIANT), (NULL)"));
	con.BeginTransaction();
	auto &context = *con.context;
	Parser parser(context);
	parser.ParseQuery(in_list ? "SELECT a::INTEGER FROM variant_inputs WHERE a IN (42::VARIANT, 44::VARIANT)"
	                          : "SELECT a::INTEGER FROM variant_inputs WHERE a = 42::VARIANT");
	Planner planner(context);
	planner.CreatePlan(std::move(parser.statements[0]));
	Optimizer optimizer(*planner.binder, context);
	auto plan = optimizer.Optimize(std::move(planner.plan));
	optional_ptr<LogicalOperator> op = plan.get();
	while (op->type != LogicalOperatorType::LOGICAL_GET) {
		REQUIRE(op->children.size() == 1);
		op = op->children[0].get();
	}
	REQUIRE(op->Cast<LogicalGet>().table_filters.HasFilters());
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	MemoryStream stream(Allocator::Get(context));
	BinarySerializer::Serialize(*plan, stream, options);
	stream.Rewind();
	bound_parameter_map_t parameters;
	auto restored = BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
	restored->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(restored)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->ColumnCount() == 1);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(42));
	con.Rollback();
}

TEST_CASE("Relation statistics validate mapped inputs before reading typed statistics",
          "[optimizer][relation_statistics]") {
	const auto invalid = GENERATE(0, 1, 2);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE mapped_stats(a DOUBLE, unused INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO mapped_stats VALUES (45,1), (50,2)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT * FROM mapped_stats");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto type = invalid == 0 ? LogicalType::INTEGER : LogicalType::DOUBLE;
	auto value = invalid == 0 ? Value::INTEGER(42) : Value::DOUBLE(42);
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                   make_uniq<BoundReferenceExpression>(type, 0ULL),
	                                                   make_uniq<BoundConstantExpression>(std::move(value)));
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    std::move(predicate), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(invalid == 1 ? 2 : 1)}));
	if (invalid == 2) {
		get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr =
		    make_uniq<BoundConstantExpression>(Value::INTEGER(1));
	}
	REQUIRE_THROWS_MATCHES(RelationStatisticsHelper::ExtractGetStats(get, *con.context, idx_t(2)), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("filter")));
	con.Rollback();
}
#endif

TEST_CASE("Unchanged mapped predicates retain duplicate declared input slots", "[optimizer][statistics]") {
	const auto verify = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE duplicate_inputs(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO duplicate_inputs VALUES (0,1), (1,0)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT * FROM duplicate_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &,
	                                      array_ptr<const ProjectionIndex> scan_inputs) {
		FAIL("An unchanged mapped predicate must not need re-admission");
		return true;
	};
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL));
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    std::move(predicate), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(0), ProjectionIndex(1)}));
	auto &before = *get.table_filters.GetMultiColumnFilters()[0];
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, planner.plan);
	stats.PropagateStatistics(planner.plan);
	const auto &after = *get.table_filters.GetMultiColumnFilters()[0];
	if (!verify) {
		REQUIRE(&before == &after);
	}
	vector<idx_t> references;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(*after.Cast<ExpressionFilter>().expr,
	                                                              [&](const BoundReferenceExpression &ref) {
		                                                              references.push_back(ref.Index());
		                                                              if (verify) {
			                                                              REQUIRE(ref.GetVerificationStats());
		                                                              }
	                                                              });
	REQUIRE(references == vector<idx_t> {1, 2});
	con.Rollback();
}

TEST_CASE("Scan-input copies preserve verification by expression occurrence", "[optimizer][statistics]") {
	auto first_b = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL);
	first_b->SetVerificationStats(BaseStatistics::FromConstant(Value::INTEGER(100)).ToUnique());
	auto a = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL);
	a->SetVerificationStats(BaseStatistics::FromConstant(Value::INTEGER(5)).ToUnique());
	auto expression = make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_AND,
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(first_b), std::move(a)),
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(200))));
	ExpressionFilter filter(std::move(expression),
	                        vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(2), ProjectionIndex(0)});
	auto stored = filter.CopyWithVerificationStats();
	auto prepared = filter.CopyForScanInput(3);
	for (idx_t stage = 0; stage < 2; stage++) {
		const auto &copied = stage == 0 ? *stored->expr : *prepared;
		REQUIRE_FALSE(copied.GetVerificationStats());
		vector<idx_t> references;
		ExpressionIterator::VisitExpression<BoundReferenceExpression>(copied, [&](const BoundReferenceExpression &ref) {
			auto occurrence = references.size();
			references.push_back(ref.Index());
			REQUIRE(bool(ref.GetVerificationStats()) == (occurrence < 2));
			if (occurrence < 2) {
				auto expected = occurrence == 0 ? 100 : 5;
				REQUIRE(NumericStats::GetMin<int32_t>(*ref.GetVerificationStats()) == expected);
				REQUIRE(NumericStats::GetMax<int32_t>(*ref.GetVerificationStats()) == expected);
			}
		});
		REQUIRE(references == (stage == 0 ? vector<idx_t> {2, 1, 2} : vector<idx_t> {0, 2, 0}));
	}
	REQUIRE(stored->column_indexes == filter.column_indexes);
	auto ordinary = filter.Copy();
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    *ordinary->expr, [](const BoundReferenceExpression &ref) { REQUIRE_FALSE(ref.GetVerificationStats()); });
}

TEST_CASE("Mapped verification annotations follow reordered conjunction children", "[optimizer][statistics]") {
	const bool accepted = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE reordered_inputs(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO reordered_inputs VALUES (5,95), (15,105)"));
	REQUIRE_NO_FAIL(con.Query("SET debug_verify_stats=true"));
	con.BeginTransaction();
	ScalarFunction identity("reorder_statistics", {LogicalType::BOOLEAN}, LogicalType::BOOLEAN,
	                        [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
	identity.SetStatisticsCallback([](ClientContext &, FunctionStatisticsInput &input) -> unique_ptr<BaseStatistics> {
		auto &children = input.expr.GetChildrenMutable()[0]->Cast<BoundConjunctionExpression>().GetChildrenMutable();
		std::swap(children[0], children[1]);
		return input.child_stats[0].ToUnique();
	});
	CreateScalarFunctionInfo info(identity);
	Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info);
	Parser parser(*con.context);
	parser.ParseQuery("SELECT reorder_statistics(a>10 AND b>100) FROM reordered_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto &get = projection.children[0]->Cast<LogicalGet>();
	get.function.pushdown_expression =
	    accepted ? [](ClientContext &, const LogicalGet &, Expression &, array_ptr<const ProjectionIndex>) { return true; }
	             : [](ClientContext &, const LogicalGet &, Expression &, array_ptr<const ProjectionIndex>) { return false; };
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
	    predicate, [](BoundReferenceExpression &ref, unique_ptr<Expression> &) {
		    auto range = BaseStatistics::FromConstant(Value::INTEGER(ref.Index() == 0 ? 5 : 95));
		    range.Merge(BaseStatistics::FromConstant(Value::INTEGER(ref.Index() == 0 ? 15 : 105)));
		    ref.SetVerificationStats(range.ToUnique());
	    });
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
	auto root = std::move(projection.children[0]);
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(5));
	input.data[1].Append(Value::INTEGER(95));
	input.data[0].Append(Value::INTEGER(15));
	input.data[1].Append(Value::INTEGER(105));
	input.CheckCardinality(2);
	const auto &expression = *get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr;
	vector<idx_t> references;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(expression, [&](const BoundReferenceExpression &ref) {
		references.push_back(ref.Index());
		REQUIRE(ref.GetVerificationStats());
	});
	REQUIRE(references == (accepted ? vector<idx_t> {1, 0} : vector<idx_t> {0, 1}));
	ExpressionExecutor executor(*con.context, expression);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 1);
	con.Rollback();
}

TEST_CASE("Scan predicates retain arithmetic specialized on the original input bounds", "[optimizer][statistics]") {
	const bool mapped = GENERATE(false, true);
	const bool nested = GENERATE(false, true);
	const bool verify = GENERATE(false, true);
	const bool accepted = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE safe_arithmetic(a INTEGER, b INTEGER, c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO safe_arithmetic VALUES (0,1,3), (1,2,0), (NULL,NULL,NULL)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	string left = nested ? "a*4" : "a";
	parser.ParseQuery("SELECT " + left + (mapped ? "+b<c" : "+1<2") + " FROM safe_arithmetic");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.function.pushdown_expression =
	    accepted ? [](ClientContext &, const LogicalGet &, Expression &expression,
	                  array_ptr<const ProjectionIndex>) {
		    REQUIRE_FALSE(expression.CanThrow());
		    return true;
	    }
	             : [](ClientContext &, const LogicalGet &, Expression &expression,
	                  array_ptr<const ProjectionIndex>) {
		           REQUIRE_FALSE(expression.CanThrow());
		           return false;
	             };
	vector<ProjectionIndex> columns {ProjectionIndex(0)};
	if (mapped) {
		columns = {ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)};
	}
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	REQUIRE(predicate->CanThrow());
	if (mapped) {
		get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
	} else {
		get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(predicate)));
	}
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	const auto &filter = mapped ? *get.table_filters.GetMultiColumnFilters()[0]
	                            : get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0));
	const auto &expression = *filter.Cast<ExpressionFilter>().expr;
	REQUIRE(expression.CanThrow() == !accepted);
	DataChunk input;
	input.Initialize(*con.context, mapped ? vector<LogicalType>(3, LogicalType::INTEGER)
	                                      : vector<LogicalType> {LogicalType::INTEGER});
	for (idx_t column = 0; column < input.ColumnCount(); column++) {
		input.data[column].Append(Value::INTEGER(column == 2 ? 3 : column));
		input.data[column].Append(Value::INTEGER(column == 2 ? 0 : column + 1));
		input.data[column].Append(Value(LogicalType::INTEGER));
	}
	input.CheckCardinality(3);
	ExpressionExecutor executor(*con.context, expression);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
	con.Rollback();
}

TEST_CASE("Arithmetic specialization preserves scan admission and sibling errors", "[optimizer][statistics]") {
	const string mode =
	    GENERATE("provider", "duplicate", "overflow", "adaptive_first", "adaptive_last", "safe_siblings");
	const bool verify = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE arithmetic_guards(a INTEGER, b INTEGER, c INTEGER, txt VARCHAR)"));
	REQUIRE_NO_FAIL(con.Query(mode == "overflow"
	                              ? "INSERT INTO arithmetic_guards VALUES (2147483647,1,3,'bad'), (0,0,1,'1')"
	                              : "INSERT INTO arithmetic_guards VALUES (1,1,0,'bad'), (0,0,1,'1')"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT a+b<c, CAST(txt AS INTEGER)>0, a-b<c FROM arithmetic_guards");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.function.pushdown_expression = mode == "provider"
	                                      ? [](ClientContext &, const LogicalGet &, Expression &expr, array_ptr<const ProjectionIndex> scan_inputs) {
		                                      return expr.CanThrow();
	                                      }
	                                      : [](ClientContext &, const LogicalGet &, Expression &, array_ptr<const ProjectionIndex> scan_inputs) { return true; };
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	if (mode == "duplicate") {
		predicate = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
		    std::move(predicate), [](const BoundReferenceExpression &ref) { return ref.WithIndex(ref.Index() + 1); });
		columns.insert(columns.begin(), ProjectionIndex(0));
	}
	unique_ptr<ExpressionFilter> adaptive;
	if (mode == "adaptive_first" || mode == "adaptive_last") {
		vector<ProjectionIndex> text_column {ProjectionIndex(3)};
		auto cast = ExpressionFilter::ToScanExpression(
		    std::move(projection.expressions[1]), get,
		    array_ptr<const ProjectionIndex>(text_column.data(), text_column.size()));
		adaptive = make_uniq<ExpressionFilter>(
		    CreateSelectivityOptionalFilterExpression(std::move(cast), LogicalType::VARCHAR, 0.5, 4),
		    vector<ProjectionIndex> {ProjectionIndex(3), ProjectionIndex(0)});
		REQUIRE(adaptive->expr->CanThrow());
	}
	if (mode == "adaptive_first") {
		get.table_filters.PushMultiColumnFilter(std::move(adaptive));
	}
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
	if (mode == "adaptive_last") {
		get.table_filters.PushMultiColumnFilter(std::move(adaptive));
	} else if (mode == "safe_siblings") {
		get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
		    ExpressionFilter::ToScanExpression(std::move(projection.expressions[2]), get,
		                                       array_ptr<const ProjectionIndex>(columns.data(), columns.size())),
		    columns));
	} else if (mode == "overflow") {
		get.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
		                                                     ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(10)));
	}
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	if (mode == "safe_siblings") {
		REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 2);
		for (const auto &filter : get.table_filters.GetMultiColumnFilters()) {
			REQUIRE_FALSE(filter->Cast<ExpressionFilter>().expr->CanThrow());
		}
	} else {
		auto &expression =
		    *get.table_filters.GetMultiColumnFilters()[mode == "adaptive_first" ? 1 : 0]->Cast<ExpressionFilter>().expr;
		REQUIRE(expression.CanThrow());
		if (mode == "duplicate") {
			vector<idx_t> references;
			ExpressionIterator::VisitExpression<BoundReferenceExpression>(
			    expression, [&](const BoundReferenceExpression &ref) { references.push_back(ref.Index()); });
			REQUIRE(references == vector<idx_t> {1, 2, 3});
		} else if (mode == "overflow") {
			DataChunk input;
			input.Initialize(*con.context, vector<LogicalType>(3, LogicalType::INTEGER));
			input.data[0].Append(Value::INTEGER(2147483647));
			input.data[1].Append(Value::INTEGER(1));
			input.data[2].Append(Value::INTEGER(3));
			input.CheckCardinality(1);
			ExpressionExecutor executor(*con.context, expression);
			SelectionVector selected(STANDARD_VECTOR_SIZE);
			REQUIRE_THROWS_MATCHES(executor.SelectExpression(input, selected), std::exception,
			                       ExceptionMatches(ExceptionType::OUT_OF_RANGE, Catch::Contains("Overflow")));
		}
	}
	con.Rollback();
}

TEST_CASE("Safe scan specialization retains children outside its proof", "[optimizer][statistics]") {
	const bool verify = GENERATE(false, true);
	const bool compound = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE callback_inputs(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO callback_inputs VALUES (1,2), (3,2)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	ScalarFunction child("scan_child", {LogicalType::INTEGER}, LogicalType::INTEGER,
	                     [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
	child.SetStatisticsCallback(
	    [](ClientContext &, FunctionStatisticsInput &input) { return input.child_stats[0].ToUnique(); });
	ScalarFunction parent("scan_parent", {LogicalType::INTEGER}, LogicalType::INTEGER,
	                      [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
	parent.SetFallible();
	parent.SetStatisticsCallback([](ClientContext &, FunctionStatisticsInput &input) {
		if (input.expr.Function().GetErrorMode() != FunctionErrors::CANNOT_ERROR) {
			input.expr.GetChildrenMutable()[0]->Cast<BoundFunctionExpression>().FunctionMutable().SetFunctionCallback(
			    [](DataChunk &args, ExpressionState &, Vector &result) {
				    result.Reference(Value::INTEGER(1000), count_t(args.size()));
			    });
			input.expr.FunctionMutable().SetErrorMode(FunctionErrors::CANNOT_ERROR);
		}
		return input.child_stats[0].ToUnique();
	});
	CreateScalarFunctionInfo child_info(child), parent_info(parent);
	auto &catalog = Catalog::GetSystemCatalog(*con.context);
	catalog.CreateFunction(*con.context, child_info);
	catalog.CreateFunction(*con.context, parent_info);
	Parser parser(*con.context);
	parser.ParseQuery(compound ? "SELECT scan_parent(scan_child(a))<b OR a=2 FROM callback_inputs"
	                           : "SELECT scan_parent(scan_child(a))<b FROM callback_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &,
	                                      array_ptr<const ProjectionIndex> scan_inputs) {
		return true;
	};
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	get.table_filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	    ExpressionFilter::ToScanExpression(std::move(projection.expressions[0]), get,
	                                       array_ptr<const ProjectionIndex>(columns.data(), columns.size())),
	    columns));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	auto &expression = *get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr;
	if (!compound) {
		REQUIRE_FALSE(expression.CanThrow());
	}
	DataChunk input;
	input.Initialize(*con.context, vector<LogicalType>(2, LogicalType::INTEGER));
	input.data[0].Append(Value::INTEGER(1));
	input.data[0].Append(Value::INTEGER(3));
	input.data[1].Append(Value::INTEGER(2));
	input.data[1].Append(Value::INTEGER(2));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, expression);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
	con.Rollback();
}
