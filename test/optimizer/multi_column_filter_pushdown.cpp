#include "catch.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/function/table_function_input.hpp"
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
#include "duckdb/execution/scan_filter_executor.hpp"
#include "duckdb/function/table_function_input.hpp"

using namespace duckdb;

namespace {

struct MultiColumnPushdownData : TableFunctionData {
	bool accept = true;
	bool unary_only = false;
	idx_t mutation = 0;
	mutable vector<ProjectionIndex> scan_inputs;
	idx_t expected_children = 0;
	mutable idx_t calls = 0;
	mutable vector<idx_t> checked_columns;
};

struct AdaptiveReadmissionInfo : TableFunctionInfo {
	bool accept = true;
	vector<ProjectionIndex> rewritten_columns;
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

TableFilterSet RoundTripTableFilters(ClientContext &context, const TableFilterSet &filters,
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

struct RawTableFilters {
	map<ProjectionIndex, unique_ptr<TableFilter>> legacy_columns;
	vector<unique_ptr<TableFilter>> legacy;
	vector<unique_ptr<TableFilter>> current;

	void Serialize(Serializer &serializer) const {
		serializer.WritePropertyWithDefault(100, "filters", legacy_columns);
		serializer.WritePropertyWithDefault(101, "multi_column_filters", legacy);
		serializer.WritePropertyWithDefault(102, "all_filters", current);
	}
};

TableFilterSet ReadTableFilters(ClientContext &context, MemoryStream &stream) {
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
TEST_CASE("Mapped optional serialization validates private argument domains",
          "[optimizer][filter_pushdown][scan_filter_review]") {
	const auto adaptive = GENERATE(false, true);
	const auto nested = GENERATE(false, true);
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
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    std::move(expression), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	REQUIRE_NOTHROW(get.table_filters.Verify(get));
	auto &filter = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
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
	if (adaptive) {
		REQUIRE_THROWS_MATCHES(get.table_filters.Verify(get), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains(message)));
	}
	RawTableFilters stored;
	stored.current.push_back(filter.Copy());
	MemoryStream stream(Allocator::Get(*con.context));
	BinarySerializer::Serialize(stored, stream);
	REQUIRE_THROWS_MATCHES(ReadTableFilters(*con.context, stream), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains(message)));
	// Missing private predicates retain the supported no-op behavior.
	if (adaptive) {
		private_predicate.reset();
		REQUIRE_NOTHROW(get.table_filters.Verify(get));
	}
	con.Rollback();
}
#endif

TEST_CASE("Generic pushdown offers logical dependencies and installs accepted input mappings",
          "[optimizer][filter_pushdown]") {
	const auto mode = GENERATE(0, 1, 2, 3, 4);
	const bool shared_source = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		auto &data = get.bind_data->Cast<MultiColumnPushdownData>();
		data.calls++;
		data.scan_inputs.clear();
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    expression,
		    [&](const BoundColumnRefExpression &ref) { data.scan_inputs.push_back(ref.Binding().column_index); });
		return data.accept && (!data.unary_only || get.GetExpressionColumn(expression).IsValid());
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
	auto struct_type = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
	auto source = make_uniq<LogicalGet>(TableIndex(42), BoundTableFunction(function), std::move(data),
	                                    vector<LogicalType> {LogicalType::INTEGER, struct_type, LogicalType::INTEGER},
	                                    vector<Identifier> {"unused", "s", "a"});
	auto &get = *source;
	get.AddColumnId(shared_source ? 1 : 2);
	if (shared_source) {
		auto &other_field = get.GetMutableColumnIds()[0];
		other_field.AddChildIndex(ColumnIndex(1));
		other_field.SetPushdownExtractType(struct_type);
	}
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
		REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().checked_columns ==
		        (shared_source ? vector<idx_t> {1} : vector<idx_t> {2, 1}));
	}
	if (mode == 1) {
		REQUIRE(plan.get() == &get);
		REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 1);
		auto &filter = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
		REQUIRE_FALSE(ExpressionFilter::IsOptionalFilter(filter));
		REQUIRE(filter.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	} else {
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(plan->expressions.size() == 1);
		REQUIRE(plan->children[0].get() == &get);
		REQUIRE_FALSE(get.table_filters.HasFilters());
	}
}

TEST_CASE("Mutable reader admission installs the final binding and preserves rejected residuals",
          "[optimizer][filter_pushdown]") {
	const auto mode = GENERATE(0, 1, 2, 3, 4, 5, 6);
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		auto &data = get.bind_data->Cast<MultiColumnPushdownData>();
		data.calls++;
		auto &comparison = expression.Cast<BoundFunctionExpression>();
		std::swap(comparison.GetChildrenMutable()[0], comparison.GetChildrenMutable()[1]);
		BoundComparisonExpression::FlipType(comparison);
		expression.SetAlias("accepted");
		expression.SetQueryLocation(QueryLocation(17, 3));
		if (data.mutation == 2) {
			comparison.GetChildrenMutable()[0] = make_uniq<BoundColumnRefExpression>(
			    LogicalType::INTEGER, ColumnBinding(TableIndex(43), ProjectionIndex(1)));
		} else if (data.mutation == 3) {
			comparison.GetChildrenMutable()[0] = make_uniq<BoundColumnRefExpression>(
			    LogicalType::DOUBLE, ColumnBinding(get.table_index, ProjectionIndex(1)));
		} else if (data.mutation == 4) {
			expression.SetReturnType(LogicalType::INTEGER);
		} else if (data.mutation == 5) {
			comparison.GetChildrenMutable()[0] = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL);
		} else if (data.mutation == 6) {
			comparison.FunctionMutable().SetStability(FunctionStability::VOLATILE);
		}
		return data.mutation != 1;
	};
	auto data = make_uniq<MultiColumnPushdownData>();
	data->mutation = mode;
	LogicalGet get(TableIndex(42), BoundTableFunction(function), std::move(data),
	               {LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "b"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	auto predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN,
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(1))));
	predicate->SetAlias("residual");
	auto original = predicate->Copy();
	FilterCombiner combiner(*con.context);
	auto result = combiner.TryPushdownGenericExpression(get, *predicate);
	REQUIRE(predicate->Equals(*original));
	REQUIRE(predicate->GetAlias() == "residual");
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == 1);
	if (mode != 0) {
		REQUIRE(result == FilterPushdownResult::NO_PUSHDOWN);
		REQUIRE_FALSE(get.table_filters.HasFilters());
		return;
	}
	REQUIRE(result == FilterPushdownResult::PUSHED_DOWN_FULLY);
	const auto &installed = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	REQUIRE(installed.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
	REQUIRE(installed.expr->GetAlias() == "accepted");
	REQUIRE(installed.expr->GetQueryLocation() == QueryLocation(17, 3));
	auto executable = installed.CopyForScanInput(2);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(0));
	input.data[1].Append(Value::INTEGER(1));
	input.data[0].Append(Value::INTEGER(2));
	input.data[1].Append(Value::INTEGER(1));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, *executable);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
}

TEST_CASE("Stored required mapped filters install the accepted unary binding", "[optimizer][filter_pushdown]") {
	const bool duplicate = GENERATE(false, true);
	const bool serialized = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFunction function("unary_rebinding", vector<LogicalType> {}, nullptr);
	function.bind = [](ClientContext &, TableFunctionBindInput &, vector<LogicalType> &types,
	                   vector<Identifier> &names) -> unique_ptr<FunctionData> {
		types = {LogicalType::INTEGER, LogicalType::INTEGER};
		names = {"unused", "b"};
		return make_uniq<MultiColumnPushdownData>();
	};
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		get.bind_data->Cast<MultiColumnPushdownData>().calls++;
		return get.GetExpressionColumn(expression).IsValid();
	};
	CreateTableFunctionInfo info(function);
	Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info);
	LogicalGet get(TableIndex(42), BoundTableFunction(function), make_uniq<MultiColumnPushdownData>(),
	               {LogicalType::INTEGER, LogicalType::INTEGER}, {"unused", "b"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	vector<ProjectionIndex> inputs {ProjectionIndex(duplicate ? 1 : 0), ProjectionIndex(1)};
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(predicate), inputs));
	unique_ptr<LogicalOperator> restored;
	if (serialized) {
		get.ResolveOperatorTypes();
		restored = get.Copy(*con.context);
	} else {
		REQUIRE(get.RebindTableFilters(*con.context));
	}
	auto &receiving_get = restored ? restored->Cast<LogicalGet>() : get;
	REQUIRE_FALSE(receiving_get.table_filters.HasMultiColumnFilters());
	REQUIRE(receiving_get.table_filters.ColumnFilterCount() == 1);
	const auto &installed =
	    receiving_get.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>();
	REQUIRE(installed.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1)});
	REQUIRE(receiving_get.bind_data->Cast<MultiColumnPushdownData>().calls == 1);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(-1));
	input.data[0].Append(Value::INTEGER(2));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, *installed.expr);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 1);
	con.Rollback();
}

TEST_CASE("Mapped filter serialization retains row obligations and ordered hints", "[optimizer][serialization]") {
	const bool include_defaults = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	const auto legacy = StorageCompatibility::FromString("v2.0.1");
	TableFilterSet hints;
	hints.PushFilter(MakeMappedComparison(true));
	auto legacy_copy = RoundTripTableFilters(*con.context, hints, legacy);
	auto latest_copy = RoundTripTableFilters(*con.context, hints, StorageCompatibility::Latest());
	REQUIRE(hints.Equals(legacy_copy));
	REQUIRE(hints.Equals(latest_copy));
	for (bool optional_unary : {false, true}) {
		for (bool include_mapped : {false, true}) {
			CAPTURE(optional_unary, include_mapped, include_defaults);
			TableFilterSet filters;
			auto unary = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42));
			if (optional_unary) {
				unary->expr = CreateOptionalFilterExpression(std::move(unary->expr), LogicalType::INTEGER);
			}
			unary->expr->SetAlias("unary");
			unary->expr->SetQueryLocation(QueryLocation(7, 11));
			filters.PushFilter(ProjectionIndex(2), std::move(unary));
			if (include_mapped) {
				filters.PushFilter(MakeMappedComparison(true));
				filters.PushFilter(MakeMappedComparison(false));
			}
			struct CurrentFilterList {
				vector<optional_ptr<const TableFilter>> filters;
				void Serialize(Serializer &serializer) const {
					serializer.WritePropertyWithDefault(102, "all_filters", filters);
				}
			};
			CurrentFilterList expected;
			for (auto filter : filters.GetFilters()) {
				expected.filters.emplace_back(*filter);
			}
			SerializationOptions options;
			options.storage_compatibility = StorageCompatibility::Latest();
			options.serialize_default_values = include_defaults;
			MemoryStream actual_stream;
			MemoryStream expected_stream;
			BinarySerializer::Serialize(filters, actual_stream, options);
			BinarySerializer::Serialize(expected, expected_stream, options);
			REQUIRE(actual_stream.GetPosition() == expected_stream.GetPosition());
			for (idx_t i = 0; i < expected_stream.GetPosition(); i++) {
				REQUIRE(actual_stream.GetData()[i] == expected_stream.GetData()[i]);
			}
			auto restored = ReadTableFilters(*con.context, actual_stream);
			REQUIRE(restored.Equals(filters));
			REQUIRE(restored.ColumnFilterCount() == 1);
			const auto &restored_unary = restored.GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>();
			REQUIRE(restored_unary.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(2)});
			REQUIRE(restored_unary.expr->GetAlias() == "unary");
			REQUIRE(restored_unary.expr->GetQueryLocation() == QueryLocation(7, 11));
		}
	}
	for (bool optional_first : {false, true}) {
		TableFilterSet filters;
		filters.PushFilter(MakeMappedComparison(optional_first));
		filters.PushFilter(MakeMappedComparison(!optional_first));
		auto copied = RoundTripTableFilters(*con.context, filters, StorageCompatibility::Latest());
		REQUIRE(filters.Equals(copied));
		REQUIRE(ExpressionFilter::IsOptionalFilter(*copied.GetMultiColumnFilters()[0]) == optional_first);
		REQUIRE(ExpressionFilter::IsOptionalFilter(*copied.GetMultiColumnFilters()[1]) != optional_first);
		REQUIRE_THROWS_MATCHES(RoundTripTableFilters(*con.context, filters, legacy), std::exception,
		                       ExceptionMatches(ExceptionType::NOT_IMPLEMENTED, Catch::Contains("v2.1.0 or later")));
	}
	TableFilterSet required;
	required.PushFilter(MakeMappedComparison(false));
	REQUIRE_THROWS_MATCHES(RoundTripTableFilters(*con.context, required, legacy), std::exception,
	                       ExceptionMatches(ExceptionType::NOT_IMPLEMENTED, Catch::Contains("v2.1.0 or later")));
	con.Rollback();
}

static void CheckRestoredMappedPredicates(Connection &con, idx_t mode, bool optional, bool with_child) {
	CAPTURE(mode, optional, with_child);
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
	writer.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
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
		reader.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
			return get.GetExpressionColumn(expression).IsValid();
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
	} else if (mode == 8) {
		reader.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
			get.bind_data->Cast<MultiColumnPushdownData>().calls++;
			auto &comparison = expression.Cast<BoundFunctionExpression>();
			std::swap(comparison.GetChildrenMutable()[0], comparison.GetChildrenMutable()[1]);
			BoundComparisonExpression::FlipType(comparison);
			return true;
		};
	} else if (mode == 9) {
		reader.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &expression) {
			expression.Cast<BoundFunctionExpression>().GetChildrenMutable()[0] = make_uniq<BoundColumnRefExpression>(
			    LogicalType::INTEGER, ColumnBinding(TableIndex(999), ProjectionIndex(0)));
			return true;
		};
	}
	if (mode == 10) {
		reader.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &expression) {
			expression.Cast<BoundFunctionExpression>().FunctionMutable().SetErrorMode(
			    FunctionErrors::CAN_THROW_RUNTIME_ERROR);
			return true;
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
	get.table_filters.PushFilter(MakeMappedComparison(optional));
	if (mode == 10 && !optional) {
		auto original = get.table_filters.Copy();
		auto &entry = *get.table_filters.GetMultiColumnFilters()[0];
		auto callback = get.function.pushdown_expression;
		get.function.pushdown_expression = reader.pushdown_expression;
		REQUIRE_FALSE(get.RebindTableFilters(context));
		REQUIRE(get.table_filters.Equals(*original));
		REQUIRE(RefersToSameObject(entry, *get.table_filters.GetMultiColumnFilters()[0]));
		get.function.pushdown_expression = callback;
	}
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	MemoryStream stream(Allocator::Get(context));
	BinarySerializer::Serialize(get, stream, options);
	stream.Rewind();
	bound_parameter_map_t parameters;
	if (optional || mode == 0 || mode == 8 || (mode == 5 && !with_child)) {
		auto copy = BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
		auto &restored = copy->Cast<LogicalGet>();
		if (mode != 8 || optional) {
			REQUIRE(restored.table_filters.Equals(get.table_filters));
		} else {
			const auto &installed = restored.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
			REQUIRE(installed.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
			auto executable = installed.CopyForScanInput(2);
			DataChunk input;
			input.Initialize(context, {LogicalType::INTEGER, LogicalType::INTEGER});
			input.data[0].Append(Value::INTEGER(1));
			input.data[1].Append(Value::INTEGER(2));
			input.data[0].Append(Value::INTEGER(3));
			input.data[1].Append(Value::INTEGER(2));
			input.CheckCardinality(2);
			ExpressionExecutor executor(context, *executable);
			SelectionVector selected(STANDARD_VECTOR_SIZE);
			REQUIRE(executor.SelectExpression(input, selected) == 1);
			REQUIRE(selected.get_index(0) == 1);
		}
		REQUIRE(restored.bind_data->Cast<MultiColumnPushdownData>().calls == (optional ? 0 : 1));
	} else {
		REQUIRE_THROWS_MATCHES(
		    BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters), std::exception,
		    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("serialized multi-column row filter")));
	}
	con.Rollback();
}

TEST_CASE("Restored scans readmit required mapped predicates with the receiving binding",
          "[optimizer][serialization]") {
	DuckDB db;
	Connection con(db);
	for (idx_t mode = 0; mode <= 10; mode++) {
		for (bool optional : {false, true}) {
			for (bool with_child : {false, true}) {
				CheckRestoredMappedPredicates(con, mode, optional, with_child);
			}
		}
	}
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
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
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
	get->table_filters.PushFilter(make_uniq<ExpressionFilter>(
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

TEST_CASE("Legacy mapped hint conjunctions retain pruning", "[optimizer][serialization]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	auto first = MakeMappedComparison(true);
	auto second_predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	auto second = ExpressionFilter::CreateOptionalFilter(
	    std::move(second_predicate), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
	auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	conjunction->GetChildrenMutable().push_back(std::move(first->expr));
	conjunction->GetChildrenMutable().push_back(std::move(second->expr));
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(std::move(conjunction),
	                                               vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}));
	auto restored = RoundTripTableFilters(*con.context, filters, StorageCompatibility::FromString("v2.0.1"));
	const auto &filter = restored.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	REQUIRE(filter.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
	REQUIRE(ExpressionFilter::IsRootNonSelectivityOptionalFilter(filter));
	REQUIRE(ExpressionFilter::IsPruningOnlyExpression(*filter.expr));
	ScanFilterPruningState pruning(filter, vector<StorageIndex> {StorageIndex(0), StorageIndex(1)});
	REQUIRE(pruning.column_ids == vector<StorageIndex> {StorageIndex(1), StorageIndex(0)});
	vector<BaseStatistics> storage_stats;
	storage_stats.push_back(BaseStatistics::FromConstant(Value::INTEGER(3)));
	storage_stats.push_back(BaseStatistics::FromConstant(Value::INTEGER(1)));
	vector<optional_ptr<const BaseStatistics>> input_stats;
	for (auto column : pruning.column_ids) {
		input_stats.emplace_back(storage_stats[column.GetPrimaryIndex()]);
	}
	// The first predicate is true; only the second can prune this group.
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(con.context.get(), *pruning.expression, input_stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	storage_stats[0] = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(con.context.get(), *pruning.expression, input_stats) ==
	        FilterPropagateResult::NO_PRUNING_POSSIBLE);
	auto current = RoundTripTableFilters(*con.context, filters, StorageCompatibility::Latest());
	REQUIRE(filters.Equals(current));
	con.Rollback();
}

TEST_CASE("Nonthrowing parameter filters remain pushable after mapped filters", "[optimizer][filter_pushdown]") {
	const bool optional = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE stable_inputs(a INTEGER, b INTEGER, ts TIMESTAMPTZ)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT ts > CAST($1 AS TIMESTAMPTZ) FROM stable_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto &get = projection.children[0]->Cast<LogicalGet>();
	REQUIRE(get.GetColumnIds().size() == 1);
	get.AddColumnId(0);
	get.AddColumnId(1);
	auto predecessor = MakeMappedComparison(optional);
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    std::move(predecessor->expr), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(2)}));
	auto &expression = *projection.expressions[0];
	REQUIRE(expression.HasParameter());
	REQUIRE_FALSE(expression.CanThrow());
	auto bound = get.BindPushdownExpression(*con.context, expression);
	REQUIRE(bound);
	REQUIRE_FALSE(bound->CanReorder());
	FilterCombiner combiner(*con.context);
	REQUIRE(combiner.TryPushdownGenericExpression(get, expression) == FilterPushdownResult::PUSHED_DOWN_FULLY);
	REQUIRE(get.table_filters.ColumnFilterCount() == 1);
	REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 1);
	con.Rollback();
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
	filters.PushFilter(make_uniq<ExpressionFilter>(std::move(expression),
	                                               vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	REQUIRE_THROWS_MATCHES(RoundTripTableFilters(*con.context, filters, StorageCompatibility::FromString("v2.0.1")),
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
	SECTION("Volatile row predicates are rejected on insertion and on read") {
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
		REQUIRE_THROWS_MATCHES(filters.PushFilter(filter->Copy()), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("volatile")));
		RawTableFilters raw;
		raw.current.push_back(std::move(filter));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadTableFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("volatile")));
	}
#endif
	SECTION("Legacy mapped filters require at least two input columns") {
		const bool one_input = GENERATE(false, true);
		vector<ProjectionIndex> columns;
		if (one_input) {
			columns.emplace_back(0);
		}
		RawTableFilters raw;
		raw.legacy.push_back(
		    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), std::move(columns)));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadTableFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("at least two columns")));
	}
	SECTION("Current filters cannot be combined with either legacy encoding") {
		const bool legacy_unary = GENERATE(false, true);
		const bool current_unary = GENERATE(false, true);
		RawTableFilters raw;
		if (legacy_unary) {
			raw.legacy_columns.emplace(
			    ProjectionIndex(0), make_uniq<LegacyConstantFilter>(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
		} else {
			raw.legacy.push_back(MakeMappedComparison(true));
		}
		auto current = current_unary
		                   ? make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
		                                                 vector<ProjectionIndex> {ProjectionIndex(0)})
		                   : MakeMappedComparison(false);
		raw.current.push_back(std::move(current));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadTableFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("Cannot combine")));
	}
	SECTION("Current unary filters must keep their canonical prefix") {
		const string invalid = GENERATE("duplicate", "reversed", "after_mapped");
		RawTableFilters raw;
		if (invalid == "after_mapped") {
			raw.current.push_back(MakeMappedComparison(false));
		} else {
			raw.current.push_back(
			    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			                                vector<ProjectionIndex> {ProjectionIndex(invalid == "reversed" ? 1 : 0)}));
		}
		raw.current.push_back(make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
		                                                  vector<ProjectionIndex> {ProjectionIndex(0)}));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadTableFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("in column order")));
	}
	SECTION("Current entries require an expression with a valid input binding") {
		const string invalid = GENERATE("null", "legacy", "expression", "mapping", "projection");
		RawTableFilters raw;
		string message;
		if (invalid == "null" || invalid == "legacy") {
			if (invalid == "null") {
				raw.current.push_back(nullptr);
			} else {
				raw.current.push_back(
				    make_uniq<LegacyConstantFilter>(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
			}
			message = "Expected an expression filter";
		} else {
			unique_ptr<Expression> expression;
			if (invalid != "expression") {
				expression = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
			}
			vector<ProjectionIndex> columns;
			if (invalid != "mapping") {
				columns.push_back(invalid == "projection" ? ProjectionIndex() : ProjectionIndex(0));
			}
			raw.current.push_back(make_uniq<ExpressionFilter>(std::move(expression), std::move(columns)));
			message = invalid == "projection" ? "invalid projection" : "expression and its input mapping";
		}
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadTableFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains(message)));
	}
#ifndef DUCKDB_CRASH_ON_ASSERT
	SECTION("Current unary expressions validate result and reference domains") {
		const string invalid = GENERATE("result", "reference", "logical");
		unique_ptr<Expression> expression;
		string message;
		if (invalid == "result") {
			expression = make_uniq<BoundConstantExpression>(Value::INTEGER(42));
			message = "must return BOOLEAN";
		} else if (invalid == "reference") {
			expression = make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 1ULL);
			message = "reference does not match its scan inputs";
		} else {
			expression = make_uniq<BoundColumnRefExpression>(LogicalType::BOOLEAN,
			                                                 ColumnBinding(TableIndex(42), ProjectionIndex(0)));
			message = "logical column binding";
		}
		RawTableFilters raw;
		raw.current.push_back(
		    make_uniq<ExpressionFilter>(std::move(expression), vector<ProjectionIndex> {ProjectionIndex(0)}));
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		REQUIRE_THROWS_MATCHES(ReadTableFilters(context, stream), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains(message)));
	}
#endif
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
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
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
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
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

TEST_CASE("Retaining mapped filters preserves untouched ownership", "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	filters.PushFilter(MakeMappedComparison(true));
	filters.PushFilter(MakeMappedComparison(false));
	const auto &hint = *filters.GetMultiColumnFilters()[0];
	const auto &required = *filters.GetMultiColumnFilters()[1];
	idx_t visited = 0;
	filters.RetainFilters([&](const ExpressionFilter &, array_ptr<const ProjectionIndex>) {
		visited++;
		return true;
	});
	REQUIRE(visited == 2);
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	REQUIRE(&required == filters.GetMultiColumnFilters()[1].get());

	filters.RetainFilters([](const ExpressionFilter &filter, array_ptr<const ProjectionIndex>) {
		return ExpressionFilter::IsPruningOnlyExpression(*filter.expr);
	});
	REQUIRE(filters.HasFilters());
	REQUIRE(filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	filters.ClearFilters();
	REQUIRE_FALSE(filters.HasFilters());
}

TEST_CASE("Mapped replacements preserve accepted occurrences and their metadata", "[optimizer][filter_pushdown]") {
	const bool optional = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFilterSet filters;
	filters.PushFilter(MakeMappedComparison(optional));
	filters.PushFilter(MakeMappedComparison(optional));
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);
	reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>> replacements;
	vector<const ExpressionFilter *> accepted;
	vector<const BaseStatistics *> annotations;
	for (idx_t i = 0; i < 2; i++) {
		auto replacement = MakeMappedComparison(optional);
		replacement->expr->SetAlias(i == 0 ? "first" : "second");
		replacement->expr->SetQueryLocation(QueryLocation(i + 1, 3));
		replacement->expr->SetVerificationStats(BaseStatistics::FromConstant(Value::BOOLEAN(true)).ToUnique());
		accepted.push_back(replacement.get());
		annotations.push_back(replacement->expr->GetVerificationStats().get());
		replacements.emplace(filters.GetMultiColumnFilters()[i]->Cast<ExpressionFilter>(), std::move(replacement));
	}
	filters.ReplaceFilters(replacements);
	REQUIRE(replacements.empty());
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);
	REQUIRE(accepted[0]->Equals(*accepted[1]));
	for (bool remap : {false, true}) {
		if (remap) {
			filters.RemapColumns([](ProjectionIndex column) { return column; });
		}
		CAPTURE(remap);
		REQUIRE(filters.GetMultiColumnFilters().size() == 2);
		for (idx_t i = 0; i < 2; i++) {
			const auto &filter = filters.GetMultiColumnFilters()[i]->Cast<ExpressionFilter>();
			REQUIRE(&filter == accepted[i]);
			REQUIRE(filter.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
			REQUIRE(filter.expr->GetAlias() == (i == 0 ? "first" : "second"));
			REQUIRE(filter.expr->GetQueryLocation() == QueryLocation(i + 1, 3));
			REQUIRE(filter.expr->GetVerificationStats().get() == annotations[i]);
		}
	}
	auto restored = RoundTripTableFilters(*con.context, filters, StorageCompatibility::Latest());
	REQUIRE(restored.GetMultiColumnFilters().size() == 2);
	for (idx_t i = 0; i < 2; i++) {
		const auto &filter = restored.GetMultiColumnFilters()[i]->Cast<ExpressionFilter>();
		REQUIRE(filter.Equals(*accepted[i]));
		REQUIRE(filter.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
		REQUIRE(filter.expr->GetAlias() == (i == 0 ? "first" : "second"));
		REQUIRE(filter.expr->GetQueryLocation() == QueryLocation(i + 1, 3));
		// Verification snapshots belong to this execution and are not serialized.
		REQUIRE_FALSE(filter.expr->GetVerificationStats());
	}
	if (optional) {
		auto legacy = RoundTripTableFilters(*con.context, filters, StorageCompatibility::FromString("v2.0.1"));
		REQUIRE(legacy.GetMultiColumnFilters().size() == 2);
		for (auto filter : legacy.GetMultiColumnFilters()) {
			REQUIRE(ExpressionFilter::IsOptionalFilter(*filter));
		}
	}
	con.Rollback();
}

TEST_CASE("Mapped filters preserve errors in differently ordered predicates", "[optimizer][filter_pushdown]") {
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
		RawTableFilters raw;
		raw.current.push_back(make_uniq<ExpressionFilter>(std::move(first), columns));
		raw.current.push_back(make_uniq<ExpressionFilter>(std::move(second), columns));
		SerializationOptions options;
		options.storage_compatibility = StorageCompatibility::Latest();
		MemoryStream stream(Allocator::Get(context));
		BinarySerializer::Serialize(raw, stream, options);
		filters = ReadTableFilters(context, stream);
	} else {
		filters.PushFilter(make_uniq<ExpressionFilter>(std::move(first), columns));
		if (mode == "replace") {
			filters.PushFilter(
			    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), columns));
			reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>> replacements;
			replacements.emplace(
			    filters.GetMultiColumnFilters()[filters.GetMultiColumnFilters().size() - 1]->Cast<ExpressionFilter>(),
			    make_uniq<ExpressionFilter>(std::move(second), columns));
			filters.ReplaceFilters(replacements);
		} else {
			auto second_columns =
			    mode == "remap" ? vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(3)} : columns;
			filters.PushFilter(make_uniq<ExpressionFilter>(std::move(second), std::move(second_columns)));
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
	filter = make_uniq<ExpressionFilter>(std::move(filter->expr),
	                                     vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	filter->expr = CreateSelectivityOptionalFilterExpression(std::move(filter->expr), LogicalType::INTEGER, 0.5f, 6);
	REQUIRE_FALSE(filter->expr->CanThrow());
	TableFilterSet filters;
	filters.PushFilter(filter->Copy());
	filters.PushFilter(std::move(filter));
	REQUIRE(filters.GetMultiColumnFilters().size() == 2);
}

TEST_CASE("Required mapped filters display their declared input names", "[optimizer][filter_pushdown]") {
	vector<string> names {"right_input", "left_input"};
	auto required = MakeMappedComparison(false);
	REQUIRE(required->ToString(array_ptr<const string>(names.data(), names.size())) == "(right_input < left_input)");
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(required->ToString(array_ptr<const string>(names.data(), 1)), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("input name")));
#endif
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
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		return true;
	};
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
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
static void CheckMappedFilterConsumption(Connection &con, const SQLStatement &input, const string &boundary,
                                         const string &form, const string &invalid) {
	CAPTURE(boundary, form, invalid);
	const bool mapped = form == "mapped_comparison" || form == "mapped_in" || form == "mapped_hint_in";
	const bool optional =
	    form == "unary_optional_comparison" || form == "unary_optional_in" || form == "mapped_hint_in";
	const bool in_list = form != "mapped_comparison" && form != "unary_optional_comparison";
	con.BeginTransaction();
	auto &context = *con.context;
	Planner planner(context);
	planner.CreatePlan(input.Copy());
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto type = invalid == "type" ? LogicalType::INTEGER : LogicalType::DOUBLE;
	auto value = invalid == "type" ? Value::INTEGER(42) : Value::DOUBLE(42);
	auto column = make_uniq<BoundReferenceExpression>(type, 0ULL);
	auto predicate = in_list ? ExpressionFilter::CreateInExpression(std::move(column), vector<Value> {std::move(value)})
	                         : BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(column),
	                                                             make_uniq<BoundConstantExpression>(std::move(value)));
	if (mapped) {
		vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(invalid == "range" ? 2 : 1)};
		get.table_filters.PushFilter(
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
			auto restored = BinaryDeserializer::Deserialize<LogicalOperator>(stream, context, parameters);
			LogicalPlanStatement statement(std::move(restored));
			auto binder = Binder::CreateBinder(context);
			binder->Bind(static_cast<SQLStatement &>(statement));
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
		REQUIRE_THROWS_MATCHES(consume(), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("filter")));
	}
	con.Rollback();
}

TEST_CASE("Required mapped filters and legacy specializations validate inputs before consumption",
          "[optimizer][filter_pushdown][serialization]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE filter_inputs(a DOUBLE, unused INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO filter_inputs VALUES (45,1), (50,2)"));
	Parser parser(*con.context);
	parser.ParseQuery("SELECT * FROM filter_inputs");
	for (const string boundary : {"supplied", "restored", "statistics", "relation_statistics"}) {
		for (const string form : {"mapped_comparison", "mapped_in", "unary_optional_comparison", "unary_optional_in",
		                          "unary_in", "mapped_hint_in"}) {
			for (const string invalid : {"none", "type", "range"}) {
				CheckMappedFilterConsumption(con, *parser.statements[0], boundary, form, invalid);
			}
		}
	}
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
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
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
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		FAIL("An unchanged mapped predicate must not need re-admission");
		return true;
	};
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL));
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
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

TEST_CASE("Mapped verification copies preserve declared and scan-input positions", "[optimizer][statistics]") {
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
	REQUIRE(stored->GetColumnIndexes() == filter.GetColumnIndexes());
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
	if (accepted) {
		get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
			return true;
		};
	} else {
		get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
			return false;
		};
	}
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
	    predicate, [](BoundReferenceExpression &ref, unique_ptr<Expression> &) {
		    auto range = BaseStatistics::FromConstant(Value::INTEGER(ref.Index() == 0 ? 5 : 95));
		    range.Merge(BaseStatistics::FromConstant(Value::INTEGER(ref.Index() == 0 ? 15 : 105)));
		    ref.SetVerificationStats(range.ToUnique());
	    });
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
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
	REQUIRE(references == vector<idx_t> {0, 1});
	const auto &stored = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	REQUIRE(stored.GetColumnIndexes() == (accepted ? vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}
	                                               : vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	auto executable = stored.CopyForScanInput(2);
	ExpressionExecutor executor(*con.context, *executable);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 1);
	con.Rollback();
}

TEST_CASE("Mapped scan predicates specialize arithmetic on the original input bounds", "[optimizer][statistics]") {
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
	parser.ParseQuery("SELECT " + left + "+b<c FROM safe_arithmetic");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	if (accepted) {
		get.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
			REQUIRE_FALSE(expression.CanThrow());
			return true;
		};
	} else {
		get.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
			REQUIRE_FALSE(expression.CanThrow());
			return false;
		};
	}
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	REQUIRE(predicate->CanThrow());
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	const auto &filter = *get.table_filters.GetMultiColumnFilters()[0];
	const auto &expression = *filter.Cast<ExpressionFilter>().expr;
	REQUIRE(expression.CanThrow() == !accepted);
	ExpressionExecutor executor(*con.context, expression);
	for (idx_t offset = 0; offset < 3; offset += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 3 - offset);
		DataChunk input;
		input.Initialize(*con.context, vector<LogicalType>(3, LogicalType::INTEGER));
		for (idx_t column = 0; column < input.ColumnCount(); column++) {
			for (idx_t row = offset; row < offset + count; row++) {
				input.data[column].Append(row == 2 ? Value(LogicalType::INTEGER)
				                                   : Value::INTEGER(column == 2 ? (row == 0 ? 3 : 0) : column + row));
			}
		}
		SelectionVector selected(count);
		REQUIRE(executor.SelectExpression(input, selected) == (offset == 0 ? 1 : 0));
		if (offset == 0) {
			REQUIRE(selected.get_index(0) == 0);
		}
	}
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
	if (mode == "provider") {
		get.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
			return expression.CanThrow();
		};
	} else {
		get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
			return true;
		};
	}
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
		get.table_filters.PushFilter(std::move(adaptive));
	}
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(predicate), columns));
	if (mode == "adaptive_last") {
		get.table_filters.PushFilter(std::move(adaptive));
	} else if (mode == "safe_siblings") {
		get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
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

TEST_CASE("Mapped scan specialization retains children outside its proof", "[optimizer][statistics]") {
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
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		return true;
	};
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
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

TEST_CASE("Arity-changing scan rewrites preserve protected predecessor evaluation", "[optimizer][statistics]") {
	const bool protected_sibling = GENERATE(false, true);
	const bool self_discharge = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE arity_inputs(txt VARCHAR, c INTEGER, a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO arity_inputs VALUES ('bad',0,-1,1),('2',0,1,1)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT CAST(txt AS INTEGER)>0 OR c>0, " +
	                  string(self_discharge ? "a >= (b+2147483647 IS NOT NULL)" : "a>0 AND b>0") +
	                  " FROM arity_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	if (protected_sibling) {
		auto predecessor = get.BindPushdownExpression(*con.context, *projection.expressions[0]);
		REQUIRE(predecessor);
		REQUIRE(predecessor->expr->CanThrow());
		get.table_filters.PushFilter(std::move(predecessor));
	}
	auto selector = get.BindPushdownExpression(*con.context, *projection.expressions[1]);
	REQUIRE(selector);
	REQUIRE(selector->GetColumnIndexes().size() == 2);
	get.table_filters.PushFilter(std::move(selector));
	auto before = get.table_filters.GetMultiColumnFilters()[get.table_filters.GetMultiColumnFilters().size() - 1]
	                  ->Cast<ExpressionFilter>()
	                  .Copy();
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	if (protected_sibling) {
		REQUIRE(get.table_filters.ColumnFilterCount() == 0);
		REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 2);
		REQUIRE(before->Equals(
		    get.table_filters.GetMultiColumnFilters()[get.table_filters.GetMultiColumnFilters().size() - 1]
		        ->Cast<ExpressionFilter>()));
	} else {
		REQUIRE_FALSE(get.table_filters.HasMultiColumnFilters());
		REQUIRE(get.table_filters.ColumnFilterCount() == 1);
	}
	// The receiving provider must be able to read the binding this optimizer emits.
	root = root->Copy(*con.context);
	root->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(root)));
	if (protected_sibling) {
		REQUIRE(result->HasError());
		REQUIRE(result->GetError().find("Could not convert string") != string::npos);
	} else {
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->RowCount() == 1);
	}
	con.Rollback();
}

TEST_CASE("Supplied degenerate mapped bindings cannot cross protected predecessors", "[optimizer][filter_pushdown]") {
	const bool serialized = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE protected_binding(txt VARCHAR, a INTEGER, b INTEGER)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT CAST(txt AS INTEGER)>0, a, b FROM protected_binding");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.table_filters.PushFilter(get.BindPushdownExpression(*con.context, *projection.expressions[0]));
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    std::move(predicate), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(2)}));
	root->ResolveOperatorTypes();
	if (serialized) {
		REQUIRE_THROWS_MATCHES(
		    root->Copy(*con.context), std::exception,
		    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("multi-column row filter")));
	} else {
		LogicalPlanStatement statement(std::move(root));
		auto binder = Binder::CreateBinder(*con.context);
		auto &sql = static_cast<SQLStatement &>(statement);
		REQUIRE_THROWS_MATCHES(binder->Bind(sql), std::exception,
		                       ExceptionMatches(ExceptionType::BINDER, Catch::Contains("multi-column row filter")));
	}
	con.Rollback();
}

TEST_CASE("Fresh reader arity reduction preserves protected scan predecessors", "[optimizer][filter_pushdown]") {
	const string predecessor = GENERATE("mapped", "unary", "safe");
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE fresh_arity(b INTEGER, txt VARCHAR, a INTEGER, c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO fresh_arity VALUES (0,'bad',-1,0), (1,'2',NULL,0), (NULL,'3',1,0)"));
	con.BeginTransaction();
	ScalarFunction selector("fresh_selector", {LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::BOOLEAN,
	                        [](DataChunk &args, ExpressionState &, Vector &result) {
		                        UnaryExecutor::Execute<int32_t, bool>(args.data[1], result, args.size(),
		                                                              [](int32_t b) { return b > 0; });
	                        });
	// The unused first argument may be NULL without making the result NULL.
	selector.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	CreateScalarFunctionInfo info(selector);
	Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, info);
	Parser parser(*con.context);
	auto condition = predecessor == "mapped"  ? "CAST(txt AS INTEGER)>0 OR c>0"
	                 : predecessor == "unary" ? "CAST(txt AS INTEGER)>0"
	                                          : "a IS NULL OR c>=0";
	parser.ParseQuery("SELECT b, txt, a, c, " + string(condition) + ", fresh_selector(a,b) FROM fresh_arity");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	REQUIRE(get.GetExpressionColumn(*projection.expressions[0]) == ProjectionIndex(0));
	REQUIRE(get.GetExpressionColumn(*projection.expressions[1]) == ProjectionIndex(1));
	auto prior = get.BindPushdownExpression(*con.context, *projection.expressions[4]);
	REQUIRE(prior);
	get.table_filters.PushFilter(std::move(prior));
	if (predecessor == "unary") {
		REQUIRE_FALSE(get.table_filters.HasMultiColumnFilters());
		REQUIRE(get.table_filters.HasFilter(ProjectionIndex(1)));
	}
	auto &incoming = *projection.expressions[5];
	REQUIRE_FALSE(incoming.CanThrow());
	REQUIRE_FALSE(get.GetExpressionColumn(incoming).IsValid());
	auto original = incoming.Copy();
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &expression) {
		if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
		    expression.Cast<BoundFunctionExpression>().Function().GetName() == "fresh_selector") {
			auto &function = expression.Cast<BoundFunctionExpression>();
			auto b = function.GetChildren()[1]->Copy();
			function.GetChildrenMutable().clear();
			function.GetChildrenMutable().push_back(std::move(b));
			function.GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
			BoundComparisonExpression::SetType(function, ExpressionType::COMPARE_GREATERTHAN);
		}
		return true;
	};
	FilterCombiner combiner(*con.context);
	auto admitted = combiner.TryPushdownGenericExpression(get, incoming);
	REQUIRE(incoming.Equals(*original));
	const bool protected_predecessor = predecessor != "safe";
	REQUIRE(admitted ==
	        (protected_predecessor ? FilterPushdownResult::NO_PUSHDOWN : FilterPushdownResult::PUSHED_DOWN_FULLY));
	if (protected_predecessor) {
		REQUIRE_FALSE(get.table_filters.HasFilter(ProjectionIndex(0)));
		auto residual = make_uniq<LogicalFilter>(std::move(projection.expressions[5]));
		residual->children.push_back(std::move(root));
		root = std::move(residual);
	} else {
		REQUIRE(get.table_filters.HasFilter(ProjectionIndex(0)));
	}
	root->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(root)));
	if (protected_predecessor) {
		REQUIRE(result->HasError());
		REQUIRE(result->GetError().find("Could not convert string") != string::npos);
	} else {
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->RowCount() == 1);
		REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(1));
	}
	con.Rollback();
}

TEST_CASE("Supplied and restored mapped IN programs remain enforceable", "[optimizer][serialization]") {
	const bool restored = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE supplied_in(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO supplied_in VALUES (0,1), (1,1), (3,4), (NULL,1)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT a, b, (a+b) IN (1,3,7,9,11) FROM supplied_in");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	auto &predicate = projection.expressions[2];
	auto before = predicate->Copy();
	auto reader = get.function.pushdown_expression;
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		FAIL("Fresh rewrite-eligible IN must remain available to InClauseRewriter");
		return true;
	};
	FilterCombiner combiner(*con.context);
	REQUIRE(combiner.TryPushdownGenericExpression(get, *predicate) == FilterPushdownResult::NO_PUSHDOWN);
	REQUIRE(predicate->Equals(*before));
	REQUIRE_FALSE(get.table_filters.HasFilters());
	get.function.pushdown_expression = reader;
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1)};
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    ExpressionFilter::ToScanExpression(std::move(predicate), get,
	                                       array_ptr<const ProjectionIndex>(columns.data(), columns.size())),
	    columns));
	root->ResolveOperatorTypes();
	if (restored) {
		root = root->Copy(*con.context);
	} else {
		LogicalPlanStatement statement(std::move(root));
		auto binder = Binder::CreateBinder(*con.context);
		auto bound = binder->Bind(static_cast<SQLStatement &>(statement));
		root = std::move(bound.plan);
	}
	const auto &installed = root->Cast<LogicalGet>().table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	REQUIRE(installed.GetColumnIndexes() == columns);
	root->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(root)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->ColumnCount() == 2);
	REQUIRE(result->RowCount() == 2);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(0));
	REQUIRE(result->Collection().GetValue(0, 1) == Value::INTEGER(3));
	con.Rollback();
}

TEST_CASE("Mapped readmission retains untouched objects and commits only accepted batches",
          "[optimizer][filter_pushdown]") {
	const string mode = GENERATE("hints", "same", "mapped", "unary", "reject", "invalid");
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		auto &data = get.bind_data->Cast<MultiColumnPushdownData>();
		data.calls++;
		auto &comparison = expression.Cast<BoundFunctionExpression>();
		if (expression.GetAlias() == "second" && data.mutation == 1) {
			return false;
		}
		if (expression.GetAlias() == "second" && data.mutation == 2) {
			comparison.GetChildrenMutable()[0] = make_uniq<BoundColumnRefExpression>(
			    LogicalType::INTEGER, ColumnBinding(TableIndex(999), ProjectionIndex(0)));
		} else if (data.mutation == 3) {
			std::swap(comparison.GetChildrenMutable()[0], comparison.GetChildrenMutable()[1]);
			BoundComparisonExpression::FlipType(comparison);
		}
		expression.SetAlias("accepted");
		expression.SetQueryLocation(QueryLocation(123, 7));
		return true;
	};
	auto data = make_uniq<MultiColumnPushdownData>();
	data->mutation = mode == "reject" ? 1 : mode == "invalid" ? 2 : mode == "mapped" ? 3 : 0;
	LogicalGet get(TableIndex(42), BoundTableFunction(function), std::move(data),
	               vector<LogicalType>(6, LogicalType::INTEGER), {"a", "b", "c", "d", "e", "f"});
	for (idx_t i = 0; i < 6; i++) {
		get.AddColumnId(i);
	}
	if (mode != "hints") {
		auto first =
		    mode == "unary"
		        ? BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
		                                            make_uniq<BoundConstantExpression>(Value::INTEGER(0)))
		        : BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
		                                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
		                                            make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
		first->SetAlias("first");
		get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
		    std::move(first), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	}
	auto mapped_hint = ExpressionFilter::CreateOptionalFilter(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(2), ProjectionIndex(3)});
	auto mapped_pointer = mapped_hint.get();
	auto mapped_expression = mapped_hint->expr.get();
	auto &visible = *mapped_hint->expr->Cast<BoundFunctionExpression>().GetChildren()[0];
	visible.SetVerificationStats(BaseStatistics::FromConstant(Value::INTEGER(7)).ToUnique());
	auto visible_pointer = &visible;
	auto annotation = visible.GetVerificationStats().get();
	auto private_predicate = ExpressionFilter::GetOptionalFilterChild(*mapped_hint->expr);
	REQUIRE(private_predicate);
	get.table_filters.PushFilter(std::move(mapped_hint));
	auto unary_hint = make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(0))),
	    LogicalType::INTEGER));
	auto unary_pointer = unary_hint.get();
	auto &unary_visible = *unary_hint->expr->Cast<BoundFunctionExpression>().GetChildren()[0];
	unary_visible.SetVerificationStats(BaseStatistics::FromConstant(Value::INTEGER(8)).ToUnique());
	auto unary_annotation = unary_visible.GetVerificationStats().get();
	get.table_filters.PushFilter(ProjectionIndex(4), std::move(unary_hint));
	if (mode == "reject" || mode == "invalid") {
		auto second = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
		    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
		second->SetAlias("second");
		get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
		    std::move(second), vector<ProjectionIndex> {ProjectionIndex(4), ProjectionIndex(5)}));
	}
	vector<const TableFilter *> originals;
	vector<const Expression *> original_expressions;
	get.table_filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex>) {
		originals.push_back(&filter);
		original_expressions.push_back(filter.Cast<ExpressionFilter>().expr.get());
	});
	get.table_filters.Verify(get);
	const bool accepted = mode != "reject" && mode != "invalid";
	REQUIRE(get.RebindTableFilters(*con.context) == accepted);
	REQUIRE(get.bind_data->Cast<MultiColumnPushdownData>().calls == (mode == "hints" ? 0 : accepted ? 1 : 2));
	if (!accepted || mode == "hints") {
		idx_t index = 0;
		get.table_filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex>) {
			REQUIRE(&filter == originals[index]);
			REQUIRE(filter.Cast<ExpressionFilter>().expr.get() == original_expressions[index]);
			index++;
		});
		REQUIRE(index == originals.size());
		if (!accepted) {
			REQUIRE(get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr->GetAlias() == "first");
			REQUIRE(get.table_filters.GetMultiColumnFilters()[2]->Cast<ExpressionFilter>().expr->GetAlias() ==
			        "second");
		}
	} else {
		const auto &installed =
		    mode == "unary" ? get.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>()
		                    : get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
		REQUIRE(installed.expr->GetAlias() == "accepted");
		REQUIRE(installed.expr->GetQueryLocation() == QueryLocation(123, 7));
		REQUIRE(installed.GetColumnIndexes() ==
		        (mode == "unary"    ? vector<ProjectionIndex> {ProjectionIndex(1)}
		         : mode == "mapped" ? vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}
		                            : vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	}
	auto mapped_index = mode == "hints" || mode == "unary" ? 0 : 1;
	const auto &retained = get.table_filters.GetMultiColumnFilters()[mapped_index]->Cast<ExpressionFilter>();
	REQUIRE(&retained == mapped_pointer);
	REQUIRE(retained.expr.get() == mapped_expression);
	REQUIRE(retained.GetColumnIndexes() ==
	        vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(2), ProjectionIndex(3)});
	REQUIRE(retained.expr->Cast<BoundFunctionExpression>().GetChildren()[0].get() == visible_pointer);
	REQUIRE(visible_pointer->GetVerificationStats().get() == annotation);
	REQUIRE(ExpressionFilter::GetOptionalFilterChild(*retained.expr).get() == private_predicate.get());
	REQUIRE(&get.table_filters.GetFilterByColumnIndex(ProjectionIndex(4)) == unary_pointer);
	REQUIRE(unary_visible.GetVerificationStats().get() == unary_annotation);
	get.table_filters.Verify(get);
}

TEST_CASE("Mapped replacement into an occupied unary column preserves optional annotations",
          "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		return true;
	};
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr, {LogicalType::INTEGER, LogicalType::INTEGER},
	               {"a", "b"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	auto hint = CreateOptionalFilterExpression(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(0))),
	    LogicalType::INTEGER);
	auto hint_pointer = hint.get();
	auto &visible = *hint->Cast<BoundFunctionExpression>().GetChildren()[0];
	auto expected_stats = BaseStatistics::FromConstant(Value::INTEGER(-1));
	expected_stats.Merge(BaseStatistics::FromConstant(Value::INTEGER(2)));
	visible.SetVerificationStats(expected_stats.ToUnique());
	auto annotation = visible.GetVerificationStats().get();
	get.table_filters.PushFilter(ProjectionIndex(1), make_uniq<ExpressionFilter>(std::move(hint)));
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(0))),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	REQUIRE(get.RebindTableFilters(*con.context));
	REQUIRE_FALSE(get.table_filters.HasMultiColumnFilters());
	const auto &installed = get.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>();
	const auto &children = installed.expr->Cast<BoundConjunctionExpression>().GetChildren();
	REQUIRE(children.size() == 2);
	REQUIRE(children[0].get() == hint_pointer);
	REQUIRE(visible.GetVerificationStats().get() == annotation);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(-1));
	input.data[0].Append(Value::INTEGER(2));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, *installed.expr);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 1);
}

TEST_CASE("Statistics simplification readmits adaptive predicates before changing their bindings",
          "[optimizer][statistics]") {
	const bool decline_adaptive = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE adaptive_stats(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO adaptive_stats VALUES (1,10), (2,50)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT a>0, b FROM adaptive_stats");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	auto reader_info = make_shared_ptr<AdaptiveReadmissionInfo>();
	reader_info->accept = !decline_adaptive;
	get.function.function_info = reader_info;
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		if (!ExpressionFilter::IsOptionalExpression(expression)) {
			return true;
		}
		auto &info = get.function.function_info->Cast<AdaptiveReadmissionInfo>();
		info.rewritten_columns.push_back(get.GetExpressionColumn(expression));
		return info.accept;
	};
	auto comparison = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(42));
	auto adaptive =
	    CreateSelectivityOptionalFilterExpression(std::move(comparison->expr), LogicalType::INTEGER, 0.5f, 6);
	adaptive->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] = std::move(projection.expressions[1]);
	auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
	                                                         std::move(projection.expressions[0]), std::move(adaptive));
	auto bound = get.BindPushdownExpression(*con.context, *conjunction);
	REQUIRE(bound);
	REQUIRE(bound->GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	REQUIRE_FALSE(bound->expr->CanThrow());
	get.table_filters.PushFilter(std::move(bound));
	REQUIRE_FALSE(get.CanReorderFilters());
	auto before = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().Copy();
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	// Observe admission before plan copying or rebind can invoke the reader again.
	REQUIRE_FALSE(reader_info->rewritten_columns.empty());
	for (auto column : reader_info->rewritten_columns) {
		REQUIRE(column == ProjectionIndex(1));
	}
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	REQUIRE(get.table_filters.ColumnFilterCount() == 0);
	REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 1);
	// a>0 is redundant, but the remaining adaptive predicate is executable, not a pruning-only hint.
	// Declined admission or a protected change of input frame must retain the original conjunction.
	REQUIRE(before->Equals(get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>()));
	REQUIRE(get.RebindTableFilters(*con.context));
	root = root->Copy(*con.context);
	root->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(root)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(1, 0) == Value::INTEGER(50));
	con.Rollback();
}

TEST_CASE("Statistics binding replacement preserves unrelated optional verification", "[optimizer][statistics]") {
	const bool verify = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE optional_stats(a INTEGER, b INTEGER, h INTEGER, u INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO optional_stats VALUES (-1,1,5,10), (1,1,15,10)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT a>0 AND b>0, h, u FROM optional_stats");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.table_filters.PushFilter(get.BindPushdownExpression(*con.context, *projection.expressions[0]));
	auto hint = ExpressionFilter::CreateOptionalFilter(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(3)});
	auto hint_pointer = hint.get();
	auto &visible = *hint->expr->Cast<BoundFunctionExpression>().GetChildren()[0];
	auto range = BaseStatistics::FromConstant(Value::INTEGER(5));
	range.Merge(BaseStatistics::FromConstant(Value::INTEGER(15)));
	visible.SetVerificationStats(range.ToUnique());
	auto annotation = visible.GetVerificationStats().get();
	get.table_filters.PushFilter(std::move(hint));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	REQUIRE(get.table_filters.HasFilter(ProjectionIndex(0)));
	REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(get.table_filters.GetMultiColumnFilters()[0].get() == hint_pointer);
	REQUIRE(visible.GetVerificationStats().get() == annotation);
	get.table_filters.Verify(get);
	con.Rollback();
}

#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Staged filter replacement validates the entire batch before moving ownership",
          "[optimizer][filter_pushdown]") {
	const string invalid = GENERATE("key", "mapping", "reference", "return_type");
	TableFilterSet filters;
	filters.PushFilter(MakeMappedComparison(false));
	filters.PushFilter(MakeMappedComparison(true));
	const auto &first = filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	const auto &hint = filters.GetMultiColumnFilters()[1]->Cast<ExpressionFilter>();
	auto first_pointer = &first;
	auto first_expression = first.expr.get();
	auto hint_pointer = &hint;
	auto hint_expression = hint.expr.get();
	reference_map_t<const ExpressionFilter, unique_ptr<ExpressionFilter>> replacements;
	auto accepted = first.Copy();
	accepted->expr->SetAlias("accepted");
	replacements.emplace(first, std::move(accepted));
	auto outsider = MakeMappedComparison(false);
	auto rejected = hint.Copy();
	if (invalid == "return_type") {
		rejected->expr = make_uniq<BoundConstantExpression>(Value::INTEGER(1));
	} else if (invalid == "mapping") {
		rejected = make_uniq<ExpressionFilter>(std::move(rejected->expr));
	} else if (invalid == "reference") {
		rejected->expr = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL),
		    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	}
	replacements.emplace(invalid == "key" ? *outsider : hint, std::move(rejected));
	REQUIRE_THROWS_MATCHES(filters.ReplaceFilters(replacements), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("filter")));
	REQUIRE(filters.GetMultiColumnFilters()[0].get() == first_pointer);
	REQUIRE(filters.GetMultiColumnFilters()[1].get() == hint_pointer);
	REQUIRE(first.expr.get() == first_expression);
	REQUIRE(hint.expr.get() == hint_expression);
	REQUIRE(first.expr->GetAlias().empty());
	REQUIRE(replacements.size() == 2);
	for (const auto &entry : replacements) {
		REQUIRE(entry.second);
	}
}
#endif

TEST_CASE("Scan row filters reuse selections while an earlier batch is retained", "[optimizer][filter_pushdown]") {
	const auto row_count = MinValue<idx_t>(8, STANDARD_VECTOR_SIZE);
	const auto match_count = row_count / 2;
	if (match_count == 0) {
		return; // This test needs one retained row and one rejected row.
	}
	DuckDB db(nullptr);
	Connection con(db);
	BoundReferenceExpression predicate(LogicalType::BOOLEAN, 0ULL);
	ScanFilterExecutor filter(con.context->GetContext(), predicate);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::BOOLEAN});
	for (idx_t row = 0; row < row_count; row++) {
		input.data[0].Append(Value::BOOLEAN(row % 2 == 1));
	}
	input.SetChildCardinality(row_count);

	SelectionVector retained;
	const sel_t *buffers[2] = {};
	for (idx_t batch = 0; batch < 256; batch++) {
		SelectionVector rows;
		REQUIRE(filter.Select(input, rows, input.size()) == match_count);
		if (batch < 2) {
			buffers[batch] = rows.data();
		}
		REQUIRE(rows.data() == buffers[batch % 2]);
		if (batch) {
			REQUIRE(rows.data() != retained.data());
			REQUIRE(retained.get_index(match_count - 1) == 2 * match_count - 1);
		}
		retained.Initialize(rows);
	}
	// Keep both buffers live, then filter a reordered input. Neither earlier output may change.
	SelectionVector second;
	REQUIRE(filter.Select(input, second, input.size()) == match_count);
	const auto reordered_count = MinValue<idx_t>(3, row_count);
	SelectionVector reordered(reordered_count);
	for (idx_t i = 0; i < reordered_count; i++) {
		reordered.set_index(i, UnsafeNumericCast<sel_t>(row_count - 1 - i));
	}
	const auto reordered_matches = (reordered_count + 1) / 2;
	REQUIRE(filter.Select(input, reordered, reordered_count) == reordered_matches);
	REQUIRE(reordered.data() != retained.data());
	REQUIRE(reordered.data() != second.data());
	for (idx_t i = 0; i < reordered_matches; i++) {
		REQUIRE(reordered.get_index(i) == row_count - 1 - 2 * i);
	}
	for (idx_t i = 0; i < match_count; i++) {
		REQUIRE(retained.get_index(i) == 2 * i + 1);
		REQUIRE(second.get_index(i) == 2 * i + 1);
	}
}
