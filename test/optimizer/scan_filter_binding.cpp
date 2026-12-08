#include "catch.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/planner/filter/struct_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include <type_traits>

using namespace duckdb;

namespace {

struct ScanBindingData : TableFunctionData {
	bool accept_source_type = true;
	mutable vector<idx_t> checked_columns;
	mutable idx_t calls = 0;
};

struct ReaderRewriteInfo : TableFunctionInfo {
	idx_t calls = 0;
};

unique_ptr<ExpressionFilter> MakeBindingHint() {
	return ExpressionFilter::CreateOptionalFilter(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
}

unique_ptr<ExpressionFilter> BindFilter(unique_ptr<ExpressionFilter> filter, vector<ProjectionIndex> columns) {
	return make_uniq<ExpressionFilter>(std::move(filter->expr), std::move(columns));
}

static_assert(
    std::is_same<decltype(std::declval<TableFilter &>().GetColumnIndexes()), const vector<ProjectionIndex> &>::value,
    "Consumers cannot change installed input bindings");
static_assert(!std::is_copy_assignable<TableFilter>::value && !std::is_move_assignable<ExpressionFilter>::value,
              "Predicate assignment cannot overwrite installed bindings");
static_assert(std::is_same<decltype(std::declval<const TableFilterSet &>().GetFilters()[0]),
                           optional_ptr<const TableFilter>>::value,
              "A const owner only exposes const filters");
static_assert(std::is_same<decltype(std::declval<const TableFilterSet &>().GetMultiColumnFilters()[0]),
                           optional_ptr<const TableFilter>>::value,
              "A const owner only exposes const multi-column filters");
static_assert(
    std::is_same<decltype(std::declval<TableFilterSet &>().GetFilters()[0]), optional_ptr<TableFilter>>::value,
    "Mutable owners permit predicate rewrites");

} // namespace

#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Optional predicates validate their private argument domain",
          "[optimizer][filter_pushdown][scan_filter_review]") {
	const string kind = GENERATE("unary", "adaptive", "mapped_hint");
	const bool adaptive = kind == "adaptive";
	const auto nested = GENERATE(false, true);
	const bool mapped = kind == "mapped_hint";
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
	// Missing private predicates retain the supported no-op behavior.
	private_predicate.reset();
	REQUIRE_NOTHROW(get.table_filters.Verify(get));
	con.Rollback();
}
#endif

TEST_CASE("Generic admission preserves unary layouts and validates their input bindings",
          "[optimizer][filter_pushdown]") {
	const auto invalid = GENERATE("none", "table", "depth", "type", "range", "physical", "result");
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		get.bind_data->Cast<ScanBindingData>().calls++;
		idx_t references = 0;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    expression, [&](const BoundColumnRefExpression &ref) {
			    REQUIRE(ref.Binding() == ColumnBinding(get.table_index, ProjectionIndex(1)));
			    references++;
		    });
		REQUIRE(references > 0);
		return true;
	};
	LogicalGet get(TableIndex(42), BoundTableFunction(function), make_uniq<ScanBindingData>(),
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
		const auto &installed = get.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>();
		idx_t references = 0;
		ExpressionIterator::VisitExpression<BoundReferenceExpression>(*installed.expr,
		                                                              [&](const BoundReferenceExpression &ref) {
			                                                              REQUIRE(ref.Index() == 0);
			                                                              references++;
		                                                              });
		REQUIRE(references == 2);
		REQUIRE(get.bind_data->Cast<ScanBindingData>().calls == 1);
	} else {
		REQUIRE(result == FilterPushdownResult::NO_PUSHDOWN);
		REQUIRE_FALSE(get.table_filters.HasFilters());
		REQUIRE(get.bind_data->Cast<ScanBindingData>().calls == 0);
	}
}

TEST_CASE("Unary reader admission does not offer mapped or scalar predicates", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &) {
		get.bind_data->Cast<ScanBindingData>().calls++;
		return true;
	};
	LogicalGet get(TableIndex(42), BoundTableFunction(function), make_uniq<ScanBindingData>(),
	               {LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "b"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	auto predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(1))));
	vector<ProjectionIndex> inputs {ProjectionIndex(0), ProjectionIndex(1)};
	auto declared = array_ptr<const ProjectionIndex>(inputs.data(), inputs.size());
	REQUIRE_FALSE(get.CanPushdownExpression(*con.context, *predicate, declared));
	// A specialization can become scalar while retaining its old declared subject.
	// It must not introduce a reference-free offer to an existing unary reader.
	BoundConstantExpression scalar(Value::BOOLEAN(true));
	REQUIRE_FALSE(get.CanPushdownExpression(*con.context, scalar, declared.SubArray(0, 1)));
	// CASE operands are non-scalar references to their local CASE scope, not to the scan.
	BoundCaseExpression column_free(make_uniq<BoundCaseOperandExpression>(LogicalType::BOOLEAN),
	                                make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
	                                make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
	column_free.OperandMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
	REQUIRE_FALSE(BoundCaseOperandExpression::HasFreeReference(column_free));
	REQUIRE_FALSE(column_free.IsScalar());
	REQUIRE_FALSE(get.CanPushdownExpression(*con.context, column_free, declared.SubArray(0, 1)));
	REQUIRE(get.bind_data->Cast<ScanBindingData>().calls == 0);
	auto unary = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(0))),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
	REQUIRE(get.CanPushdownExpression(*con.context, *unary, declared.SubArray(0, 1)));
	REQUIRE(get.bind_data->Cast<ScanBindingData>().calls == 1);
}

TEST_CASE("Computed optional admission preserves accepted metadata and private bindings",
          "[optimizer][filter_pushdown]") {
	const bool adaptive = GENERATE(false, true);
#ifndef DUCKDB_CRASH_ON_ASSERT
	const string invalid = GENERATE("none", "foreign", "depth");
#else
	const string invalid = "none";
#endif
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &expression) {
		expression.SetAlias("accepted_optional");
		expression.SetQueryLocation(QueryLocation(31, 19));
		return true;
	};
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr, {LogicalType::INTEGER}, {"a"});
	get.AddColumnId(0);
	unique_ptr<Expression> private_input = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	if (invalid != "none") {
		private_input = make_uniq<BoundColumnRefExpression>(
		    LogicalType::INTEGER, ColumnBinding(TableIndex(invalid == "foreign" ? 43 : 42), ProjectionIndex(0)),
		    invalid == "depth" ? 1 : 0);
	}
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(private_input),
	                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
	auto expression =
	    adaptive ? CreateSelectivityOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER, 0.5f, 6)
	             : CreateOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER);
	ScalarFunction identity("optional_input", {LogicalType::INTEGER}, LogicalType::INTEGER,
	                        [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(0))));
	expression->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
	    make_uniq<BoundFunctionExpression>(BoundScalarFunction(identity), std::move(arguments), nullptr);
	FilterCombiner combiner(*con.context);
	if (invalid != "none") {
		REQUIRE_THROWS_MATCHES(
		    combiner.TryPushdownGenericExpression(get, *expression), std::exception,
		    ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("Optional filter predicate contains a logical")));
		REQUIRE_FALSE(get.table_filters.HasFilters());
	} else {
		REQUIRE(combiner.TryPushdownGenericExpression(get, *expression) == FilterPushdownResult::PUSHED_DOWN_FULLY);
		REQUIRE_NOTHROW(get.table_filters.Verify(get));
		const auto &installed = get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>();
		REQUIRE(installed.expr->GetAlias() == Identifier("accepted_optional"));
		REQUIRE(installed.expr->GetQueryLocation() == QueryLocation(31, 19));
		const auto &wrapper = installed.expr->Cast<BoundFunctionExpression>();
		REQUIRE(wrapper.GetChildren().size() == 1);
		REQUIRE(wrapper.GetChildren()[0]->GetExpressionClass() == ExpressionClass::BOUND_REF);
		if (adaptive) {
			const auto &data = wrapper.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
			REQUIRE(data.selectivity_threshold == 0.5f);
			REQUIRE(data.n_vectors_to_check == 6);
		}
	}
}

TEST_CASE("Reader admission checks the source type of extracted scan inputs", "[optimizer][filter_pushdown]") {
	const string mode = GENERATE("accept", "type", "callback", "disabled", "ordinality", "inout");
	DuckDB db;
	Connection con(db);
	TableFunction function;
	function.filter_pushdown = mode != "disabled";
	function.supports_pushdown_type = [](const FunctionData &bind_data, idx_t column) {
		auto &data = bind_data.Cast<ScanBindingData>();
		data.checked_columns.push_back(column);
		return data.accept_source_type;
	};
	function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		get.bind_data->Cast<ScanBindingData>().calls++;
		idx_t references = 0;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    expression, [&](const BoundColumnRefExpression &ref) {
			    REQUIRE(ref.Binding() == ColumnBinding(get.table_index, ProjectionIndex(1)));
			    references++;
		    });
		REQUIRE(references > 0);
		return true;
	};
	if (mode == "callback") {
		function.pushdown_expression = nullptr;
	}
	auto data = make_uniq<ScanBindingData>();
	data->accept_source_type = mode != "type";
	auto struct_type = LogicalType::STRUCT({{"x", LogicalType::INTEGER}});
	LogicalGet get(TableIndex(42), BoundTableFunction(function), std::move(data),
	               {LogicalType::INTEGER, struct_type, LogicalType::INTEGER}, {"unused", "s", "a"});
	get.AddColumnId(2);
	get.AddColumnId(1);
	auto &field = get.GetMutableColumnIds()[1];
	field.AddChildIndex(ColumnIndex(0));
	field.SetPushdownExtractType(struct_type);
	if (mode == "ordinality") {
		get.ordinality_idx = 3;
	} else if (mode == "inout") {
		get.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(41)));
	}
	auto predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(get.table_index, ProjectionIndex(1))),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	ProjectionIndex input(1);
	REQUIRE(get.SupportsFilterPushdown() == (mode != "disabled" && mode != "ordinality" && mode != "inout"));
	REQUIRE(get.CanPushdownExpression(*con.context, *predicate, array_ptr<const ProjectionIndex>(&input, 1)) ==
	        (mode == "accept"));
	auto &checked = get.bind_data->Cast<ScanBindingData>();
	REQUIRE(checked.calls == (mode == "accept" ? 1 : 0));
	REQUIRE(checked.checked_columns == (mode == "accept" || mode == "type" ? vector<idx_t> {1} : vector<idx_t> {}));
}

TEST_CASE("Native scans fully admit unary expressions and retain mapped residuals", "[optimizer][filter_pushdown]") {
	const bool unary = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE binding_inputs(a INTEGER, b INTEGER)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery(unary ? "SELECT greatest(a,0)>1 FROM binding_inputs" : "SELECT a<b FROM binding_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto &get = projection.children[0]->Cast<LogicalGet>();
	vector<ProjectionIndex> columns {ProjectionIndex(0)};
	if (!unary) {
		columns.push_back(ProjectionIndex(1));
	}
	REQUIRE(get.CanPushdownExpression(*con.context, *projection.expressions[0],
	                                  array_ptr<const ProjectionIndex>(columns.data(), columns.size())) == unary);
	idx_t position = 0;
	ExpressionIterator::EnumerateExpression(projection.expressions[0], [&](Expression &expression) {
		expression.SetAlias("filter_metadata");
		expression.SetQueryLocation(QueryLocation(10 + position++, 3));
	});
	auto expected = projection.expressions[0]->Copy();
	auto upper = make_uniq<LogicalFilter>(std::move(projection.expressions[0]));
	upper->children.push_back(std::move(projection.children[0]));
	Optimizer optimizer(*planner.binder, *con.context);
	FilterPushdown pushdown(optimizer);
	auto plan = pushdown.Rewrite(std::move(upper));
	if (unary) {
		REQUIRE(plan.get() == &get);
		REQUIRE(get.table_filters.ColumnFilterCount() == 1);
		REQUIRE_FALSE(get.table_filters.HasMultiColumnFilters());
	} else {
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(plan->expressions.size() == 1);
		REQUIRE(plan->expressions[0]->Equals(*expected));
		position = 0;
		ExpressionIterator::EnumerateExpression(plan->expressions[0], [&](Expression &expression) {
			if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				const auto &binding = expression.Cast<BoundColumnRefExpression>().Binding();
				REQUIRE(expression.GetAlias() == get.GetColumnAlias(get.GetColumnIds()[binding.column_index]));
			} else {
				REQUIRE(expression.GetAlias() == Identifier("filter_metadata"));
			}
			REQUIRE(expression.GetQueryLocation() == QueryLocation(10 + position++, 3));
		});
		REQUIRE(plan->children[0].get() == &get);
		REQUIRE(get.table_filters.GetMultiColumnFilters().size() == 1);
		const auto &hint = *get.table_filters.GetMultiColumnFilters()[0];
		REQUIRE(ExpressionFilter::IsRootNonSelectivityOptionalFilter(hint));
		auto predicate =
		    ExpandOptionalFilterExpression(hint.Cast<ExpressionFilter>().expr->Cast<BoundFunctionExpression>());
		ExpressionIterator::EnumerateExpression(predicate, [](Expression &expression) {
			REQUIRE(expression.GetAlias().empty());
			REQUIRE_FALSE(expression.GetQueryLocation().IsValid());
		});
		auto left = BaseStatistics::FromConstant(Value::INTEGER(3));
		auto right = BaseStatistics::FromConstant(Value::INTEGER(1));
		vector<optional_ptr<const BaseStatistics>> stats {left, right};
		REQUIRE(ExpressionFilter::CheckExpressionStatistics(*con.context, *hint.Cast<ExpressionFilter>().expr, stats) ==
		        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	}
	con.Rollback();
}

TEST_CASE("Scan filter transformations preserve supported entry ownership", "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
	filters.PushMultiColumnFilter(MakeBindingHint());
	const auto &unary = filters.GetFilterByColumnIndex(ProjectionIndex(0));
	const auto &hint = *filters.GetMultiColumnFilters()[0];
	idx_t visited = 0;
	filters.TransformFilters([&](const ExpressionFilter &, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &) {
		visited++;
		return true;
	});
	REQUIRE(visited == 2);
	REQUIRE(&unary == &filters.GetFilterByColumnIndex(ProjectionIndex(0)));
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	filters.TransformFilters([](const ExpressionFilter &, array_ptr<const ProjectionIndex> columns,
	                            unique_ptr<Expression> &replacement) {
		if (columns.size() == 1) {
			auto updated = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(7));
			replacement = std::move(updated->expr);
		}
		return true;
	});
	auto expected = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(7));
	expected = BindFilter(std::move(expected), {ProjectionIndex(0)});
	REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().Equals(*expected));
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	filters.TransformFilters([](const ExpressionFilter &, array_ptr<const ProjectionIndex> columns,
	                            unique_ptr<Expression> &) { return columns.size() != 1; });
	REQUIRE(filters.ColumnFilterCount() == 0);
	REQUIRE(filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(&hint == filters.GetMultiColumnFilters()[0].get());
	auto replacement_hint = ExpressionFilter::CreateOptionalFilter(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
	filters.TransformFilters(
	    [&](const ExpressionFilter &, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &replacement) {
		    replacement = replacement_hint->expr->Copy();
		    return true;
	    });
	REQUIRE(filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().Equals(*replacement_hint));
	filters.TransformFilters(
	    [](const ExpressionFilter &, array_ptr<const ProjectionIndex>, unique_ptr<Expression> &) { return false; });
	REQUIRE_FALSE(filters.HasFilters());
}

TEST_CASE("Scan filters retain their input bindings through ownership transfers", "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	REQUIRE_FALSE(filters.HasFilter(ProjectionIndex()));
	auto hint = MakeBindingHint();
	hint =
	    BindFilter(std::move(hint), {ProjectionIndex(1), ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)});
	filters.PushFilter(std::move(hint));
	for (idx_t column : {1, 0}) {
		auto predicate =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(42));
		predicate = BindFilter(std::move(predicate), {ProjectionIndex(column)});
		filters.PushFilter(std::move(predicate));
	}
	// Unary and wider predicates may overlap. Traversal retains each predicate's ordered input domain.
	vector<vector<ProjectionIndex>> bindings;
	filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex> columns) {
		bindings.push_back(filter.GetColumnIndexes());
		REQUIRE(columns.size() == filter.GetColumnIndexes().size());
		for (idx_t i = 0; i < columns.size(); i++) {
			REQUIRE(columns[i] == filter.GetColumnIndexes()[i]);
		}
	});
	REQUIRE(bindings == vector<vector<ProjectionIndex>> {
	                        {ProjectionIndex(0)},
	                        {ProjectionIndex(1)},
	                        {ProjectionIndex(1), ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)}});
	auto copy = filters.Copy();
	REQUIRE(copy->Equals(filters));
	REQUIRE_FALSE(filters.HasFilter(ProjectionIndex()));
	auto require_empty = [](TableFilterSet &set) {
		REQUIRE_FALSE(set.HasFilters());
		REQUIRE(set.ColumnFilterCount() == 0);
		REQUIRE(set.GetMultiColumnFilters().empty());
		idx_t count = 0;
		for (auto &entry : set.ColumnFilters()) {
			(void)entry;
			count++;
		}
		set.VisitFilters([&](const TableFilter &, array_ptr<const ProjectionIndex>) { count++; });
		REQUIRE(count == 0);
	};
	TableFilterSet moved(std::move(filters));
	require_empty(filters);
	filters.PushFilter(ProjectionIndex(5),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(7)));
	filters = std::move(moved);
	require_empty(moved);
	REQUIRE(filters.Equals(*copy));

	// Existing consuming iterators permit fetching the subject after moving the predicate out.
	TableFilterSet transferred;
	idx_t position = 0;
	for (auto &entry : filters.ColumnFilters()) {
		auto predicate = entry.TakeFilter();
		REQUIRE(entry.GetIndex() == ProjectionIndex(position++));
		REQUIRE(predicate->GetColumnIndexes() == vector<ProjectionIndex> {entry.GetIndex()});
		transferred.PushFilter(entry.GetIndex(), std::move(predicate));
	}
	REQUIRE(position == 2);
	filters.ClearFilters();
	require_empty(filters);
	REQUIRE(transferred.ColumnFilterCount() == 2);

	// Reader remapping can merge unary subjects while retaining wider predicates and repeated inputs.
	copy->RemapColumns([](ProjectionIndex column) { return ProjectionIndex(column.GetIndex() < 2 ? 2 : 3); });
	REQUIRE(copy->ColumnFilterCount() == 1);
	REQUIRE(copy->GetFilterByColumnIndex(ProjectionIndex(2)).GetColumnIndexes() ==
	        vector<ProjectionIndex> {ProjectionIndex(2)});
	REQUIRE(copy->GetMultiColumnFilters()[0]->GetColumnIndexes() ==
	        vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(2), ProjectionIndex(2), ProjectionIndex(3)});
	copy->RemoveFilterByColumnIndex(ProjectionIndex(2));
	REQUIRE(copy->ColumnFilterCount() == 0);
	REQUIRE(copy->HasFilters());
	REQUIRE(copy->GetMultiColumnFilters().size() == 1);
}

TEST_CASE("Unified scan filters preserve the legacy serialized representation", "[optimizer][filter_pushdown]") {
	const bool include_defaults = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(2),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
	filters.PushMultiColumnFilter(MakeBindingHint());
	struct LegacyFilterSet {
		map<ProjectionIndex, unique_ptr<TableFilter>> filters;
		vector<unique_ptr<TableFilter>> multi_column_filters;
		void Serialize(Serializer &serializer) const {
			serializer.WritePropertyWithDefault(100, "filters", filters);
			serializer.WritePropertyWithDefault(101, "multi_column_filters", multi_column_filters);
		}
	};
	LegacyFilterSet legacy;
	legacy.filters.emplace(ProjectionIndex(2),
	                       make_uniq<LegacyConstantFilter>(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
	legacy.multi_column_filters.push_back(MakeBindingHint());
	SerializationOptions options;
	options.serialize_default_values = include_defaults;
	MemoryStream current_stream;
	MemoryStream legacy_stream;
	BinarySerializer::Serialize(filters, current_stream, options);
	BinarySerializer::Serialize(legacy, legacy_stream, options);
	REQUIRE(current_stream.GetPosition() == legacy_stream.GetPosition());
	for (idx_t i = 0; i < legacy_stream.GetPosition(); i++) {
		REQUIRE(current_stream.GetData()[i] == legacy_stream.GetData()[i]);
	}
	bound_parameter_map_t parameters;
	auto read = [&](MemoryStream &stream) {
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<ClientContext &>(*con.context);
		deserializer.Set<bound_parameter_map_t &>(parameters);
		deserializer.Begin();
		auto result = TableFilterSet::Deserialize(deserializer);
		deserializer.End();
		return result;
	};
	auto decoded = read(legacy_stream);
	REQUIRE(decoded.GetFilterByColumnIndex(ProjectionIndex(2)).GetColumnIndexes() ==
	        vector<ProjectionIndex> {ProjectionIndex(2)});
	auto unary =
	    ExpressionFilter::FromTableFilter(decoded.GetFilterByColumnIndex(ProjectionIndex(2)), LogicalType::INTEGER);
	decoded.SetFilterByColumnIndex(ProjectionIndex(2), std::move(unary));
	REQUIRE(decoded.Equals(filters));

	// The legacy map key is authoritative; an embedded binding is malformed, not a reader remapping request.
	auto malformed = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(42));
	malformed = BindFilter(std::move(malformed), {ProjectionIndex(0)});
	legacy.filters[ProjectionIndex(2)] = std::move(malformed);
	MemoryStream invalid_stream;
	BinarySerializer::Serialize(legacy, invalid_stream);
	REQUIRE_THROWS_MATCHES(read(invalid_stream), std::exception,
	                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("embedded input binding")));
	con.Rollback();
}

TEST_CASE("Historical rowid filter keys resolve before scan binding validation",
          "[optimizer][filter_pushdown][serialization]") {
	const bool legacy_column_ids = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE legacy_rowid_filter(a INTEGER)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT a, rowid FROM legacy_rowid_filter");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	get.SetColumnIds({ColumnIndex(0), ColumnIndex(COLUMN_IDENTIFIER_ROW_ID)});

	struct HistoricalFilters {
		map<column_t, unique_ptr<TableFilter>> filters;
		void Serialize(Serializer &serializer) const {
			serializer.WritePropertyWithDefault(100, "filters", filters);
		}
	};
	struct HistoricalGet {
		const LogicalGet &get;
		const HistoricalFilters &filters;
		bool legacy_column_ids;
		void Serialize(Serializer &serializer) const {
			serializer.WriteProperty(200, "table_index", get.table_index);
			serializer.WriteProperty(201, "returned_types", get.returned_types);
			serializer.WriteProperty(202, "names", get.names);
			if (legacy_column_ids) {
				serializer.WriteProperty(203, "column_ids", vector<column_t> {0, COLUMN_IDENTIFIER_ROW_ID});
			}
			serializer.WriteProperty(204, "projection_ids", get.projection_ids);
			serializer.WriteProperty(205, "table_filters", filters);
			FunctionSerializer::Serialize(serializer, get.function, get.bind_data.get());
			serializer.WriteProperty(206, "parameters", get.parameters);
			serializer.WriteProperty(207, "named_parameters", get.named_parameters);
			serializer.WriteProperty(208, "input_table_types", get.input_table_types);
			serializer.WriteProperty(209, "input_table_names", get.input_table_names);
			serializer.WriteProperty(210, "projected_input", get.projected_input);
			if (!legacy_column_ids) {
				serializer.WriteProperty(211, "column_indexes", get.GetColumnIds());
			}
			// Historical plans have no property 217: filter keys name table columns, including UINT64_MAX rowid.
		}
	};
	HistoricalFilters filters;
	filters.filters.emplace(COLUMN_IDENTIFIER_ROW_ID,
	                        make_uniq<LegacyConstantFilter>(ExpressionType::COMPARE_EQUAL, Value::BIGINT(42)));
	MemoryStream stream;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	BinarySerializer::Serialize(HistoricalGet {get, filters, legacy_column_ids}, stream, options);
	stream.Rewind();
	BinaryDeserializer deserializer(stream);
	bound_parameter_map_t parameters;
	deserializer.Set<ClientContext &>(*con.context);
	deserializer.Set<bound_parameter_map_t &>(parameters);
	deserializer.Begin();
	auto restored = LogicalGet::Deserialize(deserializer);
	deserializer.End();
	const auto &scan = restored->Cast<LogicalGet>();
	REQUIRE(scan.GetColumnIds()[1].GetPrimaryIndex() == COLUMN_IDENTIFIER_ROW_ID);
	REQUIRE(scan.table_filters.ColumnFilterCount() == 1);
	const auto &filter = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>();
	REQUIRE(filter.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1)});
	auto expected = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::BIGINT(42));
	REQUIRE(filter.expr->Equals(*expected->expr));
	REQUIRE_NOTHROW(scan.table_filters.Verify(scan));

#ifndef DUCKDB_CRASH_ON_ASSERT
	// The same key is invalid in a current standalone set, where keys already name scan projections.
	MemoryStream invalid_stream;
	BinarySerializer::Serialize(filters, invalid_stream, options);
	invalid_stream.Rewind();
	BinaryDeserializer invalid_deserializer(invalid_stream);
	invalid_deserializer.Begin();
	REQUIRE_THROWS_MATCHES(TableFilterSet::Deserialize(invalid_deserializer), std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("invalid ProjectionIndex")));
#endif
	con.Rollback();
}

TEST_CASE("Equivalent join constraints ignore positions in separate scans", "[optimizer][filter_pushdown]") {
	const bool same_predicate = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFunction function("scan_filter_equality", {}, nullptr);
	auto probe = make_uniq<LogicalGet>(TableIndex(42), BoundTableFunction(function), nullptr,
	                                   vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                                   vector<Identifier> {"a", "k"});
	auto build = make_uniq<LogicalGet>(TableIndex(43), BoundTableFunction(function), nullptr,
	                                   vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                                   vector<Identifier> {"a", "k"});
	probe->SetColumnIds({ColumnIndex(0), ColumnIndex(1)});
	build->SetColumnIds({ColumnIndex(1), ColumnIndex(0)});
	probe->table_filters.PushFilter(ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(
	                                                        ExpressionType::COMPARE_NOTEQUAL, Value::INTEGER(7)));
	build->table_filters.PushFilter(ProjectionIndex(0),
	                                ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_NOTEQUAL,
	                                                                         Value::INTEGER(same_predicate ? 7 : 8)));
	const auto &probe_filter = probe->table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>();
	const auto &build_filter = build->table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>();
	// Full equality still distinguishes the bindings within one scan's collection.
	REQUIRE_FALSE(probe_filter.Equals(build_filter));
	REQUIRE(probe_filter.expr->Equals(*build_filter.expr) == same_predicate);
	LogicalComparisonJoin join(JoinType::INNER);
	join.conditions.emplace_back(make_uniq<BoundColumnRefExpression>(
	                                 LogicalType::INTEGER, ColumnBinding(probe->table_index, ProjectionIndex(1))),
	                             make_uniq<BoundColumnRefExpression>(
	                                 LogicalType::INTEGER, ColumnBinding(build->table_index, ProjectionIndex(0))),
	                             ExpressionType::COMPARE_EQUAL);
	join.children.push_back(std::move(probe));
	join.children.push_back(std::move(build));
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	JoinFilterPushdownOptimizer pushdown(optimizer);
	pushdown.Optimize(join);
	const auto &updated = join.children[0]
	                          ->Cast<LogicalGet>()
	                          .table_filters.GetFilterByColumnIndex(ProjectionIndex(1))
	                          .Cast<ExpressionFilter>();
	REQUIRE(ExpressionFilter::IsRootOptionalExpression(*updated.expr) == same_predicate);
	con.Rollback();
}

#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Mapped insertion and replacement require a root pruning-only optional filter",
          "[optimizer][filter_pushdown]") {
	const string kind = GENERATE("required", "adaptive", "conjunction");
	auto invalid = [&]() -> unique_ptr<Expression> {
		auto predicate =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0));
		if (kind == "adaptive") {
			return CreateSelectivityOptionalFilterExpression(std::move(predicate->expr), LogicalType::INTEGER, 0.5f, 6);
		}
		if (kind == "conjunction") {
			auto first = MakeBindingHint();
			auto second = MakeBindingHint();
			return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(first->expr),
			                                             std::move(second->expr));
		}
		return std::move(predicate->expr);
	};
	TableFilterSet filters;
	REQUIRE_THROWS_MATCHES(filters.PushMultiColumnFilter(make_uniq<ExpressionFilter>(
	                           invalid(), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)})),
	                       std::exception, ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("optional")));
	REQUIRE_FALSE(filters.HasFilters());
	filters.PushMultiColumnFilter(MakeBindingHint());
	const auto &installed = *filters.GetMultiColumnFilters()[0];
	REQUIRE_THROWS_MATCHES(filters.TransformFilters([&](const ExpressionFilter &, array_ptr<const ProjectionIndex>,
	                                                    unique_ptr<Expression> &replacement) {
		replacement = invalid();
		return true;
	}),
	                       std::exception, ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("optional")));
	REQUIRE(filters.GetMultiColumnFilters().size() == 1);
	REQUIRE(&installed == filters.GetMultiColumnFilters()[0].get());
	REQUIRE(ExpressionFilter::IsRootNonSelectivityOptionalFilter(installed));
}
#endif

TEST_CASE("Logical filter mapping preserves declared inputs and diagnostic metadata", "[optimizer][filter_pushdown]") {
	TableFunction function;
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr,
	               {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "b", "c"});
	get.AddColumnId(0);
	get.AddColumnId(1);
	get.AddColumnId(2);
	auto filter = MakeBindingHint();
	filter = BindFilter(std::move(filter), {ProjectionIndex(2), ProjectionIndex(0), ProjectionIndex(1)});
	auto columns =
	    array_ptr<const ProjectionIndex>(filter->GetColumnIndexes().data(), filter->GetColumnIndexes().size());
	filter->expr->SetAlias("mapped_hint");
	filter->expr->SetQueryLocation(QueryLocation(10, 8));
	idx_t position = 0;
	ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
	    filter->expr, [&](BoundReferenceExpression &ref, unique_ptr<Expression> &) {
		    ref.SetQueryLocation(QueryLocation(12 + position++, 1));
	    });
	auto logical = filter->ToExpression(get, columns);
	REQUIRE(logical->GetAlias() == Identifier("mapped_hint"));
	REQUIRE(logical->GetQueryLocation() == QueryLocation(10, 8));
	vector<ProjectionIndex> references;
	vector<QueryLocation> locations;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*logical, [&](const BoundColumnRefExpression &ref) {
		references.push_back(ref.Binding().column_index);
		locations.push_back(ref.GetQueryLocation());
	});
	REQUIRE(references == vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(0)});
	REQUIRE(locations == vector<QueryLocation> {QueryLocation(12, 1), QueryLocation(13, 1)});
	auto rewritten = ExpressionFilter::ToScanExpression(std::move(logical), get, columns);
	REQUIRE(rewritten->Equals(*filter->expr));
	REQUIRE(rewritten->GetAlias() == Identifier("mapped_hint"));
	REQUIRE(rewritten->GetQueryLocation() == QueryLocation(10, 8));
	position = 0;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(*rewritten, [&](const BoundReferenceExpression &ref) {
		REQUIRE(ref.GetAlias() == Identifier(position == 0 ? "c" : "a"));
		REQUIRE(ref.GetQueryLocation() == QueryLocation(12 + position++, 1));
		REQUIRE(ref.WithIndex(0)->GetQueryLocation() == ref.GetQueryLocation());
	});
	REQUIRE(filter->GetColumnIndexes() ==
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
	auto hint = MakeBindingHint();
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
}

#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("Unary filters and mapped hints validate scan inputs before consumption",
          "[optimizer][filter_pushdown][serialization]") {
	const string boundary = GENERATE("supplied", "restored", "statistics", "relation_statistics");
	const string form = GENERATE("unary", "mapped_hint");
	const bool mapped = form == "mapped_hint";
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
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(column),
	                                                   make_uniq<BoundConstantExpression>(std::move(value)));
	if (mapped) {
		vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(invalid == "range" ? 2 : 1)};
		get.table_filters.PushMultiColumnFilter(
		    ExpressionFilter::CreateOptionalFilter(std::move(predicate), std::move(columns)));
	} else {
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
#endif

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

TEST_CASE("Unary execution copies preserve verification by expression occurrence", "[optimizer][statistics]") {
	auto first = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	first->SetVerificationStats(BaseStatistics::FromConstant(Value::INTEGER(100)).ToUnique());
	auto second = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	second->SetVerificationStats(BaseStatistics::FromConstant(Value::INTEGER(5)).ToUnique());
	auto expression = make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_AND,
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(first), std::move(second)),
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(200))));
	ExpressionFilter filter(std::move(expression));
	auto check = [](const Expression &copied) {
		REQUIRE_FALSE(copied.GetVerificationStats());
		idx_t occurrence = 0;
		ExpressionIterator::VisitExpression<BoundReferenceExpression>(copied, [&](const BoundReferenceExpression &ref) {
			REQUIRE(ref.Index() == 0);
			REQUIRE(bool(ref.GetVerificationStats()) == (occurrence < 2));
			if (occurrence < 2) {
				auto expected = occurrence == 0 ? 100 : 5;
				REQUIRE(NumericStats::GetMin<int32_t>(*ref.GetVerificationStats()) == expected);
				REQUIRE(NumericStats::GetMax<int32_t>(*ref.GetVerificationStats()) == expected);
			}
			occurrence++;
		});
		REQUIRE(occurrence == 3);
	};
	auto stored = filter.CopyWithVerificationStats();
	check(*stored->expr);
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(2), std::move(stored));
	auto execution = filters.CopyForExecution();
	check(*execution->GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>().expr);
	auto ordinary = filter.Copy();
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    *ordinary->expr, [](const BoundReferenceExpression &ref) { REQUIRE_FALSE(ref.GetVerificationStats()); });
}

TEST_CASE("Whole-table pruning callbacks discharge only their own predicate", "[optimizer][statistics]") {
	const string mode =
	    GENERATE("disjoint", "nullable", "overlap", "always_true", "unknown", "child", "sibling", "narrowed");
	const bool reverse = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE prune_proof(a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query(mode == "always_true" ? "INSERT INTO prune_proof VALUES (1, 1)"
	                                                : "INSERT INTO prune_proof VALUES (1, 1), (3, 3)"));
	if (mode == "nullable") {
		REQUIRE_NO_FAIL(con.Query("INSERT INTO prune_proof VALUES (NULL, NULL)"));
	}
	if (mode == "child" || mode == "narrowed") {
		REQUIRE_NO_FAIL(con.Query("INSERT INTO prune_proof VALUES (300, 300)"));
	}
	con.BeginTransaction();
	ScalarFunction function("scan_prune_proof", {LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::BOOLEAN,
	                        [](DataChunk &args, ExpressionState &, Vector &result) {
		                        BinaryExecutor::Execute<int32_t, int32_t, bool>(
		                            args.data[0], args.data[1], result, args.size(),
		                            [](int32_t left, int32_t right) { return left == right; });
	                        });
	// Like spatial predicates, this function offers a pruning proof without a value-statistics callback.
	function.SetFallible();
	function.SetFilterPruneCallback([](const FunctionStatisticsPruneInput &input) {
		auto left = input.ChildStats(0);
		auto right = input.ChildStats(1);
		if (!left || !right || !NumericStats::HasMinMax(*left) || !NumericStats::HasMinMax(*right)) {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		}
		const auto left_min = NumericStats::GetMin<int32_t>(*left);
		const auto left_max = NumericStats::GetMax<int32_t>(*left);
		const auto right_min = NumericStats::GetMin<int32_t>(*right);
		const auto right_max = NumericStats::GetMax<int32_t>(*right);
		const bool nullable = left->CanHaveNull() || right->CanHaveNull();
		if (left_max < right_min || right_max < left_min) {
			return nullable ? FilterPropagateResult::FILTER_FALSE_OR_NULL : FilterPropagateResult::FILTER_ALWAYS_FALSE;
		}
		if (left_min == left_max && right_min == right_max && left_min == right_min) {
			return nullable ? FilterPropagateResult::FILTER_TRUE_OR_NULL : FilterPropagateResult::FILTER_ALWAYS_TRUE;
		}
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	});
	if (mode == "unknown") {
		function.SetFilterPruneCallback(
		    [](const FunctionStatisticsPruneInput &) { return FilterPropagateResult::NO_PRUNING_POSSIBLE; });
	}
	CreateScalarFunctionInfo function_info(function);
	Catalog::GetSystemCatalog(*con.context).CreateFunction(*con.context, function_info);
	const string argument = mode == "child" ? "CAST(CAST(a AS TINYINT) AS INTEGER)" : "a";
	const string constant = mode == "always_true" ? "1" : mode == "overlap" ? "3" : mode == "narrowed" ? "300" : "1000";
	const string predicate =
	    "scan_prune_proof(" + (reverse ? constant + "," + argument : argument + "," + constant) + ")";
	const string sibling = mode == "sibling" ? "b+2147483647>0" : mode == "narrowed" ? "a<10" : "b";
	Parser parser(*con.context);
	parser.ParseQuery("SELECT " + predicate + "," + sibling + " FROM prune_proof");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	ProjectionIndex column(0);
	get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                                                     std::move(projection.expressions[0]), get,
	                                                     array_ptr<const ProjectionIndex>(&column, 1))));
	if (mode == "sibling" || mode == "narrowed") {
		column = ProjectionIndex(mode == "sibling" ? 1 : 0);
		get.table_filters.PushFilter(
		    column, make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
		                std::move(projection.expressions[1]), get, array_ptr<const ProjectionIndex>(&column, 1))));
	}
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	if (mode == "disjoint" || mode == "nullable") {
		REQUIRE(root->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT);
	} else {
		REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
		if (mode == "always_true") {
			REQUIRE_FALSE(get.table_filters.HasFilters());
		} else {
			REQUIRE(get.table_filters.HasFilters());
			bool has_fallible = false;
			get.table_filters.VisitFilters([&](const TableFilter &filter, array_ptr<const ProjectionIndex>) {
				has_fallible |= filter.Cast<ExpressionFilter>().expr->CanThrow();
			});
			REQUIRE(has_fallible);
		}
	}
	con.Rollback();
}

TEST_CASE("Speculative scan folds do not report installed expression removals", "[optimizer][statistics]") {
	const bool verify = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE scratch_removals(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO scratch_removals VALUES (0), (1)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT COALESCE(a,0)<a+2147483647 FROM scratch_removals");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	ProjectionIndex column(0);
	auto predicate = ExpressionFilter::ToScanExpression(std::move(projection.expressions[0]), get,
	                                                    array_ptr<const ProjectionIndex>(&column, 1));
	REQUIRE(predicate->CanThrow());
	auto original = predicate->Copy();
	get.table_filters.PushFilter(column, make_uniq<ExpressionFilter>(std::move(predicate)));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	const auto &expression = *get.table_filters.GetFilterByColumnIndex(column).Cast<ExpressionFilter>().expr;
	REQUIRE(expression.Equals(*original));
	REQUIRE(expression.CanThrow());
	REQUIRE_FALSE(stats.HasRemovedExpressions());
	con.Rollback();
}

TEST_CASE("Unary scan predicates specialize arithmetic on the original input bounds", "[optimizer][statistics]") {
	const bool nested = GENERATE(false, true);
	const bool verify = GENERATE(false, true);
	const bool accepted = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE safe_arithmetic(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO safe_arithmetic VALUES (0), (1), (NULL)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	string left = nested ? "a*4" : "a";
	parser.ParseQuery("SELECT " + left + "+1<2 FROM safe_arithmetic");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.function.pushdown_expression =
	    accepted ? [](ClientContext &, const LogicalGet &, Expression &expression) {
		    REQUIRE_FALSE(expression.CanThrow());
		    return true;
	    }
	             : [](ClientContext &, const LogicalGet &, Expression &expression) {
		           REQUIRE_FALSE(expression.CanThrow());
		           return false;
	             };
	vector<ProjectionIndex> columns {ProjectionIndex(0)};
	auto predicate = ExpressionFilter::ToScanExpression(
	    std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	REQUIRE(predicate->CanThrow());
	get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(predicate)));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	const auto &filter = get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0));
	const auto &expression = *filter.Cast<ExpressionFilter>().expr;
	REQUIRE(expression.CanThrow() == !accepted);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(0));
	input.data[0].Append(Value::INTEGER(1));
	input.data[0].Append(Value(LogicalType::INTEGER));
	input.CheckCardinality(3);
	ExpressionExecutor executor(*con.context, expression);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
	con.Rollback();
}

TEST_CASE("Unary scan specialization retains children outside its proof", "[optimizer][statistics]") {
	const bool verify = GENERATE(false, true);
	const bool compound = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE callback_inputs(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO callback_inputs VALUES (1), (3)"));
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
	parser.ParseQuery(compound ? "SELECT scan_parent(scan_child(a))<2 OR a=2 FROM callback_inputs"
	                           : "SELECT scan_parent(scan_child(a))<2 FROM callback_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		return true;
	};
	vector<ProjectionIndex> columns {ProjectionIndex(0)};
	get.table_filters.PushFilter(ProjectionIndex(0),
	                             make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                                 std::move(projection.expressions[0]), get,
	                                 array_ptr<const ProjectionIndex>(columns.data(), columns.size()))));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	auto &expression = *get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr;
	if (!compound) {
		REQUIRE_FALSE(expression.CanThrow());
	}
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(1));
	input.data[0].Append(Value::INTEGER(3));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, expression);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
	con.Rollback();
}

TEST_CASE("Unary statistics rewrites install the reader accepted expression", "[optimizer][statistics]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE callback_rewrite(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO callback_rewrite VALUES (0), (3)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT CASE WHEN a IS NULL THEN 100 ELSE a END < 2 FROM callback_rewrite");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	auto callback_info = make_shared_ptr<ReaderRewriteInfo>();
	get.function.function_info = callback_info;
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		REQUIRE(BoundComparisonExpression::IsComparison(expression));
		auto &comparison = expression.Cast<BoundFunctionExpression>();
		// Reconstruct an equivalent operand and retain reader metadata on the accepted predicate.
		comparison.GetChildrenMutable()[1] = comparison.GetChildren()[1]->Copy();
		auto &info = get.function.function_info->Cast<ReaderRewriteInfo>();
		info.calls++;
		expression.SetAlias(Identifier("reader_accepted_" + to_string(info.calls)));
		expression.SetQueryLocation(QueryLocation(321 + info.calls, 4));
		return true;
	};
	ProjectionIndex column(0);
	get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                                                     std::move(projection.expressions[0]), get,
	                                                     array_ptr<const ProjectionIndex>(&column, 1))));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	const auto &filter = get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>();
	REQUIRE(callback_info->calls > 0);
	REQUIRE(filter.expr->GetAlias() == Identifier("reader_accepted_" + to_string(callback_info->calls)));
	REQUIRE(filter.expr->GetQueryLocation() == QueryLocation(321 + callback_info->calls, 4));
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(0));
	input.data[0].Append(Value::INTEGER(3));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, *filter.expr);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
	con.Rollback();
}

TEST_CASE("Verification reports only installed scan expression removals", "[optimizer][statistics]") {
	struct VerificationRewriteInfo : TableFunctionInfo {
		idx_t calls = 0;
		bool accept = false;
	};
	const bool verify = GENERATE(false, true);
	const bool accept_verification_rewrite = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE verification_rewrite(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO verification_rewrite VALUES (0), (3)"));
	REQUIRE_NO_FAIL(con.Query(verify ? "SET debug_verify_stats=true" : "SET debug_verify_stats=false"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT CASE WHEN a IS NULL THEN 100 ELSE a END < 2 FROM verification_rewrite");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &projection = planner.plan->Cast<LogicalProjection>();
	auto root = std::move(projection.children[0]);
	auto &get = root->Cast<LogicalGet>();
	auto callback_info = make_shared_ptr<VerificationRewriteInfo>();
	callback_info->accept = accept_verification_rewrite;
	get.function.function_info = callback_info;
	get.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		auto &info = get.function.function_info->Cast<VerificationRewriteInfo>();
		info.calls++;
		if (info.calls == 1) {
			auto &comparison = expression.Cast<BoundFunctionExpression>();
			auto left = std::move(comparison.GetChildrenMutable()[0]);
			// A reader may return an equivalent expression that a later statistics pass can simplify.
			auto coalesce =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, left->GetReturnType());
			coalesce->GetChildrenMutable().push_back(left->Copy());
			coalesce->GetChildrenMutable().push_back(std::move(left));
			comparison.GetChildrenMutable()[0] = std::move(coalesce);
			return true;
		}
		return info.accept;
	};
	ProjectionIndex column(0);
	get.table_filters.PushFilter(
	    column, make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                std::move(projection.expressions[0]), get, array_ptr<const ProjectionIndex>(&column, 1))));
	Optimizer optimizer(*planner.binder, *con.context);
	StatisticsPropagator stats(optimizer, root);
	stats.PropagateStatistics(root);
	REQUIRE(root->type == LogicalOperatorType::LOGICAL_GET);
	REQUIRE(callback_info->calls == (verify ? 2 : 1));
	const auto &expression = *get.table_filters.GetFilterByColumnIndex(column).Cast<ExpressionFilter>().expr;
	const bool installed = verify && accept_verification_rewrite;
	const auto &left = BoundComparisonExpression::Left(expression.Cast<BoundFunctionExpression>());
	REQUIRE(left.GetExpressionClass() == (installed ? ExpressionClass::BOUND_CASE : ExpressionClass::BOUND_OPERATOR));
	REQUIRE(stats.HasRemovedExpressions() == installed);
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::INTEGER});
	input.data[0].Append(Value::INTEGER(0));
	input.data[0].Append(Value::INTEGER(3));
	input.CheckCardinality(2);
	ExpressionExecutor executor(*con.context, expression);
	SelectionVector selected(STANDARD_VECTOR_SIZE);
	REQUIRE(executor.SelectExpression(input, selected) == 1);
	REQUIRE(selected.get_index(0) == 0);
	con.Rollback();
}
