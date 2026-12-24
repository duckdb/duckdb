#include "catch.hpp"
#include "test_helpers.hpp"
#include "test_exception_matcher.hpp"

#include "duckdb/function/partition_stats.hpp"
#include "duckdb/optimizer/partition_filter_statistics.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

using namespace duckdb;

namespace {

struct FilterTestPartition : PartitionRowGroup {
	vector<BaseStatistics> statistics;
	vector<idx_t> requested;
	bool exact = true;
	bool available = true;

	unique_ptr<BaseStatistics> GetColumnStatistics(const StorageIndex &column) override {
		requested.push_back(column.GetPrimaryIndex());
		return available ? statistics[column.GetPrimaryIndex()].ToUnique() : nullptr;
	}
	bool MinMaxIsExact(const StorageIndex &) override {
		return exact;
	}
	bool HasPendingWrites() override {
		return false;
	}
};

unique_ptr<Expression> InputComparison(ExpressionType type, idx_t left, idx_t right) {
	return BoundComparisonExpression::Create(type, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, left),
	                                         make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, right));
}

} // namespace

TEST_CASE("Partition filter statistics bind used projected inputs", "[optimizer][partition_filter_statistics]") {
	DuckDB db;
	Connection con(db);
	TableFunction function("partition_filter_test", {}, nullptr);
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr,
	               {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::VARCHAR}, {"a", "b", "unused"});
	get.SetColumnIds({ColumnIndex(1), ColumnIndex(0), ColumnIndex(2)});
	FilterTestPartition partition;
	partition.statistics.push_back(BaseStatistics::FromConstant(Value::INTEGER(3)));
	partition.statistics.push_back(BaseStatistics::FromConstant(Value::INTEGER(1)));
	partition.statistics.push_back(BaseStatistics::FromConstant(Value("unused")));
	vector<ProjectionIndex> columns {ProjectionIndex(0), ProjectionIndex(1), ProjectionIndex(2)};
	auto predicate = InputComparison(ExpressionType::COMPARE_LESSTHAN, 0, 1);
	PartitionFilterStatistics binding(*predicate, get,
	                                  array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	using Policy = PartitionFilterStatistics::MinMaxPolicy;
	REQUIRE(binding.CheckRows(*con.context, partition, Policy::REQUIRE_EXACT) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(partition.requested == vector<idx_t> {1, 0});

	partition.exact = false;
	partition.requested.clear();
	REQUIRE(binding.CheckRows(*con.context, partition, Policy::REQUIRE_EXACT) ==
	        FilterPropagateResult::NO_PRUNING_POSSIBLE);
	REQUIRE(partition.requested.empty());
	REQUIRE(binding.CheckRows(*con.context, partition, Policy::ALLOW_BOUNDS) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(partition.requested == vector<idx_t> {1, 0});
	partition.available = false;
	REQUIRE(binding.CheckRows(*con.context, partition, Policy::ALLOW_BOUNDS) ==
	        FilterPropagateResult::NO_PRUNING_POSSIBLE);

	partition.available = true;
	auto reverse = InputComparison(ExpressionType::COMPARE_LESSTHAN, 1, 0);
	PartitionFilterStatistics reversed(*reverse, get, array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	REQUIRE(reversed.CheckRows(*con.context, partition, Policy::ALLOW_BOUNDS) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	columns[1] = columns[0];
	auto not_equal = InputComparison(ExpressionType::COMPARE_NOTEQUAL, 0, 1);
	PartitionFilterStatistics repeated(*not_equal, get,
	                                   array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	partition.requested.clear();
	REQUIRE(repeated.CheckRows(*con.context, partition, Policy::ALLOW_BOUNDS) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(partition.requested == vector<idx_t> {1, 1});

	// A unary predicate uses the same binding and one statistics request.
	auto unary = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                               make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                               make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	vector<ProjectionIndex> one_column {ProjectionIndex(0)};
	PartitionFilterStatistics one(*unary, get, array_ptr<const ProjectionIndex>(one_column.data(), one_column.size()));
	partition.requested.clear();
	REQUIRE(one.CheckRows(*con.context, partition, Policy::ALLOW_BOUNDS) == FilterPropagateResult::FILTER_ALWAYS_TRUE);
	REQUIRE(partition.requested == vector<idx_t> {1});
}

TEST_CASE("Optional filter statistics separate pruning evidence from row truth",
          "[optimizer][partition_filter_statistics]") {
	DuckDB db;
	Connection con(db);
	auto stats = BaseStatistics::FromConstant(Value::INTEGER(3));
	auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                                   make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	auto hint = CreateOptionalFilterExpression(predicate->Copy(), LogicalType::INTEGER);
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*hint, stats) == FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(ExpressionFilter::CheckRowStatistics(*con.context, *hint, stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	auto adaptive = CreateSelectivityOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER, 0.9f, 6);
	REQUIRE(ExpressionFilter::CheckRowStatistics(*con.context, *adaptive, stats) ==
	        FilterPropagateResult::NO_PRUNING_POSSIBLE);
}

TEST_CASE("Optional filter recognition does not depend on binder identity",
          "[optimizer][partition_filter_statistics]") {
	for (bool adaptive : {false, true}) {
		INFO(adaptive);
		auto predicate =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(42));
		auto expression =
		    adaptive ? CreateSelectivityOptionalFilterExpression(predicate->expr->Copy(), LogicalType::INTEGER, 0.5f, 6)
		             : CreateOptionalFilterExpression(predicate->expr->Copy(), LogicalType::INTEGER);
		auto &function = expression->Cast<BoundFunctionExpression>();
		// The protected name and bind data identify the bound hint, independently of a module-local binder address.
		function.FunctionMutable().SetBindCallback(nullptr);
		REQUIRE(ExpressionFilter::IsRootOptionalExpression(*expression));
		REQUIRE(ExpressionFilter::IsPruningOnlyExpression(*expression) == !adaptive);
		auto child = ExpressionFilter::GetOptionalFilterChild(*expression);
		REQUIRE(child);
		REQUIRE(child->Equals(*predicate->expr));

		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL));
		auto without_data = make_uniq<BoundFunctionExpression>(function.Function(), std::move(arguments), nullptr);
		REQUIRE_FALSE(ExpressionFilter::IsRootOptionalExpression(*without_data));
		REQUIRE_FALSE(ExpressionFilter::IsPruningOnlyExpression(*without_data));
		REQUIRE_FALSE(ExpressionFilter::GetOptionalFilterChild(*without_data));
	}
	auto empty_hint = CreateOptionalFilterExpression(nullptr, LogicalType::INTEGER);
	REQUIRE(ExpressionFilter::IsPruningOnlyExpression(*empty_hint));
	REQUIRE_FALSE(ExpressionFilter::GetOptionalFilterChild(*empty_hint));
}

TEST_CASE("Partition filter statistics validate value types independently of collation",
          "[optimizer][partition_filter_statistics]") {
	DuckDB db;
	Connection con(db);
	TableFunction function("partition_filter_test", {}, nullptr);
	LogicalGet get(TableIndex(42), BoundTableFunction(function), nullptr, {LogicalType::VARCHAR}, {"s"});
	get.SetColumnIds({ColumnIndex(0)});
	vector<ProjectionIndex> columns {ProjectionIndex(0)};
	auto predicate = ExpressionFilter::CreateNullCheckExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR_COLLATION("nocase"), 0ULL),
	    ExpressionType::OPERATOR_IS_NOT_NULL);
	PartitionFilterStatistics binding(*predicate, get,
	                                  array_ptr<const ProjectionIndex>(columns.data(), columns.size()));
	FilterTestPartition partition;
	partition.statistics.push_back(BaseStatistics::FromConstant(Value("A")));
	REQUIRE(binding.CheckRows(*con.context, partition, PartitionFilterStatistics::MinMaxPolicy::ALLOW_BOUNDS) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	// A provider returning statistics for a different value type cannot prove row truth.
	partition.statistics[0] = BaseStatistics::FromConstant(Value::INTEGER(1));
	REQUIRE(binding.CheckRows(*con.context, partition, PartitionFilterStatistics::MinMaxPolicy::ALLOW_BOUNDS) ==
	        FilterPropagateResult::NO_PRUNING_POSSIBLE);
#ifndef DUCKDB_CRASH_ON_ASSERT
	auto wrong_type = ExpressionFilter::CreateNullCheckExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), ExpressionType::OPERATOR_IS_NOT_NULL);
	REQUIRE_THROWS_MATCHES(
	    PartitionFilterStatistics(*wrong_type, get, array_ptr<const ProjectionIndex>(columns.data(), columns.size())),
	    std::exception, ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("input type")));
#endif
}

TEST_CASE("NULL filter constants preserve min and max bounds", "[optimizer][partition_filter_statistics]") {
	for (const Value &value : {Value::INTEGER(1), Value::DATE(2020, 1, 1)}) {
		for (ExpressionType comparison :
		     {ExpressionType::COMPARE_LESSTHAN, ExpressionType::COMPARE_GREATERTHANOREQUALTO,
		      ExpressionType::COMPARE_EQUAL}) {
			BaseStatistics stats = BaseStatistics::FromConstant(value);
			auto filter = ExpressionFilter::CreateComparisonFilter(comparison, Value(value.type()));
			StatisticsPropagator::UpdateFilterStatistics(stats, *filter);
			CHECK(NumericStats::Min(stats) == value);
			CHECK(NumericStats::Max(stats) == value);
		}
	}
}

TEST_CASE("TIMETZ filters preserve raw min and max bounds", "[optimizer][partition_filter_statistics]") {
	// SQL comparisons use timetz_byte_comparable. Exercise the raw column filter directly.
	const Value minimum = Value("05:00:00+00").DefaultCastAs(LogicalType::TIME_TZ);
	const Value maximum = Value("14:00:00+08").DefaultCastAs(LogicalType::TIME_TZ);
	BaseStatistics stats = NumericStats::CreateUnknown(LogicalType::TIME_TZ);
	NumericStats::SetMin(stats, minimum);
	NumericStats::SetMax(stats, maximum);

	// Both endpoints are inside (04:00, 08:00) UTC, despite their local clock times.
	auto lower = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN,
	                                                      Value("07:00:00+03").DefaultCastAs(LogicalType::TIME_TZ));
	auto upper = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN,
	                                                      Value("08:00:00+00").DefaultCastAs(LogicalType::TIME_TZ));
	StatisticsPropagator::UpdateFilterStatistics(stats, *lower);
	StatisticsPropagator::UpdateFilterStatistics(stats, *upper);
	CHECK(NumericStats::Min(stats) == minimum);
	CHECK(NumericStats::Max(stats) == maximum);
}

TEST_CASE("Complete scan filter traversal includes mapped hints", "[optimizer][partition_filter_statistics]") {
	TableFilterSet filters;
	filters.PushFilter(
	    ExpressionFilter::CreateOptionalFilter(InputComparison(ExpressionType::COMPARE_LESSTHAN, 0, 1),
	                                           vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(0)}));
	REQUIRE(filters.HasFilters());
	REQUIRE(filters.ColumnFilterCount() == 0);
	idx_t column_entries = 0;
	for (const auto &entry : filters.ColumnFilters()) {
		(void)entry;
		column_entries++;
	}
	REQUIRE(column_entries == 0);
	idx_t all_entries = 0;
	filters.VisitFilters([&](const TableFilter &, array_ptr<const ProjectionIndex> inputs) {
		all_entries++;
		REQUIRE(inputs.size() == 2);
		REQUIRE(inputs[0] == ProjectionIndex(2));
		REQUIRE(inputs[1] == ProjectionIndex(0));
	});
	REQUIRE(all_entries == 1);
	const auto &constant_filters = filters;
	REQUIRE_FALSE(constant_filters.ColumnFilters().begin() != constant_filters.ColumnFilters().end());
	auto copy = filters.Copy();
	REQUIRE(copy->Equals(filters));
	filters.ClearFilters();
	REQUIRE_FALSE(filters.HasFilters());
	REQUIRE(copy->HasFilters());
	filters.PushFilter(make_uniq<ExpressionFilter>(InputComparison(ExpressionType::COMPARE_LESSTHAN, 0, 1),
	                                               vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	REQUIRE(filters.HasFilters());
	all_entries = 0;
	filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> inputs) {
		all_entries++;
		REQUIRE_FALSE(ExpressionFilter::IsOptionalFilter(entry));
		REQUIRE(inputs.size() == 2);
		REQUIRE(inputs[0] == ProjectionIndex(0));
		REQUIRE(inputs[1] == ProjectionIndex(1));
	});
	REQUIRE(all_entries == 1);
}

TEST_CASE("GET statistics do not use optional pruning evidence as row truth",
          "[optimizer][partition_filter_statistics]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE hint_input(a INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO hint_input VALUES (1), (2), (3)"));
	con.BeginTransaction();
	for (const string kind :
	     {"pruning_false", "adaptive_false", "pruning_true", "required_false", "mixed", "redundant_required"}) {
		INFO(kind);
		Parser parser(*con.context);
		parser.ParseQuery("SELECT a FROM hint_input");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		while (planner.plan->type != LogicalOperatorType::LOGICAL_GET) {
			REQUIRE(planner.plan->children.size() == 1);
			auto child = std::move(planner.plan->children[0]);
			planner.plan = std::move(child);
		}
		auto &get = planner.plan->Cast<LogicalGet>();
		REQUIRE(get.GetColumnIds().size() == 1);
		auto stats =
		    StatisticsPropagator::GetColumnStatistics(*con.context, get, get.GetColumnIndex(ProjectionIndex(0)));
		REQUIRE(stats);
		REQUIRE(NumericStats::Min(*stats) == Value::INTEGER(1));
		REQUIRE(NumericStats::Max(*stats) == Value::INTEGER(3));
		auto predicate = BoundComparisonExpression::Create(
		    kind == "pruning_true" ? ExpressionType::COMPARE_GREATERTHANOREQUALTO : ExpressionType::COMPARE_LESSTHAN,
		    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
		    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
		if (kind == "adaptive_false") {
			predicate = CreateSelectivityOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER, 0.9f, 6);
		} else if (kind != "required_false") {
			predicate = CreateOptionalFilterExpression(std::move(predicate), LogicalType::INTEGER);
		}
		auto original = predicate->Copy();
		if (kind == "mixed" || kind == "redundant_required") {
			auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
			conjunction->GetChildrenMutable().push_back(std::move(predicate));
			conjunction->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
			    kind == "mixed" ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_GREATERTHANOREQUALTO,
			    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(kind == "mixed" ? 3 : 0))));
			predicate = std::move(conjunction);
			if (kind == "mixed") {
				original = predicate->Copy();
			}
		}
		get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(predicate)));
		Optimizer optimizer(*planner.binder, *con.context);
		StatisticsPropagator propagator(optimizer, planner.plan);
		propagator.PropagateStatistics(planner.plan);
		if (kind == "required_false") {
			REQUIRE(planner.plan->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT);
			continue;
		}
		REQUIRE(planner.plan->type == LogicalOperatorType::LOGICAL_GET);
		const auto &filters = planner.plan->Cast<LogicalGet>().table_filters;
		REQUIRE(filters.HasFilters() == (kind != "pruning_true"));
		if (filters.HasFilters()) {
			const auto &retained = filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>();
			REQUIRE(retained.expr->Equals(*original));
		}
	}
	con.Rollback();
}

TEST_CASE("Unfiltered GET retains raw column statistics across collation", "[optimizer][partition_filter_statistics]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	for (const auto &type :
	     vector<LogicalType> {LogicalType::VARCHAR, LogicalType::VARCHAR_COLLATION("nocase"), LogicalType::INTEGER}) {
		INFO(type.ToString());
		Parser parser(*con.context);
		parser.ParseQuery("SELECT 1");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		TableFunction function("raw_statistics_test", {}, nullptr);
		function.statistics = [](ClientContext &, auto, column_t) {
			return BaseStatistics::FromConstant(Value("A")).ToUnique();
		};
		auto get = make_uniq<LogicalGet>(TableIndex(42), BoundTableFunction(function), nullptr,
		                                 vector<LogicalType> {type}, vector<Identifier> {"s"});
		get->SetColumnIds({ColumnIndex(0)});
		planner.plan = std::move(get);
		Optimizer optimizer(*planner.binder, *con.context);
		StatisticsPropagator propagator(optimizer, planner.plan);
		propagator.PropagateStatistics(planner.plan);
		auto statistics = propagator.GetStatisticsMap();
		auto entry = statistics.find(ColumnBinding(TableIndex(42), ProjectionIndex(0)));
		if (type == LogicalType::INTEGER) {
			// Incompatible value types must still be rejected.
			REQUIRE(entry == statistics.end());
		} else {
			REQUIRE(entry != statistics.end());
			REQUIRE(entry->second->GetType() == LogicalType::VARCHAR);
			REQUIRE_FALSE(entry->second->CanHaveNull());
		}
	}
	con.Rollback();
}
