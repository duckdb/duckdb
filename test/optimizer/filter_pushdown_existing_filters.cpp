#include "catch.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"
#include "vector_buffer_lifetime.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/common/in_clause.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

using namespace duckdb;

TEST_CASE("Mapped optional predicates prune but do not filter rows", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	auto optional_expression = [](unique_ptr<Expression> predicate) {
		auto filter = ExpressionFilter::CreateOptionalFilter(
		    std::move(predicate), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
		return std::move(filter->expr);
	};
	auto comparison = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
	auto optional = optional_expression(comparison->Copy());
	vector<BaseStatistics> stats;
	stats.push_back(BaseStatistics::FromConstant(Value::INTEGER(3)));
	stats.push_back(BaseStatistics::FromConstant(Value::INTEGER(1)));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*optional,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	auto reordered = optional_expression(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL)));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*reordered,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	// Fresh construction shares repeated inputs, preserving first-use order and unused declared columns.
	auto shared_input = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	shared_input->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL)));
	shared_input->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0))));
	auto expected = shared_input->Copy();
	auto shared_filter = ExpressionFilter::CreateOptionalFilter(
	    std::move(shared_input), vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(0), ProjectionIndex(1)});
	auto &shared_function = shared_filter->expr->Cast<BoundFunctionExpression>();
	REQUIRE(shared_function.GetChildren().size() == 2);
	REQUIRE(shared_function.GetChildren()[0]->Cast<BoundReferenceExpression>().Index() == 1);
	REQUIRE(shared_function.GetChildren()[1]->Cast<BoundReferenceExpression>().Index() == 0);
	REQUIRE(shared_filter->GetColumnIndexes().size() == 3);
	REQUIRE(ExpandOptionalFilterExpression(shared_function)->Equals(*expected));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*shared_filter->expr,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
#ifndef DUCKDB_CRASH_ON_ASSERT
	// InternalException aborts instead of throwing in crash-on-assert builds.
	auto conflicting = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	for (const auto &value : {Value::INTEGER(0), Value::BIGINT(0)}) {
		conflicting->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(value.type(), 0ULL),
		    make_uniq<BoundConstantExpression>(value)));
	}
	REQUIRE_THROWS_MATCHES(
	    optional_expression(std::move(conflicting)), std::exception,
	    ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("references have conflicting types")));
#endif
	auto repeated = optional_expression(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)));
	// An existing wrapper can reuse one actual input in multiple argument positions.
	repeated->Cast<BoundFunctionExpression>().GetChildrenMutable()[1] =
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*repeated,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	vector<optional_ptr<const BaseStatistics>> borrowed_stats {&stats[0], nullptr};
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(nullptr, *optional, borrowed_stats) ==
	        FilterPropagateResult::NO_PRUNING_POSSIBLE);
	vector<optional_ptr<const BaseStatistics>> empty_stats;
	auto constant = optional_expression(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(nullptr, *constant, empty_stats) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	auto row_expression = optional->Copy();
	ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
	    row_expression, [&](BoundReferenceExpression &, unique_ptr<Expression> &slot) {
		    slot = make_uniq<BoundConstantExpression>(Value(LogicalType::INTEGER));
	    });
	REQUIRE(ExpressionExecutor::EvaluateScalar(*con.context, *row_expression).GetValue<bool>());

	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(std::move(optional),
	                                               vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}));
	// Repeated actual inputs must preserve the wrapper layout and explicit unused dependencies across serialization.
	filters.PushFilter(make_uniq<ExpressionFilter>(std::move(repeated),
	                                               vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	// Unary optional construction can reuse one argument multiple times inside its predicate.
	auto reused = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                                make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                                make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL));
	TableFilterSet reused_filter;
	reused_filter.PushFilter(
	    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(std::move(reused), LogicalType::INTEGER),
	                                vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	bound_parameter_map_t parameters;
	auto roundtrip = [&](const auto &original) {
		MemoryStream stream(Allocator::Get(*con.context));
		BinarySerializer::Serialize(original, stream);
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Set<ClientContext &>(*con.context);
		deserializer.Set<bound_parameter_map_t &>(parameters);
		deserializer.Begin();
		auto result = TableFilterSet::Deserialize(deserializer);
		deserializer.End();
		return result;
	};
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(optional_expression(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL)),
	                       std::exception,
	                       ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("reference is out of range")));
	auto malformed = filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().Copy();
	malformed->expr->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] =
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2ULL);
	REQUIRE_THROWS_MATCHES(
	    filters.PushFilter(std::move(malformed)), std::exception,
	    ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("reference does not match its scan inputs")));
#endif
	auto copy = roundtrip(filters);
	REQUIRE(filters.Equals(copy));
	auto reused_copy = roundtrip(reused_filter);
	REQUIRE(reused_filter.Equals(reused_copy));
	REQUIRE(ExpressionFilter::IsRootNonSelectivityOptionalFilter(*copy.GetMultiColumnFilters()[0]));

	// The old property stores raw predicates; normalize those to optional filters on read.
	struct LegacyMappedFilters {
		vector<unique_ptr<TableFilter>> filters;
		void Serialize(Serializer &serializer) const {
			serializer.WritePropertyWithDefault<map<ProjectionIndex, unique_ptr<TableFilter>>>(100, "filters", {});
			serializer.WritePropertyWithDefault(101, "multi_column_filters", filters);
		}
	};
	LegacyMappedFilters legacy;
	legacy.filters.push_back(make_uniq<ExpressionFilter>(
	    comparison->Copy(), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}));
	auto legacy_copy = roundtrip(legacy);
	REQUIRE(legacy_copy.GetMultiColumnFilters().size() == 1);
	REQUIRE(legacy_copy.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().Equals(
	    filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>()));

	LegacyMappedFilters invalid;
	invalid.filters.push_back(nullptr);
	REQUIRE_THROWS_MATCHES(
	    roundtrip(invalid), std::exception,
	    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("Expected an expression filter")));
	invalid.filters[0] = make_uniq<LegacyConstantFilter>(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1));
	REQUIRE_THROWS_MATCHES(
	    roundtrip(invalid), std::exception,
	    ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("Expected an expression filter")));
	invalid.filters[0] =
	    make_uniq<ExpressionFilter>(nullptr, vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	REQUIRE_THROWS_MATCHES(roundtrip(invalid), std::exception,
	                       ExceptionMatches(ExceptionType::SERIALIZATION, Catch::Contains("Missing expression")));

	for (bool has_input : {false, true}) {
		TableFilterSet empty_filters;
		auto empty =
		    has_input ? CreateOptionalFilterExpression(nullptr, LogicalType::INTEGER) : optional_expression(nullptr);
		empty_filters.PushFilter(make_uniq<ExpressionFilter>(
		    std::move(empty), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}));
		auto empty_copy = roundtrip(empty_filters);
		REQUIRE(empty_filters.Equals(empty_copy));
		auto &empty_expression = *empty_copy.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr;
		REQUIRE_FALSE(ExpressionFilter::GetOptionalFilterChild(empty_expression.Cast<BoundFunctionExpression>()));
		REQUIRE(ExpressionFilter::CheckExpressionStatistics(
		            empty_expression, array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
		        FilterPropagateResult::NO_PRUNING_POSSIBLE);
	}

	// The scalar function's own serialization must also retain multiple argument types and positions.
	auto &expression = *filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr;
	MemoryStream expression_stream(Allocator::Get(*con.context));
	BinarySerializer::Serialize(expression, expression_stream);
	expression_stream.Rewind();
	auto expression_copy = BinaryDeserializer::Deserialize<Expression>(expression_stream, *con.context, parameters);
	REQUIRE(expression.Equals(*expression_copy));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*expression_copy,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);

	// Scan initialization resolves argument and column mappings without changing the optional plan filters.
	vector<StorageIndex> scan_columns {StorageIndex(11), StorageIndex(7)};
	TableScanState scan_state;
	auto &scan_filters = scan_state.GetFilterInfo();
	scan_state.Initialize(scan_columns, *con.context, filters);
	auto &prepared = scan_filters.GetPruningFilters();
	REQUIRE(prepared.size() == 2);
	REQUIRE(prepared[0].column_ids == vector<StorageIndex> {StorageIndex(7), StorageIndex(11)});
	REQUIRE(prepared[1].column_ids == scan_columns);
	REQUIRE(prepared[0].expression->Equals(*comparison));
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*prepared[1].expression,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_FALSE);
	REQUIRE(filters.Equals(copy));
	// Reusing the scan with new hints must not retain a predicate from its previous initialization.
	TableFilterSet replacement;
	replacement.PushFilter(make_uniq<ExpressionFilter>(
	    reordered->Copy(), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	scan_state.Initialize(scan_columns, *con.context, replacement);
	auto &replaced = scan_filters.GetPruningFilters();
	REQUIRE(replaced.size() == 1);
	REQUIRE(replaced[0].column_ids == scan_columns);
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*replaced[0].expression,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);

	// Execution-owned preparation is shared, while each reader keeps independent mutable filter state.
	filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN,
	                                                                                Value::INTEGER(0)));
	TableScanInput execution_input(scan_columns, filters);
	weak_ptr<const PreparedScanFilters> preparation_lifetime(execution_input.GetPreparedFilters());
	TableScanState first;
	TableScanState second;
	first.Initialize(execution_input, *con.context);
	second.Initialize(execution_input, *con.context);
	auto &first_filters = first.GetFilterInfo();
	auto &second_filters = second.GetFilterInfo();
	REQUIRE(&first_filters.GetPruningFilters() == &second_filters.GetPruningFilters());
	REQUIRE(first.GetColumnIds() == scan_columns);
	REQUIRE(second.GetColumnIds() == scan_columns);
	REQUIRE(first_filters.GetPruningFilters()[0].expression.get() ==
	        execution_input.GetPreparedFilters()->pruning_filters[0].expression.get());
	REQUIRE(execution_input.GetPreparedFilters().use_count() == 3);
	first_filters.SetFilterAlwaysTrue(0);
	REQUIRE_FALSE(first_filters.HasActiveSingleColumnFilters());
	REQUIRE(second_filters.HasActiveSingleColumnFilters());
	execution_input = TableScanInput();
	REQUIRE_FALSE(preparation_lifetime.expired());
	REQUIRE(second_filters.GetPruningFilters().size() == 2);
	// A new execution has its own final filter set. Reinitializing one reader must not change another.
	first.Initialize(scan_columns, *con.context, replacement);
	REQUIRE_FALSE(preparation_lifetime.expired());
	REQUIRE(first_filters.GetPruningFilters().size() == 1);
	REQUIRE(second_filters.GetPruningFilters().size() == 2);
	REQUIRE(ExpressionFilter::CheckExpressionStatistics(*first_filters.GetPruningFilters()[0].expression,
	                                                    array_ptr<const BaseStatistics>(stats.data(), stats.size())) ==
	        FilterPropagateResult::FILTER_ALWAYS_TRUE);
	first.Initialize(scan_columns);
	REQUIRE(first_filters.GetPruningFilters().empty());
	REQUIRE(first_filters.GetFilterList().empty());
	REQUIRE_FALSE(first_filters.HasActiveSingleColumnFilters());
	REQUIRE_FALSE(first_filters.ColumnHasFilters(0));
	REQUIRE_FALSE(first_filters.GetAdaptiveFilter());
	REQUIRE(second_filters.HasActiveSingleColumnFilters());
	REQUIRE(second_filters.GetPruningFilters().size() == 2);
	second.Initialize(scan_columns);
	REQUIRE(preparation_lifetime.expired());
	// The same predicates with a different projection must receive their own storage binding.
	vector<StorageIndex> reversed_columns {StorageIndex(7), StorageIndex(11)};
	first.Initialize(TableScanInput(reversed_columns, filters), *con.context);
	REQUIRE(first.GetColumnIds() == reversed_columns);
	REQUIRE(first.GetFilterInfo().GetPruningFilters()[0].column_ids == scan_columns);
	REQUIRE_FALSE(con.Query("CREATE TABLE mapped_hint_types(a DOUBLE, unused INTEGER)")->HasError());
	auto plan_mapped_hint = [&](const LogicalType &type, Value value) {
		Parser parser(*con.context);
		parser.ParseQuery("SELECT a, unused FROM mapped_hint_types");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto &get = planner.plan->children[0]->Cast<LogicalGet>();
		auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
		                                                   make_uniq<BoundReferenceExpression>(type, 0ULL),
		                                                   make_uniq<BoundConstantExpression>(std::move(value)));
		get.table_filters.PushFilter(ExpressionFilter::CreateOptionalFilter(
		    std::move(predicate), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
		PhysicalPlanGenerator generator(*con.context);
		return generator.Plan(std::move(planner.plan));
	};
	REQUIRE(plan_mapped_hint(LogicalType::DOUBLE, Value::DOUBLE(42)));
#ifndef DUCKDB_CRASH_ON_ASSERT
	REQUIRE_THROWS_MATCHES(
	    plan_mapped_hint(LogicalType::INTEGER, Value::INTEGER(42)), std::exception,
	    ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("input type does not match its scan column")));
#endif
	con.Rollback();
}

TEST_CASE("Native mapped filter readers share programs and own selections", "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(2), ProjectionIndex(0)}));
	vector<StorageIndex> columns {StorageIndex(11), StorageIndex(8), StorageIndex(7)};
	TableScanInput execution_input(columns, filters);
	weak_ptr<const PreparedScanFilters> lifetime(execution_input.GetPreparedFilters());
	REQUIRE(execution_input.GetPreparedFilters()->row_expression);
	REQUIRE(execution_input.GetPreparedFilters()->pruning_filters.size() == 1);
	REQUIRE(execution_input.GetPreparedFilters()->pruning_filters[0].column_ids ==
	        vector<StorageIndex> {StorageIndex(7), StorageIndex(11)});
	TableScanState first;
	TableScanState second;
	first.Initialize(execution_input, *con.context);
	second.Initialize(execution_input, *con.context);
	auto &first_filters = first.GetFilterInfo();
	auto &second_filters = second.GetFilterInfo();
	REQUIRE(first_filters.HasMultiColumnRowFilters());
	REQUIRE_FALSE(first_filters.HasActiveSingleColumnFilters());
	REQUIRE(&first_filters.GetPruningFilters() == &second_filters.GetPruningFilters());
	execution_input = TableScanInput();
	REQUIRE_FALSE(lifetime.expired());

	vector<Value> left {Value::INTEGER(5),           Value::INTEGER(5), Value::INTEGER(3),
	                    Value(LogicalType::INTEGER), Value::INTEGER(5), Value::INTEGER(10)};
	vector<Value> right {Value::INTEGER(1), Value::INTEGER(7),           Value::INTEGER(1),
	                     Value::INTEGER(2), Value(LogicalType::INTEGER), Value::INTEGER(1)};
	for (idx_t offset = 0; offset < left.size(); offset += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, left.size() - offset);
		DataChunk input;
		input.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER});
		vector<idx_t> expected;
		SelectionVector rejected(count);
		idx_t rejected_count = 0;
		for (idx_t i = 0; i < count; i++) {
			const auto row = offset + i;
			input.data[0].Append(left[row]);
			input.data[1].Append(Value::INTEGER(99));
			input.data[2].Append(right[row]);
			if (row == 0 || row == 2 || row == 5) {
				expected.push_back(i);
			} else {
				rejected.set_index(rejected_count++, i);
			}
		}
		SelectionVector selected;
		REQUIRE(first_filters.SelectRows(input, selected, count) == expected.size());
		SelectionVector reversed(count);
		for (idx_t i = 0; i < count; i++) {
			reversed.set_index(i, count - i - 1);
		}
		REQUIRE(second_filters.SelectRows(input, reversed, count) == expected.size());
		for (idx_t i = 0; i < expected.size(); i++) {
			REQUIRE(selected.get_index(i) == expected[i]);
			REQUIRE(reversed.get_index(i) == expected[expected.size() - i - 1]);
		}
		SelectionVector prefix;
		const auto prefix_count = expected.size() - (!expected.empty() && expected.back() == count - 1 ? 1 : 0);
		REQUIRE(second_filters.SelectRows(input, prefix, count - 1) == prefix_count);
		for (idx_t i = 0; i < prefix_count; i++) {
			REQUIRE(prefix.get_index(i) == expected[i]);
		}
		SelectionVector full;
		REQUIRE(second_filters.SelectRows(input, full, count) == expected.size());
		for (idx_t i = 0; i < expected.size(); i++) {
			REQUIRE(full.get_index(i) == expected[i]);
			REQUIRE(selected.get_index(i) == expected[i]);
		}
		REQUIRE(second_filters.SelectRows(input, full, expected.size()) == expected.size());
		for (idx_t i = 0; i < expected.size(); i++) {
			REQUIRE(full.get_index(i) == expected[i]);
		}
		REQUIRE(second_filters.SelectRows(input, rejected, rejected_count) == 0);
		REQUIRE(input.size() == count);
		for (idx_t i = 0; i < count; i++) {
			REQUIRE(Value::NotDistinctFrom(input.GetValue(0, i), left[offset + i]));
			REQUIRE(Value::NotDistinctFrom(input.GetValue(2, i), right[offset + i]));
		}
	}
	first.Initialize(columns);
	REQUIRE_FALSE(first_filters.HasMultiColumnRowFilters());
	REQUIRE_FALSE(lifetime.expired());
	// The second reader still runs the shared program after the first released it.
	const auto select_pair = [&](idx_t first_row, idx_t second_row, idx_t expected_count) {
		DataChunk input;
		input.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER});
		for (const auto row : {first_row, second_row}) {
			input.data[0].Append(left[row]);
			input.data[1].Append(Value::INTEGER(99));
			input.data[2].Append(right[row]);
		}
		SelectionVector descending(2);
		descending.set_index(0, 1);
		descending.set_index(1, 0);
		REQUIRE(second_filters.SelectRows(input, descending, 2) == expected_count);
		if (expected_count == 2) {
			REQUIRE(descending.get_index(0) == 1);
			REQUIRE(descending.get_index(1) == 0);
		}
	};
	select_pair(0, 2, 2);
	select_pair(1, 4, 0);
	second.Initialize(columns);
	REQUIRE_FALSE(second_filters.HasMultiColumnRowFilters());
	REQUIRE(lifetime.expired());
	con.Rollback();
}

TEST_CASE("Mapped filter selections keep emitted chunks stable across reader reuse", "[storage][filter_pushdown]") {
	const auto row_count = MinValue<idx_t>(4, STANDARD_VECTOR_SIZE);
	const auto selected_count = row_count / 2;
	DuckDB db;
	Connection con(db);
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	TableScanState reader;
	reader.Initialize({StorageIndex(0), StorageIndex(1), StorageIndex(2)}, *con.context, &filters);
	DataChunk first;
	DataChunk second;
	DataChunk retained;
	const vector<LogicalType> types(3, LogicalType::INTEGER);
	first.Initialize(*con.context, types);
	second.Initialize(*con.context, types);
	retained.Initialize(*con.context, types);
	for (idx_t i = 0; i < row_count; i++) {
		first.data[0].Append(Value::INTEGER(0));
		first.data[1].Append(Value::INTEGER(i % 2));
		first.data[2].Append(Value::INTEGER(10 + i));
		second.data[0].Append(Value::INTEGER(0));
		second.data[1].Append(Value::INTEGER((i + 1) % 2));
		second.data[2].Append(Value::INTEGER(20 + i));
	}
	first.CheckCardinality(row_count);
	second.CheckCardinality(row_count);
	SelectionVector selected;
	REQUIRE(reader.GetFilterInfo().SelectRows(first, selected, row_count) == selected_count);
	retained.Reference(first);
	retained.Slice(selected, selected_count);
	selected.Initialize(nullptr);
	REQUIRE(retained.GetValue(2, 0) == Value::INTEGER(10));
	REQUIRE(retained.GetValue(2, selected_count - 1) == Value::INTEGER(10 + row_count - 2));
	REQUIRE(reader.GetFilterInfo().SelectRows(second, selected, row_count) == selected_count);
	REQUIRE(selected.get_index(0) == 1);
	REQUIRE(selected.get_index(selected_count - 1) == row_count - 1);
	REQUIRE(retained.GetValue(2, 0) == Value::INTEGER(10));
	REQUIRE(retained.GetValue(2, selected_count - 1) == Value::INTEGER(10 + row_count - 2));
	reader.Initialize({StorageIndex(0)});
	REQUIRE(retained.GetValue(2, selected_count - 1) == Value::INTEGER(10 + row_count - 2));
}

TEST_CASE("Pooled mapped filter readers release input buffers before reuse", "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1)};
	TableScanInput execution_input(columns, filters);
	weak_ptr<const PreparedScanFilters> lifetime(execution_input.GetPreparedFilters());
	TableScanState reader;
	reader.Initialize(execution_input, *con.context);
	execution_input = TableScanInput();
	DataChunk input;
	input.Initialize(*con.context, {LogicalType::VARCHAR, LogicalType::VARCHAR});
	shared_ptr<bool> released;
	{
		// Use a separate buffer so the input chunk cache cannot keep the marker alive.
		Vector left(LogicalType::VARCHAR);
		left.Append(Value(string(64, 'x')));
		released = ObserveVectorBufferDestruction(left);
		input.data[0].Reference(left);
	}
	input.data[1].Reference(Value(LogicalType::VARCHAR), count_t(1));
	input.CheckCardinality(1);
	SelectionVector selection;
	REQUIRE(reader.GetFilterInfo().SelectRows(input, selection, 1) == 0);
	input.Destroy();
	// The NULL short-circuit leaves the left argument in the evaluator.
	REQUIRE_FALSE(*released);
	reader.ReleasePins();
	REQUIRE(*released);
	reader.ReleasePins();
	REQUIRE_FALSE(lifetime.expired());
	REQUIRE(reader.GetFilterInfo().HasMultiColumnRowFilters());

	for (idx_t offset = 0; offset < 3; offset += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 3 - offset);
		input.Initialize(*con.context, {LogicalType::VARCHAR, LogicalType::VARCHAR});
		vector<idx_t> expected;
		for (idx_t i = 0; i < count; i++) {
			input.data[0].Append(Value("same"));
			input.data[1].Append(Value(offset + i == 1 ? "different" : "same"));
			if (offset + i != 1) {
				expected.push_back(i);
			}
		}
		selection.Initialize(nullptr);
		REQUIRE(reader.GetFilterInfo().SelectRows(input, selection, count) == expected.size());
		for (idx_t i = 0; i < expected.size(); i++) {
			REQUIRE(selection.get_index(i) == expected[i]);
		}
		input.Destroy();
	}
	reader.ReleasePins();
	REQUIRE_FALSE(lifetime.expired());
	reader.Initialize(columns);
	REQUIRE(lifetime.expired());
	con.Rollback();
}

TEST_CASE("Pooled mapped filter readers release scan predicate columns", "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET force_compression = 'uncompressed'"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE pooled_mapped AS SELECT i::VARCHAR AS a, i::VARCHAR AS b FROM range(19) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("pooled_mapped"));
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1)};
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	TableScanState reader;
	reader.Initialize(columns, *con.context, &filters);
	collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
	DataChunk chunk;
	chunk.Initialize(*con.context, table.GetStorage().GetTypes());
	REQUIRE(reader.table_state.Scan(transaction, chunk));
	REQUIRE(chunk.size() == MinValue<idx_t>(19, STANDARD_VECTOR_SIZE));
	auto released = ObserveVectorBufferDestruction(chunk.data[0]);
	chunk.Destroy();
	REQUIRE_FALSE(*released);
	reader.ReleasePins();
	REQUIRE(*released);
	con.Rollback();
}

TEST_CASE("Projected scans must validate ENUM elements in dropped LIST columns", "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	auto columns = con.Query("SELECT NULL::INTEGER, NULL::ENUM('a', 'b')[]");
	REQUIRE_NO_FAIL(*columns);
	const vector<idx_t> returned {0};
	ProjectedScanColumns projection(*con.context, columns->GetTypes(), returned);
	REQUIRE(projection.NeedsFullValidation());
}

TEST_CASE("Projected native scans skip unprojected columns with always-true filters", "[storage][filter_pushdown]") {
	const auto with_active_filter = GENERATE(false, true);
	const idx_t row_count = 2 * STANDARD_VECTOR_SIZE + 5;
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE skip_unprojected AS SELECT i::INTEGER AS a, (i % 7)::INTEGER AS b, "
	                          "(i % 10)::INTEGER AS c FROM range(" +
	                          to_string(row_count) + ") r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("skip_unprojected"));
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	auto &collection = *table.GetStorage().GetRowGroupCollection();

	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1), StorageIndex(2)};
	TableFilterSet filters;
	auto optional_pred = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(3));
	optional_pred->expr = CreateOptionalFilterExpression(std::move(optional_pred->expr), LogicalType::INTEGER);
	filters.PushFilter(ProjectionIndex(1), std::move(optional_pred));
	if (with_active_filter) {
		filters.PushFilter(ProjectionIndex(2), ExpressionFilter::CreateComparisonFilter(
		                                           ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5)));
	}

	TableScanState reader;
	reader.Initialize(columns, *con.context, &filters);
	collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
	REQUIRE(reader.GetFilterInfo().HasActiveSingleColumnFilters() == with_active_filter);

	const vector<idx_t> returned {0};
	ProjectedScanColumns projection(*con.context, table.GetStorage().GetTypes(), returned);
	DataChunk output;
	output.Initialize(*con.context, {LogicalType::INTEGER});

	auto row_group_node = reader.table_state.GetRowGroup();
	REQUIRE(row_group_node);
	auto &row_group = row_group_node->GetNode();
	ScanOptions options {TransactionData(transaction)};

	idx_t total_rows = 0;
	int64_t total_sum = 0;
	while (row_group.PrepareScan(options, reader.table_state)) {
		output.Reset();
		row_group.ProcessPreparedScan(options, reader.table_state, output, &projection);
		REQUIRE_FALSE(reader.table_state.column_scans[1].initialized);
		REQUIRE(reader.table_state.column_scans[1].offset_in_column ==
		        reader.table_state.vector_index * STANDARD_VECTOR_SIZE);
		if (!with_active_filter) {
			REQUIRE_FALSE(reader.table_state.column_scans[2].initialized);
			REQUIRE(reader.table_state.column_scans[2].offset_in_column ==
			        reader.table_state.vector_index * STANDARD_VECTOR_SIZE);
		}
		for (idx_t row = 0; row < output.size(); row++) {
			total_sum += output.GetValue(0, row).GetValue<int32_t>();
			total_rows++;
		}
	}

	idx_t expected_rows = 0;
	int64_t expected_sum = 0;
	for (idx_t i = 0; i < row_count; i++) {
		if (!with_active_filter || i % 10 < 5) {
			expected_rows++;
			expected_sum += NumericCast<int64_t>(i);
		}
	}
	REQUIRE(total_rows == expected_rows);
	REQUIRE(total_sum == expected_sum);
	con.Rollback();
}

TEST_CASE("Projected native scans do not skip unprojected columns with scan casts", "[storage][filter_pushdown]") {
	const auto with_active_filter = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE skip_cast (a INTEGER, s STRUCT(x VARCHAR), c INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO skip_cast VALUES (1, {'x': 'bad'}, 1), (2, {'x': '10'}, 10)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("skip_cast"));
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	auto &collection = *table.GetStorage().GetRowGroupCollection();

	ColumnIndex cast_col(1);
	cast_col.AddChildIndex(ColumnIndex(0));
	const LogicalType cast_type = LogicalType::INTEGER;
	cast_col.SetPushdownExtractType(table.GetStorage().GetTypes()[1], &cast_type);
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex::FromColumnIndex(cast_col), StorageIndex(2)};

	TableFilterSet filters;
	auto optional_pred = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1));
	optional_pred->expr = CreateOptionalFilterExpression(std::move(optional_pred->expr), LogicalType::INTEGER);
	filters.PushFilter(ProjectionIndex(1), std::move(optional_pred));
	if (with_active_filter) {
		filters.PushFilter(ProjectionIndex(2), ExpressionFilter::CreateComparisonFilter(
		                                           ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5)));
	}

	TableScanState reader;
	reader.Initialize(columns, *con.context, &filters);
	collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
	REQUIRE(reader.GetFilterInfo().HasActiveSingleColumnFilters() == with_active_filter);

	const vector<LogicalType> scanned_types {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER};
	const vector<idx_t> returned {0};
	ProjectedScanColumns projection(*con.context, scanned_types, returned);
	REQUIRE_FALSE(projection.NeedsFullValidation());
	DataChunk output;
	output.Initialize(*con.context, {LogicalType::INTEGER});

	auto row_group_node = reader.table_state.GetRowGroup();
	REQUIRE(row_group_node);
	auto &row_group = row_group_node->GetNode();
	ScanOptions options {TransactionData(transaction)};
	REQUIRE(row_group.PrepareScan(options, reader.table_state));
	REQUIRE_THROWS_MATCHES(row_group.ProcessPreparedScan(options, reader.table_state, output, &projection),
	                       std::exception,
	                       ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("Could not convert string")));
	con.Rollback();
}

TEST_CASE("Projected native scans disallow skipping unprojected columns with DISALLOW_UPDATES",
          "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE skip_disallow_updates (a INTEGER, b INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO skip_disallow_updates VALUES (1, 10), (2, 20)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	Connection writer(db);
	writer.BeginTransaction();
	REQUIRE_NO_FAIL(writer.Query("UPDATE skip_disallow_updates SET b = 99 WHERE a = 1"));

	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("skip_disallow_updates"));
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	auto &collection = *table.GetStorage().GetRowGroupCollection();

	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1)};
	TableFilterSet filters;
	auto optional_pred = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(10));
	optional_pred->expr = CreateOptionalFilterExpression(std::move(optional_pred->expr), LogicalType::INTEGER);
	filters.PushFilter(ProjectionIndex(1), std::move(optional_pred));

	TableScanState reader;
	reader.Initialize(columns, *con.context, &filters);
	collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
	REQUIRE_FALSE(reader.GetFilterInfo().HasActiveSingleColumnFilters());

	const vector<idx_t> returned {0};
	ProjectedScanColumns projection(*con.context, table.GetStorage().GetTypes(), returned);
	DataChunk output;
	output.Initialize(*con.context, {LogicalType::INTEGER});

	auto row_group_node = reader.table_state.GetRowGroup();
	REQUIRE(row_group_node);
	auto &row_group = row_group_node->GetNode();
	ScanOptions options {TransactionData(transaction)};
	options.update_type = UpdateScanType::DISALLOW_UPDATES;
	REQUIRE(row_group.PrepareScan(options, reader.table_state));
	REQUIRE_THROWS_MATCHES(row_group.ProcessPreparedScan(options, reader.table_state, output, &projection),
	                       std::exception,
	                       ExceptionMatches(ExceptionType::TRANSACTION, Catch::Contains("outstanding updates")));
	con.Rollback();
	writer.Rollback();
}

TEST_CASE("RowGroup::CheckZonemap evaluates rowid filters before column filters", "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE rowid_zonemap AS SELECT i::INTEGER AS a FROM range(100) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("rowid_zonemap"));
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	auto row_groups = collection.GetRowGroups();
	auto row_group = row_groups->GetRootSegment();
	REQUIRE(row_group);

	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(COLUMN_IDENTIFIER_ROW_ID)};
	TableFilterSet prune_filters;
	auto opt_filter = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1));
	opt_filter->expr = CreateOptionalFilterExpression(std::move(opt_filter->expr), LogicalType::INTEGER);
	prune_filters.PushFilter(ProjectionIndex(0), std::move(opt_filter));
	prune_filters.PushFilter(
	    ProjectionIndex(1),
	    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(1000)));
	TableScanState prune_reader;
	prune_reader.Initialize(columns, *con.context, &prune_filters);
	REQUIRE_FALSE(
	    row_group->GetNode().CheckZonemap(*con.context, prune_reader.GetFilterInfo(), row_group->GetRowStart()));
	// Rejecting on rowid returns before checking or marking column 0's optional filter.
	REQUIRE(prune_reader.GetFilterInfo().ColumnHasFilters(0));

	TableFilterSet keep_filters;
	auto keep_opt = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1));
	keep_opt->expr = CreateOptionalFilterExpression(std::move(keep_opt->expr), LogicalType::INTEGER);
	keep_filters.PushFilter(ProjectionIndex(0), std::move(keep_opt));
	keep_filters.PushFilter(ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(
	                                                ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::BIGINT(0)));
	TableScanState keep_reader;
	keep_reader.Initialize(columns, *con.context, &keep_filters);
	REQUIRE(row_group->GetNode().CheckZonemap(*con.context, keep_reader.GetFilterInfo(), row_group->GetRowStart()));
	REQUIRE_FALSE(keep_reader.GetFilterInfo().ColumnHasFilters(0));
	REQUIRE_FALSE(keep_reader.GetFilterInfo().ColumnHasFilters(1));
	con.Rollback();
}

TEST_CASE("Mapped scans preserve sampled rows and dense row numbers", "[storage][filter_pushdown]") {
	const auto sampled = GENERATE(false, true);
	const auto dense_row_number = GENERATE(false, true);
	const idx_t rejected_rows = 2 * STANDARD_VECTOR_SIZE;
	const idx_t row_count = 2 * rejected_rows + 3;
	const idx_t sample_count = STANDARD_VECTOR_SIZE + 3;
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE committed_mapped AS SELECT i, (i%17)::INTEGER AS a, "
	                          "(i%17 + CASE WHEN i<" +
	                          to_string(rejected_rows) +
	                          " THEN -1 ELSE 1 END)::INTEGER AS b "
	                          "FROM range(" +
	                          to_string(row_count) + ") r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("committed_mapped"));
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	vector<StorageIndex> columns {StorageIndex(dense_row_number ? COLUMN_IDENTIFIER_ROW_NUMBER : 0), StorageIndex(1),
	                              StorageIndex(2)};
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(2)}));
	SampleOptions sample(42);
	sample.method = SampleMethod::SYSTEM_SAMPLE;
	sample.is_percentage = false;
	sample.sample_size = Value::BIGINT(NumericCast<int64_t>(sample_count));
	auto scan = [&](bool pushdown) {
		TableScanState reader;
		reader.Initialize(columns, *con.context, pushdown ? &filters : nullptr, sampled ? &sample : nullptr, row_count);
		if (dense_row_number) {
			reader.table_state.row_number_base = 0;
		}
		collection.InitializeScan(con.context->GetContext(), reader.table_state, columns,
		                          pushdown ? &filters : nullptr);
		DataChunk chunk;
		chunk.Initialize(*con.context, {LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::INTEGER});
		vector<int64_t> result;
		idx_t read_count = 0;
		while (true) {
			chunk.Reset();
			// A transaction scan lets the row-number column independently disable early filtering.
			const auto has_rows = dense_row_number
			                          ? reader.table_state.Scan(transaction, chunk)
			                          : reader.table_state.Scan(chunk, TableScanType::TABLE_SCAN_COMMITTED_ROWS);
			if (!has_rows) {
				break;
			}
			read_count += chunk.size();
			for (idx_t row = 0; row < chunk.size(); row++) {
				const bool matches =
				    chunk.GetValue(1, row).GetValue<int32_t>() < chunk.GetValue(2, row).GetValue<int32_t>();
				if (pushdown) {
					REQUIRE(matches);
				}
				if (matches) {
					result.push_back(chunk.GetValue(0, row).GetValue<int64_t>());
				}
			}
		}
		if (!pushdown) {
			REQUIRE(read_count == (sampled ? sample_count : row_count));
		}
		return result;
	};
	auto reference = scan(false);
	REQUIRE_FALSE(reference.empty());
	if (dense_row_number && !sampled) {
		REQUIRE(reference.front() == NumericCast<int64_t>(rejected_rows + 1));
	}
	REQUIRE(scan(true) == reference);
	con.Rollback();
}

TEST_CASE("Committed scans report outstanding updates on rows rejected by a mapped filter",
          "[storage][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT i AS payload, i%7 AS a, i%7 AS b FROM range(2048) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	Connection writer(db);
	writer.BeginTransaction();
	REQUIRE_NO_FAIL(writer.Query("UPDATE t SET payload=42 WHERE payload=5"));

	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1), StorageIndex(2)};
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(2)}));
	TableScanState reader;
	reader.Initialize(columns, *con.context, &filters);
	collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
	DataChunk chunk;
	chunk.Initialize(*con.context, table.GetStorage().GetTypes());
	REQUIRE_THROWS_MATCHES(reader.table_state.Scan(chunk, TableScanType::TABLE_SCAN_COMMITTED_ROWS), std::exception,
	                       ExceptionMatches(ExceptionType::TRANSACTION, Catch::Contains("outstanding updates")));
	con.Rollback();
	writer.Rollback();
}

TEST_CASE("Scanned chunks retain their row selections across the next vector",
          "[storage][filter_pushdown][scan_filter_review]") {
	const auto pushdown = GENERATE(false, true);
	const auto sampled = GENERATE(false, true);
	if (!sampled && STANDARD_VECTOR_SIZE < 4) {
		return;
	}
	const idx_t row_count = 4 * STANDARD_VECTOR_SIZE + 3;
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET force_compression = 'uncompressed'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE retained_sample AS SELECT i, (i%17)::INTEGER AS a, "
	                          "(i%17+1)::INTEGER AS b FROM range(" +
	                          to_string(row_count) + ") r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	if (!sampled) {
		// Each vector deletes a different offset, so overwriting a shared buffer changes the retained rows.
		REQUIRE_NO_FAIL(con.Query("DELETE FROM retained_sample WHERE i IN (1, " + to_string(STANDARD_VECTOR_SIZE + 3) +
		                          ", " + to_string(2 * STANDARD_VECTOR_SIZE + 2) + ")"));
	}
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("retained_sample"));
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1), StorageIndex(2)};
	TableFilterSet filters;
	filters.PushFilter(make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(2)}));
	SampleOptions sample(42);
	sample.method = SampleMethod::SYSTEM_SAMPLE;
	sample.is_percentage = false;
	sample.sample_size = Value::BIGINT(STANDARD_VECTOR_SIZE + 3);
	TableScanState reader;
	reader.Initialize(columns, *con.context, pushdown ? &filters : nullptr, sampled ? &sample : nullptr, row_count);
	collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, pushdown ? &filters : nullptr);
	DataChunk first;
	DataChunk second;
	first.Initialize(*con.context, {LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::INTEGER});
	second.Initialize(*con.context, {LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::INTEGER});
	REQUIRE(reader.table_state.Scan(first, TableScanType::TABLE_SCAN_COMMITTED_ROWS));
	REQUIRE(first.size() > 0);
	REQUIRE(first.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR);
	vector<int64_t> retained;
	for (idx_t row = 0; row < first.size(); row++) {
		retained.push_back(first.GetValue(0, row).GetValue<int64_t>());
	}
	REQUIRE(reader.table_state.Scan(second, TableScanType::TABLE_SCAN_COMMITTED_ROWS));
	REQUIRE(second.size() > 0);
	REQUIRE(second.GetValue(0, 0).GetValue<int64_t>() > retained.back());
	if (!sampled) {
		REQUIRE(first.size() == STANDARD_VECTOR_SIZE - 1);
		REQUIRE(retained[1] == 2);
		REQUIRE(second.size() == STANDARD_VECTOR_SIZE - 1);
		REQUIRE(second.GetValue(0, 1).GetValue<int64_t>() == STANDARD_VECTOR_SIZE + 1);
		DataChunk third;
		third.Initialize(*con.context, first.GetTypes());
		REQUIRE(reader.table_state.Scan(third, TableScanType::TABLE_SCAN_COMMITTED_ROWS));
		REQUIRE(third.size() == STANDARD_VECTOR_SIZE - 1);
		REQUIRE(third.GetValue(0, 2).GetValue<int64_t>() == 2 * STANDARD_VECTOR_SIZE + 3);
		for (idx_t row = 0; row < second.size(); row++) {
			auto expected = STANDARD_VECTOR_SIZE + row + (row >= 3 ? 1 : 0);
			REQUIRE(second.GetValue(0, row).GetValue<int64_t>() == NumericCast<int64_t>(expected));
		}
	}
	for (idx_t row = 0; row < first.size(); row++) {
		REQUIRE(first.GetValue(0, row).GetValue<int64_t>() == retained[row]);
	}
	con.Rollback();
}

struct ScanFilterReadmissionInfo : TableFunctionInfo {
	bool accept = false;
	vector<vector<ProjectionIndex>> calls;
	bool mutate_rejected = false;
};

static bool RecordScanFilterReadmission(ClientContext &, const LogicalGet &get, Expression &expression) {
	auto &info = get.function.function_info->Cast<ScanFilterReadmissionInfo>();
	info.calls.emplace_back();
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expression, [&](const BoundColumnRefExpression &ref) {
		info.calls.back().push_back(ref.Binding().column_index);
	});
	if (info.mutate_rejected) {
		auto &comparison = expression.Cast<BoundFunctionExpression>();
		BoundComparisonExpression::RightMutable(comparison) = make_uniq<BoundConstantExpression>(Value::BIGINT(99));
	}
	return info.accept;
}

TEST_CASE("Extracted unary conjunctions retain declined expressions", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE declined_extract AS "
	                          "SELECT 99 AS dead, {'x': i, 'y': 1::BIGINT} AS s FROM range(3) r(i)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT dead, s.x, s.y FROM declined_extract");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto predicate = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	for (idx_t i = 1; i < 3; i++) {
		predicate->GetChildrenMutable().push_back(
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, planner.plan->expressions[i]->Copy(),
		                                      make_uniq<BoundConstantExpression>(Value::BIGINT(1))));
	}
	ProjectionIndex input(1);
	get.table_filters.PushFilter(input, make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                                        std::move(predicate), get, array_ptr<const ProjectionIndex>(&input, 1))));
	planner.plan->expressions.erase_at(0);
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	info->mutate_rejected = true;
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = RecordScanFilterReadmission;
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(info->calls == vector<vector<ProjectionIndex>> {{ProjectionIndex(0)}, {ProjectionIndex(1)}});
	REQUIRE_FALSE(get.table_filters.HasFilters());
	REQUIRE(get.GetColumnIds().size() == 2);
	REQUIRE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	REQUIRE(planner.plan->children[0]->type == LogicalOperatorType::LOGICAL_FILTER);
	REQUIRE(planner.plan->children[0]->expressions.size() == 2);
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(1));
	REQUIRE(result->Collection().GetValue(1, 0) == Value::BIGINT(1));
	con.Rollback();
}

TEST_CASE("Extracted unary STRUCT predicates require reader readmission", "[optimizer][filter_pushdown]") {
	const bool accept = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE extracted_filter AS "
	                          "SELECT 99 AS dead, {'x': i, 'y': 1::BIGINT} AS s, 7 AS a FROM range(3) r(i)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT dead, s.x, s.y FROM extracted_filter");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, planner.plan->expressions[1]->Copy(), planner.plan->expressions[2]->Copy());
	vector<ProjectionIndex> original_input {ProjectionIndex(1)};
	get.table_filters.PushFilter(ProjectionIndex(1),
	                             make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                                 std::move(predicate), get,
	                                 array_ptr<const ProjectionIndex>(original_input.data(), original_input.size()))));
	auto a = get.AddColumnId(2);
	get.table_filters.PushFilter(
	    a, ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0)));
	optional_ptr<const Expression> retained =
	    get.table_filters.GetFilterByColumnIndex(a).Cast<ExpressionFilter>().expr.get();
	planner.plan->expressions.erase_at(0);
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	info->accept = accept;
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = RecordScanFilterReadmission;
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(info->calls.size() == 1);
	REQUIRE(info->calls[0] == vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
	REQUIRE(get.GetColumnIds().size() == 3);
	REQUIRE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(2)).GetPrimaryIndex() == 2);
	REQUIRE(get.table_filters.GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>().expr.get() ==
	        retained.get());
	REQUIRE(get.table_filters.HasMultiColumnFilters() == accept);
	REQUIRE(planner.plan->children[0]->type ==
	        (accept ? LogicalOperatorType::LOGICAL_GET : LogicalOperatorType::LOGICAL_FILTER));
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(0));
	REQUIRE(result->Collection().GetValue(1, 0) == Value::BIGINT(1));
	con.Rollback();
}

TEST_CASE("Extract pushdown preserves unary filters before fallible siblings", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE guarded_extract AS "
	                          "SELECT {'x': 0, 'y': 1} AS s, {'z': 42} AS t, 'bad' AS b"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT s.x, s.y, t.z FROM guarded_extract");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto rejecting =
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, planner.plan->expressions[0]->Copy(),
	                                      planner.plan->expressions[1]->Copy());
	ProjectionIndex input(0);
	get.table_filters.PushFilter(input, make_uniq<ExpressionFilter>(ExpressionFilter::ToScanExpression(
	                                        std::move(rejecting), get, array_ptr<const ProjectionIndex>(&input, 1))));
	auto b = get.AddColumnId(2);
	auto fallible = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    BoundCastExpression::AddCastToType(
	        *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL), LogicalType::INTEGER),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	get.table_filters.PushFilter(b, make_uniq<ExpressionFilter>(std::move(fallible)));
	optional_ptr<const Expression> installed =
	    get.table_filters.GetFilterByColumnIndex(input).Cast<ExpressionFilter>().expr.get();
	planner.plan->expressions.erase_at(1);
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = RecordScanFilterReadmission;
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE_FALSE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	REQUIRE(get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr.get() ==
	        installed.get());
	REQUIRE_FALSE(get.table_filters.HasMultiColumnFilters());
	REQUIRE(info->calls.empty());
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 0);
	con.Rollback();
}

TEST_CASE("Stored hint layouts survive unrelated projection changes", "[optimizer][filter_pushdown]") {
	const bool callback_free = GENERATE(false, true);
	const bool variant = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	auto nested_value = variant ? "CAST({'z': 7} AS VARIANT)" : "{'z': 7}";
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE retained_layout AS SELECT 99 AS dead, {'x': i} AS s, " +
	                          string(nested_value) + " AS t, i AS a FROM range(3) r(i)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT dead, s.x, t.z FROM retained_layout");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto a = get.AddColumnId(3);
	auto expression = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL),
	                                                    make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	vector<ProjectionIndex> inputs {ProjectionIndex(1), a, a};
	get.table_filters.PushFilter(ExpressionFilter::CreateOptionalFilter(std::move(expression), std::move(inputs)));
	get.table_filters.PushFilter(
	    a, ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(2)));
	optional_ptr<const Expression> mapped =
	    get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr.get();
	optional_ptr<const Expression> unary =
	    get.table_filters.GetFilterByColumnIndex(a).Cast<ExpressionFilter>().expr.get();
	planner.plan->expressions.erase_at(0);
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = callback_free ? nullptr : RecordScanFilterReadmission;
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(info->calls.empty());
	REQUIRE(get.GetColumnIds().size() == 3);
	REQUIRE_FALSE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	auto &retained = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	REQUIRE(retained.expr.get() == mapped.get());
	REQUIRE(retained.GetColumnIndexes() ==
	        vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(2), ProjectionIndex(2)});
	REQUIRE(get.table_filters.GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>().expr.get() ==
	        unary.get());
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 2);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(0));
	con.Rollback();
}

TEST_CASE("Stored required scan layouts survive unrelated projection changes", "[optimizer][filter_pushdown]") {
	const bool callback_free = GENERATE(false, true);
	const bool variant = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	auto nested_value = variant ? "CAST({'z': 7} AS VARIANT)" : "{'z': 7}";
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE retained_layout AS SELECT 99 AS dead, {'x': i} AS s, " +
	                          string(nested_value) + " AS t, i AS a FROM range(3) r(i)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT dead, s.x, t.z FROM retained_layout");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto a = get.AddColumnId(3);
	auto expression = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                                    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 1ULL),
	                                                    make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	vector<ProjectionIndex> inputs {ProjectionIndex(1), a, a};
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(expression), std::move(inputs)));
	get.table_filters.PushFilter(
	    a, ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(2)));
	optional_ptr<const Expression> mapped =
	    get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>().expr.get();
	optional_ptr<const Expression> unary =
	    get.table_filters.GetFilterByColumnIndex(a).Cast<ExpressionFilter>().expr.get();
	planner.plan->expressions.erase_at(0);
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = callback_free ? nullptr : RecordScanFilterReadmission;
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(info->calls.empty());
	REQUIRE(get.GetColumnIds().size() == 3);
	REQUIRE_FALSE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	auto &retained = get.table_filters.GetMultiColumnFilters()[0]->Cast<ExpressionFilter>();
	REQUIRE(retained.expr.get() == mapped.get());
	REQUIRE(retained.GetColumnIndexes() ==
	        vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(2), ProjectionIndex(2)});
	REQUIRE(get.table_filters.GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>().expr.get() ==
	        unary.get());
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(1));
	con.Rollback();
}

TEST_CASE("Duplicate logical scan inputs keep separate extracted positions", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE duplicate_inputs AS SELECT {'x': 42} AS s, '7' AS a"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT s.x, a FROM duplicate_inputs");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	get.SetColumnIds({ColumnIndex(0), ColumnIndex(0), ColumnIndex(1)});
	auto second_field = planner.plan->expressions[0]->Copy();
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
	    second_field, [&](BoundColumnRefExpression &ref, unique_ptr<Expression> &slot) {
		    slot = ref.WithBinding(ColumnBinding(get.table_index, ProjectionIndex(1)));
	    });
	planner.plan->expressions[1] = planner.plan->expressions[1]->Cast<BoundColumnRefExpression>().WithBinding(
	    ColumnBinding(get.table_index, ProjectionIndex(2)));
	planner.plan->expressions.insert(planner.plan->expressions.begin() + 1, std::move(second_field));
	auto predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    BoundCastExpression::AddCastToType(
	        *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL), LogicalType::INTEGER),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	get.table_filters.PushFilter(ProjectionIndex(2), make_uniq<ExpressionFilter>(std::move(predicate)));
	optional_ptr<const Expression> installed =
	    get.table_filters.GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>().expr.get();
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(get.GetColumnIds().size() == 3);
	REQUIRE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(2)).GetPrimaryIndex() == 1);
	REQUIRE(get.table_filters.GetFilterByColumnIndex(ProjectionIndex(2)).Cast<ExpressionFilter>().expr.get() ==
	        installed.get());
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 1);
	REQUIRE(result->Collection().GetValue(0, 0) == Value::INTEGER(42));
	REQUIRE(result->Collection().GetValue(1, 0) == Value::INTEGER(42));
	REQUIRE(result->Collection().GetValue(2, 0) == Value("7"));
	con.Rollback();
}

TEST_CASE("Scalar row filters survive unrelated extract pushdown", "[optimizer][filter_pushdown]") {
	const auto choice = GENERATE(0, 1, 2);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE scalar_filter AS SELECT {'x': 42} AS s, {'z': 7} AS t"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT s.x, t.z FROM scalar_filter");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto value = choice == 2 ? Value(LogicalType::BOOLEAN) : Value::BOOLEAN(choice == 1);
	get.table_filters.PushFilter(ProjectionIndex(0),
	                             make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(std::move(value))));
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = RecordScanFilterReadmission;
	optional_ptr<const Expression> installed =
	    get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr.get();
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	auto &child = *planner.plan->children[0];
	REQUIRE(child.type == LogicalOperatorType::LOGICAL_GET);
	auto &rewritten = child.Cast<LogicalGet>();
	REQUIRE(rewritten.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr.get() ==
	        installed.get());
	REQUIRE_FALSE(rewritten.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(rewritten.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	REQUIRE(info->calls.empty());
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == (choice == 1 ? 1 : 0));
	con.Rollback();
}

TEST_CASE("Optional STRUCT filters retain the unary column contract", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_FALSE(
	    con.Query("CREATE TABLE optional_fields(s STRUCT(x INTEGER, y INTEGER), t STRUCT(z INTEGER))")->HasError());
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT s.x, s.y, t.z FROM optional_fields");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto &column_type = get.GetColumnType(get.GetColumnIndex(ProjectionIndex(0)));
	for (idx_t i = 0; i < 2; i++) {
		auto field = planner.plan->expressions[i]->Copy();
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
		    field, [&](BoundColumnRefExpression &ref, unique_ptr<Expression> &slot) {
			    slot = make_uniq<BoundReferenceExpression>(ref.GetReturnType(), 0ULL);
		    });
		auto predicate = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(field),
		                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
#ifndef DUCKDB_CRASH_ON_ASSERT
		auto mapped = ExpressionFilter::CreateOptionalFilter(
		    predicate->Copy(), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)});
		REQUIRE_THROWS_MATCHES(get.table_filters.SetFilterByColumnIndex(ProjectionIndex(0), mapped->Copy()),
		                       std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL,
		                                        Catch::Contains("multi-column filter as a single-column filter")));
		REQUIRE_THROWS_MATCHES(get.table_filters.PushFilter(ProjectionIndex(0), std::move(mapped)), std::exception,
		                       ExceptionMatches(ExceptionType::INTERNAL,
		                                        Catch::Contains("multi-column filter as a single-column filter")));
#endif
		get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
		                                                     std::move(predicate), column_type)));
	}
	auto check_predicates = [&](const ExpressionFilter &filter) {
		REQUIRE(filter.EvaluateWithConstant(*con.context,
		                                    Value::STRUCT({{"x", Value::INTEGER(1)}, {"y", Value::INTEGER(2)}})));
		REQUIRE_FALSE(filter.EvaluateWithConstant(
		    *con.context, Value::STRUCT({{"x", Value::INTEGER(-1)}, {"y", Value::INTEGER(2)}})));
		REQUIRE_FALSE(filter.EvaluateWithConstant(
		    *con.context, Value::STRUCT({{"x", Value::INTEGER(1)}, {"y", Value::INTEGER(-2)}})));
	};
	check_predicates(get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>());
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(get.GetColumnIds().size() == 2);
	REQUIRE_FALSE(get.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	REQUIRE(get.GetColumnIndex(ProjectionIndex(1)).IsPushdownExtract());
	REQUIRE(get.table_filters.GetMultiColumnFilters().empty());
	REQUIRE(get.table_filters.ColumnFilterCount() == 1);
	auto &filter = get.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>();
	check_predicates(filter);
	MemoryStream stream(Allocator::Get(*con.context));
	BinarySerializer::Serialize(get.table_filters, stream);
	stream.Rewind();
	bound_parameter_map_t parameters;
	BinaryDeserializer deserializer(stream);
	deserializer.Set<ClientContext &>(*con.context);
	deserializer.Set<bound_parameter_map_t &>(parameters);
	deserializer.Begin();
	auto copy = TableFilterSet::Deserialize(deserializer);
	deserializer.End();
	auto copied_filter =
	    ExpressionFilter::FromTableFilter(copy.GetFilterByColumnIndex(ProjectionIndex(0)), column_type);
	check_predicates(*copied_filter);
	con.Rollback();
}

namespace {

struct RepeatedPushdownData : TableFunctionData {
	vector<idx_t> callback_filter_counts;
	mutable vector<unique_ptr<Expression>> generic_filters;
};

unique_ptr<LogicalGet> MakeRepeatedPushdownScan(const LogicalType &type = LogicalType::INTEGER) {
	TableFunction function;
	function.filter_pushdown = true;
	function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &) {
		return true;
	};
	function.pushdown_complex_filter = [](auto &, auto &get, auto, auto &filters) {
		get.bind_data.write().template Cast<RepeatedPushdownData>().callback_filter_counts.push_back(filters.size());
	};
	auto get =
	    make_uniq<LogicalGet>(TableIndex(42), BoundTableFunction(function), make_uniq<RepeatedPushdownData>(),
	                          vector<LogicalType> {LogicalType::VARCHAR, type}, vector<Identifier> {"unused", "i"});
	get->AddColumnId(1);
	return get;
}

unique_ptr<Expression> RepeatedPushdownColumn(const LogicalType &type = LogicalType::INTEGER) {
	return make_uniq<BoundColumnRefExpression>(type, ColumnBinding(TableIndex(42), ProjectionIndex(0)));
}

unique_ptr<LogicalOperator> PushRepeatedScanFilter(Optimizer &optimizer, unique_ptr<LogicalOperator> plan,
                                                   unique_ptr<Expression> expression) {
	auto filter = make_uniq<LogicalFilter>(std::move(expression));
	filter->children.push_back(std::move(plan));
	FilterPushdown pushdown(optimizer);
	return pushdown.Rewrite(std::move(filter));
}

} // namespace

TEST_CASE("Scan filters normalize only after the complete batch is available", "[optimizer][filter_pushdown]") {
	const auto barrier = GENERATE(false, true);
	TableFilterSet filters;
	for (int32_t value : {1, 10}) {
		filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
		                                           ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(value)));
	}
	auto &expr = *filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr;
	REQUIRE(expr.Cast<BoundConjunctionExpression>().GetChildren().size() == 2);
	if (barrier) {
		auto upper = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(20));
		filters.PushFilter(ProjectionIndex(0),
		                   make_uniq<ExpressionFilter>(ExpressionBarrier::Wrap(std::move(upper->expr))));
	}
	auto original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	if (barrier) {
		REQUIRE(filters.Equals(*original));
	} else {
		auto expected =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(10));
		REQUIRE(
		    filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Equals(*expected->expr));
	}
	auto finalized = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	REQUIRE(filters.Equals(*finalized));
}

TEST_CASE("Scan comparisons inherit required evaluation when an optional bound wins", "[optimizer][filter_pushdown]") {
	const auto reverse = GENERATE(false, true);
	const auto adaptive = GENERATE(false, true);
	const auto upper = GENERATE(false, true);
	const auto optional_stronger = GENERATE(false, true);
	const auto comparison = upper ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_GREATERTHAN;
	auto bound = [&](int32_t value) {
		return ExpressionFilter::CreateComparisonFilter(comparison, Value::INTEGER(upper ? -value : value));
	};
	auto optional = bound(optional_stronger ? 20 : 5);
	optional->expr =
	    adaptive ? CreateSelectivityOptionalFilterExpression(std::move(optional->expr), LogicalType::INTEGER, 0.0f, 8)
	             : CreateOptionalFilterExpression(std::move(optional->expr), LogicalType::INTEGER);
	auto mandatory = bound(10);
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0), reverse ? std::move(optional) : std::move(mandatory));
	filters.PushFilter(ProjectionIndex(0), reverse ? std::move(mandatory) : std::move(optional));
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	auto expected = bound(optional_stronger ? 20 : 10);
	REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Equals(*expected->expr));

	// A second stronger optional bound must inherit enforcement from the first promoted bound.
	auto strongest = bound(30);
	strongest->expr = CreateOptionalFilterExpression(std::move(strongest->expr), LogicalType::INTEGER);
	filters.PushFilter(ProjectionIndex(0), std::move(strongest));
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	expected = bound(30);
	REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Equals(*expected->expr));
}

TEST_CASE("Optional-only bounds and contradictory scan entries keep their original form",
          "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	for (int32_t value : {10, 20, 30}) {
		auto bound =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(value));
		bound->expr = CreateOptionalFilterExpression(std::move(bound->expr), LogicalType::INTEGER);
		filters.PushFilter(ProjectionIndex(0), std::move(bound));
	}
	auto original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	REQUIRE(filters.Equals(*original));
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(5)));
	original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::UNSATISFIABLE);
	REQUIRE(filters.Equals(*original));
}

TEST_CASE("Exact scan IN filters replace only the comparisons they imply", "[optimizer][filter_pushdown]") {
	const auto mode = GENERATE(0, 1, 2);
	const auto reverse = GENERATE(false, true);
	const auto generic_sibling = GENERATE(false, true);
	const auto comparison = GENERATE(ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_NOTEQUAL,
	                                 ExpressionType::COMPARE_GREATERTHAN, ExpressionType::COMPARE_GREATERTHANOREQUALTO,
	                                 ExpressionType::COMPARE_LESSTHAN, ExpressionType::COMPARE_LESSTHANOREQUALTO);
	const auto implied = comparison == ExpressionType::COMPARE_NOTEQUAL ||
	                     comparison == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
	                     comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO;
	const auto bound =
	    comparison == ExpressionType::COMPARE_NOTEQUAL
	        ? 20
	        : (comparison == ExpressionType::COMPARE_LESSTHAN || comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO
	               ? 30
	               : 10);
	auto in = ExpressionFilter::CreateInExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    {Value::INTEGER(10), Value::INTEGER(30), Value(LogicalType::INTEGER), Value::INTEGER(10)});
	auto expected = in->Copy();
	if (mode == 1) {
		in = CreateOptionalFilterExpression(std::move(in), LogicalType::INTEGER);
	} else if (mode == 2) {
		in = CreateSelectivityOptionalFilterExpression(std::move(in), LogicalType::INTEGER, 0.0f, 8);
	}
	unique_ptr<TableFilter> membership = make_uniq<ExpressionFilter>(std::move(in));
	unique_ptr<TableFilter> required = ExpressionFilter::CreateComparisonFilter(comparison, Value::INTEGER(bound));
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0), reverse ? std::move(membership) : std::move(required));
	filters.PushFilter(ProjectionIndex(0), reverse ? std::move(required) : std::move(membership));
	if (generic_sibling) {
		auto sibling = ExpressionFilter::CreateNullCheckExpression(
		    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), ExpressionType::OPERATOR_IS_NOT_NULL);
		expected = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(expected),
		                                                 sibling->Copy());
		filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(sibling)));
	}
	auto original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	if (implied && mode == 0) {
		REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Equals(*expected));
	} else {
		REQUIRE(filters.Equals(*original));
	}
}

TEST_CASE("Scan IN implication requires a literal list on the same native column", "[optimizer][filter_pushdown]") {
	const auto shape = GENERATE(0, 1, 2, 3);
	auto in = ExpressionFilter::CreateInExpression(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                               {Value::INTEGER(20), Value::INTEGER(30)});
	auto &children = in->Cast<BoundOperatorExpression>().GetChildrenMutable();
	if (shape == 0) {
		children[1] = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	} else if (shape == 1) {
		children[1] = make_uniq<BoundConstantExpression>(Value::BIGINT(20));
	} else if (shape == 2) {
		children[0] = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL);
	} else {
		DuckDB db;
		Connection con(db);
		children[0] = BoundCastExpression::AddCastToType(*con.context, std::move(children[0]), LogicalType::BIGINT);
	}
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(in)));
	filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN,
	                                                                                Value::INTEGER(10)));
	auto original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	REQUIRE(filters.Equals(*original));
}

TEST_CASE("Native interval IN subsumes bounds using normalized interval ordering", "[optimizer][filter_pushdown]") {
	auto in = ExpressionFilter::CreateInExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTERVAL, 0ULL),
	    {Value::INTERVAL(1, 0, 0), Value::INTERVAL(0, 31, 0), Value(LogicalType::INTERVAL)});
	auto expected = in->Copy();
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(in)));
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
	                                                            Value::INTERVAL(0, 30, 0)));
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Equals(*expected));
}

TEST_CASE("Scan IN subsumption uses the ordinary IN row-evaluation cutoff", "[optimizer][filter_pushdown]") {
	const auto mode = GENERATE(0, 1, 2);
	const auto value_count = GENERATE(IN_CLAUSE_REWRITE_THRESHOLD - 2, IN_CLAUSE_REWRITE_THRESHOLD - 1, idx_t(37));
	vector<Value> values;
	for (idx_t i = 0; i < value_count; i++) {
		values.push_back(Value::INTEGER(20 + NumericCast<int32_t>(i)));
	}
	auto in = ExpressionFilter::CreateInExpression(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                               std::move(values));
	auto expected = in->Copy();
	if (mode == 1) {
		in = CreateOptionalFilterExpression(std::move(in), LogicalType::INTEGER);
	} else if (mode == 2) {
		in = CreateSelectivityOptionalFilterExpression(std::move(in), LogicalType::INTEGER, 0.0f, 8);
	}
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(in)));
	filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN,
	                                                                                Value::INTEGER(10)));
	filters.PushFilter(ProjectionIndex(0),
	                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(100)));
	auto original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	if (mode == 0 && value_count + 1 < IN_CLAUSE_REWRITE_THRESHOLD) {
		REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Equals(*expected));
	} else {
		REQUIRE(filters.Equals(*original));
	}
}

TEST_CASE("Optional scan IN remains optional without a required bound", "[optimizer][filter_pushdown]") {
	TableFilterSet filters;
	auto in = ExpressionFilter::CreateInExpression(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                               {Value::INTEGER(20), Value::INTEGER(30)});
	filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(
	                                           CreateOptionalFilterExpression(std::move(in), LogicalType::INTEGER)));
	auto bound = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(10));
	bound->expr = CreateOptionalFilterExpression(std::move(bound->expr), LogicalType::INTEGER);
	filters.PushFilter(ProjectionIndex(0), std::move(bound));
	auto original = filters.Copy();
	REQUIRE(filters.Finalize() == FilterResult::SUCCESS);
	REQUIRE(filters.Equals(*original));
}

TEST_CASE("Repeated scan pushdown separates mandatory filters from optional and runtime filters",
          "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan();
	auto &scan = *get;
	auto static_hint = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(50));
	for (float threshold : {0.5f, 0.5f, 0.8f}) {
		scan.table_filters.PushFilter(ProjectionIndex(0),
		                              make_uniq<ExpressionFilter>(CreateSelectivityOptionalFilterExpression(
		                                  static_hint->expr->Copy(), LogicalType::INTEGER, threshold, 8)));
	}
	auto dynamic = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_EQUAL, Value::INTEGER(0));
	reference_map_t<const Expression, idx_t> runtime_expressions;
	for (idx_t i = 0; i < 2; i++) {
		auto wrapper = CreateOptionalFilterExpression(CreateDynamicFilterExpression(dynamic, LogicalType::INTEGER),
		                                              LogicalType::INTEGER);
		runtime_expressions.emplace(*wrapper, runtime_expressions.size());
		scan.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(wrapper)));
		auto nested = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL,
		    CreateOptionalFilterExpression(CreateDynamicFilterExpression(dynamic, LogicalType::INTEGER),
		                                   LogicalType::INTEGER),
		    make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		runtime_expressions.emplace(*nested, runtime_expressions.size());
		scan.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(nested)));
	}
	scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                      ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1)));
	unique_ptr<LogicalOperator> plan = std::move(get);
	for (idx_t i = 0; i < 3; i++) {
		plan = PushRepeatedScanFilter(
		    optimizer, std::move(plan),
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, RepeatedPushdownColumn(),
		                                      make_uniq<BoundConstantExpression>(Value::INTEGER(10))));
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
		vector<unique_ptr<Expression>> conjuncts;
		conjuncts.push_back(
		    scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Copy());
		LogicalFilter::SplitPredicates(conjuncts);
		// Two static configurations, four runtime wrappers (including nested ones), and the stronger predicate.
		REQUIRE(conjuncts.size() == 7);
		idx_t runtime_count = 0;
		idx_t mandatory_count = 0;
		auto expected =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(10));
		for (auto &expr : conjuncts) {
			mandatory_count += expr->Equals(*expected->expr);
			if (!ExpressionFilter::ContainsInternalFunction(*expr, DynamicFilterScalarFun::NAME)) {
				continue;
			}
			optional_ptr<const Expression> wrapper = *expr;
			if (expr->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
				wrapper = BoundComparisonExpression::Left(expr->Cast<BoundFunctionExpression>());
			}
			auto child = ExpressionFilter::GetOptionalFilterChild(*wrapper);
			REQUIRE(child);
			REQUIRE(child->Cast<BoundFunctionExpression>().BindInfo()->Cast<DynamicFilterFunctionData>().filter_data ==
			        dynamic);
			runtime_count++;
		}
		REQUIRE(mandatory_count == 1);
		REQUIRE(runtime_count == 4);
		idx_t surviving_runtime_count = 0;
		auto &scan_expr = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr;
		ExpressionIterator::VisitExpression<BoundFunctionExpression>(
		    *scan_expr, [&](const BoundFunctionExpression &expr) {
			    auto entry = runtime_expressions.find(expr);
			    if (entry != runtime_expressions.end()) {
				    REQUIRE(entry->second == surviving_runtime_count++);
			    }
		    });
		REQUIRE(surviving_runtime_count == runtime_expressions.size());
	}
	auto &counts = scan.bind_data->Cast<RepeatedPushdownData>().callback_filter_counts;
	REQUIRE(counts == vector<idx_t> {1, 1, 1});
}

TEST_CASE("Repeated partial IN pushdown retains one scan predicate and its residual", "[optimizer][filter_pushdown]") {
	const auto required_bound = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan();
	auto &scan = *get;
	if (required_bound) {
		scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
		                                                      ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0)));
	}
	auto in = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
	in->GetChildrenMutable().push_back(RepeatedPushdownColumn());
	for (int32_t value : {1, 3, 5}) {
		in->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(value)));
	}
	auto filter = make_uniq<LogicalFilter>(std::move(in));
	filter->children.push_back(std::move(get));
	unique_ptr<LogicalOperator> plan = std::move(filter);
	unique_ptr<TableFilterSet> first_filters;
	for (idx_t i = 0; i < 3; i++) {
		FilterPushdown pushdown(optimizer);
		plan = pushdown.Rewrite(std::move(plan));
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(plan->expressions.size() == 1);
		REQUIRE(scan.table_filters.ColumnFilterCount() == 1);
		auto &hint = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0));
		REQUIRE(ExpressionFilter::IsRootOptionalFilter(hint) == !required_bound);
		if (first_filters) {
			REQUIRE(scan.table_filters.Equals(*first_filters));
		} else {
			first_filters = scan.table_filters.Copy();
		}
	}
}

TEST_CASE("Repeated scan pushdown keeps ranges as comparisons", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan();
	auto &scan = *get;
	// A scan can support comparison pushdown without accepting generic expressions such as BETWEEN.
	scan.function.pushdown_expression = nullptr;
	auto lower = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(10));
	auto expected_lower = lower->expr->Copy();
	scan.table_filters.PushFilter(ProjectionIndex(0), std::move(lower));
	auto plan = PushRepeatedScanFilter(
	    optimizer, std::move(get),
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN, RepeatedPushdownColumn(),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(20))));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	vector<unique_ptr<Expression>> conjuncts;
	conjuncts.push_back(
	    scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Copy());
	LogicalFilter::SplitPredicates(conjuncts);
	REQUIRE(conjuncts.size() == 2);
	auto upper = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(20));
	REQUIRE(((conjuncts[0]->Equals(*expected_lower) && conjuncts[1]->Equals(*upper->expr)) ||
	         (conjuncts[1]->Equals(*expected_lower) && conjuncts[0]->Equals(*upper->expr))));
	plan = PushRepeatedScanFilter(
	    optimizer, std::move(plan),
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO, RepeatedPushdownColumn(),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(10))));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT);
}

TEST_CASE("Repeated multi-column pushdown retains projection mappings and its residual",
          "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_FALSE(con.Query("CREATE TABLE multi (a INTEGER, b INTEGER)")->HasError());
	con.BeginTransaction();
	auto plan = TestExtractPlan(con, "SELECT b, a FROM multi");
	REQUIRE(plan->children.size() == 1);
	auto child = std::move(plan->children[0]);
	plan = std::move(child);
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	auto &scan = plan->Cast<LogicalGet>();
	// Preserve an existing advisory hint when the reader declines exact filtering.
	scan.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		return get.GetExpressionColumn(expression).IsValid();
	};
	REQUIRE(scan.GetColumnIds()[ProjectionIndex(0)].GetPrimaryIndex() == 1);
	REQUIRE(scan.GetColumnIds()[ProjectionIndex(1)].GetPrimaryIndex() == 0);
	scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                      ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1)));
	auto comparison = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN,
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(scan.table_index, ProjectionIndex(1))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(scan.table_index, ProjectionIndex(0))));
	auto expected_residual = comparison->Copy();
	vector<ProjectionIndex> hint_inputs {ProjectionIndex(1), ProjectionIndex(0)};
	auto hint = ExpressionFilter::ToScanExpression(
	    comparison->Copy(), scan, array_ptr<const ProjectionIndex>(hint_inputs.data(), hint_inputs.size()));
	scan.table_filters.PushFilter(ExpressionFilter::CreateOptionalFilter(std::move(hint), std::move(hint_inputs)));
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	plan = PushRepeatedScanFilter(optimizer, std::move(plan), std::move(comparison));
	for (idx_t i = 0; i < 3; i++) {
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(plan->expressions.size() == 1);
		REQUIRE(plan->expressions[0]->Equals(*expected_residual));
		auto multi = scan.table_filters.GetMultiColumnFilters();
		REQUIRE(multi.size() == 1);
		auto &filter = multi[0]->Cast<ExpressionFilter>();
		REQUIRE(filter.GetColumnIndexes() == vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
		REQUIRE(ExpressionFilter::IsRootNonSelectivityOptionalFilter(filter));
		auto &expr = ExpressionFilter::GetOptionalFilterChild(*filter.expr)->Cast<BoundFunctionExpression>();
		REQUIRE(BoundComparisonExpression::Left(expr).Cast<BoundReferenceExpression>().Index() == 0);
		REQUIRE(BoundComparisonExpression::Right(expr).Cast<BoundReferenceExpression>().Index() == 1);
		FilterPushdown pushdown(optimizer);
		plan = pushdown.Rewrite(std::move(plan));
	}
}

TEST_CASE("Repeated scan pushdown preserves admitted generic expressions", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan(LogicalType::VARCHAR);
	auto &scan = *get;
	scan.function.pushdown_expression = [](ClientContext &, const LogicalGet &get, Expression &expression) {
		auto &data = get.bind_data->Cast<RepeatedPushdownData>();
		data.generic_filters.push_back(expression.Copy());
		return expression.GetExpressionType() == ExpressionType::COMPARE_BETWEEN;
	};
	auto length = optimizer.BindScalarFunction("length", RepeatedPushdownColumn(LogicalType::VARCHAR));
	auto between = BoundBetweenExpression::Create(*con.context, length->Copy(),
	                                              make_uniq<BoundConstantExpression>(Value::BIGINT(2)),
	                                              make_uniq<BoundConstantExpression>(Value::BIGINT(8)), true, true);
	REQUIRE_FALSE(between->CanThrow());
	auto plan = PushRepeatedScanFilter(optimizer, std::move(get), std::move(between));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	auto &admitted = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>();
	REQUIRE(admitted.expr->GetExpressionType() == ExpressionType::COMPARE_BETWEEN);
	reference<const Expression> admitted_expression = *admitted.expr;
	auto admitted_copy = admitted.expr->Copy();

	scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                      ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value("a")));
	// Removing this weaker native bound must preserve the admitted BETWEEN and its position.
	plan = PushRepeatedScanFilter(optimizer, std::move(plan),
	                              BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                                                RepeatedPushdownColumn(LogicalType::VARCHAR),
	                                                                make_uniq<BoundConstantExpression>(Value("abc"))));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	auto &conjunction = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0))
	                        .Cast<ExpressionFilter>()
	                        .expr->Cast<BoundConjunctionExpression>();
	REQUIRE(conjunction.GetChildren().size() == 2);
	REQUIRE(ReferenceEquality<const Expression>()(*conjunction.GetChildren()[0], admitted_expression));
	REQUIRE(conjunction.GetChildren()[0]->Equals(*admitted_copy));
	auto expected_equality = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value("abc"));
	REQUIRE(conjunction.GetChildren()[1]->Equals(*expected_equality->expr));

	auto rejected = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(length),
	                                                  make_uniq<BoundConstantExpression>(Value::BIGINT(3)));
	auto rejected_copy = rejected->Copy();
	plan = PushRepeatedScanFilter(optimizer, std::move(plan), std::move(rejected));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
	REQUIRE(plan->expressions.size() == 1);
	REQUIRE(plan->expressions[0]->Equals(*rejected_copy));
	auto &requests = scan.bind_data->Cast<RepeatedPushdownData>().generic_filters;
	REQUIRE(requests.size() == 2);
	REQUIRE(requests[0]->GetExpressionType() == ExpressionType::COMPARE_BETWEEN);
	REQUIRE(requests[1]->Equals(*rejected_copy));
	REQUIRE(scan.bind_data->Cast<RepeatedPushdownData>().callback_filter_counts == vector<idx_t> {1, 1, 1});
}

TEST_CASE("Repeated scan pushdown respects typed comparison semantics", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	LogicalType type = LogicalType::INTERVAL;
	Value lower = Value::INTERVAL(1, 0, 0);
	Value stronger = Value::INTERVAL(0, 31, 0);
	idx_t expected_count = 1;
	SECTION("Intervals strengthen beyond the native constant-filter types") {
	}
	SECTION("Equal interval representations share normalized ordering") {
		stronger = Value::INTERVAL(0, 30, 0);
	}
	SECTION("Native VARIANT comparisons remain opaque to Value ordering") {
		type = LogicalType::VARIANT();
		lower = Value::INTEGER(-100).DefaultCastAs(type);
		stronger = Value::INTEGER(0).DefaultCastAs(type);
		expected_count = 2;
	}
	auto get = MakeRepeatedPushdownScan(type);
	auto &scan = *get;
	scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                      ExpressionType::COMPARE_GREATERTHANOREQUALTO, lower));
	auto plan = PushRepeatedScanFilter(optimizer, std::move(get),
	                                   BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
	                                                                     RepeatedPushdownColumn(type),
	                                                                     make_uniq<BoundConstantExpression>(stronger)));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	vector<unique_ptr<Expression>> conjuncts;
	conjuncts.push_back(
	    scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Copy());
	LogicalFilter::SplitPredicates(conjuncts);
	REQUIRE(conjuncts.size() == expected_count);
	auto expected = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, stronger);
	REQUIRE(conjuncts.back()->Equals(*expected->expr));
	for (auto &expr : conjuncts) {
		REQUIRE_FALSE(ExpressionFilter::ContainsInternalTableFilterFunction(*expr));
	}
}

TEST_CASE("Repeated scan pushdown keeps distinct struct fields", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	con.BeginTransaction();
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto type = LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}});
	auto get = MakeRepeatedPushdownScan(type);
	auto &scan = *get;
	auto field = [&](const string &name, unique_ptr<Expression> column) {
		return optimizer.BindScalarFunction("struct_extract", std::move(column),
		                                    make_uniq<BoundConstantExpression>(Value(name)));
	};
	auto a = field("a", make_uniq<BoundReferenceExpression>(type, 0));
	auto b = field("b", make_uniq<BoundReferenceExpression>(type, 0));
	scan.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(BoundComparisonExpression::Create(
	                                                      ExpressionType::COMPARE_GREATERTHAN, a->Copy(),
	                                                      make_uniq<BoundConstantExpression>(Value::INTEGER(1)))));
	auto b_filter = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(b),
	                                                  make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
	reference<const Expression> b_expression = *b_filter;
	scan.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(b_filter)));
	auto plan = PushRepeatedScanFilter(
	    optimizer, std::move(get),
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, field("a", RepeatedPushdownColumn(type)),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(10))));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	auto &children = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0))
	                     .Cast<ExpressionFilter>()
	                     .expr->Cast<BoundConjunctionExpression>()
	                     .GetChildren();
	REQUIRE(children.size() == 2);
	REQUIRE(ReferenceEquality<const Expression>()(*children[0], b_expression));
	auto expected = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(a),
	                                                  make_uniq<BoundConstantExpression>(Value::INTEGER(10)));
	REQUIRE(children[1]->Equals(*expected));
}

TEST_CASE("Repeated scan pushdown retains a minimal untouched entry", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan();
	auto &scan = *get;
	scan.AddColumnId(0);
	scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                      ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1)));
	for (auto comparison : {ExpressionType::COMPARE_GREATERTHANOREQUALTO, ExpressionType::COMPARE_LESSTHANOREQUALTO,
	                        ExpressionType::COMPARE_NOTEQUAL}) {
		const string value = comparison == ExpressionType::COMPARE_GREATERTHANOREQUALTO ? "a"
		                     : comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO  ? "z"
		                                                                                : "m";
		scan.table_filters.PushFilter(ProjectionIndex(1),
		                              ExpressionFilter::CreateComparisonFilter(comparison, Value(value)));
	}
	reference<const Expression> original =
	    *scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>().expr;
	auto copy = original.get().Copy();
	auto plan = PushRepeatedScanFilter(
	    optimizer, std::move(get),
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, RepeatedPushdownColumn(),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(10))));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	auto &untouched = scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>().expr;
	REQUIRE(ReferenceEquality<const Expression>()(*untouched, original));
	REQUIRE(untouched->Equals(*copy));
}

TEST_CASE("Same-pass scan predicates retain fallible unary admission", "[optimizer][filter_pushdown]") {
	const bool reverse = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan();
	get->AddColumnId(0);
	auto key = BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHAN, RepeatedPushdownColumn(),
	                                             make_uniq<BoundConstantExpression>(Value::INTEGER(900)));
	auto value =
	    make_uniq<BoundColumnRefExpression>(LogicalType::VARCHAR, ColumnBinding(TableIndex(42), ProjectionIndex(1)));
	auto cast = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_EQUAL,
	    BoundCastExpression::AddCastToType(*con.context, std::move(value), LogicalType::INTEGER),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
	REQUIRE(cast->CanThrow());
	auto predicates = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	predicates->GetChildrenMutable().push_back(reverse ? std::move(key) : std::move(cast));
	predicates->GetChildrenMutable().push_back(reverse ? std::move(cast) : std::move(key));
	auto plan = PushRepeatedScanFilter(optimizer, std::move(get), std::move(predicates));
	REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
	auto &filters = plan->Cast<LogicalGet>().table_filters;
	REQUIRE(filters.ColumnFilterCount() == 2);
	REQUIRE(filters.GetFilterByColumnIndex(ProjectionIndex(1)).Cast<ExpressionFilter>().expr->CanThrow());
}

TEST_CASE("Repeated scan pushdown preserves evaluation boundaries", "[optimizer][filter_pushdown]") {
	DuckDB db;
	Connection con(db);
	auto binder = Binder::CreateBinder(*con.context);
	Optimizer optimizer(*binder, *con.context);
	auto get = MakeRepeatedPushdownScan();
	auto &scan = *get;
	scan.table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                      ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1)));
	auto initial_filters = scan.table_filters.Copy();
	auto incoming = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, RepeatedPushdownColumn(),
	                                                  make_uniq<BoundConstantExpression>(Value::INTEGER(10)));

	SECTION("A late throwing predicate stays above its scan guard") {
		incoming = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL,
		    BoundCastExpression::AddCastToType(*con.context, RepeatedPushdownColumn(), LogicalType::TINYINT),
		    make_uniq<BoundConstantExpression>(Value::TINYINT(10)));
		REQUIRE(incoming->CanThrow());
		auto plan = PushRepeatedScanFilter(optimizer, std::move(get), std::move(incoming));
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(plan->expressions.size() == 1);
		REQUIRE(plan->expressions[0]->CanThrow());
		REQUIRE(scan.table_filters.Equals(*initial_filters));
	}

	SECTION("Existing barred predicates retain their representation") {
		auto comparison =
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value::INTEGER(20));
		auto barred = ExpressionBarrier::Wrap(std::move(comparison->expr));
		SECTION("A direct barrier") {
		}
		SECTION("A barrier in optional bind data below a comparison") {
			barred = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_EQUAL, CreateOptionalFilterExpression(std::move(barred), LogicalType::INTEGER),
			    make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		}
		auto expected = barred->Copy();
		scan.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(barred)));
		auto plan = PushRepeatedScanFilter(optimizer, std::move(get), std::move(incoming));
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_GET);
		vector<unique_ptr<Expression>> conjuncts;
		conjuncts.push_back(
		    scan.table_filters.GetFilterByColumnIndex(ProjectionIndex(0)).Cast<ExpressionFilter>().expr->Copy());
		LogicalFilter::SplitPredicates(conjuncts);
		idx_t matching_barriers = 0;
		idx_t matching_guards = 0;
		auto guard = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1));
		for (auto &expr : conjuncts) {
			matching_barriers += expr->Equals(*expected);
			matching_guards += expr->Equals(*guard->expr);
		}
		REQUIRE(matching_barriers == 1);
		REQUIRE(matching_guards == 1);
	}

	SECTION("Ordinality blocks an otherwise supported pushdown") {
		scan.ordinality_idx = 1;
		auto plan = PushRepeatedScanFilter(optimizer, std::move(get), std::move(incoming));
		REQUIRE(plan->type == LogicalOperatorType::LOGICAL_FILTER);
		REQUIRE(scan.table_filters.Equals(*initial_filters));
		REQUIRE(scan.bind_data->Cast<RepeatedPushdownData>().callback_filter_counts.empty());
	}
}

TEST_CASE("Mapped hints cannot prune past throwing unary scan filters", "[storage][filter_pushdown]") {
	auto path = TestCreatePath("mapped_filter_order.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE mapped_order AS SELECT 0::INTEGER AS a, 'bad' AS b, 1::INTEGER AS c"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("mapped_order"));
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1), StorageIndex(2)};
	TableFilterSet filters;
	auto rejecting = ExpressionFilter::CreateOptionalFilter(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(2)});
	auto cast = BoundCastExpression::AddCastToType(
	    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL), LogicalType::INTEGER);
	auto fallible = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(cast),
	                                                  make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	REQUIRE(fallible->CanThrow());
	filters.PushFilter(ProjectionIndex(1), make_uniq<ExpressionFilter>(std::move(fallible)));
	filters.PushFilter(std::move(rejecting));
	auto scan = [&]() {
		TableScanState reader;
		reader.Initialize(columns, *con.context, &filters);
		collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
		DataChunk chunk;
		chunk.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::INTEGER});
		idx_t count = 0;
		while (reader.table_state.Scan(chunk, TableScanType::TABLE_SCAN_COMMITTED_ROWS)) {
			count += chunk.size();
			chunk.Reset();
		}
		return count;
	};
	REQUIRE_THROWS_MATCHES(scan(), std::exception, ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("bad")));
	con.Rollback();
}

TEST_CASE("Mapped group pruning preserves required scan evaluation order", "[storage][filter_pushdown]") {
	const auto order = GENERATE(0, 1, 2);
	auto path = TestCreatePath("mapped_filter_order.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE mapped_order AS SELECT 0::INTEGER AS a, 'bad' AS b, 1::INTEGER AS c"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("mapped_order"));
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1), StorageIndex(2)};
	TableFilterSet filters;
	auto rejecting = make_uniq<ExpressionFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                      make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL)),
	    vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(2)});
	auto cast = BoundCastExpression::AddCastToType(
	    *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL), LogicalType::INTEGER);
	unique_ptr<Expression> right;
	if (order == 2) {
		right = make_uniq<BoundConstantExpression>(Value::INTEGER(0));
	} else {
		right = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL);
	}
	auto fallible =
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(cast), std::move(right));
	REQUIRE(fallible->CanThrow());
	if (order == 1) {
		filters.PushFilter(std::move(rejecting));
	}
	if (order == 2) {
		filters.PushFilter(ProjectionIndex(1), make_uniq<ExpressionFilter>(std::move(fallible)));
	} else {
		filters.PushFilter(make_uniq<ExpressionFilter>(
		    std::move(fallible), vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)}));
	}
	if (order != 1) {
		filters.PushFilter(std::move(rejecting));
	}
	auto scan = [&]() {
		TableScanState reader;
		reader.Initialize(columns, *con.context, &filters);
		collection.InitializeScan(con.context->GetContext(), reader.table_state, columns, &filters);
		DataChunk chunk;
		chunk.Initialize(*con.context, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::INTEGER});
		idx_t count = 0;
		while (reader.table_state.Scan(chunk, TableScanType::TABLE_SCAN_COMMITTED_ROWS)) {
			count += chunk.size();
			chunk.Reset();
		}
		return count;
	};
	if (order == 1) {
		// A rejecting predecessor may legitimately prevent the cast from running.
		REQUIRE(scan() == 0);
	} else {
		REQUIRE_THROWS_MATCHES(scan(), std::exception,
		                       ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("bad")));
	}
	con.Rollback();
}

TEST_CASE("Unrelated extract pushdown preserves an admitted mapped filter order", "[optimizer][filter_pushdown]") {
	const bool reject_first = GENERATE(false, true);
	const bool conjunction = GENERATE(false, true);
	auto path = TestCreatePath("mapped_extract_order.db");
	DeleteDatabase(path);
	DuckDB db(path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE mapped_extract_order AS "
	                          "SELECT 0::INTEGER AS a, 'bad' AS b, 1::INTEGER AS c, {'x': 42} AS s"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT s.x FROM mapped_extract_order");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto a = get.AddColumnId(0);
	auto b = get.AddColumnId(1);
	auto c = get.AddColumnId(2);
	auto rejecting = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, conjunction ? 1ULL : 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, conjunction ? 2ULL : 1ULL));
	auto fallible = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN,
	    BoundCastExpression::AddCastToType(
	        *con.context, make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0ULL), LogicalType::INTEGER),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
	if (conjunction) {
		auto expression = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
		if (reject_first) {
			expression->GetChildrenMutable().push_back(std::move(rejecting));
		}
		expression->GetChildrenMutable().push_back(std::move(fallible));
		if (!reject_first) {
			expression->GetChildrenMutable().push_back(std::move(rejecting));
		}
		get.table_filters.PushFilter(
		    make_uniq<ExpressionFilter>(std::move(expression), vector<ProjectionIndex> {b, a, c}));
	} else {
		if (reject_first) {
			get.table_filters.PushFilter(
			    make_uniq<ExpressionFilter>(std::move(rejecting), vector<ProjectionIndex> {a, c}));
		}
		get.table_filters.PushFilter(make_uniq<ExpressionFilter>(std::move(fallible), vector<ProjectionIndex> {b, a}));
		if (!reject_first) {
			get.table_filters.PushFilter(
			    make_uniq<ExpressionFilter>(std::move(rejecting), vector<ProjectionIndex> {a, c}));
		}
	}
	vector<optional_ptr<const Expression>> installed;
	vector<vector<ProjectionIndex>> declared_inputs;
	for (auto filter : get.table_filters.GetMultiColumnFilters()) {
		auto &expression_filter = filter->Cast<ExpressionFilter>();
		installed.emplace_back(expression_filter.expr.get());
		declared_inputs.push_back(expression_filter.GetColumnIndexes());
	}
	auto info = make_shared_ptr<ScanFilterReadmissionInfo>();
	auto previous_callback = get.function.pushdown_expression;
	get.function.function_info = info;
	get.function.pushdown_expression = RecordScanFilterReadmission;
	Optimizer optimizer(*planner.binder, *con.context);
	RemoveUnusedColumns remove(optimizer);
	remove.VisitOperator(planner.plan);
	REQUIRE(planner.plan->children[0]->type == LogicalOperatorType::LOGICAL_GET);
	auto &rewritten = planner.plan->children[0]->Cast<LogicalGet>();
	REQUIRE(rewritten.table_filters.GetMultiColumnFilters().size() == (conjunction ? 1 : 2));
	REQUIRE(rewritten.GetColumnIndex(ProjectionIndex(0)).IsPushdownExtract());
	for (idx_t i = 0; i < installed.size(); i++) {
		auto &filter = rewritten.table_filters.GetMultiColumnFilters()[i]->Cast<ExpressionFilter>();
		REQUIRE(filter.expr.get() == installed[i].get());
		REQUIRE(filter.GetColumnIndexes() == declared_inputs[i]);
	}
	REQUIRE(info->calls.empty());
	get.function.pushdown_expression = previous_callback;
	get.function.function_info.reset();
	planner.plan->ResolveOperatorTypes();
	auto result = con.Query(make_uniq<LogicalPlanStatement>(std::move(planner.plan)));
	if (reject_first) {
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->RowCount() == 0);
	} else {
		REQUIRE(result->HasError());
		REQUIRE(result->GetError().find("bad") != string::npos);
	}
	con.Rollback();
}

TEST_CASE("Mapped adaptive row filters remain visible in scan plans", "[optimizer][filter_pushdown]") {
	const bool adaptive = GENERATE(false, true);
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE visible_filters(a INTEGER, b INTEGER)"));
	con.BeginTransaction();
	Parser parser(*con.context);
	parser.ParseQuery("SELECT a, b FROM visible_filters");
	Planner planner(*con.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	auto &get = planner.plan->children[0]->Cast<LogicalGet>();
	auto predicate = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(0));
	auto expression =
	    adaptive ? CreateSelectivityOptionalFilterExpression(std::move(predicate->expr), LogicalType::INTEGER, 0.0f, 8)
	             : CreateOptionalFilterExpression(std::move(predicate->expr), LogicalType::INTEGER);
	get.table_filters.PushFilter(make_uniq<ExpressionFilter>(
	    std::move(expression), vector<ProjectionIndex> {ProjectionIndex(0), ProjectionIndex(1)}));
	auto logical_filters = get.ParamsToString()["Filters"];
	REQUIRE(logical_filters.empty() == !adaptive);
	planner.plan->ResolveOperatorTypes();
	PhysicalPlanGenerator generator(*con.context);
	auto physical = generator.Plan(std::move(planner.plan));
	optional_ptr<const PhysicalOperator> scan = &physical->Root();
	while (scan->type != PhysicalOperatorType::TABLE_SCAN) {
		REQUIRE(scan->children.size() == 1);
		scan = &scan->children[0].get();
	}
	REQUIRE(scan->ParamsToString()["Filters"] == logical_filters);
	con.Rollback();
}

TEST_CASE("A ready scan predicate filters the input to the next column filter", "[optimizer][filter_pushdown]") {
	// The input counts check the initial filter order across all 128 rows in a single vector.
	if (STANDARD_VECTOR_SIZE < 128) {
		return;
	}
	const bool can_throw = GENERATE(false, true);
	const bool expensive_row_filter = GENERATE(false, true);
	const int32_t upper_bound = GENERATE(126, 128);
	idx_t inspected = 0;
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET force_compression='uncompressed'"));
	REQUIRE_NO_FAIL(
	    con.Query("CREATE TABLE t AS SELECT (i+1000)::INTEGER payload, i::INTEGER a, i::INTEGER c, (i+i%2)::INTEGER b "
	              "FROM range(128) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT"));
	con.BeginTransaction();
	ScalarFunction check_c("check_c", {LogicalType::INTEGER}, LogicalType::BOOLEAN,
	                       [&inspected](DataChunk &args, ExpressionState &, Vector &result) {
		                       inspected += args.size();
		                       UnaryExecutor::Execute<int32_t, bool>(args.data[0], result, args.size(),
		                                                             [](int32_t c) { return c % 4 <= 1; });
	                       });
	if (can_throw) {
		check_c.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	}
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(
	                                           ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::INTEGER(1)));
	filters.PushFilter(ProjectionIndex(3), ExpressionFilter::CreateComparisonFilter(
	                                           ExpressionType::COMPARE_LESSTHANOREQUALTO, Value::INTEGER(upper_bound)));
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL));
	filters.PushFilter(ProjectionIndex(2), make_uniq<ExpressionFilter>(make_uniq<BoundFunctionExpression>(
	                                           BoundScalarFunction(check_c), std::move(arguments), nullptr)));
	auto row_predicate = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1ULL));
	if (expensive_row_filter) {
		// The extra function call makes this predicate cost more than check_c in the initial order heuristic.
		ScalarFunction identity(
		    "row_identity", {LogicalType::BOOLEAN}, LogicalType::BOOLEAN,
		    [](DataChunk &args, ExpressionState &, Vector &result) { result.Reference(args.data[0]); });
		vector<unique_ptr<Expression>> children;
		children.push_back(std::move(row_predicate));
		row_predicate = make_uniq<BoundFunctionExpression>(BoundScalarFunction(identity), std::move(children), nullptr);
	}
	filters.PushFilter(make_uniq<ExpressionFilter>(std::move(row_predicate),
	                                               vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(3)}));

	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("t"));
	auto &transaction = DuckTransaction::Get(*con.context, table.ParentCatalog());
	vector<StorageIndex> columns {StorageIndex(0), StorageIndex(1), StorageIndex(2), StorageIndex(3)};
	TableScanState reader;
	reader.Initialize(columns, *con.context, &filters);
	table.GetStorage().GetRowGroupCollection()->InitializeScan(con.context->GetContext(), reader.table_state, columns,
	                                                           &filters);
	DataChunk chunk;
	chunk.Initialize(*con.context, table.GetStorage().GetTypes());
	// One vector keeps the initial column order (a, b, check_c) throughout the scan.
	REQUIRE(reader.table_state.Scan(transaction, chunk));
	REQUIRE(chunk.size() == 32);
	for (idx_t row = 0; row < chunk.size(); row++) {
		const auto i = NumericCast<int32_t>(row * 4 + 1);
		REQUIRE(chunk.GetValue(0, row).GetValue<int32_t>() == i + 1000);
		REQUIRE(chunk.GetValue(1, row).GetValue<int32_t>() == i);
		REQUIRE(chunk.GetValue(2, row).GetValue<int32_t>() == i);
		REQUIRE(chunk.GetValue(3, row).GetValue<int32_t>() == i + 1);
	}
	if (upper_bound == 128) {
		// The zone map proves b <= 128, so its column filter never reads b.
		REQUIRE(inspected == 127);
	} else {
		REQUIRE(inspected == (can_throw || expensive_row_filter ? 126 : 63));
	}
	con.Rollback();
}
