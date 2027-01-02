#include "catch.hpp"
#include "test_helpers.hpp"
#include "test_exception_matcher.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/common/optionally_owned_ptr.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/optimizer/join_order/cardinality_estimator.hpp"
#include "duckdb/optimizer/join_order/plan_enumerator.hpp"
#include "duckdb/optimizer/join_order/filter_info.hpp"
#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/optimizer/join_order/join_node.hpp"
#include "duckdb/optimizer/join_order/join_order_operator.hpp"
#include "duckdb/optimizer/join_order/relation_manager.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_restriction.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_scan_source.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_parameter_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_delim_get.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/operator/logical_sample.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/statistics/list_stats.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

#include <cmath>
#include <limits>

using namespace duckdb;

static RelationStats CreateStats(const vector<ColumnBinding> &bindings, const vector<idx_t> &distinct_counts,
                                 idx_t cardinality) {
	REQUIRE(bindings.size() == distinct_counts.size());
	RelationStats result;
	result.cardinality = cardinality;
	result.max_cardinality = optional_idx(cardinality);
	result.stats_initialized = true;
	for (idx_t column_idx = 0; column_idx < bindings.size(); column_idx++) {
		auto domain = DistinctCount(distinct_counts[column_idx], DistinctCountSource::EXACT);
		result.columns.emplace_back(bindings[column_idx], domain, domain,
		                            Identifier("column_" + to_string(column_idx)));
	}
	result.Verify(bindings);
	return result;
}

TEST_CASE("Child join optimizers preserve materialized CTE snapshots", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	LogicalDummyScan definition(TableIndex(100));
	auto add_stats = [&](JoinOrderOptimizer &optimizer, idx_t index, idx_t rows) {
		auto cte = TableIndex(index);
		optimizer.AddMaterializedCTEStats(cte, CreateStats({ColumnBinding(cte, ProjectionIndex(0))}, {rows}, rows),
		                                  definition);
	};
	auto require_missing = [&](JoinOrderOptimizer &optimizer, idx_t index) {
		REQUIRE_FALSE(optimizer.GetMaterializedCTEDefinition(TableIndex(index)));
#ifndef DUCKDB_CRASH_ON_ASSERT
		REQUIRE_THROWS_MATCHES(
		    optimizer.GetMaterializedCTEStats(TableIndex(index)), std::exception,
		    ExceptionMatches(ExceptionType::INTERNAL, Catch::Contains("Unable to find materialized CTE stats")));
#endif
	};

	JoinOrderOptimizer parent(*connection.context);
	auto empty_child = parent.CreateChildOptimizer();
	add_stats(parent, 10, 10);
	require_missing(empty_child, 10);

	auto child = parent.CreateChildOptimizer();
	auto sibling = parent.CreateChildOptimizer();
	add_stats(parent, 20, 20);
	require_missing(child, 20);
	require_missing(sibling, 20);
	add_stats(child, 30, 30);
	require_missing(parent, 30);
	require_missing(sibling, 30);
	auto descendant = child.CreateChildOptimizer();
	add_stats(child, 40, 40);
	require_missing(descendant, 40);
	REQUIRE(descendant.GetMaterializedCTEStats(TableIndex(30)).cardinality == 30);
	REQUIRE(descendant.GetMaterializedCTEDefinition(TableIndex(10)).get() == &definition);

	add_stats(child, 10, 999);
	REQUIRE(child.GetMaterializedCTEStats(TableIndex(10)).cardinality == 10);
	auto returned = child.GetMaterializedCTEStats(TableIndex(10));
	returned.cardinality = 1;
	returned.columns[0].current_domain.distinct_count = 1;
	REQUIRE(child.GetMaterializedCTEStats(TableIndex(10)).columns[0].current_domain.distinct_count == 10);
	REQUIRE(sibling.GetMaterializedCTEStats(TableIndex(10)).cardinality == 10);

	auto surviving_child = [&]() {
		JoinOrderOptimizer temporary(*connection.context);
		add_stats(temporary, 50, 50);
		return temporary.CreateChildOptimizer();
	}();
	REQUIRE(surviving_child.GetMaterializedCTEStats(TableIndex(50)).cardinality == 50);
	REQUIRE(surviving_child.GetMaterializedCTEDefinition(TableIndex(50)).get() == &definition);
}

TEST_CASE("Child join optimizers share inherited materialized statistics", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer parent(*connection.context);
	auto cte = TableIndex(10);
	auto stats = CreateStats({ColumnBinding(cte, ProjectionIndex(0))}, {10}, 10);
	auto base_stats = make_shared_ptr<BaseStatistics>(NumericStats::CreateUnknown(LogicalType::INTEGER));
	stats.columns[0].base_stats = base_stats;
	parent.AddMaterializedCTEStats(cte, std::move(stats));
	auto owners = base_stats.use_count();

	auto child = parent.CreateChildOptimizer();
	auto sibling = parent.CreateChildOptimizer();
	auto descendant = child.CreateChildOptimizer();
	REQUIRE(base_stats.use_count() == owners);
	REQUIRE(descendant.GetMaterializedCTEStats(cte).cardinality == 10);
	REQUIRE(sibling.GetMaterializedCTEStats(cte).cardinality == 10);
}

static JoinOrderOperator &AddOperator(vector<unique_ptr<JoinOrderOperator>> &operators, JoinRelationSetManager &sets,
                                      JoinRelationSet &left, JoinRelationSet &right, JoinOrderOperatorType type) {
	auto op = make_uniq<JoinOrderOperator>(operators.size(), type, left, right, sets.Union(left, right),
	                                       vector<JoinCondition>());
	op->left_total_set = left;
	op->right_total_set = right;
	op->must_apply_as_operator = type != JoinOrderOperatorType::INNER && type != JoinOrderOperatorType::CROSS_PRODUCT;
	operators.push_back(std::move(op));
	return *operators.back();
}

TEST_CASE("INNER join costs distinguish estimates below one", "[optimizer][relation_statistics]") {
	for (double rows : {0.25, 0.75}) {
		JoinRelationSetManager sets;
		auto &left = sets.GetJoinRelation(RelationIndex(0));
		auto &right = sets.GetJoinRelation(RelationIndex(1));
		auto &output = sets.Union(left, right);
		vector<unique_ptr<JoinOrderOperator>> operators;
		auto &inner = AddOperator(operators, sets, left, right, JoinOrderOperatorType::INNER);
		JoinPredicateModel predicates;
		CardinalityEstimator estimator(sets, predicates);
		auto left_stats = CreateStats({ColumnBinding(TableIndex(0), ProjectionIndex(0))}, {1}, 1);
		left_stats.cardinality = rows;
		left_stats.columns[0].current_domain.distinct_count = rows;
		estimator.Initialize({left_stats, CreateStats({ColumnBinding(TableIndex(1), ProjectionIndex(0))}, {1}, 1)},
		                     operators);
		CostModel costs(estimator);
		DPJoinNode lhs(left), rhs(right);
		lhs.cost = 2;
		rhs.cost = 3;
		REQUIRE(costs.ComputeCost(lhs, rhs, &inner, output) == Approx(5 + rows));
		REQUIRE(costs.ComputeCost(lhs, rhs, nullptr, output) == Approx(5 + rows));
		REQUIRE(costs.ComputeCostLowerBound(lhs, rhs, rows) == Approx(5 + rows));
	}
}

TEST_CASE("MARK boundaries preserve the left population and publish their marker", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (idx_t rhs_rows : {idx_t(0), idx_t(3)}) {
		JoinRelationSetManager sets;
		auto &left = sets.GetJoinRelation(RelationIndex(0));
		auto &right = sets.GetJoinRelation(RelationIndex(1));
		auto &output = sets.Union(left, right);
		vector<unique_ptr<JoinOrderOperator>> operators;
		auto &mark = AddOperator(operators, sets, left, right, JoinOrderOperatorType::MARK);
		auto left_binding = ColumnBinding(TableIndex(0), ProjectionIndex(0));
		auto right_binding = ColumnBinding(TableIndex(1), ProjectionIndex(0));
		auto marker_binding = ColumnBinding(TableIndex(1), ProjectionIndex(1));
		auto left_stats = CreateStats({left_binding}, {1}, 1);
		left_stats.cardinality = 0.25;
		left_stats.row_retention = 0.25;
		left_stats.columns[0].current_domain.distinct_count = 0.25;
		left_stats.columns[0].semi_anti_join_domain_evidence.MarkUnique();
		auto right_stats = CreateStats({right_binding}, {rhs_rows}, rhs_rows);
		JoinPredicateModel predicates;
		CardinalityEstimator estimator(sets, predicates);
		estimator.Initialize({left_stats, right_stats}, operators);
		auto projected = estimator.ProjectStats(output, {left_binding, marker_binding});
		REQUIRE(projected);
		REQUIRE(projected->cardinality == left_stats.cardinality);
		REQUIRE(projected->row_retention == left_stats.row_retention);
		REQUIRE(projected->max_cardinality.GetIndex() == 1);
		REQUIRE_FALSE(projected->IsEmpty());
		REQUIRE(projected->columns[1].total_domain.distinct_count == 3);
		REQUIRE(projected->columns[1].current_domain.distinct_count == 0.25);
		REQUIRE_FALSE(estimator.ProjectStats(output, {right_binding}));

		LogicalComparisonJoin logical_mark(JoinType::MARK);
		logical_mark.mark_index = TableIndex(2);
		logical_mark.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(0)));
		logical_mark.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(1)));
		auto extracted = RelationStatisticsHelper::ExtractOperatorStats(logical_mark, *connection.context,
		                                                                {left_stats, right_stats});
		REQUIRE(extracted);
		REQUIRE(extracted->cardinality == projected->cardinality);
		REQUIRE(extracted->row_retention == projected->row_retention);
		REQUIRE(extracted->max_cardinality.GetIndex() == projected->max_cardinality.GetIndex());
		REQUIRE(extracted->columns.size() == projected->columns.size());
		for (idx_t i = 0; i < extracted->columns.size(); i++) {
			REQUIRE(extracted->columns[i].total_domain.distinct_count ==
			        projected->columns[i].total_domain.distinct_count);
			REQUIRE(extracted->columns[i].current_domain.distinct_count ==
			        projected->columns[i].current_domain.distinct_count);
		}
		auto extracted_evidence = extracted->columns[0].GetSupportedSemiAntiDomainSize();
		auto projected_evidence = projected->columns[0].GetSupportedSemiAntiDomainSize();
		REQUIRE(extracted_evidence);
		REQUIRE(projected_evidence);
		REQUIRE(*extracted_evidence == *projected_evidence);

		CostModel costs(estimator);
		DPJoinNode lhs(left), rhs(right);
		lhs.cost = 2;
		rhs.cost = 3;
		REQUIRE(costs.ComputeCostLowerBound(lhs, rhs, 0.25) <= costs.ComputeCost(lhs, rhs, &mark, output));
	}
}

static unique_ptr<LogicalOperator> CreateProjectedDummy(TableIndex input_index, TableIndex projection_index) {
	auto dummy = make_uniq<LogicalDummyScan>(input_index);
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(input_index, ProjectionIndex(0))));
	auto projection = make_uniq<LogicalProjection>(projection_index, std::move(expressions));
	projection->children.push_back(std::move(dummy));
	return std::move(projection);
}

class UnsupportedOutputOperator : public LogicalOperator {
public:
	explicit UnsupportedOutputOperator(TableIndex output_index)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_PIVOT), output_index(output_index) {
	}

public:
	vector<ColumnBinding> GetColumnBindings() override {
		return {ColumnBinding(output_index, ProjectionIndex(0))};
	}

protected:
	void ResolveTypes() override {
		types = {LogicalType::INTEGER};
	}

private:
	TableIndex output_index;
};

TEST_CASE("An internal single-input filter survives join reconstruction",
          "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	auto cte = TableIndex(20);
	auto input = TableIndex(21);
	auto cte_reference =
	    make_uniq<LogicalCTERef>(input, cte, vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"k"});
	unique_ptr<Expression> predicate_input;
	SECTION("Column binding") {
		predicate_input =
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(input, ProjectionIndex(0)));
	}
	SECTION("Positional binding") {
		predicate_input = make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0);
	}
	auto filter = make_uniq<LogicalFilter>(
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(predicate_input),
	                                      make_uniq<BoundConstantExpression>(Value::INTEGER(1))));
	filter->children.push_back(
	    make_uniq<LogicalCrossProduct>(std::move(cte_reference), CreateProjectedDummy(TableIndex(30), TableIndex(31))));
	unique_ptr<LogicalOperator> plan =
	    make_uniq<LogicalCrossProduct>(std::move(filter), CreateProjectedDummy(TableIndex(40), TableIndex(41)));
	JoinOrderOptimizer optimizer(*connection.context);
	optimizer.AddMaterializedCTEStats(cte, CreateStats({ColumnBinding(cte, ProjectionIndex(0))}, {2}, 2));
	plan = optimizer.Optimize(std::move(plan));
	idx_t expressions = 0;
	vector<reference<LogicalOperator>> pending {*plan};
	while (!pending.empty()) {
		auto &op = pending.back().get();
		pending.pop_back();
		if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			expressions += op.expressions.size();
		}
		for (auto &child : op.children) {
			pending.push_back(*child);
		}
	}
	REQUIRE(expressions == 1);
	CHECK(plan->estimated_cardinality == 1);
}

TEST_CASE("Retained and reconstructed stages agree about duplicate filter occurrences",
          "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	for (bool reconstruct : {false, true}) {
		for (bool duplicate : {false, true}) {
			auto definition = TableIndex(10);
			auto input = TableIndex(20);
			auto predicate = BoundComparisonExpression::Create(
			    ExpressionType::COMPARE_EQUAL,
			    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(input, ProjectionIndex(0))),
			    make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
			unique_ptr<LogicalOperator> left = make_uniq<LogicalCTERef>(
			    input, definition, vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"k"});
			if (duplicate) {
				auto filter = make_uniq<LogicalFilter>(predicate->Copy());
				filter->children.push_back(std::move(left));
				left = std::move(filter);
			}
			auto filter = make_uniq<LogicalFilter>(std::move(predicate));
			filter->children.push_back(
			    make_uniq<LogicalCrossProduct>(std::move(left), CreateProjectedDummy(TableIndex(30), TableIndex(31))));
			unique_ptr<LogicalOperator> plan = std::move(filter);
			plan->ResolveOperatorTypes();
			JoinOrderOptimizer optimizer(*connection.context);
			optimizer.AddMaterializedCTEStats(
			    definition, CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {100}, 1000));
			QueryGraphManager graph(*connection.context);
			REQUIRE(graph.Build(optimizer, *plan));
			CardinalityEstimator estimator(graph);
			auto &root =
			    graph.set_manager.GetJoinRelation(unordered_set<RelationIndex> {RelationIndex(0), RelationIndex(1)});
			if (reconstruct) {
				CostModel cost(estimator);
				PlanEnumerator enumeration(graph, cost, graph.GetQueryGraphEdges());
				enumeration.InitLeafPlans();
				REQUIRE(enumeration.SolveJoinOrder());
				graph.plans = enumeration.GetPlans();
				auto result = graph.Reconstruct(std::move(plan), estimator);
				REQUIRE(result.stats.cardinality == 10);
				plan = std::move(result.op);
			} else {
				estimator.Initialize(graph.relation_manager.GetRelationStats(), graph.GetJoinOperators(),
				                     graph.relation_manager.GetColumnSources());
				auto result = graph.ProjectRetainedStats(estimator, root, *plan, PlanEstimateUpdate::UPDATE);
				REQUIRE(result);
				REQUIRE(result->cardinality == 10);
			}
			vector<reference<LogicalOperator>> pending {*plan};
			while (!pending.empty()) {
				auto &op = pending.back().get();
				pending.pop_back();
				if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
					REQUIRE(op.estimated_cardinality == 1000);
				} else if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
					REQUIRE(op.estimated_cardinality == 10);
				} else if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
					REQUIRE(op.estimated_cardinality == (reconstruct || duplicate ? 10 : 1000));
				}
				for (auto &child : op.children) {
					pending.push_back(*child);
				}
			}
		}
	}
}

TEST_CASE("Retained stages follow internal predicate occurrences",
          "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer optimizer(*connection.context);
	idx_t next_input = 0;
	auto input = [&]() -> unique_ptr<LogicalOperator> {
		auto table = TableIndex(10 + next_input++);
		auto definition = TableIndex(100 + table.index);
		optimizer.AddMaterializedCTEStats(definition,
		                                  CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {100}, 1000));
		return make_uniq<LogicalCTERef>(table, definition, vector<LogicalType> {LogicalType::INTEGER},
		                                vector<Identifier> {"k"});
	};
	struct ExpectedStage {
		reference<LogicalOperator> op;
		idx_t cardinality;
	};
	vector<ExpectedStage> expected;
	unique_ptr<LogicalOperator> plan;
	SECTION("An upper INNER ON predicate does not filter its lower CROSS") {
		auto a = input();
		auto b = input();
		auto c = input();
		auto ab = make_uniq<LogicalCrossProduct>(std::move(a), std::move(b));
		expected.push_back({*ab, 1000000});
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		for (idx_t side = 0; side < 2; side++) {
			join->conditions.emplace_back(
			    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
			                                        ColumnBinding(TableIndex(10 + side), ProjectionIndex(0))),
			    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
			                                        ColumnBinding(TableIndex(11 + side), ProjectionIndex(0))),
			    ExpressionType::COMPARE_EQUAL);
		}
		join->children.push_back(std::move(ab));
		join->children.push_back(std::move(c));
		expected.push_back({*join, 100000});
		auto filter = make_uniq<LogicalFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		filter->children.push_back(std::move(join));
		plan = std::move(filter);
	}
	SECTION("An internal unscoped FILTER empties its own stage") {
		auto a = input();
		auto b = input();
		auto ab = make_uniq<LogicalCrossProduct>(std::move(a), std::move(b));
		expected.push_back({*ab, 1000000});
		auto filter = make_uniq<LogicalFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
		expected.push_back({*filter, 0});
		filter->children.push_back(std::move(ab));
		plan = make_uniq<LogicalCrossProduct>(std::move(filter), input());
	}
	SECTION("Disjoint duplicate FILTERs each recognize their occurrence") {
		vector<unique_ptr<LogicalOperator>> branches;
		for (idx_t side = 0; side < 2; side++) {
			auto a = input();
			auto b = input();
			auto child = make_uniq<LogicalCrossProduct>(std::move(a), std::move(b));
			expected.push_back({*child, 1000000});
			auto filter = make_uniq<LogicalFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
			expected.push_back({*filter, 0});
			filter->children.push_back(std::move(child));
			branches.push_back(std::move(filter));
		}
		plan = make_uniq<LogicalCrossProduct>(std::move(branches[0]), std::move(branches[1]));
	}
	plan->ResolveOperatorTypes();
	QueryGraphManager graph(*connection.context);
	REQUIRE(graph.Build(optimizer, *plan));
	CardinalityEstimator estimator(graph);
	estimator.Initialize(graph.relation_manager.GetRelationStats(), graph.GetJoinOperators(),
	                     graph.relation_manager.GetColumnSources());
	unordered_set<RelationIndex> inputs;
	for (idx_t i = 0; i < graph.relation_manager.NumRelations(); i++) {
		inputs.insert(RelationIndex(i));
	}
	auto &root = graph.set_manager.GetJoinRelation(inputs);
	auto canonical = estimator.EstimateCardinality(root);
	auto result = graph.ProjectRetainedStats(estimator, root, *plan, PlanEstimateUpdate::UPDATE);
	REQUIRE(result);
	REQUIRE(result->cardinality == canonical);
	for (auto &entry : expected) {
		REQUIRE(entry.op.get().estimated_cardinality == entry.cardinality);
	}
}

TEST_CASE("A positional filter retains its column when a LEFT input is reordered",
          "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer optimizer(*connection.context);
	vector<unique_ptr<LogicalOperator>> inputs;
	for (idx_t side = 0; side < 4; side++) {
		auto definition = TableIndex(100 + side);
		auto input = TableIndex(10 * (side + 1));
		optimizer.AddMaterializedCTEStats(
		    definition, CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {1}, side == 2 ? 100 : 1));
		inputs.push_back(make_uniq<LogicalCTERef>(input, definition, vector<LogicalType> {LogicalType::INTEGER},
		                                          vector<Identifier> {"k"}));
	}
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::LEFT);
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(20), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->children.push_back(std::move(inputs[0]));
	join->children.push_back(make_uniq<LogicalCrossProduct>(
	    make_uniq<LogicalCrossProduct>(std::move(inputs[1]), std::move(inputs[2])), std::move(inputs[3])));
	auto filter = make_uniq<LogicalFilter>(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_EQUAL, make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 2),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(7))));
	filter->children.push_back(std::move(join));
	unique_ptr<LogicalOperator> plan = std::move(filter);
	plan->ResolveOperatorTypes();
	auto expected = ColumnBinding(TableIndex(30), ProjectionIndex(0));
	REQUIRE(plan->GetColumnBindings()[2] == expected);
	plan = optimizer.Optimize(std::move(plan));
	REQUIRE(plan->GetColumnBindings()[2] != expected);
	idx_t found = 0;
	vector<reference<LogicalOperator>> pending {*plan};
	while (!pending.empty()) {
		auto &op = pending.back().get();
		pending.pop_back();
		if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			for (auto &expression : op.expressions) {
				auto &predicate = expression->Cast<BoundFunctionExpression>();
				auto &left = BoundComparisonExpression::Left(predicate);
				REQUIRE(left.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF);
				REQUIRE(left.Cast<BoundColumnRefExpression>().Binding() == expected);
				found++;
			}
		}
		for (auto &child : op.children) {
			pending.push_back(*child);
		}
	}
	REQUIRE(found == 1);
}

TEST_CASE("A positional projection map retains its column when a LEFT input is reordered",
          "[optimizer][relation_statistics][join_order]") {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer optimizer(*connection.context);
	vector<unique_ptr<LogicalOperator>> inputs;
	for (idx_t side = 0; side < 4; side++) {
		auto definition = TableIndex(100 + side);
		auto input = TableIndex(10 * (side + 1));
		optimizer.AddMaterializedCTEStats(
		    definition, CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {1}, side == 2 ? 100 : 1));
		inputs.push_back(make_uniq<LogicalCTERef>(input, definition, vector<LogicalType> {LogicalType::INTEGER},
		                                          vector<Identifier> {"k"}));
	}
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::LEFT);
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(20), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->children.push_back(std::move(inputs[0]));
	join->children.push_back(make_uniq<LogicalCrossProduct>(
	    make_uniq<LogicalCrossProduct>(std::move(inputs[1]), std::move(inputs[2])), std::move(inputs[3])));
	auto original_child_bindings = join->GetColumnBindings();
	auto inner_filter = make_uniq<LogicalFilter>();
	inner_filter->projection_map.emplace_back(ProjectionIndex(2));
	inner_filter->children.push_back(std::move(join));
	auto outer_filter = make_uniq<LogicalFilter>();
	outer_filter->projection_map.emplace_back(ProjectionIndex(0));
	outer_filter->children.push_back(std::move(inner_filter));
	unique_ptr<LogicalOperator> plan = std::move(outer_filter);
	plan->ResolveOperatorTypes();
	auto expected = vector<ColumnBinding> {ColumnBinding(TableIndex(30), ProjectionIndex(0))};
	REQUIRE(plan->GetColumnBindings() == expected);

	plan = optimizer.Optimize(std::move(plan));
	REQUIRE(plan->children[0]->children[0]->GetColumnBindings() != original_child_bindings);
	REQUIRE(plan->GetColumnBindings() == expected);
	REQUIRE(plan->Cast<LogicalFilter>().projection_map == vector<ProjectionIndex> {ProjectionIndex(0)});
	REQUIRE(plan->children[0]->Cast<LogicalFilter>().projection_map == vector<ProjectionIndex> {ProjectionIndex(3)});
}

TEST_CASE("A positional projection map retains its column when a cross product has a reordered LEFT input",
          "[optimizer][relation_statistics][join_order]") {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer optimizer(*connection.context);
	vector<unique_ptr<LogicalOperator>> inputs;
	for (idx_t side = 0; side < 5; side++) {
		auto definition = TableIndex(100 + side);
		auto input = TableIndex(10 * (side + 1));
		optimizer.AddMaterializedCTEStats(
		    definition, CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {1}, side == 2 ? 100 : 1));
		inputs.push_back(make_uniq<LogicalCTERef>(input, definition, vector<LogicalType> {LogicalType::INTEGER},
		                                          vector<Identifier> {"k"}));
	}
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::LEFT);
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(20), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->children.push_back(std::move(inputs[0]));
	join->children.push_back(make_uniq<LogicalCrossProduct>(
	    make_uniq<LogicalCrossProduct>(std::move(inputs[1]), std::move(inputs[2])), std::move(inputs[3])));

	auto enclosing_cross_product = make_uniq<LogicalCrossProduct>(std::move(join), std::move(inputs[4]));
	auto original_child_bindings = enclosing_cross_product->GetColumnBindings();
	REQUIRE(original_child_bindings == vector<ColumnBinding> {ColumnBinding(TableIndex(10), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(20), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(30), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(40), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(50), ProjectionIndex(0))});
	auto outer_filter = make_uniq<LogicalFilter>();
	outer_filter->projection_map.emplace_back(ProjectionIndex(2));
	outer_filter->children.push_back(std::move(enclosing_cross_product));
	unique_ptr<LogicalOperator> plan = std::move(outer_filter);
	plan->ResolveOperatorTypes();
	auto expected = vector<ColumnBinding> {ColumnBinding(TableIndex(30), ProjectionIndex(0))};
	REQUIRE(plan->GetColumnBindings() == expected);

	plan = optimizer.Optimize(std::move(plan));
	auto optimized_child_bindings = plan->children[0]->GetColumnBindings();
	REQUIRE(optimized_child_bindings != original_child_bindings);
	REQUIRE(optimized_child_bindings == vector<ColumnBinding> {ColumnBinding(TableIndex(10), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(50), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(20), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(40), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(30), ProjectionIndex(0))});
	REQUIRE(plan->GetColumnBindings() == expected);
	REQUIRE(plan->Cast<LogicalFilter>().projection_map == vector<ProjectionIndex> {ProjectionIndex(4)});
}

TEST_CASE("A positional projection map is remapped when a child layout changes in a non-reorderable region",
          "[optimizer][relation_statistics][join_order]") {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer optimizer(*connection.context);
	vector<unique_ptr<LogicalOperator>> inputs;
	for (idx_t side = 0; side < 4; side++) {
		auto definition = TableIndex(100 + side);
		auto input = TableIndex(10 * (side + 1));
		optimizer.AddMaterializedCTEStats(
		    definition, CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {1}, side == 2 ? 100 : 1));
		inputs.push_back(make_uniq<LogicalCTERef>(input, definition, vector<LogicalType> {LogicalType::INTEGER},
		                                          vector<Identifier> {"k"}));
	}
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::LEFT);
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(20), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->children.push_back(std::move(inputs[0]));
	join->children.push_back(make_uniq<LogicalCrossProduct>(
	    make_uniq<LogicalCrossProduct>(std::move(inputs[1]), std::move(inputs[2])), std::move(inputs[3])));

	auto cte = make_uniq<LogicalMaterializedCTE>(
	    Identifier("retained"), TableIndex(200), 1, make_uniq<LogicalDummyScan>(TableIndex(201)),
	    make_uniq<LogicalDummyScan>(TableIndex(50)), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	auto enclosing_cross_product = make_uniq<LogicalCrossProduct>(std::move(join), std::move(cte));
	auto original_child_bindings = enclosing_cross_product->GetColumnBindings();
	REQUIRE(original_child_bindings == vector<ColumnBinding> {ColumnBinding(TableIndex(10), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(20), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(30), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(40), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(50), ProjectionIndex(0))});
	auto outer_filter = make_uniq<LogicalFilter>();
	outer_filter->projection_map.emplace_back(ProjectionIndex(2));
	outer_filter->children.push_back(std::move(enclosing_cross_product));
	unique_ptr<LogicalOperator> plan = std::move(outer_filter);
	plan->ResolveOperatorTypes();
	auto expected = vector<ColumnBinding> {ColumnBinding(TableIndex(30), ProjectionIndex(0))};
	REQUIRE(plan->GetColumnBindings() == expected);

	plan = optimizer.Optimize(std::move(plan));
	auto optimized_child_bindings = plan->children[0]->GetColumnBindings();
	REQUIRE(optimized_child_bindings == vector<ColumnBinding> {ColumnBinding(TableIndex(10), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(20), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(40), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(30), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(50), ProjectionIndex(0))});
	REQUIRE(plan->GetColumnBindings() == expected);
	REQUIRE(plan->Cast<LogicalFilter>().projection_map == vector<ProjectionIndex> {ProjectionIndex(3)});
}

enum class ProjectionMapIntermediateOperator { UNMAPPED_FILTER, LIMIT };

static void
CheckProjectionMapRemappingThroughIntermediateOperator(ProjectionMapIntermediateOperator intermediate_kind) {
	DuckDB db;
	Connection connection(db);
	JoinOrderOptimizer optimizer(*connection.context);
	vector<unique_ptr<LogicalOperator>> inputs;
	for (idx_t side = 0; side < 3; side++) {
		auto definition = TableIndex(100 + side);
		auto input = TableIndex(10 * (side + 1));
		optimizer.AddMaterializedCTEStats(
		    definition, CreateStats({ColumnBinding(definition, ProjectionIndex(0))}, {1}, side == 1 ? 100 : 1));
		inputs.push_back(make_uniq<LogicalCTERef>(input, definition, vector<LogicalType> {LogicalType::INTEGER},
		                                          vector<Identifier> {"k"}));
	}
	auto cross_product = make_uniq<LogicalCrossProduct>(
	    make_uniq<LogicalCrossProduct>(std::move(inputs[0]), std::move(inputs[1])), std::move(inputs[2]));
	auto original_child_bindings = cross_product->GetColumnBindings();
	unique_ptr<LogicalOperator> intermediate_operator;
	if (intermediate_kind == ProjectionMapIntermediateOperator::LIMIT) {
		auto limit = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(10), BoundLimitNode::ConstantValue(0));
		limit->children.push_back(std::move(cross_product));
		intermediate_operator = std::move(limit);
	} else {
		auto intermediate_filter = make_uniq<LogicalFilter>();
		intermediate_filter->children.push_back(std::move(cross_product));
		intermediate_operator = std::move(intermediate_filter);
	}
	auto mapped_filter = make_uniq<LogicalFilter>();
	mapped_filter->projection_map.emplace_back(ProjectionIndex(1));
	mapped_filter->children.push_back(std::move(intermediate_operator));
	unique_ptr<LogicalOperator> plan = std::move(mapped_filter);
	plan->ResolveOperatorTypes();
	auto expected = vector<ColumnBinding> {ColumnBinding(TableIndex(20), ProjectionIndex(0))};
	REQUIRE(original_child_bindings == vector<ColumnBinding> {ColumnBinding(TableIndex(10), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(20), ProjectionIndex(0)),
	                                                          ColumnBinding(TableIndex(30), ProjectionIndex(0))});
	REQUIRE(plan->GetColumnBindings() == expected);

	plan = optimizer.Optimize(std::move(plan));
	auto optimized_child_bindings = plan->children[0]->children[0]->GetColumnBindings();
	REQUIRE(optimized_child_bindings == vector<ColumnBinding> {ColumnBinding(TableIndex(10), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(30), ProjectionIndex(0)),
	                                                           ColumnBinding(TableIndex(20), ProjectionIndex(0))});
	REQUIRE(plan->GetColumnBindings() == expected);
	REQUIRE(plan->Cast<LogicalFilter>().projection_map == vector<ProjectionIndex> {ProjectionIndex(2)});
}

TEST_CASE("A positional projection map is remapped through an unmapped filter during join reconstruction",
          "[optimizer][relation_statistics][join_order]") {
	CheckProjectionMapRemappingThroughIntermediateOperator(ProjectionMapIntermediateOperator::UNMAPPED_FILTER);
}

TEST_CASE("A positional projection map is remapped through a limit during join reconstruction",
          "[optimizer][relation_statistics][join_order]") {
	CheckProjectionMapRemappingThroughIntermediateOperator(ProjectionMapIntermediateOperator::LIMIT);
}

enum class UnaryProjectionMapBoundary { WINDOW, UNNEST, SECURE_VIEW, DELIM_JOIN, MATERIALIZED_CTE, LOGICAL_GET };

static void CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary boundary_kind) {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(*connection.Query("CREATE TABLE t(c0 INTEGER)"));
	REQUIRE_NO_FAIL(*connection.Query("INSERT INTO t VALUES (1), (2)"));
	connection.BeginTransaction();

	// Reuse the #30520 binding-changing subtree and vary the relation boundary above it.
	Parser parser(*connection.context);
	parser.ParseQuery(R"SQL(
		WITH cte AS (SELECT c0 FROM t)
		SELECT a.c0
		FROM cte AS a
		RIGHT JOIN cte AS b ON EXISTS (SELECT 1)
		INNER JOIN t AS t0
			ON t0.c0 <= b.c0 AND a.c0 IS NOT DISTINCT FROM b.c0
	)SQL");
	Planner planner(*connection.context);
	planner.CreatePlan(std::move(parser.statements[0]));

	const auto window_index = TableIndex(1000000);
	const auto unnest_index = TableIndex(1000001);
	const auto delim_index = TableIndex(1000002);
	const auto cte_producer_index = TableIndex(1000003);
	const auto cte_index = TableIndex(1000004);
	const auto get_index = TableIndex(1000005);
	vector<ColumnBinding> original_bindings;
	// The parsed plan has not been join-ordered, so the RIGHT JOIN is still a LOGICAL_ANY_JOIN.
	auto wrap_any_join = [&](auto &&self, unique_ptr<LogicalOperator> &op) -> bool {
		if (op->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
			unique_ptr<LogicalOperator> boundary;
			switch (boundary_kind) {
			case UnaryProjectionMapBoundary::WINDOW:
				boundary = LogicalWindow::CreateRowNumberWindow(*planner.binder, std::move(op), window_index);
				break;
			case UnaryProjectionMapBoundary::UNNEST: {
				auto unnest = make_uniq<LogicalUnnest>(unnest_index);
				auto expression = make_uniq<BoundUnnestExpression>(LogicalType::INTEGER);
				expression->ChildMutable() = make_uniq<BoundConstantExpression>(
				    Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value::INTEGER(2)}));
				unnest->expressions.push_back(std::move(expression));
				unnest->children.push_back(std::move(op));
				boundary = std::move(unnest);
				break;
			}
			case UnaryProjectionMapBoundary::SECURE_VIEW:
				boundary = make_uniq<LogicalSecureView>("join_order_map_test", std::move(op));
				break;
			case UnaryProjectionMapBoundary::DELIM_JOIN: {
				auto bindings = op->GetColumnBindings();
				auto delim_join =
				    make_uniq<LogicalComparisonJoin>(JoinType::SEMI, LogicalOperatorType::LOGICAL_DELIM_JOIN);
				delim_join->duplicate_eliminated_columns.push_back(
				    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, bindings[0]));
				delim_join->conditions.emplace_back(
				    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, bindings[0]),
				    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
				                                        ColumnBinding(delim_index, ProjectionIndex(0))),
				    ExpressionType::COMPARE_EQUAL);
				delim_join->children.push_back(std::move(op));
				delim_join->children.push_back(
				    make_uniq<LogicalDelimGet>(delim_index, vector<LogicalType> {LogicalType::INTEGER}));
				boundary = std::move(delim_join);
				break;
			}
			case UnaryProjectionMapBoundary::MATERIALIZED_CTE: {
				auto producer = make_uniq<LogicalDummyScan>(cte_producer_index);
				boundary = make_uniq<LogicalMaterializedCTE>(Identifier("probe_cte"), cte_index, 1, std::move(producer),
				                                             std::move(op), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
				break;
			}
			case UnaryProjectionMapBoundary::LOGICAL_GET: {
				auto bindings = op->GetColumnBindings();
				TableFunction function("join_order_projected_input_test", {}, nullptr);
				auto get = make_uniq<LogicalGet>(get_index, BoundTableFunction(function), nullptr,
				                                 vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"g"});
				get->SetColumnIds({ColumnIndex(0)});
				for (idx_t i = 0; i < bindings.size(); i++) {
					get->projected_input.push_back(i);
				}
				get->children.push_back(std::move(op));
				boundary = std::move(get);
				break;
			}
			}
			original_bindings = boundary->GetColumnBindings();
			auto filter = make_uniq<LogicalFilter>();
			for (idx_t i = 0; i < original_bindings.size(); i++) {
				filter->projection_map.emplace_back(i);
			}
			filter->children.push_back(std::move(boundary));
			op = std::move(filter);
			return true;
		}
		// Inserted boundaries can shift child bindings (e.g. LogicalGet prepends its own columns), so keep ancestor
		// maps valid.
		for (idx_t child_index = 0; child_index < op->children.size(); child_index++) {
			auto &child = op->children[child_index];
			auto projection_map = LogicalOperatorVisitor::GetProjectionMap(*op, child_index);
			vector<ColumnBinding> old_child_bindings;
			if (projection_map && !projection_map->empty()) {
				old_child_bindings = child->GetColumnBindings();
			}
			if (self(self, child)) {
				if (projection_map && !projection_map->empty()) {
					LogicalOperatorVisitor::RemapProjectionMap(*projection_map, old_child_bindings,
					                                           child->GetColumnBindings());
				}
				return true;
			}
		}
		return false;
	};
	REQUIRE(wrap_any_join(wrap_any_join, planner.plan));
	planner.plan->ResolveOperatorTypes();

	auto is_boundary = [&](const LogicalOperator &op) {
		switch (boundary_kind) {
		case UnaryProjectionMapBoundary::WINDOW:
			return op.type == LogicalOperatorType::LOGICAL_WINDOW &&
			       op.Cast<LogicalWindow>().window_index == window_index;
		case UnaryProjectionMapBoundary::UNNEST:
			return op.type == LogicalOperatorType::LOGICAL_UNNEST &&
			       op.Cast<LogicalUnnest>().unnest_index == unnest_index;
		case UnaryProjectionMapBoundary::SECURE_VIEW:
			return op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW;
		case UnaryProjectionMapBoundary::DELIM_JOIN:
			return op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN;
		case UnaryProjectionMapBoundary::MATERIALIZED_CTE:
			return op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
			       op.Cast<LogicalMaterializedCTE>().table_index == cte_index;
		case UnaryProjectionMapBoundary::LOGICAL_GET:
			return op.type == LogicalOperatorType::LOGICAL_GET && op.Cast<LogicalGet>().table_index == get_index;
		}
		return false;
	};
	auto find_boundary_path = [&](auto &&self, LogicalOperator &op, vector<reference<LogicalOperator>> &path) -> bool {
		path.emplace_back(op);
		if (is_boundary(op)) {
			return true;
		}
		for (auto &child : op.children) {
			if (self(self, *child, path)) {
				return true;
			}
		}
		path.pop_back();
		return false;
	};
	auto capture_mapped_filter_outputs = [](const vector<reference<LogicalOperator>> &path) {
		vector<vector<ColumnBinding>> outputs;
		// The path ends at the boundary, so only mapped filters above it are captured.
		for (idx_t i = 0; i + 1 < path.size(); i++) {
			auto &op = path[i].get();
			if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
				continue;
			}
			auto &filter = op.Cast<LogicalFilter>();
			if (!filter.projection_map.empty()) {
				outputs.push_back(op.GetColumnBindings());
			}
		}
		return outputs;
	};

	vector<reference<LogicalOperator>> original_path;
	REQUIRE(find_boundary_path(find_boundary_path, *planner.plan, original_path));
	auto original_mapped_filter_outputs = capture_mapped_filter_outputs(original_path);
	REQUIRE(original_mapped_filter_outputs.size() > 1);

	JoinOrderOptimizer optimizer(*connection.context);
	auto plan = optimizer.Optimize(std::move(planner.plan));
	vector<reference<LogicalOperator>> optimized_path;
	REQUIRE(find_boundary_path(find_boundary_path, *plan, optimized_path));
	REQUIRE(capture_mapped_filter_outputs(optimized_path) == original_mapped_filter_outputs);

	// The boundary itself must have reordered to exercise remapping above it.
	auto optimized_bindings = optimized_path.back().get().GetColumnBindings();
	REQUIRE(optimized_bindings != original_bindings);
	connection.Rollback();
}

TEST_CASE("Unary projection maps above a window follow reordered child bindings",
          "[optimizer][relation_statistics][join_order]") {
	CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary::WINDOW);
}

TEST_CASE("Unary projection maps above an unnest follow reordered child bindings",
          "[optimizer][relation_statistics][join_order]") {
	CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary::UNNEST);
}

TEST_CASE("Unary projection maps above a secure view follow reordered child bindings",
          "[optimizer][relation_statistics][join_order]") {
	CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary::SECURE_VIEW);
}

TEST_CASE("Unary projection maps above a delim join follow reordered child bindings",
          "[optimizer][relation_statistics][join_order]") {
	CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary::DELIM_JOIN);
}

TEST_CASE("Unary projection maps above a materialized CTE follow reordered consumer bindings",
          "[optimizer][relation_statistics][join_order]") {
	CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary::MATERIALIZED_CTE);
}

TEST_CASE("Unary projection maps above a LogicalGet follow reordered child bindings",
          "[optimizer][relation_statistics][join_order]") {
	CheckUnaryProjectionMapRemapping(UnaryProjectionMapBoundary::LOGICAL_GET);
}

TEST_CASE("Join region filters have one statistics owner", "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	for (bool recursive : {false, true}) {
		for (bool nested : {false, true}) {
			for (bool request_stats : {false, true}) {
				for (idx_t wrapper = 0; wrapper < 8; wrapper++) {
					if (nested && (wrapper == 1 || wrapper == 2)) {
						// LIMIT controls exercise the existing root-ancestor handoff.
						continue;
					}
					auto cte_index = TableIndex(10);
					auto reference_index = TableIndex(20);
					auto seed = CreateStats({ColumnBinding(cte_index, ProjectionIndex(0))}, {1}, 1);
					auto reference =
					    make_uniq<LogicalCTERef>(reference_index, cte_index, vector<LogicalType> {LogicalType::INTEGER},
					                             vector<Identifier> {"i"});
					auto filter = make_uniq<LogicalFilter>(BoundComparisonExpression::Create(
					    ExpressionType::COMPARE_LESSTHAN,
					    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
					                                        ColumnBinding(reference_index, ProjectionIndex(0))),
					    make_uniq<BoundConstantExpression>(Value::INTEGER(10))));
					filter->children.push_back(std::move(reference));
					unique_ptr<LogicalOperator> plan = make_uniq<LogicalCrossProduct>(
					    std::move(filter), CreateProjectedDummy(TableIndex(30), TableIndex(31)));
					auto join_before = plan.get();
					double expected = 0.2;
					bool empty = wrapper == 2 || wrapper == 7;
					if (wrapper == 1 || wrapper == 2) {
						auto limit = make_uniq<LogicalLimit>(wrapper == 1 ? BoundLimitNode::ConstantPercentage(50)
						                                                  : BoundLimitNode::ConstantValue(0),
						                                     BoundLimitNode());
						limit->children.push_back(std::move(plan));
						plan = std::move(limit);
						expected = wrapper == 1 ? 0.1 : 0;
					} else if (wrapper >= 3) {
						auto root_filter = make_uniq<LogicalFilter>();
						if (wrapper == 7) {
							root_filter->expressions.push_back(
							    make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
							expected = 0;
						} else {
							const bool cross = wrapper == 4 || wrapper == 5;
							unique_ptr<Expression> rhs =
							    cross ? unique_ptr<Expression>(make_uniq<BoundColumnRefExpression>(
							                LogicalType::INTEGER, ColumnBinding(TableIndex(31), ProjectionIndex(0))))
							          : unique_ptr<Expression>(
							                make_uniq<BoundConstantExpression>(Value::INTEGER(wrapper == 6 ? 0 : 50)));
							root_filter->expressions.push_back(BoundComparisonExpression::Create(
							    wrapper == 6 ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_LESSTHAN,
							    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
							                                        ColumnBinding(reference_index, ProjectionIndex(0))),
							    std::move(rhs)));
							expected = cross ? 0.1 : 0.04;
							if (wrapper == 3 || wrapper == 5) {
								root_filter->expressions.push_back(BoundComparisonExpression::Create(
								    ExpressionType::COMPARE_LESSTHAN,
								    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
								    make_uniq<BoundConstantExpression>(Value::INTEGER(50))));
								if (cross) {
									expected *= 0.2;
								}
							}
						}
						root_filter->projection_map = {ProjectionIndex(1), ProjectionIndex(0), ProjectionIndex(1)};
						root_filter->children.push_back(std::move(plan));
						plan = std::move(root_filter);
					}
					if (nested) {
						plan = make_uniq<LogicalCrossProduct>(std::move(plan),
						                                      CreateProjectedDummy(TableIndex(40), TableIndex(41)));
					}
					plan->ResolveOperatorTypes();
					auto bindings = plan->GetColumnBindings();
					plan->SetEstimatedCardinality(9876);
					auto retained = plan.get();
					if (!recursive && request_stats) {
						auto definition = CreateProjectedDummy(TableIndex(9), cte_index);
						RelationStatsExtractor extractor(*connection.context,
						                                 [&](TableIndex index) -> optional_ptr<LogicalOperator> {
							                                 return index == cte_index ? definition.get() : nullptr;
						                                 });
						auto extracted = extractor.Extract(*plan);
						INFO("read-only nested=" << nested << " wrapper=" << wrapper);
						REQUIRE(extracted);
						REQUIRE(extracted->MatchesBindings(bindings));
						REQUIRE(extracted->cardinality.GetDouble() == Approx(expected));
						REQUIRE(extracted->IsEmpty() == empty);
						REQUIRE(plan->estimated_cardinality == 9876);
					}
					JoinOrderOptimizer optimizer(*connection.context);
					optimizer.AddMaterializedCTEStats(cte_index, std::move(seed));
					if (recursive) {
						optimizer.recursive_cte_indexes.insert(cte_index);
					}
					RelationStats stats;
					plan = optimizer.Optimize(std::move(plan), request_stats ? &stats : nullptr);
					INFO("recursive=" << recursive << " nested=" << nested << " wrapper=" << wrapper);
					REQUIRE(plan->estimated_cardinality == (empty ? 0 : 1));
					if (recursive && !nested) {
						REQUIRE(plan.get() == retained);
						auto &join_after = wrapper == 0 ? *plan : *plan->children[0];
						REQUIRE(&join_after == join_before);
						REQUIRE(join_after.children[0]->type == LogicalOperatorType::LOGICAL_FILTER);
						if (wrapper >= 3) {
							REQUIRE(plan->expressions.size() == (wrapper == 3 || wrapper == 5 ? 2 : 1));
						}
					}
					if (request_stats) {
						REQUIRE(stats.stats_initialized);
						REQUIRE(stats.MatchesBindings(plan->GetColumnBindings()));
						REQUIRE(stats.cardinality.GetDouble() == Approx(expected));
						REQUIRE(stats.IsEmpty() == empty);
						if (wrapper >= 3 && !nested) {
							REQUIRE(stats.MatchesBindings(bindings));
						}
					}
				}
			}
		}
	}
}

TEST_CASE("Multiplicity-one domain retention preserves its row estimate",
          "[optimizer][relation_statistics][current_domain_precision]") {
	for (auto source : {DistinctCountSource::EXACT, DistinctCountSource::HLL, DistinctCountSource::CARDINALITY}) {
		for (double input : {1.0, 1000.0, 1e200}) {
			for (double fraction : {0.1, 1e-100}) {
				for (double domain_scale : {1.0, 2.0}) {
					CardinalityValue rows(input);
					auto output = rows * CardinalityValue(fraction);
					DistinctCount domain(rows * CardinalityValue(domain_scale), source);
					auto retained = RelationStatisticsHelper::EstimateCurrentDomain(domain, rows, output);
					REQUIRE(retained.distinct_count == output);
					REQUIRE(retained.source == DistinctCountSource::CARDINALITY);
				}
			}
		}
		// With two occurrences per value, retention is 1 - (0.9 * 0.9), not the retained row count.
		auto repeated = RelationStatisticsHelper::EstimateCurrentDomain(DistinctCount(500, source), 1000, 100);
		REQUIRE(repeated.distinct_count.GetDouble() == Approx(95));
		REQUIRE(repeated.source == DistinctCountSource::CARDINALITY);
	}
}

TEST_CASE("Independent join inputs already include their root filters",
          "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	for (auto type : {JoinType::SEMI, JoinType::ANTI, JoinType::LEFT}) {
		auto cte_index = TableIndex(10);
		auto rhs_binding = ColumnBinding(TableIndex(20), ProjectionIndex(0));
		auto reference = make_uniq<LogicalCTERef>(rhs_binding.table_index, cte_index,
		                                          vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"i"});
		auto filter = make_uniq<LogicalFilter>(BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_LESSTHAN, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, rhs_binding),
		    make_uniq<BoundConstantExpression>(Value::INTEGER(10))));
		filter->children.push_back(std::move(reference));
		auto join = make_uniq<LogicalComparisonJoin>(type);
		join->children.push_back(CreateProjectedDummy(TableIndex(30), TableIndex(31)));
		join->children.push_back(std::move(filter));
		join->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(
		                                  LogicalType::INTEGER, ColumnBinding(TableIndex(31), ProjectionIndex(0))),
		                              make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, rhs_binding),
		                              ExpressionType::COMPARE_EQUAL);
		join->ResolveOperatorTypes();
		JoinOrderOptimizer optimizer(*connection.context);
		optimizer.AddMaterializedCTEStats(cte_index,
		                                  CreateStats({ColumnBinding(cte_index, ProjectionIndex(0))}, {1}, 1));
		QueryGraphManager graph(*connection.context);
		REQUIRE(graph.Build(optimizer, *join));
		REQUIRE(graph.relation_manager.NumRelations() == 2);
		REQUIRE(graph.relation_manager.GetRelation(RelationIndex(1)).stats.cardinality.GetDouble() == Approx(0.2));
	}
}

TEST_CASE("ON predicates do not own equal WHERE expressions", "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	for (idx_t variant = 0; variant < 3; variant++) {
		const bool nullable_side = variant == 1;
		const bool anti = variant == 2;
		auto lhs = ColumnBinding(TableIndex(20), ProjectionIndex(0));
		auto rhs = ColumnBinding(TableIndex(21), ProjectionIndex(0));
		auto join = make_uniq<LogicalComparisonJoin>(anti ? JoinType::ANTI : JoinType::LEFT);
		for (idx_t side = 0; side < 2; side++) {
			join->children.push_back(make_uniq<LogicalCTERef>(TableIndex(20 + side), TableIndex(10 + side),
			                                                  vector<LogicalType> {LogicalType::INTEGER},
			                                                  vector<Identifier> {"i"}));
		}
		join->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, lhs),
		                              make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, rhs),
		                              ExpressionType::COMPARE_EQUAL);
		join->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, lhs),
		                              make_uniq<BoundConstantExpression>(Value::INTEGER(5)),
		                              ExpressionType::COMPARE_LESSTHAN);
		auto filter = make_uniq<LogicalFilter>(BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_LESSTHAN,
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, nullable_side ? rhs : lhs),
		    make_uniq<BoundConstantExpression>(Value::INTEGER(5))));
		filter->children.push_back(std::move(join));
		unique_ptr<LogicalOperator> plan = std::move(filter);
		plan->ResolveOperatorTypes();
		JoinOrderOptimizer optimizer(*connection.context);
		for (idx_t side = 0; side < 2; side++) {
			auto index = TableIndex(10 + side);
			optimizer.AddMaterializedCTEStats(index, CreateStats({ColumnBinding(index, ProjectionIndex(0))}, {10}, 10));
		}
		RelationStats stats;
		plan = optimizer.Optimize(std::move(plan), stats);
		REQUIRE(stats.stats_initialized);
		REQUIRE(stats.MatchesBindings(plan->GetColumnBindings()));
		// Residual ANTI conditions retain the existing .2 fallback.
		// Its separate WHERE contributes another .2, without being consumed by ON.
		REQUIRE(stats.cardinality.GetDouble() == Approx(anti ? 0.4 : 2));
		REQUIRE(plan->estimated_cardinality == (anti ? 1 : 2));
	}
}

TEST_CASE("Incomplete retained regions do not prepare a partial predicate model",
          "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	auto options = make_uniq<SampleOptions>();
	options->sample_size = Value::DOUBLE(50);
	options->is_percentage = true;
	options->method = SampleMethod::BERNOULLI_SAMPLE;
	auto sample = make_uniq<LogicalSample>(std::move(options), CreateProjectedDummy(TableIndex(50), TableIndex(51)));
	auto pair = make_uniq<LogicalCrossProduct>(CreateProjectedDummy(TableIndex(10), TableIndex(11)),
	                                           CreateProjectedDummy(TableIndex(30), TableIndex(31)));
	unique_ptr<LogicalOperator> plan = make_uniq<LogicalCrossProduct>(std::move(pair), std::move(sample));
	plan->ResolveOperatorTypes();
	auto retained = plan.get();
	JoinOrderOptimizer optimizer(*connection.context);
	SECTION("Graph preparation") {
		QueryGraphManager graph(*connection.context);
		REQUIRE_FALSE(graph.Build(optimizer, *plan));
		REQUIRE_FALSE(graph.relation_manager.HasCompleteStats());
		REQUIRE(graph.relation_manager.NumRelations() == 2);
		REQUIRE(graph.relation_manager.relation_mapping.empty());
		REQUIRE(graph.relation_manager.GetColumnSources().empty());
		REQUIRE(graph.GetJoinOperators().empty());
	}
	SECTION("Optimizer handoff") {
		RelationStats stats;
		plan = optimizer.Optimize(std::move(plan), stats);
		REQUIRE(plan.get() == retained);
		REQUIRE_FALSE(stats.stats_initialized);
		REQUIRE(plan->children[1]->type == LogicalOperatorType::LOGICAL_SAMPLE);
	}
}

TEST_CASE("Singleton regions forward statistics without graph preparation", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto cte = TableIndex(10);
	unique_ptr<LogicalOperator> plan = make_uniq<LogicalCTERef>(
	    TableIndex(20), cte, vector<LogicalType> {LogicalType::INTEGER, LogicalType::LIST(LogicalType::INTEGER)},
	    vector<Identifier> {"k", "items"});
	auto seed =
	    CreateStats({ColumnBinding(cte, ProjectionIndex(0)), ColumnBinding(cte, ProjectionIndex(1))}, {4, 2}, 8);
	seed.row_retention = 0.5;
	seed.table_name = "source";
	seed.columns[0].total_domain.distinct_count = 16;
	seed.columns[0].semi_anti_join_domain_evidence.MarkUnique();
	seed.columns[0].semi_anti_join_domain_evidence.TightenDomainBound(6);
	seed.columns[0].base_stats = make_shared_ptr<BaseStatistics>(BaseStatistics::CreateUnknown(LogicalType::INTEGER));
	seed.columns[0].value_bounds = seed.columns[0].base_stats;
	seed.columns[1].list_stats =
	    make_shared_ptr<BaseStatistics>(BaseStatistics::CreateUnknown(LogicalType::LIST(LogicalType::INTEGER)));
	JoinOrderOptimizer optimizer(*connection.context);
	optimizer.AddMaterializedCTEStats(cte, RelationStats(seed));
	auto verify_unprepared = [&](QueryGraphManager &graph) {
		auto &relations = graph.relation_manager;
		REQUIRE(relations.HasCompleteStats());
		REQUIRE(relations.NumRelations() == 1);
		REQUIRE(relations.relation_mapping.empty());
		REQUIRE(relations.GetColumnSources().empty());
		ColumnBinding normalized;
		REQUIRE_FALSE(relations.TryNormalizeBinding(plan->GetColumnBindings()[0], normalized));
		REQUIRE(relations.GetRelation(RelationIndex(0)).stats.unique_keys.empty());
	};
	SECTION("Optimizing graph") {
		QueryGraphManager graph(*connection.context);
		REQUIRE_FALSE(graph.Build(optimizer, *plan));
		verify_unprepared(graph);
	}
	SECTION("Read-only graph") {
		auto input = RelationStatisticsHelper::RebindOutputStats(seed, *plan);
		REQUIRE(input);
		RelationStatsExtractor extractor(
		    *connection.context, [&](LogicalOperator &) -> optional_ptr<const RelationStats> { return *input; }, {});
		QueryGraphManager graph(*connection.context);
		REQUIRE_FALSE(graph.BuildForEstimation(extractor, *plan));
		verify_unprepared(graph);
	}
	SECTION("Optimizer handoff") {
		RelationStats output;
		plan = optimizer.Optimize(std::move(plan), output);
		REQUIRE(output.stats_initialized);
		REQUIRE(output.MatchesBindings(plan->GetColumnBindings()));
		REQUIRE(output.cardinality == seed.cardinality);
		REQUIRE(output.max_cardinality == seed.max_cardinality);
		REQUIRE(output.row_retention == seed.row_retention);
		REQUIRE(output.table_name == seed.table_name);
		REQUIRE(output.columns[0].name == seed.columns[0].name);
		REQUIRE(output.columns[0].total_domain.distinct_count == 16);
		REQUIRE(output.columns[0].current_domain.distinct_count == 4);
		REQUIRE(output.columns[0].total_domain.source == DistinctCountSource::EXACT);
		REQUIRE(output.columns[0].semi_anti_join_domain_evidence.GetDomainBound().GetIndex() == 6);
		REQUIRE(*output.columns[0].GetSupportedSemiAntiDomainSize() == 4);
		REQUIRE(output.columns[0].base_stats == seed.columns[0].base_stats);
		REQUIRE(output.columns[0].value_bounds == seed.columns[0].value_bounds);
		REQUIRE(output.columns[1].list_stats == seed.columns[1].list_stats);
	}
}

TEST_CASE("Complete retained regions prepare relation metadata", "[optimizer][relation_statistics][retained_region]") {
	DuckDB db;
	Connection connection(db);
	auto cte = TableIndex(10);
	auto input = TableIndex(20);
	auto reference =
	    make_uniq<LogicalCTERef>(input, cte, vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"k"});
	auto plan =
	    make_uniq<LogicalCrossProduct>(std::move(reference), CreateProjectedDummy(TableIndex(30), TableIndex(31)));
	JoinOrderOptimizer optimizer(*connection.context);
	optimizer.AddMaterializedCTEStats(cte, CreateStats({ColumnBinding(cte, ProjectionIndex(0))}, {2}, 2));
	optimizer.recursive_cte_indexes.insert(cte);
	QueryGraphManager graph(*connection.context);
	REQUIRE_FALSE(graph.Build(optimizer, *plan));
	auto &relations = graph.relation_manager;
	REQUIRE(relations.HasCompleteStats());
	REQUIRE(relations.NumRelations() == 2);
	REQUIRE(relations.HasRecursiveRelations());
	REQUIRE(relations.GetRelation(RelationIndex(0)).recursive_properties.depends_on_recursive_input);
	ColumnBinding normalized;
	REQUIRE(relations.TryNormalizeBinding(ColumnBinding(input, ProjectionIndex(0)), normalized));
	REQUIRE(normalized == ColumnBinding(TableIndex(0), ProjectionIndex(0)));
	REQUIRE(graph.GetJoinOperators().size() == 1);
}

TEST_CASE("Composite SEMI domains retain their correlation constraints", "[optimizer][relation_statistics]") {
	auto left_binding = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto second_left_binding = ColumnBinding(TableIndex(10), ProjectionIndex(1));
	auto right_binding = ColumnBinding(TableIndex(20), ProjectionIndex(0));
	auto second_right_binding = ColumnBinding(TableIndex(20), ProjectionIndex(1));
	vector<SemiAntiJoinDomain> composite_domains {{1000, 100, left_binding, right_binding},
	                                              {1000, 100, second_left_binding, second_right_binding}};
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(1000, 1000, 0.5, JoinType::SEMI,
	                                                                  composite_domains, false)
	            .cardinality == 100);
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(1000, 1000, 0.5, JoinType::SEMI,
	                                                                  composite_domains, true)
	            .cardinality == 200);

	vector<SemiAntiJoinDomain> shared_endpoint_domains {{1000, 100, left_binding, right_binding},
	                                                    {1000, 100, left_binding, second_right_binding}};
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(1000, 1000, 0.5, JoinType::SEMI,
	                                                                  shared_endpoint_domains, false)
	            .cardinality == 10);
	vector<SemiAntiJoinDomain> full_coverage {{1000, 1000, left_binding, right_binding}};
	REQUIRE(
	    RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(1000, 1000, 1, JoinType::ANTI, full_coverage, false)
	        .cardinality == 0);
}

TEST_CASE("Nested empty SEMI remains exact in logical estimates", "[optimizer][relation_statistics]") {
	for (auto outer_join_type : {JoinType::SEMI, JoinType::ANTI}) {
		JoinRelationSetManager set_manager;
		auto &left_set = set_manager.GetJoinRelation(RelationIndex(0));
		auto &right_set = set_manager.GetJoinRelation(RelationIndex(1));
		auto &empty_set = set_manager.GetJoinRelation(RelationIndex(2));
		auto &inner_set = set_manager.Union(right_set, empty_set);
		auto &root_set = set_manager.Union(left_set, inner_set);
		auto left_binding = ColumnBinding(TableIndex(0), ProjectionIndex(0));
		auto right_binding = ColumnBinding(TableIndex(1), ProjectionIndex(0));
		auto empty_binding = ColumnBinding(TableIndex(2), ProjectionIndex(0));

		auto inner_comparison = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right_binding),
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, empty_binding));
		FilterInfo inner_filter(std::move(inner_comparison), inner_set, 0, JoinType::SEMI);
		inner_filter.SetLeftSet(right_set);
		inner_filter.SetRightSet(empty_set);
		inner_filter.left_binding = right_binding;
		inner_filter.right_binding = empty_binding;
		inner_filter.source_operator_index = optional_idx(0);
		inner_filter.semantic_left_set = right_set;
		inner_filter.semantic_right_set = empty_set;

		auto outer_comparison = BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left_binding),
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right_binding));
		FilterInfo outer_filter(std::move(outer_comparison), root_set, 1, outer_join_type);
		outer_filter.SetLeftSet(left_set);
		outer_filter.SetRightSet(inner_set);
		outer_filter.left_binding = left_binding;
		outer_filter.right_binding = right_binding;
		outer_filter.source_operator_index = optional_idx(1);
		outer_filter.semantic_left_set = left_set;
		outer_filter.semantic_right_set = inner_set;

		JoinPredicateModel predicate_model;
		predicate_model.RegisterPredicate(inner_filter, JoinPredicateClass::SEMI_ANTI_JOIN, right_binding,
		                                  empty_binding);
		predicate_model.RegisterPredicate(outer_filter, JoinPredicateClass::SEMI_ANTI_JOIN, left_binding,
		                                  right_binding);
		CardinalityEstimator estimator(set_manager, predicate_model);

		auto left_stats = CreateStats({left_binding}, {1000}, 1000);
		auto right_stats = CreateStats({right_binding}, {100}, 100);
		auto empty_stats = CreateStats({empty_binding}, {0}, 0);
		vector<unique_ptr<JoinOrderOperator>> operators;
		AddOperator(operators, set_manager, right_set, empty_set, JoinOrderOperatorType::SEMI);
		auto type = outer_join_type == JoinType::SEMI ? JoinOrderOperatorType::SEMI : JoinOrderOperatorType::ANTI;
		AddOperator(operators, set_manager, left_set, inner_set, type);
		estimator.Initialize({left_stats, right_stats, empty_stats}, operators);
		auto inner_rows = estimator.EstimateCardinality(inner_set);
		auto outer_rows = estimator.EstimateCardinality(root_set);
		REQUIRE(outer_rows.GetDouble() == (outer_join_type == JoinType::SEMI ? 0 : 1000));
		REQUIRE(inner_rows.IsZero());
	}
}

TEST_CASE("Empty multi-relation preserved SEMI remains exact", "[optimizer][relation_statistics]") {
	JoinRelationSetManager set_manager;
	auto &nonempty_set = set_manager.GetJoinRelation(RelationIndex(0));
	auto &empty_set = set_manager.GetJoinRelation(RelationIndex(1));
	auto &rhs_set = set_manager.GetJoinRelation(RelationIndex(2));
	auto &preserved_set = set_manager.Union(nonempty_set, empty_set);
	auto &root_set = set_manager.Union(preserved_set, rhs_set);
	auto nonempty_binding = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	auto empty_binding = ColumnBinding(TableIndex(1), ProjectionIndex(0));
	auto rhs_binding = ColumnBinding(TableIndex(2), ProjectionIndex(0));

	auto comparison = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_EQUAL, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, nonempty_binding),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, rhs_binding));
	FilterInfo filter(std::move(comparison), root_set, 0, JoinType::SEMI);
	filter.SetLeftSet(preserved_set);
	filter.SetRightSet(rhs_set);
	filter.left_binding = nonempty_binding;
	filter.right_binding = rhs_binding;
	filter.source_operator_index = optional_idx(0);
	filter.semantic_left_set = preserved_set;
	filter.semantic_right_set = rhs_set;

	JoinPredicateModel predicate_model;
	predicate_model.RegisterPredicate(filter, JoinPredicateClass::SEMI_ANTI_JOIN, nonempty_binding, rhs_binding);
	CardinalityEstimator estimator(set_manager, predicate_model);

	auto nonempty_stats = CreateStats({nonempty_binding}, {100}, 100);
	auto empty_stats = CreateStats({empty_binding}, {0}, 0);
	auto rhs_stats = CreateStats({rhs_binding}, {100}, 100);
	vector<unique_ptr<JoinOrderOperator>> operators;
	AddOperator(operators, set_manager, preserved_set, rhs_set, JoinOrderOperatorType::SEMI);
	estimator.Initialize({nonempty_stats, empty_stats, rhs_stats}, operators);
	REQUIRE(estimator.EstimateCardinality(root_set).IsZero());
	REQUIRE(estimator.EstimateCardinality(preserved_set).IsZero());
}

static unique_ptr<Expression> CreateJoinComparison(ColumnBinding left, ColumnBinding right, ExpressionType type) {
	return BoundComparisonExpression::Create(type, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left),
	                                         make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right));
}

TEST_CASE("Equivalent inner regions project the same statistics after either split",
          "[optimizer][relation_statistics]") {
	for (bool right_first : {false, true}) {
		JoinRelationSetManager sets;
		JoinPredicateModel model;
		vector<unique_ptr<FilterInfo>> filters;
		vector<ColumnBinding> bindings;
		vector<RelationStats> inputs;
		JoinEqualityClass group;
		group.index = 0;
		for (idx_t i = 0; i < 3; i++) {
			auto binding = ColumnBinding(TableIndex(i), ProjectionIndex(0));
			bindings.push_back(binding);
			inputs.push_back(CreateStats({binding}, {10}, 10 * (i + 1)));
			group.columns.insert(binding);
			group.relations.insert(RelationIndex(i));
			if (i == 0) {
				continue;
			}
			auto &left = sets.GetJoinRelation(RelationIndex(i - 1));
			auto &right = sets.GetJoinRelation(RelationIndex(i));
			auto filter =
			    make_uniq<FilterInfo>(CreateJoinComparison(bindings[i - 1], binding, ExpressionType::COMPARE_EQUAL),
			                          sets.Union(left, right), i - 1);
			filter->SetLeftSet(left);
			filter->SetRightSet(right);
			filter->left_binding = bindings[i - 1];
			filter->right_binding = binding;
			auto &predicate =
			    model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, bindings[i - 1], binding);
			group.edges.emplace_back(predicate, RelationIndex(i - 1), RelationIndex(i), bindings[i - 1], binding);
			filters.push_back(std::move(filter));
		}
		model.AddEqualityClass(std::move(group));
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(inputs);
		auto &a = sets.GetJoinRelation(RelationIndex(0));
		auto &b = sets.GetJoinRelation(RelationIndex(1));
		auto &c = sets.GetJoinRelation(RelationIndex(2));
		auto &ab = sets.Union(a, b);
		auto &bc = sets.Union(b, c);
		auto &root = sets.Union(ab, c);
		REQUIRE(estimator.EstimateCardinality(right_first ? bc : ab) == (right_first ? 60 : 20));
		auto before = estimator.ProjectStats(root, bindings);
		REQUIRE(before);
		REQUIRE(before->cardinality == 60);
		REQUIRE(estimator.EstimateCardinality(right_first ? ab : bc) == (right_first ? 20 : 60));
		auto after = estimator.ProjectStats(root, bindings);
		REQUIRE(after);
		REQUIRE(after->cardinality == before->cardinality);
		for (idx_t i = 0; i < bindings.size(); i++) {
			REQUIRE(before->columns[i].current_domain.distinct_count == 10);
			REQUIRE(after->columns[i].current_domain.distinct_count ==
			        before->columns[i].current_domain.distinct_count);
		}
	}
}

TEST_CASE("Join source populations survive changes in relation cardinality", "[optimizer][relation_statistics]") {
	for (auto current_rows : {idx_t(100000), idx_t(8006)}) {
		for (auto weak_source : {DistinctCountSource::CARDINALITY, DistinctCountSource::MIN_MAX}) {
			JoinRelationSetManager sets;
			JoinPredicateModel model;
			auto left = ColumnBinding(TableIndex(0), ProjectionIndex(0));
			auto right = ColumnBinding(TableIndex(1), ProjectionIndex(0));
			auto &lhs = sets.GetJoinRelation(RelationIndex(0));
			auto &rhs = sets.GetJoinRelation(RelationIndex(1));
			auto &joined = sets.Union(lhs, rhs);
			FilterInfo filter(CreateJoinComparison(left, right, ExpressionType::COMPARE_EQUAL), joined, 0);
			filter.SetLeftSet(lhs);
			filter.SetRightSet(rhs);
			filter.left_binding = left;
			filter.right_binding = right;
			auto &predicate = model.RegisterPredicate(filter, JoinPredicateClass::INNER_EQUALITY, left, right);
			JoinEqualityClass group;
			group.index = 0;
			group.columns = {left, right};
			group.relations = {RelationIndex(0), RelationIndex(1)};
			group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(1), left, right);
			model.AddEqualityClass(std::move(group));
			auto left_stats = CreateStats({left}, {50}, current_rows);
			auto right_stats = CreateStats({right}, {10000}, 10000);
			right_stats.columns[0].total_domain = DistinctCount(20000, weak_source);
			join_column_sources_t sources;
			sources.emplace(left, JoinColumnSources({ColumnBinding(TableIndex(10), ProjectionIndex(0)), 100000, 100000,
			                                         left_stats.columns[0].total_domain}));
			sources.emplace(right, JoinColumnSources({ColumnBinding(TableIndex(20), ProjectionIndex(0)), 20000, 10000,
			                                          right_stats.columns[0].total_domain}));
			sources.at(right).equivalents.push_back({ColumnBinding(TableIndex(30), ProjectionIndex(0)), 200, 100,
			                                         DistinctCount(200, DistinctCountSource::MIN_MAX)});
			CardinalityEstimator estimator(sets, model);
			estimator.Initialize({left_stats, right_stats}, {}, sources);
			auto expected = weak_source == DistinctCountSource::MIN_MAX ? current_rows : current_rows * 200;
			REQUIRE(estimator.EstimateCardinality(joined).GetIndex() == expected);
		}
	}
}

TEST_CASE("Synthetic relation rows do not replace a base join domain", "[optimizer][relation_statistics]") {
	for (auto synthetic_rows : {idx_t(6), idx_t(600)}) {
		JoinRelationSetManager sets;
		JoinPredicateModel model;
		vector<ColumnBinding> bindings;
		vector<RelationStats> stats;
		join_column_sources_t sources;
		JoinEqualityClass group;
		group.index = 0;
		vector<unique_ptr<FilterInfo>> filters;
		vector<idx_t> populations {100000, 20000, synthetic_rows};
		for (idx_t i = 0; i < populations.size(); i++) {
			bindings.emplace_back(TableIndex(i), ProjectionIndex(0));
			stats.push_back(CreateStats({bindings.back()}, {populations[i]}, populations[i]));
			stats.back().columns[0].total_domain = DistinctCount(populations[i], DistinctCountSource::CARDINALITY);
			group.columns.insert(bindings.back());
			group.relations.insert(RelationIndex(i));
			if (i < 2) {
				sources.emplace(
				    bindings.back(),
				    JoinColumnSources({ColumnBinding(TableIndex(10 + i), ProjectionIndex(0)), populations[i],
				                       populations[i], stats.back().columns[0].total_domain}));
			}
			if (i == 0) {
				continue;
			}
			auto &lhs = sets.GetJoinRelation(RelationIndex(0));
			auto &rhs = sets.GetJoinRelation(RelationIndex(i));
			auto filter = make_uniq<FilterInfo>(
			    CreateJoinComparison(bindings[0], bindings[i], ExpressionType::COMPARE_EQUAL), sets.Union(lhs, rhs), i);
			filter->SetLeftSet(lhs);
			filter->SetRightSet(rhs);
			filter->left_binding = bindings[0];
			filter->right_binding = bindings[i];
			auto &predicate =
			    model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, bindings[0], bindings[i]);
			group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(i), bindings[0], bindings[i]);
			filters.push_back(std::move(filter));
		}
		model.AddEqualityClass(std::move(group));
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(stats, {}, sources);
		auto &base_join = sets.Union(sets.GetJoinRelation(RelationIndex(0)), sets.GetJoinRelation(RelationIndex(1)));
		REQUIRE(estimator.EstimateCardinality(base_join).GetIndex() == 500000);
		auto &full_join = sets.Union(base_join, sets.GetJoinRelation(RelationIndex(2)));
		REQUIRE(estimator.EstimateCardinality(full_join).GetIndex() == 500000);
	}
}

TEST_CASE("Min-max uplift counts sources and rejects unknown reliable populations",
          "[optimizer][relation_statistics]") {
	for (idx_t provenance : {idx_t(0), idx_t(1), idx_t(2)}) {
		// Same source alias, independent source, or reliable statistics behind a boundary.
		JoinRelationSetManager sets;
		JoinPredicateModel model;
		vector<ColumnBinding> bindings;
		vector<RelationStats> stats;
		join_column_sources_t sources;
		JoinEqualityClass group;
		group.index = 0;
		vector<unique_ptr<FilterInfo>> filters;
		for (idx_t i = 0; i < 3; i++) {
			bindings.emplace_back(TableIndex(i), ProjectionIndex(0));
			stats.push_back(CreateStats({bindings.back()}, {i == 2 ? idx_t(1000) : idx_t(50)}, i == 2 ? 1000 : 10000));
			if (i == 2) {
				stats.back().columns[0].total_domain.source = DistinctCountSource::MIN_MAX;
			}
			auto origin = provenance == 0 && i == 1 ? idx_t(10) : 10 + i;
			if (provenance != 2 || i != 1) {
				sources.emplace(bindings.back(),
				                JoinColumnSources({ColumnBinding(TableIndex(origin), ProjectionIndex(0)),
				                                   i == 2 ? idx_t(1000) : idx_t(10000), stats.back().cardinality,
				                                   stats.back().columns[0].total_domain}));
			}
			group.columns.insert(bindings.back());
			group.relations.insert(RelationIndex(i));
			if (i == 0) {
				continue;
			}
			auto &lhs = sets.GetJoinRelation(RelationIndex(0));
			auto &rhs = sets.GetJoinRelation(RelationIndex(i));
			auto filter = make_uniq<FilterInfo>(
			    CreateJoinComparison(bindings[0], bindings[i], ExpressionType::COMPARE_EQUAL), sets.Union(lhs, rhs), i);
			filter->SetLeftSet(lhs);
			filter->SetRightSet(rhs);
			filter->left_binding = bindings[0];
			filter->right_binding = bindings[i];
			auto &predicate =
			    model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, bindings[0], bindings[i]);
			group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(i), bindings[0], bindings[i]);
			filters.push_back(std::move(filter));
		}
		model.AddEqualityClass(std::move(group));
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(stats, {}, sources);
		auto &joined = sets.Union(sets.GetJoinRelation(RelationIndex(0)), sets.GetJoinRelation(RelationIndex(2)));
		REQUIRE(estimator.EstimateCardinality(joined).GetIndex() == (provenance == 0 ? 10000 : 200000));
	}
}

TEST_CASE("Predicate-local fallback domains order competing equality edges", "[optimizer][relation_statistics]") {
	for (bool reverse_classes : {false, true}) {
		for (bool reverse_edges : {false, true}) {
			JoinRelationSetManager sets;
			JoinPredicateModel model;
			vector<RelationStats> stats;
			join_column_sources_t sources;
			vector<unique_ptr<FilterInfo>> filters;
			for (idx_t i = 0; i < 3; i++) {
				auto first = ColumnBinding(TableIndex(i), ProjectionIndex(0));
				auto second = ColumnBinding(TableIndex(i), ProjectionIndex(1));
				idx_t rows = i == 2 ? 10 : 1000;
				stats.push_back(CreateStats({first, second}, {rows, MinValue<idx_t>(rows, 100)}, rows));
				stats.back().columns[0].total_domain.source = DistinctCountSource::CARDINALITY;
				stats.back().columns[1].total_domain = DistinctCount(100, DistinctCountSource::MIN_MAX);
				if (i != 2) {
					sources.emplace(first, JoinColumnSources({first, idx_t(rows), idx_t(rows),
					                                          stats.back().columns[0].total_domain}));
				}
			}
			for (idx_t class_index = 0; class_index < 2; class_index++) {
				auto column = reverse_classes ? 1 - class_index : class_index;
				JoinEqualityClass group;
				group.index = class_index;
				vector<idx_t> targets = column == 0 ? vector<idx_t> {1, 2} : vector<idx_t> {2};
				if (reverse_edges) {
					std::reverse(targets.begin(), targets.end());
				}
				for (auto target : targets) {
					auto left = ColumnBinding(TableIndex(0), ProjectionIndex(column));
					auto right = ColumnBinding(TableIndex(target), ProjectionIndex(column));
					auto &lhs = sets.GetJoinRelation(RelationIndex(0));
					auto &rhs = sets.GetJoinRelation(RelationIndex(target));
					auto filter =
					    make_uniq<FilterInfo>(CreateJoinComparison(left, right, ExpressionType::COMPARE_EQUAL),
					                          sets.Union(lhs, rhs), filters.size());
					filter->SetLeftSet(lhs);
					filter->SetRightSet(rhs);
					filter->left_binding = left;
					filter->right_binding = right;
					auto &predicate = model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, left, right);
					group.columns.insert(left);
					group.columns.insert(right);
					group.relations.insert(RelationIndex(0));
					group.relations.insert(RelationIndex(target));
					group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(target), left, right);
					filters.push_back(std::move(filter));
				}
				model.AddEqualityClass(std::move(group));
			}
			CardinalityEstimator estimator(sets, model);
			estimator.Initialize(stats, {}, sources);
			auto &base = sets.Union(sets.GetJoinRelation(RelationIndex(0)), sets.GetJoinRelation(RelationIndex(1)));
			auto &all = sets.Union(base, sets.GetJoinRelation(RelationIndex(2)));
			REQUIRE(estimator.EstimateCardinality(base).GetIndex() == 5000);
			// AB retains domain 200. AC's direct domains 100 and 10 give joint domain 200.
			REQUIRE(estimator.EstimateCardinality(all).GetIndex() == 250);
		}
	}
}

TEST_CASE("Join cardinality divides large products before converting to double",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	const idx_t count = 20;
	const idx_t population = idx_t(1) << 60;
	for (idx_t rows : {population, population >> 4}) {
		for (bool equality : {false, true}) {
			CAPTURE(rows, equality);
			JoinRelationSetManager sets;
			JoinPredicateModel model;
			vector<unique_ptr<FilterInfo>> filters;
			vector<RelationStats> stats;
			JoinEqualityClass group;
			group.index = 0;
			auto root = &sets.GetJoinRelation(RelationIndex(0));
			for (idx_t i = 0; i < count; i++) {
				auto binding = ColumnBinding(TableIndex(i), ProjectionIndex(0));
				auto &relation = sets.GetJoinRelation(RelationIndex(i));
				stats.push_back(CreateStats({binding}, {rows}, rows));
				stats.back().columns[0].total_domain = DistinctCount(population, DistinctCountSource::EXACT);
				group.columns.insert(binding);
				group.relations.insert(RelationIndex(i));
				if (i > 0) {
					auto previous = ColumnBinding(TableIndex(i - 1), ProjectionIndex(0));
					auto &left = sets.GetJoinRelation(RelationIndex(i - 1));
					if (equality) {
						auto filter = make_uniq<FilterInfo>(
						    CreateJoinComparison(previous, binding, ExpressionType::COMPARE_EQUAL),
						    sets.Union(left, relation), i - 1);
						filter->SetLeftSet(left);
						filter->SetRightSet(relation);
						filter->left_binding = previous;
						filter->right_binding = binding;
						auto &predicate =
						    model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, previous, binding);
						group.edges.emplace_back(predicate, RelationIndex(i - 1), RelationIndex(i), previous, binding);
						filters.push_back(std::move(filter));
					}
					root = &sets.Union(*root, relation);
				}
			}
			if (equality) {
				model.AddEqualityClass(std::move(group));
			}
			CardinalityEstimator estimator(sets, model);

			estimator.Initialize(stats);
			if (equality) {
				// Neither product fits in a double. The quotients are 2^60 and 2^-20.
				auto expected = rows == population ? double(population) : std::ldexp(1.0, -20);
				REQUIRE(estimator.EstimateCardinality(*root).GetDouble() == Approx(expected));
				REQUIRE(estimator.EstimateCardinality(*root).GetIndex() == MaxValue<idx_t>(1, idx_t(expected)));
			} else {
				REQUIRE(std::isinf(estimator.EstimateCardinality(*root).GetDouble()));
				REQUIRE(estimator.EstimateCardinality(*root).GetIndex() == NumericLimits<idx_t>::Maximum());
			}
		}
	}
}

TEST_CASE("Logical cardinalities recover across cached overflowing and underflowing subsets",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	const idx_t population = idx_t(1) << 60;
	for (bool overflow : {false, true}) {
		CAPTURE(overflow);
		const idx_t count = overflow ? 21 : 22;
		JoinRelationSetManager sets;
		JoinPredicateModel model;
		vector<RelationStats> stats;
		vector<unique_ptr<FilterInfo>> filters;
		for (idx_t i = 0; i < count; i++) {
			const idx_t columns = overflow && i == 20 ? 20 : 2;
			const idx_t rows = overflow || i >= 20 ? population : 1;
			vector<ColumnBinding> bindings;
			vector<idx_t> domains;
			for (idx_t column = 0; column < columns; column++) {
				bindings.emplace_back(TableIndex(i), ProjectionIndex(column));
				domains.push_back(rows);
			}
			stats.push_back(CreateStats(bindings, domains, rows));
			for (auto &column : stats.back().columns) {
				column.total_domain = DistinctCount(population, DistinctCountSource::EXACT);
			}
		}
		for (idx_t i = 0; i < (overflow ? 20 : 19); i++) {
			auto right_index = overflow ? 20 : i + 1;
			auto a = ColumnBinding(TableIndex(i), ProjectionIndex(1));
			auto b = ColumnBinding(TableIndex(right_index), ProjectionIndex(overflow ? i : 0));
			auto &left = sets.GetJoinRelation(RelationIndex(i));
			auto &right = sets.GetJoinRelation(RelationIndex(right_index));
			auto filter = make_uniq<FilterInfo>(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL),
			                                    sets.Union(left, right), i);
			filter->SetLeftSet(left);
			filter->SetRightSet(right);
			filter->left_binding = a;
			filter->right_binding = b;
			auto &predicate = model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, a, b);
			JoinEqualityClass group;
			group.index = i;
			group.columns = {a, b};
			group.relations = {RelationIndex(i), RelationIndex(right_index)};
			group.edges.emplace_back(predicate, RelationIndex(i), RelationIndex(right_index), a, b);
			model.AddEqualityClass(std::move(group));
			filters.push_back(std::move(filter));
		}
		CardinalityEstimator estimator(sets, model);

		estimator.Initialize(stats);
		reference<JoinRelationSet> prefix = sets.GetJoinRelation(RelationIndex(0));
		CardinalityValue rows(stats[0].cardinality);
		for (idx_t i = 1; i < count; i++) {
			auto &right = sets.GetJoinRelation(RelationIndex(i));
			prefix = sets.Union(prefix, right);
			rows = estimator.EstimateCardinality(prefix);
			if (i == 19) {
				// The stored candidate is 2^1200 or 2^-1140; both must survive conversion boundaries.
				REQUIRE_FALSE(rows.IsZero());
				if (overflow) {
					REQUIRE(std::isinf(rows.GetDouble()));
				} else {
					REQUIRE(rows.GetDouble() == 0);
				}
			}
		}
		auto expected = overflow ? double(population) : std::ldexp(1.0, -1020);
		REQUIRE(rows.GetDouble() == expected);
	}
}

TEST_CASE("Tiny positive cardinalities remain distinct from zero",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	CardinalityValue factor(std::ldexp(1.0, -600));
	auto tiny = factor * factor;
	REQUIRE(tiny.GetDouble() == 0);
	REQUIRE_FALSE(tiny.IsZero());
	REQUIRE(tiny.GetIndex() == 1);
	REQUIRE(CardinalityValue(0).GetIndex() == 0);
	REQUIRE(CardinalityValue(0.5).GetIndex() == 1);
	REQUIRE(CardinalityValue(2.5).GetIndex() == 2);
	REQUIRE(tiny > CardinalityValue(0));
	REQUIRE(tiny < factor);
	for (auto type : {JoinType::SEMI, JoinType::ANTI}) {
		auto positive = RelationStatisticsHelper::EstimateSemiAntiJoinFallbackCardinality(CardinalityValue(102),
		                                                                                  tiny.IsZero() ? 0 : 1, type);
		REQUIRE(positive.GetDouble() == Approx(20.4));
		auto empty = RelationStatisticsHelper::EstimateSemiAntiJoinFallbackCardinality(CardinalityValue(102), 0, type);
		REQUIRE(empty.GetDouble() == (type == JoinType::SEMI ? 0 : 102));
	}
}

TEST_CASE("Scaled cardinality sums and complements do not materialize intermediate doubles",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	CardinalityValue large(std::ldexp(1.0, 600));
	CardinalityValue small(std::ldexp(1.0, -600));
	auto huge = large * large;
	auto tiny = small * small;
	REQUIRE(std::isinf(huge.GetDouble()));
	REQUIRE(tiny.GetDouble() == 0);
	REQUIRE((huge + huge) / huge == 2);
	REQUIRE((tiny + tiny) / tiny == 2);
	REQUIRE((huge * 3 - huge) / huge == 2);
	REQUIRE((tiny * 3 - tiny) / tiny == 2);
	REQUIRE((tiny - huge).IsZero());
	REQUIRE((huge - huge).IsZero());
	REQUIRE((CardinalityValue(0.75) - CardinalityValue(0.5)).GetDouble() == 0.25);
	auto adjacent = CardinalityValue(std::nextafter(1.0, 2.0)) - CardinalityValue(1);
	REQUIRE(adjacent.GetDouble() == std::numeric_limits<double>::epsilon());
}

TEST_CASE("Cardinality comparisons preserve adjacent values across scaled ranges",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	vector<double> ordered {0,
	                        std::numeric_limits<double>::denorm_min(),
	                        std::numeric_limits<double>::min(),
	                        std::nextafter(1.0, 0.0),
	                        1,
	                        std::nextafter(1.0, 2.0),
	                        std::numeric_limits<double>::max()};
	CardinalityValue large(std::ldexp(1.0, 600));
	CardinalityValue small(std::ldexp(1.0, -600));
	for (auto scale : {CardinalityValue(1), large * large, small * small}) {
		for (idx_t i = 0; i < ordered.size(); i++) {
			for (idx_t j = 0; j < ordered.size(); j++) {
				auto left = CardinalityValue(ordered[i]) * scale;
				auto right = CardinalityValue(ordered[j]) * scale;
				REQUIRE((left > right) == (i > j));
				REQUIRE((left < right) == (i < j));
				REQUIRE((left == right) == (i == j));
			}
		}
	}
	REQUIRE(CardinalityValue(-0.0) == CardinalityValue(0));
}

TEST_CASE("Row estimate floors never become emptiness proofs",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	RelationStats stats;
	stats.cardinality = 0;
	REQUIRE_FALSE(stats.IsEmpty());
	REQUIRE(stats.GetCardinalityForCost() == 1);
	REQUIRE(stats.GetCardinalityForPlan() == 1);
	stats.CapCurrentDomainsToCardinality();
	REQUIRE(stats.cardinality.IsZero());
	REQUIRE_FALSE(stats.IsEmpty());
	stats.cardinality = 0.25;
	REQUIRE(stats.GetCardinality() == 0.25);
	REQUIRE(stats.GetCardinalityForCost() == 1);
	REQUIRE(stats.GetCardinalityForPlan() == 1);
	stats.max_cardinality = optional_idx(0);
	REQUIRE(stats.IsEmpty());
	REQUIRE(stats.GetCardinalityForCost().IsZero());
	REQUIRE(stats.GetCardinalityForPlan() == 0);

	stats.max_cardinality = optional_idx(NumericLimits<idx_t>::Maximum() - 1);
	stats.cardinality = CardinalityValue(1e100);
	REQUIRE(stats.GetCardinalityForPlan() == NumericLimits<idx_t>::Maximum() - 1);
	REQUIRE_FALSE(RelationStatisticsHelper::MultiplyCardinalityBounds(optional_idx(NumericLimits<idx_t>::Maximum()),
	                                                                  optional_idx(2))
	                  .IsValid());
	REQUIRE(RelationStatisticsHelper::MultiplyCardinalityBounds(optional_idx(), optional_idx(0)).GetIndex() == 0);
}

TEST_CASE("Only uniquely owned column collections establish closed cardinality proofs",
          "[optimizer][relation_statistics][column_data_ownership]") {
	DuckDB db;
	Connection connection(db);
	auto &context = *connection.context;
	vector<LogicalType> types {LogicalType::INTEGER};
	auto left = CreateStats({ColumnBinding(TableIndex(10), ProjectionIndex(0))}, {10}, 100);
	auto append = [](ColumnDataCollection &collection) {
		DataChunk chunk;
		collection.InitializeScanChunk(chunk);
		chunk.SetChildCardinality(2);
		chunk.data[0].SetValue(0, Value::INTEGER(42));
		chunk.data[0].SetValue(1, Value::INTEGER(42));
		chunk.CheckCardinality(2);
		collection.Append(chunk);
	};
	auto semi_bound = [&](const RelationStats &right) {
		return RelationStatisticsHelper::JoinCardinalityBound(JoinType::SEMI, left.max_cardinality,
		                                                      right.max_cardinality);
	};

	for (bool empty : {true, false}) {
		CAPTURE(empty);
		auto collection = make_uniq<ColumnDataCollection>(context, types);
		if (!empty) {
			append(*collection);
		}
		LogicalColumnDataGet get(TableIndex(20), types, std::move(collection));
		auto stats = RelationStatisticsHelper::ExtractColumnDataGetStats(get, context);
		stats.Verify(get.GetColumnBindings());
		idx_t rows = empty ? 0 : 2;
		REQUIRE(stats.cardinality == rows);
		REQUIRE(stats.max_cardinality.IsValid());
		REQUIRE(stats.max_cardinality.GetIndex() == rows);
		REQUIRE(stats.IsEmpty() == empty);
		REQUIRE(stats.GetCardinalityForCost() == rows);
		REQUIRE(stats.columns[0].total_domain.source == DistinctCountSource::CARDINALITY);
		REQUIRE(stats.columns[0].total_domain.distinct_count == rows);
		auto bound = stats.columns[0].semi_anti_join_domain_evidence.GetDomainBound();
		REQUIRE(bound.IsValid());
		REQUIRE(bound.GetIndex() == rows);
		REQUIRE(semi_bound(stats).GetIndex() == (empty ? 0 : 100));
		get.ResolveOperatorTypesFromChildren();
		DomainAnalysis analysis(context);
		analysis.Summarize(get);
		REQUIRE(analysis.Get(get).fixed_rows.GetIndex() == rows);
		REQUIRE(analysis.Estimate(get).maximum_rows.GetIndex() == rows);
	}

	for (bool shared : {false, true}) {
		CAPTURE(shared);
		auto collection = make_shared_ptr<ColumnDataCollection>(context, types);
		auto collection_reference = shared ? optionally_owned_ptr<ColumnDataCollection>(collection)
		                                   : optionally_owned_ptr<ColumnDataCollection>(*collection);
		LogicalColumnDataGet get(TableIndex(20), types, std::move(collection_reference));
		REQUIRE(get.collection.is_owned() == shared);
		REQUIRE_FALSE(get.collection.get_owned_unique());
		REQUIRE(get.collection->Count() == 0);
		auto empty_stats = RelationStatisticsHelper::ExtractColumnDataGetStats(get, context);
		empty_stats.Verify(get.GetColumnBindings());
		REQUIRE(empty_stats.cardinality == 0);
		REQUIRE_FALSE(empty_stats.IsEmpty());
		REQUIRE(empty_stats.GetCardinalityForCost() == 1);
		REQUIRE(empty_stats.GetCardinalityForPlan() == 1);
		REQUIRE(empty_stats.columns[0].total_domain.distinct_count.IsZero());
		REQUIRE(empty_stats.columns[0].current_domain.distinct_count.IsZero());
		REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallbackCardinality(
		            left.cardinality, empty_stats.cardinality, JoinType::SEMI) == 0);
		REQUIRE_FALSE(empty_stats.max_cardinality.IsValid());
		REQUIRE_FALSE(empty_stats.columns[0].semi_anti_join_domain_evidence.GetDomainBound().IsValid());
		REQUIRE_FALSE(empty_stats.columns[0].GetSupportedSemiAntiDomainSize());
		REQUIRE(semi_bound(empty_stats).GetIndex() == 100);
		get.ResolveOperatorTypesFromChildren();
		DomainAnalysis analysis(context);
		analysis.Summarize(get);
		REQUIRE_FALSE(analysis.Get(get).fixed_rows.IsValid());
		REQUIRE_FALSE(analysis.Estimate(get).maximum_rows.IsValid());

		// Unary extraction consumes the raw snapshot; display floors are not row observations.
		LogicalLimit limit(BoundLimitNode::ConstantPercentage(50), BoundLimitNode());
		limit.children.push_back(make_uniq<LogicalColumnDataGet>(TableIndex(20), types, *collection));
		auto limited = RelationStatisticsHelper::ExtractLimitStats(limit, empty_stats);
		REQUIRE(limited);
		REQUIRE(limited->cardinality == 0);
		REQUIRE_FALSE(limited->IsEmpty());
		REQUIRE_FALSE(limited->max_cardinality.IsValid());

		// Another owner can populate this collection after its planning snapshot was taken.
		append(*collection);
		REQUIRE(get.collection->Count() == 2);
		analysis.Invalidate(get);
		analysis.Summarize(get);
		REQUIRE_FALSE(analysis.Get(get).fixed_rows.IsValid());
		REQUIRE_FALSE(analysis.Estimate(get).maximum_rows.IsValid());
		REQUIRE(empty_stats.cardinality == 0);
		REQUIRE_FALSE(empty_stats.IsEmpty());
		REQUIRE(semi_bound(empty_stats).GetIndex() == 100);
		auto populated_stats = RelationStatisticsHelper::ExtractColumnDataGetStats(get, context);
		populated_stats.Verify(get.GetColumnBindings());
		REQUIRE(populated_stats.cardinality == 2);
		REQUIRE(populated_stats.GetCardinalityForCost() == 2);
		REQUIRE_FALSE(populated_stats.IsEmpty());
		REQUIRE_FALSE(populated_stats.max_cardinality.IsValid());
		REQUIRE_FALSE(populated_stats.columns[0].semi_anti_join_domain_evidence.GetDomainBound().IsValid());
		REQUIRE_FALSE(populated_stats.columns[0].GetSupportedSemiAntiDomainSize());
		REQUIRE(populated_stats.columns[0].total_domain.source == DistinctCountSource::CARDINALITY);
		REQUIRE(populated_stats.columns[0].total_domain.distinct_count == 2);
		REQUIRE(semi_bound(populated_stats).GetIndex() == 100);
	}
}

TEST_CASE("SEMI and ANTI estimator arithmetic preserves fractional inputs and outputs",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	for (bool fractional_input : {false, true}) {
		for (auto join_type : {JoinType::SEMI, JoinType::ANTI}) {
			for (idx_t rhs_rows : {idx_t(0), idx_t(1)}) {
				CAPTURE(fractional_input, join_type, rhs_rows);
				JoinRelationSetManager sets;
				auto &left = sets.GetJoinRelation(RelationIndex(0));
				auto &second = sets.GetJoinRelation(RelationIndex(1));
				auto &rhs = sets.GetJoinRelation(RelationIndex(2));
				auto &pair = sets.Union(left, second);
				auto &preserved = fractional_input ? pair : left;
				auto &root = sets.Union(preserved, rhs);
				auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
				auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
				auto c = ColumnBinding(TableIndex(2), ProjectionIndex(0));
				FilterInfo equality(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL), pair, 0);
				equality.SetLeftSet(left);
				equality.SetRightSet(second);
				equality.left_binding = a;
				equality.right_binding = b;
				FilterInfo semi(CreateJoinComparison(a, c, ExpressionType::COMPARE_EQUAL), root, 1, join_type);
				semi.SetLeftSet(preserved);
				semi.SetRightSet(rhs);
				semi.semantic_left_set = preserved;
				semi.semantic_right_set = rhs;
				JoinPredicateModel model;
				if (fractional_input) {
					auto &predicate = model.RegisterPredicate(equality, JoinPredicateClass::INNER_EQUALITY, a, b);
					JoinEqualityClass group;
					group.index = 0;
					group.columns = {a, b};
					group.relations = {RelationIndex(0), RelationIndex(1)};
					group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(1), a, b);
					model.AddEqualityClass(std::move(group));
				}
				model.RegisterPredicate(semi, JoinPredicateClass::SEMI_ANTI_JOIN, a, c);
				auto left_stats =
				    CreateStats({a}, {fractional_input ? idx_t(2) : idx_t(102)}, fractional_input ? 2 : 102);
				auto second_stats = CreateStats({b}, {1}, 1);
				if (fractional_input) {
					left_stats.columns[0].total_domain = DistinctCount(4, DistinctCountSource::EXACT);
					second_stats.columns[0].total_domain = DistinctCount(4, DistinctCountSource::EXACT);
				}
				auto rhs_stats = CreateStats({c}, {rhs_rows}, rhs_rows);
				CardinalityEstimator estimator(sets, model);

				vector<unique_ptr<JoinOrderOperator>> operators;
				auto type = join_type == JoinType::SEMI ? JoinOrderOperatorType::SEMI : JoinOrderOperatorType::ANTI;
				AddOperator(operators, sets, preserved, rhs, type);
				estimator.Initialize({left_stats, second_stats, rhs_stats}, operators);
				double input = fractional_input ? 0.5 : 102;
				auto expected = rhs_rows ? input * 0.2 : (join_type == JoinType::ANTI ? input : 0);
				auto estimate = [&]() {
					return estimator.EstimateCardinality(root);
				};
				REQUIRE(estimate().GetDouble() == Approx(expected));
				REQUIRE(estimator.EstimateCardinality(preserved).GetDouble() == Approx(input));
				estimator.EstimateCardinality(root);
				REQUIRE(estimate().GetDouble() == Approx(expected));
			}
		}
	}
}

TEST_CASE("Large LEFT and composite joins retain their cardinality bounds",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	const idx_t count = 20;
	const idx_t population = idx_t(1) << 60;
	for (auto configuration : {make_pair(JoinType::LEFT, population / 2), make_pair(JoinType::LEFT, population * 2),
	                           make_pair(JoinType::INNER, population / 2)}) {
		auto join_type = configuration.first;
		auto final_domain = configuration.second;
		CAPTURE(join_type, final_domain);
		JoinRelationSetManager sets;
		JoinPredicateModel model;
		vector<unique_ptr<FilterInfo>> filters;
		vector<RelationStats> stats;
		JoinEqualityClass chain;
		chain.index = 0;
		auto root = &sets.GetJoinRelation(RelationIndex(0));
		for (idx_t i = 0; i < count; i++) {
			auto binding = ColumnBinding(TableIndex(i), ProjectionIndex(0));
			auto first_key = ColumnBinding(TableIndex(i), ProjectionIndex(1));
			auto second_key = ColumnBinding(TableIndex(i), ProjectionIndex(2));
			stats.push_back(CreateStats(
			    {binding, first_key, second_key},
			    {population, MinValue(population, final_domain), MinValue(population, final_domain)}, population));
			stats.back().columns[0].total_domain = DistinctCount(population * 4, DistinctCountSource::EXACT);
			stats.back().columns[1].total_domain = DistinctCount(final_domain, DistinctCountSource::EXACT);
			stats.back().columns[2].total_domain = DistinctCount(final_domain, DistinctCountSource::EXACT);
			if (i == count - 1) {
				break;
			}
			chain.columns.insert(binding);
			chain.relations.insert(RelationIndex(i));
			if (i == 0) {
				continue;
			}
			auto previous = ColumnBinding(TableIndex(i - 1), ProjectionIndex(0));
			auto &left = sets.GetJoinRelation(RelationIndex(i - 1));
			auto &right = sets.GetJoinRelation(RelationIndex(i));
			auto filter = make_uniq<FilterInfo>(CreateJoinComparison(previous, binding, ExpressionType::COMPARE_EQUAL),
			                                    sets.Union(left, right), filters.size());
			filter->SetLeftSet(left);
			filter->SetRightSet(right);
			filter->left_binding = previous;
			filter->right_binding = binding;
			auto &predicate = model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, previous, binding);
			chain.edges.emplace_back(predicate, RelationIndex(i - 1), RelationIndex(i), previous, binding);
			filters.push_back(std::move(filter));
			root = &sets.Union(*root, right);
		}
		model.AddEqualityClass(std::move(chain));
		auto &last_left = sets.GetJoinRelation(RelationIndex(count - 2));
		auto &right = sets.GetJoinRelation(RelationIndex(count - 1));
		auto &left = last_left;
		for (idx_t key = 1; key <= (join_type == JoinType::LEFT ? 1 : 2); key++) {
			auto a = ColumnBinding(TableIndex(count - 2), ProjectionIndex(key));
			auto b = ColumnBinding(TableIndex(count - 1), ProjectionIndex(key));
			auto filter = make_uniq<FilterInfo>(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL),
			                                    sets.Union(left, right), filters.size(), join_type);
			filter->SetLeftSet(left);
			filter->SetRightSet(right);
			filter->left_binding = a;
			filter->right_binding = b;
			filter->source_operator_index = optional_idx(0);
			auto &predicate = model.RegisterPredicate(
			    *filter,
			    join_type == JoinType::LEFT ? JoinPredicateClass::LEFT_JOIN : JoinPredicateClass::INNER_EQUALITY, a, b);
			if (join_type == JoinType::INNER) {
				JoinEqualityClass group;
				group.index = key;
				group.columns = {a, b};
				group.relations = {RelationIndex(count - 2), RelationIndex(count - 1)};
				group.edges.emplace_back(predicate, RelationIndex(count - 2), RelationIndex(count - 1), a, b);
				model.AddEqualityClass(std::move(group));
			}
			filters.push_back(std::move(filter));
		}
		auto &preserved_set = *root;
		root = &sets.Union(*root, right);
		CardinalityEstimator estimator(sets, model);

		vector<unique_ptr<JoinOrderOperator>> operators;
		auto type = join_type == JoinType::LEFT ? JoinOrderOperatorType::LEFT : JoinOrderOperatorType::INNER;
		AddOperator(operators, sets, preserved_set, right, type);
		estimator.Initialize(stats, operators);
		// The chain has 2^24 rows despite its overflowing numerator.
		// LEFT doubles/preserves this input; the composite cap preserves it.
		auto preserved_cardinality = population >> (2 * (count - 2));
		auto expected = preserved_cardinality * (join_type == JoinType::LEFT && final_domain < population ? 2 : 1);
		auto rows = estimator.EstimateCardinality(*root);
		REQUIRE(rows.GetDouble() == Approx(double(expected)));
		REQUIRE(LossyNumericCast<idx_t>(rows.GetDouble()) == expected);
	}
}

TEST_CASE("Deferred OR selectivity is applied once through nested SEMI joins", "[optimizer][relation_statistics]") {
	JoinRelationSetManager set_manager;
	auto &first = set_manager.GetJoinRelation(RelationIndex(0));
	auto &second = set_manager.GetJoinRelation(RelationIndex(1));
	auto &third = set_manager.GetJoinRelation(RelationIndex(2));
	auto &fourth = set_manager.GetJoinRelation(RelationIndex(3));
	auto &preserved = set_manager.Union(first, second);
	auto &inner = set_manager.Union(preserved, third);
	auto &root = set_manager.Union(inner, fourth);
	auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
	auto c = ColumnBinding(TableIndex(2), ProjectionIndex(0));
	auto d = ColumnBinding(TableIndex(3), ProjectionIndex(0));
	FilterInfo or_filter(make_uniq<BoundConjunctionExpression>(
	                         ExpressionType::CONJUNCTION_OR, CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL),
	                         CreateJoinComparison(a, b, ExpressionType::COMPARE_GREATERTHAN)),
	                     preserved, 0);
	FilterInfo inner_filter(CreateJoinComparison(a, c, ExpressionType::COMPARE_EQUAL), inner, 1, JoinType::SEMI);
	inner_filter.SetLeftSet(preserved);
	inner_filter.SetRightSet(third);
	inner_filter.semantic_left_set = preserved;
	inner_filter.semantic_right_set = third;
	FilterInfo outer_filter(CreateJoinComparison(a, d, ExpressionType::COMPARE_EQUAL), root, 2, JoinType::SEMI);
	outer_filter.SetLeftSet(inner);
	outer_filter.SetRightSet(fourth);
	outer_filter.semantic_left_set = inner;
	outer_filter.semantic_right_set = fourth;
	JoinPredicateModel model;
	model.RegisterPredicate(or_filter, JoinPredicateClass::OTHER, a, b);
	model.RegisterPredicate(inner_filter, JoinPredicateClass::SEMI_ANTI_JOIN, a, c);
	model.RegisterPredicate(outer_filter, JoinPredicateClass::SEMI_ANTI_JOIN, a, d);
	CardinalityEstimator estimator(set_manager, model);

	auto first_stats = CreateStats({a}, {1000}, 1000);
	auto second_stats = CreateStats({b}, {1}, 1);
	auto third_stats = CreateStats({c}, {100}, 100);
	auto fourth_stats = CreateStats({d}, {100}, 100);
	vector<unique_ptr<JoinOrderOperator>> operators;
	AddOperator(operators, set_manager, preserved, third, JoinOrderOperatorType::SEMI);
	AddOperator(operators, set_manager, inner, fourth, JoinOrderOperatorType::SEMI);
	estimator.Initialize({first_stats, second_stats, third_stats, fourth_stats}, operators);
	auto estimate = [&]() {
		REQUIRE(estimator.EstimateCardinality(preserved).GetDouble() == 200);
		REQUIRE(estimator.EstimateCardinality(inner).GetDouble() == 40);
		return estimator.EstimateCardinality(root);
	};
	REQUIRE(estimate().GetDouble() == 8);
	estimator.EstimateCardinality(root);
	estimator.EstimateCardinality(inner);
	REQUIRE(estimate().GetDouble() == 8);
}

TEST_CASE("SEMI and ANTI residual OR conditions use one fallback", "[optimizer][relation_statistics]") {
	for (auto join_type : {JoinType::SEMI, JoinType::ANTI}) {
		JoinRelationSetManager set_manager;
		auto &left = set_manager.GetJoinRelation(RelationIndex(0));
		auto &right = set_manager.GetJoinRelation(RelationIndex(1));
		auto &root = set_manager.Union(left, right);
		auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
		auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
		FilterInfo filter(make_uniq<BoundConjunctionExpression>(
		                      ExpressionType::CONJUNCTION_OR, CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL),
		                      CreateJoinComparison(a, b, ExpressionType::COMPARE_GREATERTHAN)),
		                  root, 0, join_type);
		filter.SetLeftSet(left);
		filter.SetRightSet(right);
		filter.semantic_left_set = left;
		filter.semantic_right_set = right;
		JoinPredicateModel model;
		model.RegisterPredicate(filter, JoinPredicateClass::SEMI_ANTI_JOIN, a, b);
		CardinalityEstimator estimator(set_manager, model);

		auto left_stats = CreateStats({a}, {1000}, 1000);
		auto right_stats = CreateStats({b}, {100}, 100);
		vector<unique_ptr<JoinOrderOperator>> operators;
		auto type = join_type == JoinType::SEMI ? JoinOrderOperatorType::SEMI : JoinOrderOperatorType::ANTI;
		AddOperator(operators, set_manager, left, right, type);
		estimator.Initialize({left_stats, right_stats}, operators);
		auto estimate = [&]() {
			return estimator.EstimateCardinality(root);
		};
		REQUIRE(estimate().GetDouble() == 200);
		estimator.EstimateCardinality(root);
		REQUIRE(estimate().GetDouble() == 200);
	}
}

TEST_CASE("Completed operators use their projected logical input scopes", "[optimizer][relation_statistics]") {
	for (auto type : {JoinOrderOperatorType::LEFT, JoinOrderOperatorType::SEMI, JoinOrderOperatorType::ANTI}) {
		for (idx_t extra_rows : {idx_t(0), idx_t(10)}) {
			JoinRelationSetManager sets;
			auto &a = sets.GetJoinRelation(RelationIndex(0));
			auto &b = sets.GetJoinRelation(RelationIndex(1));
			auto &c = sets.GetJoinRelation(RelationIndex(2));
			auto &ab = sets.Union(a, b);
			auto &ac = sets.Union(a, c);
			auto &root = sets.Union(ab, c);
			JoinPredicateModel model;
			vector<unique_ptr<JoinOrderOperator>> operators;
			AddOperator(operators, sets, a, c, JoinOrderOperatorType::LEFT);
			auto &outer = AddOperator(operators, sets, ac, b, type);
			outer.total_set = ab;
			outer.left_total_set = a;
			vector<RelationStats> stats;
			for (idx_t i = 0; i < 3; i++) {
				auto rows = i == 0 ? 100 : i == 1 ? 20 : extra_rows;
				stats.push_back(CreateStats({ColumnBinding(TableIndex(i), ProjectionIndex(0))}, {rows}, rows));
			}
			for (bool root_first : {false, true}) {
				CardinalityEstimator estimator(sets, model);
				estimator.Initialize(stats, operators);
				auto expected_ab = type == JoinOrderOperatorType::LEFT ? 2000.0 : 20.0;
				auto expected_root = expected_ab * MaxValue(idx_t(1), extra_rows);
				if (root_first) {
					REQUIRE(estimator.EstimateCardinality(root).GetDouble() == expected_root);
				}
				REQUIRE(estimator.EstimateCardinality(ab).GetDouble() == expected_ab);
				REQUIRE(estimator.EstimateCardinality(root).GetDouble() == expected_root);
			}
		}
	}
}

TEST_CASE("SEMI boundaries use the same estimate before or after an INNER candidate",
          "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	auto &a = sets.GetJoinRelation(RelationIndex(0));
	auto &b = sets.GetJoinRelation(RelationIndex(1));
	auto &c = sets.GetJoinRelation(RelationIndex(2));
	auto &ab = sets.Union(a, b);
	auto &ac = sets.Union(a, c);
	auto &root = sets.Union(ab, c);
	auto x = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	auto y = ColumnBinding(TableIndex(1), ProjectionIndex(0));
	auto z = ColumnBinding(TableIndex(2), ProjectionIndex(0));
	FilterInfo filter(CreateJoinComparison(x, z, ExpressionType::COMPARE_EQUAL), ac, 0);
	filter.SetLeftSet(a);
	filter.SetRightSet(c);
	filter.left_binding = x;
	filter.right_binding = z;
	JoinPredicateModel model;
	auto &predicate = model.RegisterPredicate(filter, JoinPredicateClass::INNER_EQUALITY, x, z);
	JoinEqualityClass group;
	group.index = 0;
	group.columns = {x, z};
	group.relations = {RelationIndex(0), RelationIndex(2)};
	group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(2), x, z);
	model.AddEqualityClass(std::move(group));
	auto left_stats = CreateStats({x}, {1}, 1);
	left_stats.columns[0].total_domain = DistinctCount(1250, DistinctCountSource::EXACT);
	vector<RelationStats> stats {left_stats, CreateStats({y}, {10}, 10), CreateStats({z}, {1250}, 10000)};
	vector<unique_ptr<JoinOrderOperator>> operators;
	AddOperator(operators, sets, a, b, JoinOrderOperatorType::SEMI);
	for (bool root_first : {false, true}) {
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(stats, operators);
		if (root_first) {
			REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(1.6));
		}
		REQUIRE(estimator.EstimateCardinality(ab).GetDouble() == 0.2);
		REQUIRE(estimator.EstimateCardinality(ac).GetDouble() == 8);
		// The parent consumes 0.2 retained rows; displaying AB as one row must not
		// inflate the parent to eight rows.
		auto estimate = estimator.EstimateCardinality(root);
		REQUIRE(estimate.GetDouble() == Approx(1.6));
	}
}

TEST_CASE("LEFT ON residuals precede preservation and post-filters follow it", "[optimizer][relation_statistics]") {
	for (idx_t right_rows : {idx_t(1), idx_t(10000)}) {
		for (bool post_filter : {false, true}) {
			JoinRelationSetManager sets;
			auto &left = sets.GetJoinRelation(RelationIndex(0));
			auto &right = sets.GetJoinRelation(RelationIndex(1));
			auto &root = sets.Union(left, right);
			auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
			auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
			FilterInfo equality(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL), root, 0, JoinType::LEFT);
			equality.SetLeftSet(left);
			equality.SetRightSet(right);
			equality.left_binding = a;
			equality.right_binding = b;
			equality.source_operator_index = optional_idx(0);
			FilterInfo residual(
			    make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR,
			                                          CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL),
			                                          CreateJoinComparison(a, b, ExpressionType::COMPARE_GREATERTHAN)),
			    root, 1);
			residual.must_remain_filter = true;
			JoinPredicateModel model;
			model.RegisterPredicate(equality, JoinPredicateClass::LEFT_JOIN, a, b);
			if (post_filter) {
				model.RegisterPredicate(residual, JoinPredicateClass::OTHER, a, b);
			}
			vector<unique_ptr<JoinOrderOperator>> operators;
			auto &op = AddOperator(operators, sets, left, right, JoinOrderOperatorType::LEFT);
			op.conditions.emplace_back(residual.filter->Copy());
			op.residual_predicates.push_back(op.conditions.back().GetJoinExpression());
			CardinalityEstimator estimator(sets, model);
			estimator.Initialize(
			    {CreateStats({a}, {100}, 100), CreateStats({b}, {MinValue(idx_t(100), right_rows)}, right_rows)},
			    operators);
			auto expected = right_rows == 1 ? 100.0 : 2000.0;
			if (post_filter) {
				expected *= 0.2;
			}
			REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(expected));
		}
	}
}

TEST_CASE("Unique LEFT keys preserve fractional points and independent bounds", "[optimizer][relation_statistics]") {
	for (auto maximum : {optional_idx(), optional_idx(5)}) {
		JoinRelationSetManager sets;
		auto &left = sets.GetJoinRelation(RelationIndex(0));
		auto &right = sets.GetJoinRelation(RelationIndex(1));
		auto &root = sets.Union(left, right);
		auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
		auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
		FilterInfo equality(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL), root, 0, JoinType::LEFT);
		equality.SetLeftSet(left);
		equality.SetRightSet(right);
		equality.left_binding = a;
		equality.right_binding = b;
		equality.source_operator_index = optional_idx(0);
		JoinPredicateModel model;
		model.RegisterPredicate(equality, JoinPredicateClass::LEFT_JOIN, a, b);
		vector<unique_ptr<JoinOrderOperator>> operators;
		AddOperator(operators, sets, left, right, JoinOrderOperatorType::LEFT);
		auto left_stats = CreateStats({a}, {1}, 1);
		left_stats.cardinality = 0.25;
		left_stats.max_cardinality = maximum;
		left_stats.row_retention = 0.5;
		left_stats.columns[0].current_domain.distinct_count = 0.25;
		auto right_stats = CreateStats({b}, {1}, 1000);
		operators.back()->right_matches_at_most_one = true;
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize({left_stats, right_stats}, operators);
		// Reconstruction moves the original condition before output statistics are projected.
		equality.filter.reset();
		auto result = estimator.ProjectStats(root, {a, b});
		REQUIRE(result);
		REQUIRE(result->cardinality == left_stats.cardinality);
		REQUIRE(result->max_cardinality == maximum);
		REQUIRE(result->row_retention == 1);
	}
}

TEST_CASE("Stage filters restore complete input evidence without changing canonical caches",
          "[optimizer][relation_statistics]") {
	for (bool empty : {false, true}) {
		JoinRelationSetManager sets;
		auto &input = sets.GetJoinRelation(RelationIndex(0));
		auto binding = ColumnBinding(TableIndex(0), ProjectionIndex(0));
		auto expression =
		    empty
		        ? unique_ptr<Expression>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)))
		        : BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
		                                            make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding),
		                                            make_uniq<BoundConstantExpression>(Value::INTEGER(42)));
		FilterInfo filter(std::move(expression), input, 0);
		filter.from_logical_filter = true;
		JoinPredicateModel model;
		model.RegisterPredicate(filter, JoinPredicateClass::OTHER, {}, {});
		vector<RelationStats> original {CreateStats({binding}, {100}, 1000)};
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(original);
		auto canonical = estimator.ProjectStats(input, {binding});
		REQUIRE(canonical);
		REQUIRE(canonical->cardinality == (empty ? 0 : 10));
		auto stage = estimator.ProjectStageStats(input, {binding}, {{0}, {}}, original, {}, {});
		REQUIRE(stage);
		REQUIRE(stage->cardinality == 1000);
		REQUIRE(stage->max_cardinality == optional_idx(1000));
		REQUIRE(stage->row_retention == 1);
		REQUIRE(stage->columns[0].current_domain.distinct_count == 100);
		REQUIRE_FALSE(stage->columns[0].semi_anti_join_domain_evidence.GetDomainBound().IsValid());
		auto repeated = estimator.ProjectStageStats(input, {binding}, {}, original, {}, {});
		REQUIRE(repeated);
		REQUIRE(repeated->cardinality == canonical->cardinality);
		REQUIRE(repeated->max_cardinality == canonical->max_cardinality);
		REQUIRE(repeated->row_retention == canonical->row_retention);
		REQUIRE(repeated->columns[0].current_domain.distinct_count ==
		        canonical->columns[0].current_domain.distinct_count);
	}
}

TEST_CASE("Scoped singleton residuals preserve their full evidence and canonical caches",
          "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	auto &input = sets.GetJoinRelation(RelationIndex(0));
	auto &other = sets.GetJoinRelation(RelationIndex(1));
	auto &root = sets.Union(input, other);
	auto &unscoped = sets.GetJoinRelation(unordered_set<RelationIndex>());
	auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
	FilterInfo filter(make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0), unscoped, 0);
	filter.from_logical_filter = true;
	JoinPredicateModel model;
	model.RegisterPredicate(filter, JoinPredicateClass::OTHER, {}, {});
	vector<RelationStats> original {CreateStats({a}, {100}, 1000), CreateStats({b}, {1}, 1)};
	original[0].row_retention = 0.5;
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize(original);
	CardinalityStage stage;
	stage.predicate_scopes[0].push_back(input);
	auto scoped = estimator.ProjectStageStats(input, {a}, stage, original, {}, {});
	REQUIRE(scoped);
	REQUIRE(scoped->cardinality.GetDouble() == Approx(200));
	REQUIRE(scoped->row_retention.GetDouble() == Approx(0.1));
	auto domain = RelationStatisticsHelper::EstimateCurrentDomain(original[0].columns[0].current_domain, 1000, 200);
	REQUIRE(scoped->columns[0].current_domain.distinct_count == domain.distinct_count);
	REQUIRE(scoped->columns[0].total_domain.distinct_count == 100);
	REQUIRE(estimator.EstimateCardinality(input) == 1000);
	REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(200));
	REQUIRE(estimator.ProjectStageStats(root, {}, stage, original, {}, {})->cardinality.GetDouble() == Approx(200));
}

TEST_CASE("Deferred equalities cannot retain complete composite key coverage", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	auto &left = sets.GetJoinRelation(RelationIndex(0));
	auto &right = sets.GetJoinRelation(RelationIndex(1));
	auto &root = sets.Union(left, right);
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	vector<ColumnBinding> left_bindings, right_bindings;
	for (idx_t column = 0; column < 2; column++) {
		auto a = ColumnBinding(TableIndex(0), ProjectionIndex(column));
		auto b = ColumnBinding(TableIndex(1), ProjectionIndex(column));
		left_bindings.push_back(a);
		right_bindings.push_back(b);
		auto filter = make_uniq<FilterInfo>(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL), root, column);
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = a;
		filter->right_binding = b;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, a, b);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	vector<RelationStats> original {CreateStats(left_bindings, {10, 10}, 1000),
	                                CreateStats(right_bindings, {10, 10}, 1000)};
	original[1].unique_keys.push_back({0, 1});
	for (bool stage_first : {false, true}) {
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(original);
		if (!stage_first) {
			REQUIRE(estimator.EstimateCardinality(root) == 1000);
		}
		auto stage = estimator.ProjectStageStats(root, {}, {{1}, {}}, original, {}, {});
		REQUIRE(stage);
		REQUIRE(stage->cardinality == 100000);
		REQUIRE(estimator.EstimateCardinality(root) == 1000);
	}
}

TEST_CASE("Stage projection uses the remaining equality components", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	auto &root =
	    sets.GetJoinRelation(unordered_set<RelationIndex> {RelationIndex(0), RelationIndex(1), RelationIndex(2)});
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	vector<RelationStats> original;
	vector<ColumnBinding> bindings;
	for (idx_t index = 0; index < 3; index++) {
		bindings.emplace_back(TableIndex(index), ProjectionIndex(0));
		original.push_back(CreateStats({bindings.back()}, {index == 2 ? idx_t(10) : idx_t(100)}, 100));
		if (index == 0) {
			continue;
		}
		auto &left = sets.GetJoinRelation(RelationIndex(index - 1));
		auto &right = sets.GetJoinRelation(RelationIndex(index));
		auto filter = make_uniq<FilterInfo>(
		    CreateJoinComparison(bindings[index - 1], bindings[index], ExpressionType::COMPARE_EQUAL),
		    sets.Union(left, right), index - 1);
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = bindings[index - 1];
		filter->right_binding = bindings[index];
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, bindings[index - 1], bindings[index]);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	for (bool stage_first : {false, true}) {
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize(original);
		if (!stage_first) {
			REQUIRE(estimator.ProjectStats(root, bindings)->columns[0].current_domain.distinct_count == 10);
		}
		auto stage = estimator.ProjectStageStats(root, bindings, {{1}, {}}, original, {}, {});
		REQUIRE(stage);
		REQUIRE(stage->columns[0].current_domain.distinct_count == 100);
		REQUIRE(estimator.ProjectStats(root, bindings)->columns[0].current_domain.distinct_count == 10);
	}
}

TEST_CASE("Owned INNER residuals wait for their complete operator", "[optimizer][relation_statistics]") {
	for (bool has_bindings : {false, true}) {
		JoinRelationSetManager sets;
		auto &a = sets.GetJoinRelation(RelationIndex(0));
		auto &b = sets.GetJoinRelation(RelationIndex(1));
		auto &d = sets.GetJoinRelation(RelationIndex(2));
		auto &ab = sets.Union(a, b);
		auto &ad = sets.Union(a, d);
		auto &root = sets.Union(ab, d);
		auto x = ColumnBinding(TableIndex(0), ProjectionIndex(0));
		auto y = ColumnBinding(TableIndex(1), ProjectionIndex(0));
		auto z = ColumnBinding(TableIndex(2), ProjectionIndex(0));
		unique_ptr<Expression> expression;
		if (has_bindings) {
			expression = make_uniq<BoundConjunctionExpression>(
			    ExpressionType::CONJUNCTION_OR, CreateJoinComparison(x, z, ExpressionType::COMPARE_EQUAL),
			    CreateJoinComparison(x, z, ExpressionType::COMPARE_GREATERTHAN));
		} else {
			expression = make_uniq<BoundParameterExpression>(Identifier("1"));
		}
		auto &referenced = has_bindings ? ad : sets.GetJoinRelation(unordered_set<RelationIndex>());
		FilterInfo residual(std::move(expression), referenced, 0);
		residual.source_operator_index = optional_idx(1);
		residual.from_residual_predicate = true;
		JoinPredicateModel model;
		model.RegisterPredicate(residual, JoinPredicateClass::OTHER, ColumnBinding(), ColumnBinding());
		vector<unique_ptr<JoinOrderOperator>> operators;
		AddOperator(operators, sets, a, b, JoinOrderOperatorType::LEFT);
		auto &op = AddOperator(operators, sets, ab, d, JoinOrderOperatorType::INNER);
		op.must_apply_as_operator = true;
		CardinalityEstimator estimator(sets, model);
		estimator.Initialize({CreateStats({x}, {100}, 100), CreateStats({y}, {1}, 1), CreateStats({z}, {10}, 10)},
		                     operators);
		REQUIRE(estimator.EstimateCardinality(ad).GetDouble() == 1000);
		REQUIRE(estimator.EstimateCardinality(ab).GetDouble() == 100);
		REQUIRE(estimator.EstimateCardinality(root).GetDouble() == 200);
	}
}

TEST_CASE("Projection and window preserve the statistics source", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto input = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto child_stats = CreateStats({input}, {10}, 100);
	child_stats.row_retention = 0.04;
	child_stats.columns[0].total_domain = DistinctCount(100, DistinctCountSource::EXACT);
	child_stats.columns[0].semi_anti_join_domain_evidence.TightenDomainBound(10);
	auto projection = CreateProjectedDummy(TableIndex(10), TableIndex(20));
	auto projected = RelationStatisticsHelper::ExtractProjectionStats(projection->Cast<LogicalProjection>(),
	                                                                  child_stats, *connection.context);
	REQUIRE(projected);
	REQUIRE(projected->row_retention == child_stats.row_retention);
	REQUIRE(*projected->columns[0].GetSupportedSemiAntiDomainSize() == 10);
	LogicalWindow window(TableIndex(30), optional_idx());
	window.children.push_back(std::move(projection));
	auto windowed = RelationStatisticsHelper::ExtractWindowStats(window, *projected);
	REQUIRE(windowed);
	REQUIRE(windowed->row_retention == child_stats.row_retention);
	REQUIRE(*windowed->columns[0].GetSupportedSemiAntiDomainSize() == 10);
}

class DomainCopyCountingColumn : public BoundColumnRefExpression {
public:
	DomainCopyCountingColumn(LogicalType type, ColumnBinding binding, idx_t &copies)
	    : BoundColumnRefExpression(std::move(type), binding), copies(copies) {
	}

	unique_ptr<Expression> Copy() const override {
		copies++;
		return BoundColumnRefExpression::Copy();
	}

private:
	idx_t &copies;
};

TEST_CASE("Projection domains avoid copying expressions with unsupported result types",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto input = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto child_stats = CreateStats({input}, {1000}, 1000);
	auto base_stats = NumericStats::CreateUnknown(LogicalType::INTEGER);
	NumericStats::SetMin(base_stats, Value::INTEGER(1));
	NumericStats::SetMax(base_stats, Value::INTEGER(3));
	child_stats.columns[0].base_stats = make_shared_ptr<BaseStatistics>(std::move(base_stats));

	vector<LogicalType> types {LogicalType::VARCHAR,       LogicalType::FLOAT,    LogicalType::DOUBLE,
	                           LogicalType::HUGEINT,       LogicalType::UHUGEINT, LogicalType::DECIMAL(19, 2),
	                           LogicalType::DECIMAL(38, 2)};
	for (auto &type : types) {
		CAPTURE(type.ToString());
		idx_t copies = 0;
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(BoundCastExpression::AddCastToType(
		    *connection.context, make_uniq<DomainCopyCountingColumn>(LogicalType::INTEGER, input, copies), type));
		copies = 0;
		LogicalProjection projection(TableIndex(20), std::move(expressions));
		auto projected = RelationStatisticsHelper::ExtractProjectionStats(projection, child_stats, *connection.context);
		REQUIRE(projected);
		REQUIRE(projected->columns[0].total_domain.distinct_count == 1000);
		REQUIRE(projected->columns[0].current_domain.distinct_count == 1000);
		REQUIRE(copies == 0);
	}
}

TEST_CASE("Projection domains still derive boolean, integer and narrow decimal ranges",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto input = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto child_stats = CreateStats({input}, {1000}, 1000);
	auto base_stats = NumericStats::CreateUnknown(LogicalType::INTEGER);
	NumericStats::SetMin(base_stats, Value::INTEGER(1));
	NumericStats::SetMax(base_stats, Value::INTEGER(3));
	child_stats.columns[0].base_stats = make_shared_ptr<BaseStatistics>(std::move(base_stats));

	vector<LogicalType> types {LogicalType::BOOLEAN,  LogicalType::BIGINT,        LogicalType::UBIGINT,
	                           LogicalType::UTINYINT, LogicalType::DECIMAL(9, 2), LogicalType::DECIMAL(18, 2)};
	for (auto &type : types) {
		CAPTURE(type.ToString());
		auto column = make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, input);
		vector<unique_ptr<Expression>> expressions;
		idx_t expected;
		if (type.id() == LogicalTypeId::BOOLEAN) {
			auto condition = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(column),
			                                                   make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			expressions.push_back(make_uniq<BoundCaseExpression>(
			    std::move(condition), make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
			    make_uniq<BoundConstantExpression>(Value::BOOLEAN(false))));
			expected = 2;
		} else {
			expressions.push_back(BoundCastExpression::AddCastToType(*connection.context, std::move(column), type));
			expected = type.id() == LogicalTypeId::DECIMAL ? 201 : 3;
		}
		LogicalProjection projection(TableIndex(20), std::move(expressions));
		auto projected = RelationStatisticsHelper::ExtractProjectionStats(projection, child_stats, *connection.context);
		REQUIRE(projected);
		REQUIRE(projected->columns[0].total_domain.distinct_count == expected);
		REQUIRE(projected->columns[0].current_domain.distinct_count == expected);
	}
}

TEST_CASE("Grouping sets discard inherited SEMI domain evidence", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto input = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto child_stats = CreateStats({input}, {1}, 1);
	child_stats.columns[0].semi_anti_join_domain_evidence.MarkUnique();
	child_stats.columns[0].semi_anti_join_domain_evidence.TightenDomainBound(1);
	LogicalAggregate aggregate(TableIndex(20), TableIndex(30), vector<unique_ptr<Expression>>());
	aggregate.groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, input));
	aggregate.grouping_sets.emplace_back();
	aggregate.grouping_sets[0].insert(ProjectionIndex(0));
	auto ordinary = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(ordinary);
	REQUIRE(ordinary->columns[0].GetSupportedSemiAntiDomainSize());
	aggregate.grouping_sets.emplace_back();
	auto rollup = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(rollup);
	REQUIRE_FALSE(rollup->columns[0].GetSupportedSemiAntiDomainSize());
	aggregate.grouping_sets[1].insert(ProjectionIndex(0));
	auto duplicate_groups =
	    RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(duplicate_groups);
	REQUIRE_FALSE(duplicate_groups->columns[0].GetSupportedSemiAntiDomainSize());
}

//! Casts JSON nested 'depth' levels deep to VARIANT in a scan, so that no constant is folded on the way
static Value DeepVariantValue(Connection &connection, idx_t depth) {
	auto result = connection.Query("SELECT (repeat('[', i) || repeat(']', i))::JSON::VARIANT FROM range(" +
	                               to_string(depth) + ", " + to_string(depth + 1) + ") t(i)");
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0);
}

TEST_CASE("Projection and aggregate statistics do not render a nested VARIANT constant",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	if (!db.ExtensionIsLoaded("json")) {
		return;
	}
	// rendering a VARIANT as SQL fails beyond 127 nested arrays, so naming a column after this value would fail
	auto deep = DeepVariantValue(connection, 1000);
	auto child_stats = CreateStats({}, {}, 3);
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(make_uniq<BoundConstantExpression>(deep));
	LogicalProjection projection(TableIndex(20), std::move(expressions));
	auto projected = RelationStatisticsHelper::ExtractProjectionStats(projection, child_stats, *connection.context);
	REQUIRE(projected);
	REQUIRE(projected->columns.size() == 1);
	REQUIRE(projected->columns[0].total_domain.distinct_count == 1);

	FunctionBinder function_binder(*connection.context);
	vector<unique_ptr<Expression>> first_children;
	first_children.push_back(make_uniq<BoundConstantExpression>(deep));
	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(function_binder.BindAggregateFunction(FirstFunctionGetter::GetFunction(deep.type()),
	                                                           std::move(first_children), nullptr,
	                                                           AggregateType::NON_DISTINCT));
	LogicalAggregate aggregate(TableIndex(30), TableIndex(40), std::move(aggregates));
	aggregate.groups.push_back(make_uniq<BoundConstantExpression>(deep));
	auto aggregated = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(aggregated);
	REQUIRE(aggregated->columns.size() == 2);
}

#ifndef DEBUG
// debug builds render every plan expression in LogicalOperator::Verify, where this depth fails
TEST_CASE("Statements over a nested VARIANT constant plan without rendering it", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	if (!db.ExtensionIsLoaded("json")) {
		return;
	}
	string deep = "(repeat('[', 150) || repeat(']', 150))::JSON::VARIANT";
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE t (id INTEGER, doc VARIANT)"));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO t VALUES (1, NULL)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE s AS SELECT range AS x FROM range(3)"));
	REQUIRE_NO_FAIL(connection.Query("UPDATE t SET doc = " + deep + " WHERE id = 1"));
	auto result = connection.Query("SELECT variant_typeof(first(" + deep + ")) FROM s");
	REQUIRE(CHECK_COLUMN(result, 0, {"ARRAY(1)"}));
	result = connection.Query("SELECT count(*) FROM s GROUP BY [x, " + deep + "]");
	REQUIRE(CHECK_COLUMN(result, 0, {1, 1, 1}));
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO t SELECT x + 2, " + deep + " FROM s"));
	// an INSERT of the constant itself never named it, and stores the same value
	REQUIRE_NO_FAIL(connection.Query("INSERT INTO t VALUES (5, " + deep + ")"));
	result = connection.Query(
	    "SELECT count(*), count(DISTINCT doc), count(*) FILTER (variant_typeof(doc) = 'ARRAY(1)') FROM t");
	REQUIRE(CHECK_COLUMN(result, 0, {5}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));
	REQUIRE(CHECK_COLUMN(result, 2, {5}));
}
#endif

TEST_CASE("Relation statistics extraction is cached by operator", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto plan = CreateProjectedDummy(TableIndex(10), TableIndex(20));
	RelationStatsExtractor extractor(*connection.context);

	auto first = extractor.Extract(*plan);
	REQUIRE(first);
	REQUIRE(first->MatchesBindings(plan->GetColumnBindings()));
	REQUIRE(extractor.ExtractedOperatorCount() == 2);
	auto second = extractor.Extract(*plan);
	REQUIRE(second == first);
	REQUIRE(extractor.ExtractedOperatorCount() == 2);
}

TEST_CASE("Delim SEMI and ANTI joins use domain coverage", "[optimizer][relation_statistics]") {
	auto left_binding = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto right_binding = ColumnBinding(TableIndex(20), ProjectionIndex(0));
	auto left_stats = CreateStats({left_binding}, {1000}, 1000);
	auto right_stats = CreateStats({right_binding}, {100}, 100);
	right_stats.columns[0].total_domain = DistinctCount(1000, DistinctCountSource::EXACT);
	right_stats.row_retention = 0.1;
	right_stats.columns[0].semi_anti_join_domain_evidence.TightenDomainBound(100);
	LogicalComparisonJoin delim_join(JoinType::SEMI, LogicalOperatorType::LOGICAL_DELIM_JOIN);
	delim_join.conditions.emplace_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left_binding),
	                                   make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right_binding),
	                                   ExpressionType::COMPARE_EQUAL);
	REQUIRE(
	    RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(delim_join, left_stats, right_stats).cardinality ==
	    100);
	delim_join.join_type = JoinType::ANTI;
	REQUIRE(
	    RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(delim_join, left_stats, right_stats).cardinality ==
	    900);
}

TEST_CASE("Operator statistics reject incomplete child layouts", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto projection = CreateProjectedDummy(TableIndex(10), TableIndex(20));
	auto incomplete_stats = CreateStats({ColumnBinding(TableIndex(11), ProjectionIndex(0))}, {1}, 1);
	vector<reference<const RelationStats>> child_stats {incomplete_stats};
	REQUIRE_FALSE(RelationStatisticsHelper::ExtractOperatorStats(*projection, *connection.context, child_stats));
}

TEST_CASE("Unsupported output operators do not receive guessed statistics", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto child = make_uniq<LogicalDummyScan>(TableIndex(10));
	UnsupportedOutputOperator unsupported(TableIndex(20));
	unsupported.children.push_back(std::move(child));

	RelationStatsExtractor extractor(*connection.context);
	REQUIRE_FALSE(extractor.Extract(unsupported));

	JoinOrderOptimizer optimizer(*connection.context);
	QueryGraphManager graph(*connection.context);
	REQUIRE_FALSE(graph.Build(optimizer, unsupported));
	REQUIRE_FALSE(graph.relation_manager.HasCompleteStats());

	auto same_binding_child = make_uniq<LogicalDummyScan>(TableIndex(30));
	UnsupportedOutputOperator same_binding_unsupported(TableIndex(30));
	same_binding_unsupported.children.push_back(std::move(same_binding_child));
	QueryGraphManager same_binding_graph(*connection.context);
	REQUIRE_FALSE(same_binding_graph.Build(optimizer, same_binding_unsupported));
	REQUIRE_FALSE(same_binding_graph.relation_manager.HasCompleteStats());
}

TEST_CASE("Relation statistics extraction rejects recurring and cyclic CTEs", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto cte_index = TableIndex(30);
	LogicalCTERef recurring(TableIndex(40), cte_index, {LogicalType::INTEGER}, {Identifier("i")}, true);
	RelationStatsExtractor recurring_extractor(*connection.context,
	                                           [&](TableIndex) -> optional_ptr<LogicalOperator> { return recurring; });
	REQUIRE_FALSE(recurring_extractor.Extract(recurring));

	LogicalCTERef cyclic(TableIndex(50), cte_index, {LogicalType::INTEGER}, {Identifier("i")});
	RelationStatsExtractor cyclic_extractor(*connection.context,
	                                        [&](TableIndex) -> optional_ptr<LogicalOperator> { return cyclic; });
	REQUIRE_FALSE(cyclic_extractor.Extract(cyclic));
	REQUIRE(cyclic_extractor.ExtractedOperatorCount() == 1);
}

TEST_CASE("Materialized CTE extraction restores nested lookup scopes", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto outer_index = TableIndex(30);
	auto inner_index = TableIndex(40);
	auto definition = make_uniq<LogicalExpressionGet>(TableIndex(10), vector<LogicalType> {LogicalType::INTEGER},
	                                                  vector<vector<unique_ptr<Expression>>> {});
	definition->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(11)));
	for (int32_t value = 1; value <= 2; value++) {
		vector<unique_ptr<Expression>> row;
		row.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(value)));
		definition->expressions.push_back(std::move(row));
	}
	auto outer_ref = make_uniq<LogicalCTERef>(TableIndex(50), outer_index, vector<LogicalType> {LogicalType::INTEGER},
	                                          vector<Identifier> {Identifier("i")});
	auto inner_ref = make_uniq<LogicalCTERef>(TableIndex(60), inner_index, vector<LogicalType> {LogicalType::INTEGER},
	                                          vector<Identifier> {Identifier("i")});
	auto inner = make_uniq<LogicalMaterializedCTE>(Identifier("inner"), inner_index, 1, std::move(outer_ref),
	                                               std::move(inner_ref), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	LogicalMaterializedCTE outer(Identifier("outer"), outer_index, 1, std::move(definition), std::move(inner),
	                             CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	auto outside = CreateProjectedDummy(TableIndex(70), TableIndex(80));
	idx_t outside_lookups = 0;
	RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
		REQUIRE((index == outer_index || index == inner_index));
		outside_lookups++;
		return *outside;
	});
	auto nested_stats = extractor.Extract(outer);
	REQUIRE(nested_stats);
	REQUIRE(nested_stats->cardinality == 2);
	REQUIRE(nested_stats->MatchesBindings(outer.GetColumnBindings()));
	REQUIRE(outside_lookups == 0);

	auto source_stats = make_shared_ptr<JoinOrderSourceStats>(*connection.context, outer);
	RelationStatsExtractor inherited_extractor(*connection.context, source_stats);
	auto inherited_stats = inherited_extractor.Extract(outer);
	REQUIRE(inherited_stats);
	REQUIRE(inherited_stats->cardinality == 2);
	REQUIRE(inherited_stats->MatchesBindings(outer.GetColumnBindings()));

	LogicalCTERef outside_outer(TableIndex(90), outer_index, {LogicalType::INTEGER}, {Identifier("i")});
	LogicalCTERef outside_inner(TableIndex(100), inner_index, {LogicalType::INTEGER}, {Identifier("i")});
	vector<reference<LogicalCTERef>> outside_references {outside_outer, outside_inner};
	for (auto &cte_ref : outside_references) {
		auto stats = extractor.Extract(cte_ref);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == 1);
		REQUIRE(stats->MatchesBindings(cte_ref.get().GetColumnBindings()));
	}
	REQUIRE(outside_lookups == 2);
}

TEST_CASE("SEMI fallback retains fractional cardinalities for enumeration", "[optimizer][relation_statistics]") {
	for (auto join_type : {JoinType::SEMI, JoinType::ANTI, JoinType::RIGHT_SEMI, JoinType::RIGHT_ANTI}) {
		auto estimate = RelationStatisticsHelper::EstimateSemiAntiJoinFallback(102, 1, join_type);
		REQUIRE(estimate.cardinality.GetDouble() == Approx(20.4));
		REQUIRE_FALSE(estimate.used_domain_evidence);
		REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallback(0, 1, join_type).cardinality == 0);
		REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallback(0.5, 1, join_type).cardinality.GetDouble() ==
		        Approx(0.1));
	}
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallback(102, 0, JoinType::SEMI).cardinality == 0);
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallback(102, 0, JoinType::ANTI).cardinality == 102);
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallback(102, 0, JoinType::RIGHT_SEMI).cardinality == 0);
	REQUIRE(RelationStatisticsHelper::EstimateSemiAntiJoinFallback(102, 0, JoinType::RIGHT_ANTI).cardinality == 102);
}

TEST_CASE("SEMI and ANTI fallback is independent of positive RHS cardinality", "[optimizer][relation_statistics]") {
	for (auto type : {JoinOrderOperatorType::SEMI, JoinOrderOperatorType::ANTI}) {
		for (idx_t left_rows : {idx_t(100003), idx_t(11997210)}) {
			double expected = 0;
			for (idx_t right_rows : {idx_t(1), idx_t(3), idx_t(17), idx_t(1000003), idx_t(59986052)}) {
				JoinRelationSetManager sets;
				auto &a = sets.GetJoinRelation(RelationIndex(0));
				auto &b = sets.GetJoinRelation(RelationIndex(1));
				auto &left = sets.Union(a, b);
				auto &right = sets.GetJoinRelation(RelationIndex(2));
				auto &root = sets.Union(left, right);
				auto x = ColumnBinding(TableIndex(0), ProjectionIndex(0));
				auto y = ColumnBinding(TableIndex(1), ProjectionIndex(0));
				auto z = ColumnBinding(TableIndex(2), ProjectionIndex(0));
				FilterInfo filter(CreateJoinComparison(x, y, ExpressionType::COMPARE_EQUAL), left, 0);
				filter.SetLeftSet(a);
				filter.SetRightSet(b);
				filter.left_binding = x;
				filter.right_binding = y;
				JoinPredicateModel model;
				auto &predicate = model.RegisterPredicate(filter, JoinPredicateClass::INNER_EQUALITY, x, y);
				JoinEqualityClass group;
				group.index = 0;
				group.columns = {x, y};
				group.relations = {RelationIndex(0), RelationIndex(1)};
				group.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(1), x, y);
				model.AddEqualityClass(std::move(group));
				vector<unique_ptr<JoinOrderOperator>> operators;
				AddOperator(operators, sets, left, right, type);
				CardinalityEstimator estimator(sets, model);
				estimator.Initialize(
				    {CreateStats({x}, {7}, left_rows), CreateStats({y}, {7}, 31), CreateStats({z}, {1}, right_rows)},
				    operators);
				auto rows = estimator.EstimateCardinality(root).GetDouble();
				if (right_rows == 1) {
					expected = rows;
				}
				// Even a one-ULP difference can bypass the enumerator's cost tie-breaker.
				REQUIRE(rows == expected);
			}
		}
	}
}

TEST_CASE("Shared key filters restrict domains only with supported input statistics",
          "[optimizer][relation_statistics]") {
	for (auto source : {DistinctCountSource::MIN_MAX, DistinctCountSource::HLL, DistinctCountSource::EXACT,
	                    DistinctCountSource::CARDINALITY}) {
		for (bool filter_both : {false, true}) {
			for (idx_t bound : {idx_t(1), idx_t(2)}) {
				JoinRelationSetManager sets;
				auto &left = sets.GetJoinRelation(RelationIndex(0));
				auto &right = sets.GetJoinRelation(RelationIndex(1));
				auto &joined = sets.Union(left, right);
				auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
				auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
				FilterInfo filter(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL), joined, 0);
				filter.SetLeftSet(left);
				filter.SetRightSet(right);
				filter.left_binding = a;
				filter.right_binding = b;
				JoinPredicateModel model;
				auto &predicate = model.RegisterPredicate(filter, JoinPredicateClass::INNER_EQUALITY, a, b);
				JoinEqualityClass equality;
				equality.index = 0;
				equality.columns = {a, b};
				equality.relations = {RelationIndex(0), RelationIndex(1)};
				equality.edges.emplace_back(predicate, RelationIndex(0), RelationIndex(1), a, b);
				model.AddEqualityClass(std::move(equality));
				CardinalityEstimator estimator(sets, model);

				auto left_stats = CreateStats({a}, {1}, 20);
				auto right_stats = CreateStats({b}, {bound}, 100);
				left_stats.columns[0].total_domain = DistinctCount(10, DistinctCountSource::MIN_MAX);
				right_stats.columns[0].total_domain = DistinctCount(10, source);
				left_stats.columns[0].semi_anti_join_domain_evidence.TightenDomainBound(1);
				if (filter_both) {
					right_stats.columns[0].semi_anti_join_domain_evidence.TightenDomainBound(bound);
				} else {
					// A modeled current domain or uniqueness is not an explicit filter restriction.
					right_stats.columns[0].semi_anti_join_domain_evidence.MarkUnique();
				}
				estimator.Initialize({left_stats, right_stats});
				auto expected = filter_both && source != DistinctCountSource::CARDINALITY ? 2000 / bound : 200;
				REQUIRE(estimator.EstimateCardinality(joined).GetIndex() == expected);
			}
		}
	}
}

TEST_CASE("Large cardinality estimates saturate and preserve integer bounds", "[optimizer][relation_statistics]") {
	auto maximum = NumericLimits<idx_t>::Maximum();
	REQUIRE(RelationStatisticsHelper::CardinalityFromDouble(0) == 0);
	REQUIRE(RelationStatisticsHelper::CardinalityFromDouble(-1) == 0);
	REQUIRE(RelationStatisticsHelper::CardinalityFromDouble(std::numeric_limits<double>::quiet_NaN()) == 0);
	REQUIRE(RelationStatisticsHelper::CardinalityFromDouble(std::numeric_limits<double>::infinity()) == maximum);
	REQUIRE(RelationStatisticsHelper::CardinalityFromDouble(static_cast<double>(maximum)) == maximum);
	REQUIRE(RelationStatisticsHelper::CardinalityFromDouble(20.4) == 20);

	vector<DistinctCount> domains {{maximum, DistinctCountSource::EXACT}, {maximum, DistinctCountSource::EXACT}};
	REQUIRE(RelationStatisticsHelper::EstimateDistinctCardinality(domains, maximum) == maximum);
	REQUIRE(RelationStatisticsHelper::EstimateDistinctCardinality(domains, maximum - 1) == maximum - 1);
	REQUIRE(RelationStatisticsHelper::EstimateCurrentDomain(domains[0], maximum, maximum - 1).distinct_count ==
	        maximum - 1);
}

TEST_CASE("Complete group counts retain marginal domains", "[optimizer][relation_statistics]") {
	for (auto source : {DistinctCountSource::EXACT, DistinctCountSource::HLL, DistinctCountSource::MIN_MAX,
	                    DistinctCountSource::CARDINALITY}) {
		for (idx_t rows : {idx_t(0), idx_t(1), idx_t(50), idx_t(10000)}) {
			vector<DistinctCount> domains {{50, source}};
			auto previous = RelationStatisticsHelper::EstimateDistinctCardinality(domains, rows);
			domains.emplace_back(1, source);
			REQUIRE(RelationStatisticsHelper::EstimateDistinctCardinality(domains, rows) == previous);
			for (idx_t count : {idx_t(2), idx_t(10), idx_t(10000)}) {
				domains.emplace_back(count, source);
				auto estimate = RelationStatisticsHelper::EstimateDistinctCardinality(domains, rows);
				REQUIRE(estimate >= previous);
				REQUIRE(estimate >= MinValue(count, rows));
				REQUIRE(estimate <= rows);
				previous = estimate;
			}
		}
	}
}

TEST_CASE("Implicit full grouping sets preserve complete group statistics", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto key = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto extra = ColumnBinding(TableIndex(10), ProjectionIndex(1));
	auto child_stats = CreateStats({key, extra}, {5, 5000}, 5000);
	LogicalAggregate aggregate(TableIndex(20), TableIndex(30), vector<unique_ptr<Expression>>());
	aggregate.groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, key));
	auto key_only = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(key_only);
	REQUIRE(key_only->cardinality == 5);
	REQUIRE(*key_only->columns[0].GetSupportedSemiAntiDomainSize() == 5);

	aggregate.groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, extra));
	auto implicit = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(implicit);
	REQUIRE(implicit->cardinality == 5000);
	REQUIRE_FALSE(implicit->columns[0].GetSupportedSemiAntiDomainSize());
	REQUIRE(implicit->columns[0].total_domain.distinct_count == 5);
	REQUIRE(implicit->columns[0].total_domain.source == DistinctCountSource::EXACT);
	REQUIRE(implicit->columns[1].current_domain.distinct_count == 5000);

	aggregate.grouping_sets.emplace_back();
	aggregate.grouping_sets[0].insert(ProjectionIndex(0));
	aggregate.grouping_sets[0].insert(ProjectionIndex(1));
	auto explicit_set = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child_stats, *connection.context);
	REQUIRE(explicit_set);
	REQUIRE(explicit_set->cardinality == implicit->cardinality);
	REQUIRE(explicit_set->columns[0].total_domain.distinct_count == implicit->columns[0].total_domain.distinct_count);
}

struct CardinalityProviderData : public TableFunctionData {
	optional_ptr<TableCatalogEntry> table;
	NodeStatistics statistics {0, 0};
	shared_ptr<idx_t> calls = make_shared_ptr<idx_t>(0);
	shared_ptr<idx_t> column_calls = make_shared_ptr<idx_t>(0);
	vector<reference<LogicalGet>> observed_scans;
	shared_ptr<bool> captured_before_mutation = make_shared_ptr<bool>(true);
	DistinctCount domain {0, DistinctCountSource::CARDINALITY};
};

static unique_ptr<LogicalGet> CreateCardinalityProvider(optional_idx estimate, optional_idx maximum) {
	auto data = make_uniq<CardinalityProviderData>();
	data->statistics.has_estimated_cardinality = estimate.IsValid();
	data->statistics.has_max_cardinality = maximum.IsValid();
	if (estimate.IsValid()) {
		data->statistics.estimated_cardinality = estimate.GetIndex();
	}
	if (maximum.IsValid()) {
		data->statistics.max_cardinality = maximum.GetIndex();
	}
	TableFunction function("cardinality_provider", {}, nullptr);
	function.cardinality = [](ClientContext &, auto bind_data) -> unique_ptr<NodeStatistics> {
		auto &data = bind_data->template Cast<CardinalityProviderData>();
		(*data.calls)++;
		for (auto &scan : data.observed_scans) {
			if (scan.get().has_estimated_cardinality) {
				*data.captured_before_mutation = false;
			}
		}
		return make_uniq<NodeStatistics>(data.statistics);
	};
	auto get = make_uniq<LogicalGet>(TableIndex(10), BoundTableFunction(function), std::move(data),
	                                 vector<LogicalType> {LogicalType::INTEGER}, vector<Identifier> {"i"});
	get->AddColumnId(0);
	return get;
}

TEST_CASE("Scan filters acquire hidden input columns once and apply conjunction rows once",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto scan = CreateCardinalityProvider(100, 1000);
	scan->returned_types.push_back(LogicalType::INTEGER);
	scan->names.emplace_back("hidden");
	scan->AddColumnId(1);
	scan->projection_ids = {ProjectionIndex(0)};
	auto &data = scan->bind_data->Cast<CardinalityProviderData>();
	scan->function.statistics = [](ClientContext &, auto bind_data, column_t) -> unique_ptr<BaseStatistics> {
		auto &data = bind_data->template Cast<CardinalityProviderData>();
		(*data.column_calls)++;
		auto result = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
		result.SetDistinctCount(10);
		return result.ToUnique();
	};
	scan->table_filters.PushFilter(
	    ProjectionIndex(1), ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value::INTEGER(1)));
	scan->table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                       ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1)));
	RelationStatsExtractor extractor(*connection.context);
	auto result = extractor.Extract(*scan);
	REQUIRE(result);
	REQUIRE(result->columns.size() == 1);
	REQUIRE(result->cardinality == 10);
	REQUIRE(result->row_retention.GetDouble() == Approx(0.1));
	REQUIRE(result->columns[0].current_domain.distinct_count ==
	        RelationStatisticsHelper::EstimateCurrentDomain(DistinctCount(10, DistinctCountSource::HLL), 100, 10)
	            .distinct_count);
	REQUIRE(extractor.Extract(*scan));
	REQUIRE(*data.column_calls == 2);
	REQUIRE(*data.calls == 1);
}

static unique_ptr<LogicalOperator> PlanStatisticsQuery(Connection &connection, const string &query) {
	Parser parser(*connection.context);
	parser.ParseQuery(query);
	Planner planner(*connection.context);
	planner.CreatePlan(std::move(parser.statements[0]));
	planner.plan->ResolveOperatorTypes();
	return std::move(planner.plan);
}

TEST_CASE("LEFT multiplicity capture uses normalized conditions", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE multiplicity_probe(k INTEGER)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE multiplicity_keys(k INTEGER PRIMARY KEY)"));
	connection.BeginTransaction();
	auto plan = PlanStatisticsQuery(connection, "SELECT p.k,r.k FROM multiplicity_probe p "
	                                            "LEFT JOIN multiplicity_keys r ON p.k=r.k");
	auto &join = plan->children[0]->Cast<LogicalComparisonJoin>();
	REQUIRE(join.conditions.size() == 1);
	join.conditions[0].Swap();
	RelationStatsExtractor extractor(*connection.context);
	QueryGraphManager graph(*connection.context);
	REQUIRE(graph.BuildForEstimation(extractor, join));
	REQUIRE(graph.GetJoinOperators().size() == 1);
	REQUIRE(graph.GetJoinOperators()[0]->right_matches_at_most_one);
	connection.Rollback();
}

static void SetStatisticsTestCardinalities(LogicalOperator &op) {
	op.SetEstimatedCardinality(0);
	for (auto &child : op.children) {
		SetStatisticsTestCardinalities(*child);
	}
}

static void CreateStatisticsJoinTables(Connection &connection) {
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE stats_a AS SELECT i::INTEGER x, (i % 10)::INTEGER k FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE stats_b AS SELECT i::INTEGER y, (i % 10)::INTEGER k FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE stats_c AS SELECT i::INTEGER z, (i % 10)::INTEGER k FROM range(100) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("SET disabled_optimizers='join_order'"));
}

static unique_ptr<LogicalGet> CreateDomainProvider(TableIndex index, idx_t rows, DistinctCount domain) {
	auto get = CreateCardinalityProvider(rows, rows);
	get->table_index = index;
	get->bind_data.write().Cast<CardinalityProviderData>().domain = domain;
	get->function.statistics = [](ClientContext &, auto bind_data, column_t) -> unique_ptr<BaseStatistics> {
		auto &domain = bind_data->template Cast<CardinalityProviderData>().domain;
		auto result = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
		if (domain.source == DistinctCountSource::MIN_MAX) {
			NumericStats::SetMin(result, Value::INTEGER(0));
			NumericStats::SetMax(result, Value::INTEGER(NumericCast<int32_t>((domain.distinct_count - 1).GetIndex())));
		} else {
			result.SetDistinctCount(domain.distinct_count.GetIndex());
		}
		return result.ToUnique();
	};
	return get;
}

TEST_CASE("Equality filter estimates retain their ceiling at scan and filter boundaries",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (idx_t rows : {idx_t(113), idx_t(210)}) {
		auto scan = CreateDomainProvider(TableIndex(10), rows, DistinctCount(105, DistinctCountSource::HLL));
		auto child = RelationStatisticsHelper::ExtractGetStats(*scan, *connection.context, rows);
		auto binding = scan->GetColumnBindings()[0];
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(BoundComparisonExpression::Create(
		    ExpressionType::COMPARE_EQUAL, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding),
		    make_uniq<BoundConstantExpression>(Value::INTEGER(42))));
		auto filtered = RelationStatisticsHelper::ConditionFilterStats(child, expressions, {binding});
		REQUIRE(filtered.cardinality == 2);
		scan->table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
		                                                       ExpressionType::COMPARE_EQUAL, Value::INTEGER(42)));
		auto pushed = RelationStatisticsHelper::ExtractGetStats(*scan, *connection.context, rows);
		REQUIRE(pushed.cardinality == filtered.cardinality);
	}
}

TEST_CASE("Mapped row filters estimate the rows retained by unary scan filters", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto scan = CreateDomainProvider(TableIndex(10), 1000, DistinctCount(100, DistinctCountSource::HLL));
	scan->returned_types.push_back(LogicalType::INTEGER);
	scan->names.emplace_back("j");
	scan->AddColumnId(1);
	scan->table_filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                                       ExpressionType::COMPARE_GREATERTHAN, Value::INTEGER(1)));
	auto unary = RelationStatisticsHelper::ExtractGetStats(*scan, *connection.context, 1000);
	REQUIRE(unary.cardinality == 200);

	auto filter = make_uniq<ExpressionFilter>(
	    make_uniq<BoundConjunctionExpression>(
	        ExpressionType::CONJUNCTION_OR,
	        BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                          make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0),
	                                          make_uniq<BoundConstantExpression>(Value::INTEGER(2))),
	        BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                          make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 1),
	                                          make_uniq<BoundConstantExpression>(Value::INTEGER(3)))),
	    vector<ProjectionIndex> {ProjectionIndex(1), ProjectionIndex(0)});
	auto bindings = scan->GetColumnBindings();
	vector<unique_ptr<Expression>> residual;
	residual.push_back(
	    filter->ToExpression(*scan, {filter->GetColumnIndexes().data(), filter->GetColumnIndexes().size()}));
	auto expected = RelationStatisticsHelper::ConditionFilterStats(unary, residual, bindings);
	REQUIRE(expected.cardinality == 40);

	scan->table_filters.PushFilter(std::move(filter));
	auto pushed = RelationStatisticsHelper::ExtractGetStats(*scan, *connection.context, 1000);
	scan->SetEstimatedCardinality(pushed.GetCardinalityForPlan());
	REQUIRE(pushed.cardinality == expected.cardinality);
	REQUIRE(pushed.max_cardinality == expected.max_cardinality);
	REQUIRE(pushed.row_retention == expected.row_retention);
	REQUIRE(scan->EstimateRuntimeFilterInput() == unary.GetCardinalityForPlan());
	for (idx_t i = 0; i < expected.columns.size(); i++) {
		REQUIRE(pushed.columns[i].current_domain.distinct_count == expected.columns[i].current_domain.distinct_count);
	}
}

TEST_CASE("Equality filter compatibility preserves fractional and scaled arithmetic",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	ColumnBinding binding(TableIndex(10), ProjectionIndex(0));
	auto estimate = [&](CardinalityValue rows, CardinalityValue ndv, ExpressionType type,
	                    DistinctCountSource source = DistinctCountSource::HLL) {
		RelationStats child;
		child.cardinality = rows;
		child.columns.emplace_back(binding, DistinctCount(ndv, source), DistinctCount(MinValue(rows, ndv), source),
		                           Identifier("key"));
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(
		    BoundComparisonExpression::Create(type, make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding),
		                                      make_uniq<BoundConstantExpression>(Value::INTEGER(42))));
		auto result = RelationStatisticsHelper::ConditionFilterStats(child, expressions, {binding});
		REQUIRE(result.cardinality <= rows);
		return result.cardinality;
	};
	auto equal = ExpressionType::COMPARE_EQUAL;
	REQUIRE(estimate(0.5, 1, equal) == 0.5);
	REQUIRE(estimate(2.5, 1, equal) == 2.5);
	CardinalityValue small(std::ldexp(1.0, -600));
	CardinalityValue large(std::ldexp(1.0, 600));
	for (auto rows : {small * small, large, large * large}) {
		auto expected = rows < 1 ? rows : rows / 3;
		REQUIRE(estimate(rows, 3, equal) == expected);
	}
	REQUIRE(estimate(113, 105, ExpressionType::COMPARE_NOTEQUAL).GetDouble() == Approx(113.0 * 104 / 105));
	REQUIRE(estimate(113, 105, equal, DistinctCountSource::CARDINALITY).GetDouble() == Approx(22.6));
}

TEST_CASE("Grouped membership statistics reach enumeration and parent cost before reconstruction",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto left = CreateDomainProvider(TableIndex(10), 64, DistinctCount(59, DistinctCountSource::HLL));
	auto keys = CreateDomainProvider(TableIndex(20), 128, DistinctCount(59, DistinctCountSource::HLL));
	auto group = make_uniq<LogicalAggregate>(TableIndex(30), TableIndex(31), vector<unique_ptr<Expression>>());
	group->groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, keys->GetColumnBindings()[0]));
	group->children.push_back(std::move(keys));
	auto semi = make_uniq<LogicalComparisonJoin>(JoinType::SEMI);
	semi->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left->GetColumnBindings()[0]),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, group->GetColumnBindings()[0]),
	    ExpressionType::COMPARE_EQUAL);
	semi->children.push_back(std::move(left));
	semi->children.push_back(std::move(group));
	auto right = CreateDomainProvider(TableIndex(40), 128, DistinctCount(59, DistinctCountSource::HLL));
	auto outer = make_uniq<LogicalComparisonJoin>(JoinType::LEFT);
	outer->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, semi->GetColumnBindings()[0]),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right->GetColumnBindings()[0]),
	    ExpressionType::COMPARE_EQUAL);
	outer->children.push_back(std::move(semi));
	outer->children.push_back(std::move(right));
	unique_ptr<LogicalOperator> plan = std::move(outer);
	plan->ResolveOperatorTypes();
	JoinOrderOptimizer optimizer(*connection.context);
	QueryGraphManager graph(*connection.context);
	REQUIRE(graph.Build(optimizer, *plan));
	CardinalityEstimator estimator(graph);
	CostModel cost(estimator);
	PlanEnumerator enumeration(graph, cost, graph.GetQueryGraphEdges());
	enumeration.InitLeafPlans();
	REQUIRE(enumeration.SolveJoinOrder());
	auto &plans = enumeration.GetPlans();
	bool observed_membership = false;
	for (auto &entry : plans) {
		auto &node = *entry.second;
		if (node.is_leaf) {
			continue;
		}
		auto &lhs = *plans.at(node.left_set);
		auto &rhs = *plans.at(node.right_set);
		REQUIRE(node.cost == Approx(cost.ComputeCost(lhs, rhs, node.join_operator, node.set)));
		if (node.join_operator && node.join_operator->type == JoinOrderOperatorType::SEMI && node.set.count == 2) {
			observed_membership = true;
			REQUIRE(node.cardinality.GetDouble() == Approx(64));
			REQUIRE(node.cost == Approx(64));
		}
	}
	REQUIRE(observed_membership);
	unordered_set<RelationIndex> all;
	for (idx_t i = 0; i < graph.relation_manager.NumRelations(); i++) {
		all.insert(RelationIndex(i));
	}
	auto &set = graph.set_manager.GetJoinRelation(all);
	auto before = graph.ProjectStats(estimator, set, plan->GetColumnBindings());
	REQUIRE(before);
	REQUIRE(before->cardinality.GetDouble() == Approx(64.0 * 128 / 59));
	REQUIRE(plans.at(set)->cardinality == before->cardinality);
	graph.plans = plans;
	auto reconstructed = graph.Reconstruct(std::move(plan), estimator);
	REQUIRE(reconstructed.stats.cardinality == before->cardinality);
	REQUIRE(reconstructed.op->estimated_cardinality == before->GetCardinalityForPlan());
	// Moving the ON expressions must not invalidate the compiled region summary.
	REQUIRE(estimator.EstimateCardinality(set) == before->cardinality);
}

TEST_CASE("Fractional rows and domains survive materialized producer handoff",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	DuckDB db;
	Connection connection(db);
	for (bool materialized : {false, true}) {
		auto left = CreateDomainProvider(TableIndex(10), 2, DistinctCount(4, DistinctCountSource::HLL));
		auto right = CreateDomainProvider(TableIndex(20), 1, DistinctCount(4, DistinctCountSource::HLL));
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		join->conditions.emplace_back(
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left->GetColumnBindings()[0]),
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right->GetColumnBindings()[0]),
		    ExpressionType::COMPARE_EQUAL);
		join->children.push_back(std::move(left));
		join->children.push_back(std::move(right));
		unique_ptr<LogicalOperator> plan = std::move(join);
		if (materialized) {
			auto ref = make_uniq<LogicalCTERef>(TableIndex(40), TableIndex(30),
			                                    vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
			                                    vector<Identifier> {"a", "b"});
			plan = make_uniq<LogicalMaterializedCTE>(Identifier("fractional"), TableIndex(30), 2, std::move(plan),
			                                         std::move(ref), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
		}
		plan->ResolveOperatorTypes();
		RelationStatsExtractor extractor(*connection.context);
		auto extracted = extractor.Extract(*plan);
		REQUIRE(extracted);
		REQUIRE(extracted->cardinality == 0.5);
		REQUIRE(extracted->columns[0].current_domain.distinct_count == 0.5);
		JoinOrderOptimizer optimizer(*connection.context);
		RelationStats optimized;
		plan = optimizer.Optimize(std::move(plan), optimized);
		REQUIRE(optimized.stats_initialized);
		REQUIRE(optimized.cardinality == extracted->cardinality);
		REQUIRE(optimized.columns[0].current_domain.distinct_count ==
		        extracted->columns[0].current_domain.distinct_count);
		REQUIRE(plan->estimated_cardinality == 1);
	}
}

TEST_CASE("Lazy membership projection owns predicate metadata after expressions move",
          "[optimizer][relation_statistics]") {
	for (bool residual : {false, true}) {
		for (auto join_type : {JoinType::SEMI, JoinType::ANTI}) {
			JoinRelationSetManager sets;
			auto &left = sets.GetJoinRelation(RelationIndex(0));
			auto &right = sets.GetJoinRelation(RelationIndex(1));
			auto &root = sets.Union(left, right);
			auto a = ColumnBinding(TableIndex(0), ProjectionIndex(0));
			auto payload = ColumnBinding(TableIndex(0), ProjectionIndex(1));
			auto b = ColumnBinding(TableIndex(1), ProjectionIndex(0));
			auto comparison = residual ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_EQUAL;
			FilterInfo filter(CreateJoinComparison(a, b, comparison), root, 0, join_type);
			filter.source_operator_index = optional_idx(0);
			filter.SetLeftSet(left);
			filter.SetRightSet(right);
			filter.semantic_left_set = left;
			filter.semantic_right_set = right;
			JoinPredicateModel model;
			model.RegisterPredicate(filter, JoinPredicateClass::SEMI_ANTI_JOIN, a, b);
			auto lhs = CreateStats({a, payload}, {100, 20}, 100);
			auto rhs = CreateStats({b}, {50}, 50);
			rhs.columns[0].semi_anti_join_domain_evidence.MarkUnique();
			vector<unique_ptr<JoinOrderOperator>> operators;
			AddOperator(operators, sets, left, right,
			            join_type == JoinType::SEMI ? JoinOrderOperatorType::SEMI : JoinOrderOperatorType::ANTI);
			CardinalityEstimator reference(sets, model);
			reference.Initialize({lhs, rhs}, operators);
			auto before = reference.ProjectStats(root, {payload});
			REQUIRE(before);
			REQUIRE(before->cardinality == (residual ? 20 : 50));
			CardinalityEstimator deferred(sets, model);
			deferred.Initialize({lhs, rhs}, operators);
			deferred.EstimateCardinality(root);
			// Only the membership keys have been projected. The payload is requested for
			// the first time after reconstruction would have consumed the expression.
			auto moved_expression = std::move(filter.filter);
			auto after = deferred.ProjectStats(root, {payload});
			REQUIRE(after);
			REQUIRE(after->cardinality == before->cardinality);
			REQUIRE(after->columns[0].current_domain.distinct_count ==
			        before->columns[0].current_domain.distinct_count);
			REQUIRE(after->row_retention == before->row_retention);
		}
	}
}

TEST_CASE("Underflowing positive statistics survive grouping materialization and membership",
          "[optimizer][relation_statistics][cardinality_arithmetic]") {
	DuckDB db;
	Connection connection(db);
	const idx_t domain = 1000000000000000000;
	auto first = CreateDomainProvider(TableIndex(100), 2, DistinctCount(domain, DistinctCountSource::HLL));
	auto key = first->GetColumnBindings()[0];
	unique_ptr<LogicalOperator> input = std::move(first);
	CardinalityValue expected = 2;
	for (idx_t i = 1; i < 32; i++) {
		auto next = CreateDomainProvider(TableIndex(100 + i), 2, DistinctCount(domain, DistinctCountSource::HLL));
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		join->conditions.emplace_back(
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, key),
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, next->GetColumnBindings()[0]),
		    ExpressionType::COMPARE_EQUAL);
		join->children.push_back(std::move(input));
		join->children.push_back(std::move(next));
		input = std::move(join);
		expected = expected * 2 / CardinalityValue(domain);
	}
	REQUIRE_FALSE(expected.IsZero());
	REQUIRE(expected.GetDouble() == 0);
	auto group = make_uniq<LogicalAggregate>(TableIndex(1000), TableIndex(1001), vector<unique_ptr<Expression>>());
	group->groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, key));
	group->children.push_back(std::move(input));
	auto ref = make_uniq<LogicalCTERef>(TableIndex(2001), TableIndex(2000), vector<LogicalType> {LogicalType::INTEGER},
	                                    vector<Identifier> {"k"});
	auto right = CreateDomainProvider(TableIndex(3000), 1, DistinctCount(domain, DistinctCountSource::HLL));
	auto rhs_group = make_uniq<LogicalAggregate>(TableIndex(3001), TableIndex(3002), vector<unique_ptr<Expression>>());
	rhs_group->groups.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, right->GetColumnBindings()[0]));
	rhs_group->children.push_back(std::move(right));
	auto semi = make_uniq<LogicalComparisonJoin>(JoinType::SEMI);
	semi->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ref->GetColumnBindings()[0]),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, rhs_group->GetColumnBindings()[0]),
	    ExpressionType::COMPARE_EQUAL);
	semi->children.push_back(std::move(ref));
	semi->children.push_back(std::move(rhs_group));
	unique_ptr<LogicalOperator> plan =
	    make_uniq<LogicalMaterializedCTE>(Identifier("tiny"), TableIndex(2000), 1, std::move(group), std::move(semi),
	                                      CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	plan->ResolveOperatorTypes();
	RelationStatsExtractor extractor(*connection.context);
	auto producer = extractor.Extract(*plan->children[0]);
	REQUIRE(producer);
	REQUIRE((producer->cardinality / expected).GetDouble() == Approx(1));
	REQUIRE((producer->columns[0].current_domain.distinct_count / expected).GetDouble() == Approx(1));
	auto extracted = extractor.Extract(*plan);
	REQUIRE(extracted);
	REQUIRE_FALSE(extracted->cardinality.IsZero());
	REQUIRE(extracted->cardinality.GetDouble() == 0);
	REQUIRE_FALSE(extracted->columns[0].current_domain.distinct_count.IsZero());
	JoinOrderOptimizer optimizer(*connection.context);
	RelationStats optimized;
	plan = optimizer.Optimize(std::move(plan), optimized);
	REQUIRE(optimized.stats_initialized);
	REQUIRE((optimized.cardinality / extracted->cardinality).GetDouble() == Approx(1));
	REQUIRE((optimized.columns[0].current_domain.distinct_count / extracted->columns[0].current_domain.distinct_count)
	            .GetDouble() == Approx(1));
	REQUIRE(plan->estimated_cardinality == 1);
}

TEST_CASE("Provider estimate zero and provider maximum zero have different contracts",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (bool empty_proof : {false, true}) {
		auto scan = CreateCardinalityProvider(optional_idx(0), empty_proof ? optional_idx(0) : optional_idx());
		auto &data = scan->bind_data->Cast<CardinalityProviderData>();
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*scan);
		REQUIRE(stats);
		REQUIRE(stats->IsEmpty() == empty_proof);
		REQUIRE(stats->GetCardinalityForPlan() == (empty_proof ? 0 : 1));
		REQUIRE(stats->GetCardinalityForCost() == (empty_proof ? 0 : 1));
		REQUIRE(*data.calls == 1);
	}
}

TEST_CASE("Provider points are reconciled without weakening source bounds", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (auto maximum : {optional_idx(0), optional_idx(5), optional_idx()}) {
		for (idx_t estimate : {idx_t(1), idx_t(1000)}) {
			auto scan = CreateCardinalityProvider(estimate, maximum);
			auto source = scan->EstimateSourceStatistics(*connection.context);
			REQUIRE(source.has_estimated_cardinality);
			REQUIRE(source.estimated_cardinality == estimate);
			REQUIRE(source.has_max_cardinality == maximum.IsValid());
			if (maximum.IsValid()) {
				REQUIRE(source.max_cardinality == maximum.GetIndex());
			}
			auto expected = maximum.IsValid() ? MinValue(estimate, maximum.GetIndex()) : estimate;
			auto stats = RelationStatisticsHelper::ExtractGetStats(*scan, *connection.context, source);
			REQUIRE(stats.cardinality == expected);
			REQUIRE(stats.GetCardinalityForCost() == expected);
			REQUIRE(stats.GetCardinalityForPlan() == expected);
			REQUIRE(stats.max_cardinality.IsValid() == maximum.IsValid());
			if (maximum.IsValid()) {
				REQUIRE(stats.max_cardinality.GetIndex() == maximum.GetIndex());
			}
			JoinOrderOptimizer optimizer(*connection.context);
			RelationStats optimized;
			auto plan = optimizer.Optimize(std::move(scan), optimized);
			REQUIRE(optimized.stats_initialized);
			REQUIRE(optimized.GetCardinalityForCost() == expected);
			REQUIRE(plan->estimated_cardinality == expected);
			REQUIRE(source.estimated_cardinality == estimate);
		}
	}
}

TEST_CASE("Empty proofs propagate across projected materialized and aggregate boundaries",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	vector<pair<string, idx_t>> cases {
	    {"WITH e AS MATERIALIZED (SELECT i FROM range(3) r(i) LIMIT 0) SELECT i+1 FROM e", 0},
	    {"WITH e AS MATERIALIZED (SELECT i FROM range(3) r(i) LIMIT 0) SELECT i FROM e GROUP BY i", 0},
	    {"WITH e AS MATERIALIZED (SELECT i FROM range(3) r(i) LIMIT 0) SELECT count(*) FROM e", 1},
	    {"SELECT * FROM range(3) a(i) SEMI JOIN (SELECT * FROM range(3) LIMIT 0) b ON a.i=b.range", 0},
	    {"SELECT * FROM range(3) a(i) ANTI JOIN (SELECT * FROM range(3) LIMIT 0) b ON a.i=b.range", 3},
	    {"SELECT * FROM range(3) a(i) LEFT JOIN (SELECT * FROM range(3) LIMIT 0) b ON a.i=b.range", 3},
	    {"SELECT * FROM (SELECT * FROM range(3) LIMIT 0) a FULL JOIN range(3) b ON a.range=b.range", 3}};
	for (auto &entry : cases) {
		CAPTURE(entry.first);
		auto plan = PlanStatisticsQuery(connection, entry.first);
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*plan);
		REQUIRE(stats);
		REQUIRE(stats->GetCardinalityForPlan() == entry.second);
		REQUIRE(stats->IsEmpty() == (entry.second == 0));
		JoinOrderOptimizer optimizer(*connection.context);
		RelationStats optimized;
		plan = optimizer.Optimize(std::move(plan), optimized);
		REQUIRE(optimized.stats_initialized);
		REQUIRE(optimized.IsEmpty() == stats->IsEmpty());
		REQUIRE(optimized.GetCardinalityForPlan() == stats->GetCardinalityForPlan());
	}
	connection.Rollback();
}

static unique_ptr<LogicalOperator> CreateContributorJoin(bool projected, idx_t second_domain) {
	auto first = CreateDomainProvider(TableIndex(10), 10000, DistinctCount(50, DistinctCountSource::HLL));
	auto second = CreateDomainProvider(TableIndex(20), 10000, DistinctCount(second_domain, DistinctCountSource::HLL));
	auto first_binding = first->GetColumnBindings()[0];
	auto inner = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	inner->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, first_binding),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, second->GetColumnBindings()[0]),
	    ExpressionType::COMPARE_EQUAL);
	inner->children.push_back(std::move(first));
	inner->children.push_back(std::move(second));
	unique_ptr<LogicalOperator> left = std::move(inner);
	if (projected) {
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, first_binding));
		expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
		auto projection = make_uniq<LogicalProjection>(TableIndex(30), std::move(expressions));
		projection->children.push_back(std::move(left));
		left = std::move(projection);
	}
	auto dimension = CreateDomainProvider(TableIndex(40), 1000, DistinctCount(1000, DistinctCountSource::MIN_MAX));
	auto outer = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	outer->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left->GetColumnBindings()[0]),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, dimension->GetColumnBindings()[0]),
	    ExpressionType::COMPARE_EQUAL);
	outer->children.push_back(std::move(left));
	outer->children.push_back(std::move(dimension));
	return std::move(outer);
}

TEST_CASE("Projected joins use visible domains and retain independent source guards",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (auto second_domain : {idx_t(50), idx_t(100)}) {
		for (bool projected : {false, true}) {
			auto plan = CreateContributorJoin(projected, second_domain);
			JoinOrderSourceStats snapshot(*connection.context, *plan);
			auto sources = snapshot.Resolve(*plan->children[0]);
			auto &lineage = sources.at(plan->children[0]->GetColumnBindings()[0]);
			REQUIRE(lineage.equivalents.size() == 1);
			REQUIRE(lineage.direct.binding.table_index == TableIndex(10));
			REQUIRE(lineage.equivalents[0].binding.table_index == TableIndex(20));
			snapshot.Resolve(*plan);
			REQUIRE(
			    snapshot.Resolve(*plan->children[0]).at(plan->children[0]->GetColumnBindings()[0]).equivalents.size() ==
			    1);
			auto expected = idx_t(100000000000) / (second_domain * (projected ? 50 : second_domain));
			RelationStatsExtractor extractor(*connection.context);
			auto stats = extractor.Extract(*plan);
			REQUIRE(stats);
			REQUIRE(stats->cardinality == expected);

			JoinOrderOptimizer optimizer(*connection.context);
			RelationStats optimized_stats;
			auto optimized = optimizer.Optimize(CreateContributorJoin(projected, second_domain), optimized_stats);
			REQUIRE(optimized_stats.stats_initialized);
			REQUIRE(optimized_stats.cardinality == expected);
		}
	}
}

TEST_CASE("Aliases created before joins retain hidden contributors", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto plan = CreateContributorJoin(true, 100);
	auto &outer_projection = plan->children[0]->Cast<LogicalProjection>();
	auto &inner = outer_projection.children[0]->Cast<LogicalComparisonJoin>();
	auto original_binding = inner.children[0]->GetColumnBindings()[0];
	vector<unique_ptr<Expression>> aliases;
	aliases.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, original_binding));
	aliases.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, original_binding));
	auto alias_projection = make_uniq<LogicalProjection>(TableIndex(15), std::move(aliases));
	alias_projection->children.push_back(std::move(inner.children[0]));
	inner.children[0] = std::move(alias_projection);
	inner.conditions[0].LeftReference() = inner.conditions[0].GetLHS().Cast<BoundColumnRefExpression>().WithBinding(
	    ColumnBinding(TableIndex(15), ProjectionIndex(0)));
	outer_projection.expressions[0] = outer_projection.expressions[0]->Cast<BoundColumnRefExpression>().WithBinding(
	    ColumnBinding(TableIndex(15), ProjectionIndex(1)));
	JoinOrderSourceStats snapshot(*connection.context, *plan);
	auto sources = snapshot.Resolve(outer_projection);
	REQUIRE(sources.at(outer_projection.GetColumnBindings()[0]).equivalents.size() == 1);
	REQUIRE(sources.at(outer_projection.GetColumnBindings()[0]).direct.binding == original_binding);
	RelationStatsExtractor extractor(*connection.context);
	auto stats = extractor.Extract(*plan);
	REQUIRE(stats);
	REQUIRE(stats->cardinality == 20000000);
	JoinOrderOptimizer optimizer(*connection.context);
	RelationStats optimized_stats;
	plan = optimizer.Optimize(std::move(plan), optimized_stats);
	REQUIRE(optimized_stats.stats_initialized);
	REQUIRE(optimized_stats.cardinality == 20000000);
}

TEST_CASE("Projected source equalities exclude correlated operands", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (bool cast : {false, true}) {
		auto plan = CreateContributorJoin(true, 100);
		auto &projection = *plan->children[0];
		auto &join = projection.children[0]->Cast<LogicalComparisonJoin>();
		auto &condition = join.conditions[0];
		auto binding = condition.GetLHS().Cast<BoundColumnRefExpression>().Binding();
		condition.LeftReference() = condition.GetLHS().Cast<BoundColumnRefExpression>().WithDepth(1);
		if (cast) {
			condition.LeftReference() = BoundCastExpression::AddCastToType(
			    *connection.context, std::move(condition.LeftReference()), LogicalType::BIGINT);
			condition.RightReference() = BoundCastExpression::AddCastToType(
			    *connection.context, std::move(condition.RightReference()), LogicalType::BIGINT);
		}
		JoinOrderSourceStats snapshot(*connection.context, projection);
		auto sources = snapshot.Resolve(projection);
		auto &contributors = sources.at(projection.GetColumnBindings()[0]);
		REQUIRE(contributors.equivalents.empty());
		REQUIRE(contributors.direct.binding == binding);
	}
}

TEST_CASE("Join source snapshots retain scan populations and resolve relation boundaries",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	REQUIRE_NO_FAIL(connection.Query("ANALYZE"));
	connection.BeginTransaction();
	vector<pair<string, idx_t>> cases {
	    {"SELECT x AS a, x AS b, k + 1 AS c FROM stats_a", 2},
	    {"SELECT a.x, b.y, a.k + b.k AS c FROM stats_a a JOIN stats_b b USING(k)", 2},
	    {"SELECT x FROM stats_a WHERE k = 1 ORDER BY x", 1},
	    {"SELECT a.x, b.y FROM stats_a a LEFT JOIN stats_b b USING(k)", 1},
	    {"SELECT a.x FROM stats_a a SEMI JOIN stats_b b USING(k)", 1},
	    {"SELECT * FROM (SELECT x FROM stats_a LIMIT 10)", 0},
	    {"SELECT x::VARCHAR FROM stats_a", 0},
	    {"SELECT k, count(*) FROM stats_a GROUP BY k", 0},
	    {"SELECT x FROM stats_a UNION ALL SELECT y FROM stats_b", 0},
	    {"SELECT * FROM (VALUES (1), (2), (3)) v(x)", 0},
	};
	for (auto &entry : cases) {
		CAPTURE(entry.first);
		auto plan = PlanStatisticsQuery(connection, entry.first);
		JoinOrderSourceStats snapshot(*connection.context, *plan);
		auto sources = snapshot.Resolve(*plan);
		REQUIRE(sources.size() == entry.second);
		for (auto &source : sources) {
			REQUIRE(source.second.direct.source_cardinality == 1000);
			for (auto &contributor : source.second.equivalents) {
				REQUIRE(contributor.source_cardinality == 1000);
			}
		}
	}
	auto plan = PlanStatisticsQuery(connection, "SELECT x AS a, x AS b FROM stats_a");
	JoinOrderSourceStats snapshot(*connection.context, *plan);
	auto sources = snapshot.Resolve(*plan);
	auto bindings = plan->GetColumnBindings();
	REQUIRE(sources.at(bindings[0]).equivalents.empty());
	REQUIRE(sources.at(bindings[1]).equivalents.empty());
	REQUIRE(sources.at(bindings[0]).direct.binding == sources.at(bindings[1]).direct.binding);

	auto self_join = PlanStatisticsQuery(connection, "SELECT a.x, b.x FROM stats_a a JOIN stats_a b USING(k)");
	JoinOrderSourceStats self_snapshot(*connection.context, *self_join);
	auto self_sources = self_snapshot.Resolve(*self_join);
	auto self_bindings = self_join->GetColumnBindings();
	REQUIRE(self_sources.at(self_bindings[0]).equivalents.empty());
	REQUIRE(self_sources.at(self_bindings[1]).equivalents.empty());
	REQUIRE(self_sources.at(self_bindings[0]).direct.binding.table_index !=
	        self_sources.at(self_bindings[1]).direct.binding.table_index);
	vector<pair<string, idx_t>> contributor_cases {
	    {"SELECT a.k FROM stats_a a JOIN stats_b b USING(k)", 2},
	    {"SELECT a.k FROM stats_a a, stats_b b WHERE a.k=b.k", 2},
	    {"SELECT a.k FROM stats_a a JOIN stats_b b ON a.k::BIGINT IS NOT DISTINCT FROM b.k::BIGINT", 2},
	    {"SELECT a.k FROM stats_a a, stats_b b WHERE a.k=b.k AND b.k=b.y", 3},
	    {"SELECT a.k FROM stats_a a, stats_b b WHERE a.k=b.k OR a.x=b.y", 1},
	    {"SELECT a.k FROM stats_a a LEFT JOIN stats_b b USING(k)", 1},
	    {"SELECT p.a,p.b FROM (SELECT a.k AS a,a.k AS b FROM stats_a a JOIN stats_b b USING(k)) p", 2},
	    {"SELECT p.b FROM (SELECT k AS a,k AS b FROM stats_a) p JOIN stats_b b ON p.a=b.k", 2},
	};
	for (auto &entry : contributor_cases) {
		CAPTURE(entry.first);
		auto input = PlanStatisticsQuery(connection, entry.first);
		JoinOrderSourceStats captured(*connection.context, *input);
		auto output = captured.Resolve(*input);
		for (auto &binding : input->GetColumnBindings()) {
			REQUIRE(output.at(binding).equivalents.size() + 1 == entry.second);
			column_binding_set_t origins {output.at(binding).direct.binding};
			for (auto &source : output.at(binding).equivalents) {
				origins.insert(source.binding);
			}
			REQUIRE(origins.size() == entry.second);
		}
	}
	auto computed =
	    PlanStatisticsQuery(connection, "SELECT p.k FROM (SELECT x%10 AS k FROM stats_a) p JOIN stats_b b USING(k)");
	JoinOrderSourceStats computed_snapshot(*connection.context, *computed);
	REQUIRE(computed_snapshot.Resolve(*computed).empty());
	connection.Rollback();
}

TEST_CASE("Join source snapshots precede child optimization and reuse provider statistics",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto scan = CreateCardinalityProvider(100, 1000);
	auto &data = scan->bind_data->Cast<CardinalityProviderData>();
	auto calls = data.calls;
	auto column_calls = data.column_calls;
	scan->function.statistics = [](ClientContext &, auto bind_data, column_t) -> unique_ptr<BaseStatistics> {
		auto &data = bind_data->template Cast<CardinalityProviderData>();
		(*data.column_calls)++;
		auto result = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
		result.SetDistinctCount(10);
		return result.ToUnique();
	};
	scan->SetEstimatedCardinality(7);
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))));
	auto projection = make_uniq<LogicalProjection>(TableIndex(20), std::move(expressions));
	projection->children.push_back(std::move(scan));
	JoinOrderOptimizer optimizer(*connection.context);
	auto plan = optimizer.Optimize(std::move(projection));
	auto sources = optimizer.GetSourceStats()->Resolve(*plan);
	REQUIRE(sources.size() == 1);
	REQUIRE(sources.begin()->second.equivalents.empty());
	auto &source = sources.begin()->second.direct;
	REQUIRE(source.source_cardinality == 100);
	REQUIRE(source.domain.distinct_count == 10);
	REQUIRE(*column_calls == 1);
	REQUIRE(*calls == 1);
	plan->SetEstimatedCardinality(1);
	REQUIRE(optimizer.GetSourceStats()->Resolve(*plan).begin()->second.direct.source_cardinality == 100);
}

TEST_CASE("Join source collection visits both subtrees before either is optimized",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto left = CreateCardinalityProvider(100, 100);
	auto right = CreateCardinalityProvider(200, 200);
	right->table_index = TableIndex(11);
	auto &left_data = left->bind_data.write().Cast<CardinalityProviderData>();
	auto &right_data = right->bind_data.write().Cast<CardinalityProviderData>();
	left_data.observed_scans = {*left, *right};
	right_data.observed_scans = {*left, *right};
	auto left_captured = left_data.captured_before_mutation;
	auto right_captured = right_data.captured_before_mutation;
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	join->conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))),
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(11), ProjectionIndex(0))),
	    ExpressionType::COMPARE_EQUAL);
	join->children.push_back(std::move(left));
	join->children.push_back(std::move(right));
	JoinOrderOptimizer optimizer(*connection.context);
	auto plan = optimizer.Optimize(std::move(join));
	REQUIRE(*left_captured);
	REQUIRE(*right_captured);
	REQUIRE(optimizer.GetSourceStats()->Resolve(*plan).size() == 2);
}

TEST_CASE("Join source provenance respects secure views and scan samples", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (bool propagate : {false, true}) {
		auto input = LogicalProjection::CreateIdentity(TableIndex(20), CreateCardinalityProvider(100, 100));
		auto view = make_uniq<LogicalSecureView>("source_view", std::move(input));
		view->propagate_statistics = propagate;
		auto plan = LogicalProjection::CreateIdentity(TableIndex(30), std::move(view));
		JoinOrderSourceStats snapshot(*connection.context, *plan);
		REQUIRE(snapshot.Resolve(*plan).size() == (propagate ? 1 : 0));
		REQUIRE(snapshot.Resolve(*plan->children[0]).size() == (propagate ? 1 : 0));
		REQUIRE(snapshot.Resolve(*plan->children[0]->children[0]).size() == 1);
	}
	auto scan = CreateCardinalityProvider(100, 100);
	scan->extra_info.sample_options = make_uniq<SampleOptions>();
	scan->extra_info.sample_options->sample_size = Value::BIGINT(10);
	scan->extra_info.sample_options->is_percentage = false;
	JoinOrderSourceStats snapshot(*connection.context, *scan);
	REQUIRE(snapshot.FindScanStats(*scan));
	REQUIRE(snapshot.Resolve(*scan).empty());
	auto projected = LogicalProjection::CreateIdentity(TableIndex(20), std::move(scan));
	snapshot.AddPlan(*connection.context, *projected);
	REQUIRE(snapshot.Resolve(*projected).empty());
}

class SourceCountingProjection : public LogicalProjection {
public:
	SourceCountingProjection(TableIndex index, vector<unique_ptr<Expression>> expressions)
	    : LogicalProjection(index, std::move(expressions)) {
	}

	idx_t binding_calls = 0;

public:
	vector<ColumnBinding> GetColumnBindings() override {
		binding_calls++;
		return LogicalProjection::GetColumnBindings();
	}
};

TEST_CASE("Join source collection resolves each nested projection once", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (bool computed : {false, true}) {
		auto scan = CreateCardinalityProvider(100, 100);
		auto calls = scan->bind_data->Cast<CardinalityProviderData>().calls;
		unique_ptr<LogicalOperator> plan = std::move(scan);
		vector<reference<SourceCountingProjection>> projections;
		for (idx_t i = 0; i < 8; i++) {
			vector<unique_ptr<Expression>> expressions;
			if (computed && i == 0) {
				expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
			} else {
				expressions.push_back(
				    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, plan->GetColumnBindings()[0]));
			}
			auto projection = make_uniq<SourceCountingProjection>(TableIndex(20 + i), std::move(expressions));
			projections.push_back(*projection);
			projection->children.push_back(std::move(plan));
			plan = std::move(projection);
		}
		for (auto &projection : projections) {
			projection.get().binding_calls = 0;
		}
		JoinOrderSourceStats snapshot(*connection.context, *plan);
		for (auto &projection : projections) {
			auto sources = snapshot.Resolve(projection.get());
			REQUIRE(sources.size() == (computed ? 0 : 1));
			sources.clear();
			REQUIRE(snapshot.Resolve(projection.get()).size() == (computed ? 0 : 1));
			REQUIRE(projection.get().binding_calls == 1);
		}
		snapshot.AddPlan(*connection.context, *plan);
		REQUIRE(*calls == 1);
		for (auto &projection : projections) {
			REQUIRE(projection.get().binding_calls == 1);
		}
	}
}

TEST_CASE("Join source summaries support new projections and appended roots without bypassing barriers",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto first = LogicalProjection::CreateIdentity(TableIndex(20), CreateCardinalityProvider(100, 100));
	auto &captured = *first;
	auto calls = first->children[0]->Cast<LogicalGet>().bind_data->Cast<CardinalityProviderData>().calls;
	JoinOrderSourceStats snapshot(*connection.context, *first);
	auto projected = LogicalProjection::CreateIdentity(TableIndex(30), std::move(first));
	REQUIRE(snapshot.Resolve(*projected).begin()->second.direct.source_cardinality == 100);
	auto limit = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(10), BoundLimitNode());
	limit->children.push_back(std::move(projected));
	REQUIRE(snapshot.Resolve(*limit).empty());
	auto outer = LogicalProjection::CreateIdentity(TableIndex(40), std::move(limit));
	REQUIRE(snapshot.Resolve(*outer).empty());
	snapshot.AddPlan(*connection.context, *outer);
	REQUIRE(snapshot.Resolve(*outer).empty());
	REQUIRE(snapshot.Resolve(captured).begin()->second.direct.source_cardinality == 100);
	REQUIRE(*calls == 1);

	auto scan = CreateCardinalityProvider(200, 200);
	scan->table_index = TableIndex(50);
	auto appended_calls = scan->bind_data->Cast<CardinalityProviderData>().calls;
	auto appended = LogicalProjection::CreateIdentity(TableIndex(60), std::move(scan));
	snapshot.AddPlan(*connection.context, *appended);
	REQUIRE(snapshot.Resolve(*appended).begin()->second.direct.source_cardinality == 200);
	REQUIRE(snapshot.Resolve(captured).begin()->second.direct.source_cardinality == 100);
	REQUIRE(*appended_calls == 1);
	REQUIRE(*calls == 1);
}

TEST_CASE("Nested read-only join regions share source provider calls", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto plan = unique_ptr<LogicalOperator>(CreateCardinalityProvider(100, 100));
	vector<shared_ptr<idx_t>> calls, column_calls;
	for (idx_t i = 0; i < 8; i++) {
		auto scan = CreateCardinalityProvider(100, 100);
		scan->table_index = TableIndex(20 + i);
		auto &data = scan->bind_data->Cast<CardinalityProviderData>();
		calls.push_back(data.calls);
		column_calls.push_back(data.column_calls);
		scan->function.statistics = [](ClientContext &, auto bind_data, column_t) -> unique_ptr<BaseStatistics> {
			auto &data = bind_data->template Cast<CardinalityProviderData>();
			(*data.column_calls)++;
			auto result = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
			result.SetDistinctCount(10);
			return result.ToUnique();
		};
		auto binding = plan->GetColumnBindings()[0];
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		join->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding),
		                              make_uniq<BoundColumnRefExpression>(
		                                  LogicalType::INTEGER, ColumnBinding(scan->table_index, ProjectionIndex(0))),
		                              ExpressionType::COMPARE_EQUAL);
		join->children.push_back(std::move(plan));
		join->children.push_back(std::move(scan));
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding));
		auto projection = make_uniq<LogicalProjection>(TableIndex(40 + i), std::move(expressions));
		projection->children.push_back(std::move(join));
		plan = std::move(projection);
	}
	RelationStatsExtractor extractor(*connection.context);
	REQUIRE(extractor.Extract(*plan));
	for (idx_t i = 0; i < calls.size(); i++) {
		REQUIRE(*calls[i] == 1);
		REQUIRE(*column_calls[i] == 1);
	}
	REQUIRE(extractor.Extract(*plan));
	for (auto &count : column_calls) {
		REQUIRE(*count == 1);
	}
}

TEST_CASE("Join-order UNION grouping reuses the original source snapshot", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto left = CreateCardinalityProvider(100, 100);
	auto right = CreateCardinalityProvider(100, 100);
	right->table_index = TableIndex(11);
	vector<shared_ptr<idx_t>> cardinality_calls, column_calls;
	vector<reference<LogicalGet>> scans {*left, *right};
	for (auto &scan : scans) {
		auto &data = scan.get().bind_data->Cast<CardinalityProviderData>();
		cardinality_calls.push_back(data.calls);
		column_calls.push_back(data.column_calls);
		scan.get().function.statistics = [](ClientContext &, auto bind_data, column_t) -> unique_ptr<BaseStatistics> {
			auto &data = bind_data->template Cast<CardinalityProviderData>();
			(*data.column_calls)++;
			auto result = BaseStatistics::CreateUnknown(LogicalType::INTEGER);
			result.SetDistinctCount(*data.column_calls == 1 ? 10 : 1);
			return result.ToUnique();
		};
	}
	auto input = make_uniq<LogicalSetOperation>(TableIndex(30), 1, std::move(left), std::move(right),
	                                            LogicalOperatorType::LOGICAL_UNION, true);
	auto aggregate = make_uniq<LogicalAggregate>(TableIndex(40), TableIndex(50), vector<unique_ptr<Expression>> {});
	aggregate->groups.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(30), ProjectionIndex(0))));
	aggregate->grouping_sets.push_back({ProjectionIndex(0)});
	aggregate->children.push_back(std::move(input));
	JoinOrderOptimizer optimizer(*connection.context);
	RelationStats stats;
	auto plan = optimizer.Optimize(std::move(aggregate), stats);
	REQUIRE(stats.stats_initialized);
	REQUIRE(stats.cardinality == 20);
	for (idx_t i = 0; i < cardinality_calls.size(); i++) {
		REQUIRE(*cardinality_calls[i] == 1);
		REQUIRE(*column_calls[i] == 1);
	}
}

TEST_CASE("UNION grouping estimates ignore operator arm cardinalities", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto input = make_uniq<LogicalSetOperation>(TableIndex(30), 1, make_uniq<LogicalDummyScan>(TableIndex(10)),
	                                            make_uniq<LogicalDummyScan>(TableIndex(20)),
	                                            LogicalOperatorType::LOGICAL_UNION, true);
	LogicalAggregate aggregate(TableIndex(40), TableIndex(50), {});
	aggregate.groups.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(30), ProjectionIndex(0))));
	aggregate.grouping_sets.push_back({ProjectionIndex(0)});
	aggregate.children.push_back(std::move(input));

	auto bindings = aggregate.GetColumnBindings();
	for (auto operator_cardinality : {idx_t(0), idx_t(1000)}) {
		for (auto &arm : aggregate.children[0]->children) {
			arm->SetEstimatedCardinality(operator_cardinality);
		}
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(aggregate);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == 2);
		REQUIRE(stats->MatchesBindings(bindings));
		REQUIRE(extractor.ExtractedOperatorCount() == 4);
		for (auto &arm : aggregate.children[0]->children) {
			REQUIRE(arm->has_estimated_cardinality);
			REQUIRE(arm->estimated_cardinality == operator_cardinality);
		}
		REQUIRE_FALSE(aggregate.has_estimated_cardinality);
		REQUIRE_FALSE(aggregate.children[0]->has_estimated_cardinality);
	}
}

TEST_CASE("UNION grouping refinement shares the CTE extraction snapshot", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	vector<vector<unique_ptr<Expression>>> rows;
	for (idx_t row = 0; row < 3; row++) {
		vector<unique_ptr<Expression>> values;
		values.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
		rows.push_back(std::move(values));
	}
	auto input =
	    make_uniq<LogicalExpressionGet>(TableIndex(10), vector<LogicalType> {LogicalType::INTEGER}, std::move(rows));
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(10)));
	expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(20)));
	auto definition = make_uniq<LogicalProjection>(TableIndex(20), std::move(expressions));
	definition->children.push_back(std::move(input));

	auto cte_index = TableIndex(30);
	auto first = make_uniq<LogicalCTERef>(TableIndex(40), cte_index,
	                                      vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                                      vector<Identifier> {"a", "b"});
	auto second = make_uniq<LogicalCTERef>(TableIndex(50), cte_index,
	                                       vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                                       vector<Identifier> {"c", "d"});
	auto union_op = make_uniq<LogicalSetOperation>(TableIndex(60), 2, std::move(first), std::move(second),
	                                               LogicalOperatorType::LOGICAL_UNION, true);
	LogicalAggregate aggregate(TableIndex(70), TableIndex(80), {});
	for (idx_t column = 0; column < 2; column++) {
		aggregate.groups.push_back(make_uniq<BoundColumnRefExpression>(
		    LogicalType::INTEGER, ColumnBinding(TableIndex(60), ProjectionIndex(column))));
	}
	aggregate.grouping_sets.push_back({ProjectionIndex(0), ProjectionIndex(1)});
	aggregate.children.push_back(std::move(union_op));

	idx_t cte_lookups = 0;
	RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
		REQUIRE(index == cte_index);
		cte_lookups++;
		return *definition;
	});
	auto stats = extractor.Extract(aggregate);
	REQUIRE(stats);
	// Each arm has three rows but only one pair of keys, rather than the UNION's four domain combinations.
	REQUIRE(stats->cardinality == 2);
	REQUIRE(stats->MatchesBindings(aggregate.GetColumnBindings()));
	// The alias lookup stops after the first constant arm. The cached extraction performs no further lookups.
	REQUIRE(cte_lookups == 5);
	REQUIRE(extractor.ExtractedOperatorCount() == 6);
	REQUIRE(extractor.Extract(aggregate) == stats);
	REQUIRE(cte_lookups == 5);
	REQUIRE(extractor.ExtractedOperatorCount() == 6);
}

TEST_CASE("Grouping cardinality callers share join input bounds", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	auto input = PlanStatisticsQuery(connection, "SELECT d.k,d.j FROM (VALUES (1,11),(2,12),(3,13),(4,14)) d(k,j) "
	                                             "CROSS JOIN range(100) f(i)");
	RelationStatsExtractor extractor(*connection.context);
	auto stats = extractor.Extract(*input);
	REQUIRE(stats);
	REQUIRE(stats->cardinality == 400);
	// Costing callers have no aggregate operator to apply additional grouping refinements.
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*input, *stats, {0, 1}, extractor) == 4);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*input, *stats, {1, 0}, extractor) == 4);
	connection.Rollback();
}

TEST_CASE("UNION group refinement memoizes shared CTE expansion", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	idx_t table_index = 100;
	auto constant_arm = [&]() {
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(10)));
		expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(20)));
		auto result = make_uniq<LogicalProjection>(TableIndex(table_index++), std::move(expressions));
		result->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(table_index++)));
		return result;
	};
	auto cte_ref = [&](idx_t definition_index) {
		return make_uniq<LogicalCTERef>(TableIndex(table_index++), TableIndex(definition_index),
		                                vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
		                                vector<Identifier> {"a", "b"});
	};
	vector<unique_ptr<LogicalOperator>> definitions;
	auto first = constant_arm();
	auto second = constant_arm();
	definitions.push_back(make_uniq<LogicalSetOperation>(TableIndex(table_index++), 2, std::move(first),
	                                                     std::move(second), LogicalOperatorType::LOGICAL_UNION, true));
	for (idx_t depth = 1; depth <= 12; depth++) {
		auto left = cte_ref(depth - 1);
		auto right = cte_ref(depth - 1);
		definitions.push_back(make_uniq<LogicalSetOperation>(
		    TableIndex(table_index++), 2, std::move(left), std::move(right), LogicalOperatorType::LOGICAL_UNION, true));
	}
	for (auto depth : {idx_t(4), idx_t(12)}) {
		CAPTURE(depth);
		auto input = cte_ref(depth);
		const auto expected = idx_t(1) << (depth + 1);
		auto stats = CreateStats(input->GetColumnBindings(), {3 * expected, 3 * expected}, 3 * expected);
		idx_t lookups = 0;
		RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
			lookups++;
			REQUIRE(index.index < definitions.size());
			return *definitions[index.index];
		});
		auto estimate = RelationStatisticsHelper::EstimateGroupCardinality(*input, stats, {0, 1}, extractor);
		REQUIRE(estimate == expected);
		// Alias resolution visits the first arm at each level and stops when the leaf proves no aliases.
		const auto alias_lookups = depth + 1;
		REQUIRE(lookups <= 2 * (depth + 1) + alias_lookups);
		// Source extraction stays in the four shared leaf operators.
		REQUIRE(extractor.ExtractedOperatorCount() == 4);
		auto first_lookups = lookups;
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*input, stats, {1, 0}, extractor) == expected);
		REQUIRE(lookups == first_lookups + alias_lookups);
		REQUIRE(extractor.ExtractedOperatorCount() == 4);
		extractor.Invalidate(*input);
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*input, stats, {0, 1}, extractor) == expected);
		REQUIRE(lookups <= first_lookups + 2 * alias_lookups + 2);
		REQUIRE(extractor.ExtractedOperatorCount() == 4);
	}
}

TEST_CASE("UNION group refinement bounds distinct key sets through shared CTEs", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	const idx_t depth = 16;
	const idx_t width = 2 * depth;
	idx_t table_index = 100;
	vector<LogicalType> types(width, LogicalType::INTEGER);
	vector<Identifier> names(width, "k");
	vector<unique_ptr<LogicalOperator>> definitions;
	definitions.push_back(
	    make_uniq<LogicalExpressionGet>(TableIndex(table_index++), types, vector<vector<unique_ptr<Expression>>> {}));
	auto leaf_stats = CreateStats(definitions[0]->GetColumnBindings(), vector<idx_t>(width, 1), 1);
	for (idx_t level = 0; level < depth; level++) {
		auto arm = [&](bool swap) {
			auto ref_index = TableIndex(table_index++);
			auto ref = make_uniq<LogicalCTERef>(ref_index, TableIndex(level), types, names);
			vector<unique_ptr<Expression>> expressions;
			for (idx_t column = 0; column < width; column++) {
				auto source = swap && column / 2 == level ? column ^ 1 : column;
				expressions.push_back(make_uniq<BoundColumnRefExpression>(
				    LogicalType::INTEGER, ColumnBinding(ref_index, ProjectionIndex(source))));
			}
			auto projection = make_uniq<LogicalProjection>(TableIndex(table_index++), std::move(expressions));
			projection->children.push_back(std::move(ref));
			return projection;
		};
		auto left = arm(false);
		auto right = arm(true);
		definitions.push_back(make_uniq<LogicalSetOperation>(TableIndex(table_index++), width, std::move(left),
		                                                     std::move(right), LogicalOperatorType::LOGICAL_UNION,
		                                                     true));
	}
	vector<idx_t> groups;
	for (idx_t column = 0; column < width; column += 2) {
		groups.push_back(column);
	}
	for (auto level : {idx_t(3), depth}) {
		CAPTURE(level);
		idx_t lookups = 0;
		RelationStatsExtractor extractor(
		    *connection.context,
		    [&](LogicalOperator &op) -> optional_ptr<const RelationStats> {
			    REQUIRE(&op == definitions[0].get());
			    return leaf_stats;
		    },
		    [&](TableIndex index) -> optional_ptr<LogicalOperator> {
			    lookups++;
			    return *definitions[index.index];
		    });
		auto estimate = extractor.EstimateUnionGroups(*definitions[level], groups);
		if (level == 3) {
			REQUIRE(estimate);
			REQUIRE(*estimate == 8);
		} else {
			REQUIRE_FALSE(estimate);
			auto first_lookups = lookups;
			REQUIRE_FALSE(extractor.EstimateUnionGroups(*definitions[level], groups));
			REQUIRE(lookups == first_lookups);
		}
	}
}

TEST_CASE("UNION group refinement memoizes projection and CTE reference chains", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	vector<unique_ptr<LogicalOperator>> definitions;
	definitions.push_back(make_uniq<LogicalSetOperation>(TableIndex(10), 1, make_uniq<LogicalDummyScan>(TableIndex(11)),
	                                                     make_uniq<LogicalDummyScan>(TableIndex(12)),
	                                                     LogicalOperatorType::LOGICAL_UNION, true));
	for (idx_t i = 1; i <= 600; i++) {
		auto ref_index = TableIndex(100 + 2 * i);
		auto ref = make_uniq<LogicalCTERef>(ref_index, TableIndex(i - 1), vector<LogicalType> {LogicalType::INTEGER},
		                                    vector<Identifier> {"k"});
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(ref_index, ProjectionIndex(0))));
		auto projection = make_uniq<LogicalProjection>(TableIndex(101 + 2 * i), std::move(expressions));
		projection->children.push_back(std::move(ref));
		definitions.push_back(std::move(projection));
	}
	for (auto depth : {idx_t(4), idx_t(600)}) {
		CAPTURE(depth);
		auto &input = *definitions[depth];
		auto stats = CreateStats(input.GetColumnBindings(), {100}, 100);
		idx_t lookups = 0;
		RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
			lookups++;
			return *definitions[index.index];
		});
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(input, stats, {0}, extractor) == 2);
		REQUIRE(lookups <= 2 * depth);
		REQUIRE(extractor.ExtractedOperatorCount() == 2);
		auto first_lookups = lookups;
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(input, stats, {0}, extractor) == 2);
		REQUIRE(lookups == first_lookups);
		REQUIRE(extractor.ExtractedOperatorCount() == 2);
	}
}

TEST_CASE("UNION group refinement shares layouts across materialized output chains",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto left = make_uniq<LogicalDummyScan>(TableIndex(10));
	auto right = make_uniq<LogicalDummyScan>(TableIndex(11));
	reference_map_t<LogicalOperator, RelationStats> leaf_stats;
	leaf_stats.emplace(*left, CreateStats(left->GetColumnBindings(), {1}, 1));
	leaf_stats.emplace(*right, CreateStats(right->GetColumnBindings(), {1}, 1));
	auto input = make_uniq<LogicalSetOperation>(TableIndex(20), 1, std::move(left), std::move(right),
	                                            LogicalOperatorType::LOGICAL_UNION, true);
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(20), ProjectionIndex(0))));
	auto projection = make_uniq<SourceCountingProjection>(TableIndex(30), std::move(expressions));
	auto &counted_projection = *projection;
	projection->children.push_back(std::move(input));
	unique_ptr<LogicalOperator> plan = std::move(projection);
	vector<reference<LogicalOperator>> definitions;
	vector<unique_ptr<LogicalCTERef>> readers;
	for (idx_t depth = 0; depth < 64; depth++) {
		plan = make_uniq<LogicalMaterializedCTE>(Identifier("unused"), TableIndex(100 + depth), 1,
		                                         make_uniq<LogicalDummyScan>(TableIndex(200 + depth)), std::move(plan),
		                                         CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
		definitions.push_back(*plan);
		readers.push_back(make_uniq<LogicalCTERef>(TableIndex(300 + depth), TableIndex(depth),
		                                           vector<LogicalType> {LogicalType::INTEGER},
		                                           vector<Identifier> {"k"}));
	}
	idx_t leaf_lookups = 0;
	idx_t cte_lookups = 0;
	RelationStatsExtractor extractor(
	    *connection.context,
	    [&](LogicalOperator &op) -> optional_ptr<const RelationStats> {
		    auto entry = leaf_stats.find(op);
		    REQUIRE(entry != leaf_stats.end());
		    leaf_lookups++;
		    return entry->second;
	    },
	    [&](TableIndex index) -> optional_ptr<LogicalOperator> {
		    cte_lookups++;
		    return definitions[index.index].get();
	    });
	for (idx_t depth = readers.size(); depth-- > 0;) {
		auto &reader = *readers[depth];
		auto stats = CreateStats(reader.GetColumnBindings(), {100}, 100);
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(reader, stats, {0}, extractor) == 2);
	}
	REQUIRE(leaf_lookups == 2);
	REQUIRE(cte_lookups <= 2 * readers.size());
	REQUIRE(counted_projection.binding_calls == 1);
	auto first_lookups = cte_lookups;
	for (auto &reader : readers) {
		auto stats = CreateStats(reader->GetColumnBindings(), {100}, 100);
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*reader, stats, {0}, extractor) == 2);
	}
	REQUIRE(leaf_lookups == 2);
	REQUIRE(cte_lookups == first_lookups);
	REQUIRE(counted_projection.binding_calls == 1);
}

TEST_CASE("UNION grouping keeps local CTE definitions scoped to their consumers", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	idx_t next_index = 10;
	auto arm = [&]() {
		return make_uniq<LogicalDummyScan>(TableIndex(next_index++));
	};
	auto left = arm();
	auto right = arm();
	auto definition = make_uniq<LogicalSetOperation>(TableIndex(next_index++), 1, std::move(left), std::move(right),
	                                                 LogicalOperatorType::LOGICAL_UNION, true);
	auto cte_index = TableIndex(next_index++);
	auto reader = [&]() {
		return make_uniq<LogicalCTERef>(TableIndex(next_index++), cte_index, vector<LogicalType> {LogicalType::INTEGER},
		                                vector<Identifier> {"k"});
	};
	auto local = make_uniq<LogicalMaterializedCTE>(Identifier("local"), cte_index, 1, std::move(definition), reader(),
	                                               CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	auto outside = reader();
	LogicalDummyScan outer(TableIndex(next_index++));
	optional_ptr<LogicalOperator> outer_definition;
	bool sibling = false;
	SECTION("Local definitions do not escape into subsequent lookups") {
	}
	SECTION("Local definitions shadow the enclosing lookup") {
		outer_definition = outer;
	}
	SECTION("Leaving a local definition restores the enclosing lookup for a sibling") {
		outer_definition = outer;
		sibling = true;
	}
	RelationStatsExtractor extractor(*connection.context,
	                                 [&](TableIndex) -> optional_ptr<LogicalOperator> { return outer_definition; });
	unique_ptr<LogicalOperator> input = std::move(local);
	if (sibling) {
		auto sibling_reader = reader();
		input = make_uniq<LogicalSetOperation>(TableIndex(next_index++), 1, std::move(input), std::move(sibling_reader),
		                                       LogicalOperatorType::LOGICAL_UNION, true);
	}
	auto estimate = extractor.EstimateUnionGroups(*input, {0});
	REQUIRE(estimate);
	REQUIRE(*estimate == CardinalityValue(sibling ? 3 : 2));
	REQUIRE(extractor.GetCTEDefinition(*outside).get() == outer_definition.get());
	REQUIRE(extractor.GetCTEScope().Find(cte_index).get() == outer_definition.get());
}

TEST_CASE("UNION group refinement rejects unresolved and cyclic CTE layouts", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	LogicalCTERef input(TableIndex(10), TableIndex(20), {LogicalType::INTEGER, LogicalType::INTEGER}, {"a", "b"});
	LogicalDummyScan wrong_width(TableIndex(30));
	auto stats = CreateStats(input.GetColumnBindings(), {100, 100}, 1000);
	auto fallback = RelationStatisticsHelper::EstimateDistinctCardinality(
	    {DistinctCount(100, DistinctCountSource::EXACT), DistinctCount(100, DistinctCountSource::EXACT)}, 1000);
	RelationStatsExtractor no_callback(*connection.context);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(input, stats, {0, 1}, no_callback) == fallback);
	for (idx_t mode = 0; mode < 3; mode++) {
		CAPTURE(mode);
		RelationStatsExtractor extractor(*connection.context, [&](TableIndex) -> optional_ptr<LogicalOperator> {
			if (mode == 0) {
				return nullptr;
			}
			if (mode == 1) {
				return wrong_width;
			}
			return input;
		});
		REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(input, stats, {0, 1}, extractor) == fallback);
	}
	input.is_recurring = true;
	idx_t lookups = 0;
	RelationStatsExtractor recurring(*connection.context, [&](TableIndex) -> optional_ptr<LogicalOperator> {
		lookups++;
		return wrong_width;
	});
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(input, stats, {0, 1}, recurring) == fallback);
	REQUIRE(lookups == 0);
}

TEST_CASE("Shared CTE grouping estimates distinguish requested output positions", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	vector<vector<unique_ptr<Expression>>> rows;
	for (idx_t i = 1; i <= 3; i++) {
		vector<unique_ptr<Expression>> row;
		row.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(i)));
		rows.push_back(std::move(row));
	}
	auto values =
	    make_uniq<LogicalExpressionGet>(TableIndex(10), vector<LogicalType> {LogicalType::INTEGER}, std::move(rows));
	vector<unique_ptr<Expression>> columns;
	columns.push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0))));
	columns.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
	auto definition = make_uniq<LogicalProjection>(TableIndex(20), std::move(columns));
	definition->children.push_back(std::move(values));
	auto arm = [&](idx_t column) {
		auto ref_index = TableIndex(40 + column);
		auto ref = make_uniq<LogicalCTERef>(ref_index, TableIndex(30),
		                                    vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
		                                    vector<Identifier> {"varying", "constant"});
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
		                                                          ColumnBinding(ref_index, ProjectionIndex(column))));
		auto projection = make_uniq<LogicalProjection>(TableIndex(50 + column), std::move(expressions));
		projection->children.push_back(std::move(ref));
		return projection;
	};
	LogicalSetOperation input(TableIndex(60), 1, arm(0), arm(1), LogicalOperatorType::LOGICAL_UNION, true);
	auto stats = CreateStats(input.GetColumnBindings(), {6}, 6);
	RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
		REQUIRE(index == TableIndex(30));
		return *definition;
	});
	// The first arm contributes three keys, the second contributes one.
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(input, stats, {0}, extractor) == 4);
}

TEST_CASE("UNION grouping cache refreshes changed projection layouts and duplicate keys",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	reference_map_t<LogicalOperator, RelationStats> leaf_stats;
	auto arm = [&](idx_t index) {
		auto result = make_uniq<LogicalExpressionGet>(TableIndex(index),
		                                              vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
		                                              vector<vector<unique_ptr<Expression>>> {});
		leaf_stats.emplace(*result, CreateStats(result->GetColumnBindings(), {2, 5}, 100));
		return result;
	};
	auto input =
	    make_uniq<LogicalSetOperation>(TableIndex(20), 2, arm(10), arm(11), LogicalOperatorType::LOGICAL_UNION, true);
	auto columns = [](idx_t table, const vector<idx_t> &indices) {
		vector<unique_ptr<Expression>> result;
		for (auto index : indices) {
			result.push_back(make_uniq<BoundColumnRefExpression>(
			    LogicalType::INTEGER, ColumnBinding(TableIndex(table), ProjectionIndex(index))));
		}
		return result;
	};
	auto projection = make_uniq<LogicalProjection>(TableIndex(30), columns(20, {0, 1, 0}));
	auto &changed = *projection;
	projection->children.push_back(std::move(input));
	LogicalProjection outer(TableIndex(40), columns(30, {0, 1, 2}));
	outer.children.push_back(std::move(projection));
	auto stats = CreateStats(outer.GetColumnBindings(), {100, 100, 100}, 200);
	idx_t lookups = 0;
	RelationStatsExtractor extractor(*connection.context,
	                                 [&](LogicalOperator &op) -> optional_ptr<const RelationStats> {
		                                 auto entry = leaf_stats.find(op);
		                                 REQUIRE(entry != leaf_stats.end());
		                                 lookups++;
		                                 return entry->second;
	                                 },
	                                 {});
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(outer, stats, {0, 1, 2, 0}, extractor) == 20);
	REQUIRE(lookups == 2);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(outer, stats, {2, 1, 0}, extractor) == 20);
	REQUIRE(lookups == 2);

	changed.table_index = TableIndex(31);
	changed.expressions = columns(20, {1, 1});
	outer.expressions = columns(31, {0, 1, 0});
	extractor.Invalidate(changed);
	extractor.Invalidate(outer);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(outer, stats, {0, 1, 2}, extractor) == 10);
	REQUIRE(lookups == 4);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(outer, stats, {2, 0, 1, 1}, extractor) == 10);
	REQUIRE(lookups == 4);
}

TEST_CASE("Group estimates without a UNION do not extract their input again", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto input = CreateProjectedDummy(TableIndex(10), TableIndex(20));
	auto stats = CreateStats(input->GetColumnBindings(), {10}, 100);
	RelationStatsExtractor extractor(*connection.context);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*input, stats, {0}, extractor) == 10);
	REQUIRE(extractor.ExtractedOperatorCount() == 0);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*input, stats, {0}, extractor) == 10);
	REQUIRE(extractor.ExtractedOperatorCount() == 0);
}

TEST_CASE("Standalone join statistics share estimation without mutating the plan", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	connection.BeginTransaction();
	for (auto query : {"SELECT a.x,b.y FROM stats_a a JOIN stats_b b USING(k)",
	                   "SELECT a.x,b.y FROM stats_a a JOIN stats_b b ON a.k<b.k",
	                   "SELECT a.x,b.y FROM stats_a a JOIN stats_b b ON a.k<=b.k",
	                   "SELECT a.x,b.y FROM stats_a a,stats_b b WHERE a.k=b.k",
	                   "SELECT a.x,b.y,c.z FROM stats_a a JOIN stats_b b USING(k) JOIN stats_c c USING(k)",
	                   "SELECT a.x,b.y,c.z FROM stats_a a,stats_b b,stats_c c WHERE a.k=b.k AND b.k=c.k AND a.k=c.k",
	                   "SELECT a.x,b.y FROM (SELECT * FROM stats_a WHERE x<100) a JOIN stats_b b USING(k)",
	                   "SELECT a.x,b.y FROM stats_a a LEFT JOIN stats_b b USING(k)",
	                   "SELECT a.x,b.y FROM stats_a a LEFT JOIN stats_b b ON b.k=a.k",
	                   "SELECT a.x,b.y FROM stats_a a LEFT JOIN stats_b b ON a.k=b.k AND a.x<b.y",
	                   "SELECT a.x,b.y FROM stats_a a LEFT JOIN stats_b b USING(k) WHERE b.y IS NULL",
	                   "SELECT a.x,b.y FROM (SELECT * FROM stats_a WHERE x<100) a LEFT JOIN stats_b b USING(k)",
	                   "SELECT a.x,q.y FROM stats_a a LEFT JOIN "
	                   "(SELECT b.k,b.y FROM stats_b b JOIN stats_c c USING(k)) q USING(k)",
	                   "SELECT a.x,q.y FROM stats_a a LEFT JOIN "
	                   "(SELECT b.k,b.y FROM stats_b b LEFT JOIN stats_c c USING(k)) q USING(k)",
	                   "SELECT a.x,b.y,c.z FROM stats_a a JOIN stats_b b USING(k) LEFT JOIN stats_c c USING(k)",
	                   "SELECT x,y,count(*) FROM (SELECT a.x,b.y FROM stats_a a JOIN stats_b b USING(k) UNION ALL "
	                   "SELECT a.x,b.y FROM stats_a a JOIN stats_b b USING(k)) u GROUP BY x,y",
	                   "SELECT x,y,count(*) FROM (SELECT a.x,b.y FROM stats_a a LEFT JOIN stats_b b USING(k) UNION ALL "
	                   "SELECT a.x,b.y FROM stats_a a LEFT JOIN stats_b b USING(k)) u GROUP BY x,y"}) {
		CAPTURE(query);
		auto plan = PlanStatisticsQuery(connection, query);
		auto reference_plan = PlanStatisticsQuery(connection, query);
		RelationStats reference_stats;
		JoinOrderOptimizer reference_optimizer(*connection.context);
		reference_plan = reference_optimizer.Optimize(std::move(reference_plan), reference_stats);
		REQUIRE(reference_stats.stats_initialized);

		SetStatisticsTestCardinalities(*plan);
		auto bindings = plan->GetColumnBindings();
		MemoryStream before;
		BinarySerializer::Serialize(*plan, before);
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*plan);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == reference_stats.cardinality);
		REQUIRE(stats->max_cardinality == reference_stats.max_cardinality);
		REQUIRE(stats->row_retention == reference_stats.row_retention);
		REQUIRE(stats->cardinality > 10000);
		REQUIRE(stats->MatchesBindings(bindings));
		REQUIRE(stats->columns.size() == reference_stats.columns.size());
		for (idx_t i = 0; i < stats->columns.size(); i++) {
			REQUIRE(stats->columns[i].current_domain.distinct_count ==
			        reference_stats.columns[i].current_domain.distinct_count);
		}
		MemoryStream after;
		BinarySerializer::Serialize(*plan, after);
		REQUIRE(before.GetPosition() == after.GetPosition());
		REQUIRE(memcmp(before.GetData(), after.GetData(), before.GetPosition()) == 0);
	}
	connection.Rollback();
}

TEST_CASE("Standalone LEFT preparation retains one complete right input", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	connection.BeginTransaction();
	for (auto rhs : {
	         "stats_b b JOIN stats_c c ON b.k=c.k",
	         "stats_b b LEFT JOIN stats_c c ON b.k=c.k",
	         "(SELECT * FROM stats_b WHERE y<100) b JOIN stats_c c ON b.k=c.k",
	     }) {
		CAPTURE(rhs);
		auto plan =
		    PlanStatisticsQuery(connection, string("SELECT a.x,b.y FROM stats_a a LEFT JOIN (") + rhs + ") ON a.k=b.k");
		auto &join = plan->children[0]->Cast<LogicalComparisonJoin>();
		RelationStatsExtractor extractor(*connection.context);
		QueryGraphManager graph(*connection.context);
		REQUIRE(graph.BuildForEstimation(extractor, join));
		REQUIRE(graph.relation_manager.NumRelations() == 2);
		auto inputs = graph.relation_manager.GetRelationStats();
		auto &right = inputs[1];
		REQUIRE(right.MatchesBindings(join.children[1]->GetColumnBindings()));
		for (auto &op : graph.GetJoinOperators()) {
			if (op->type == JoinOrderOperatorType::LEFT) {
				REQUIRE(op->right_relations.get().count == 1);
				REQUIRE(op->must_apply_as_operator);
			}
		}
	}
	connection.Rollback();
}

TEST_CASE("Standalone LEFT preparation declines unsupported boundary predicates", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (idx_t mode = 0; mode < 5; mode++) {
		CAPTURE(mode);
		LogicalComparisonJoin join(JoinType::LEFT);
		join.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(10)));
		join.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(20)));
		auto left = make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
		                                                ColumnBinding(TableIndex(10), ProjectionIndex(0)));
		auto right = make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
		                                                 ColumnBinding(TableIndex(20), ProjectionIndex(0)));
		if (mode == 0) {
			join.conditions.emplace_back(left->Copy(), make_uniq<BoundConstantExpression>(Value::INTEGER(1)),
			                             ExpressionType::COMPARE_EQUAL);
			join.conditions.emplace_back(right->Copy(), make_uniq<BoundConstantExpression>(Value::INTEGER(1)),
			                             ExpressionType::COMPARE_EQUAL);
		} else if (mode == 1 || mode == 2) {
			auto comparison =
			    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(left), std::move(right));
			if (mode == 1) {
				// A mixed-input operand cannot be normalized to one semantic side.
				join.conditions.emplace_back(std::move(comparison),
				                             make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)),
				                             ExpressionType::COMPARE_EQUAL);
			} else {
				join.conditions.emplace_back(std::move(comparison));
			}
		} else {
			join.conditions.emplace_back(
			    make_uniq<BoundConstantExpression>(mode == 3 ? Value::BOOLEAN(false) : Value(LogicalType::BOOLEAN)));
		}
		RelationStatsExtractor extractor(*connection.context);
		QueryGraphManager graph(*connection.context);
		REQUIRE_FALSE(graph.BuildForEstimation(extractor, join));
		auto stats = extractor.Extract(join);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == 1);
		REQUIRE(stats->MatchesBindings(join.GetColumnBindings()));
	}
	CreateStatisticsJoinTables(connection);
	connection.BeginTransaction();
	auto plan =
	    PlanStatisticsQuery(connection, "SELECT * FROM stats_a a LEFT JOIN stats_b b ON a.k=b.k AND random()>0.1");
	RelationStatsExtractor extractor(*connection.context);
	QueryGraphManager graph(*connection.context);
	REQUIRE_FALSE(graph.BuildForEstimation(extractor, *plan->children[0]));
	REQUIRE(extractor.Extract(*plan));
	connection.Rollback();
}

TEST_CASE("Standalone and optimizing join estimates use the same source provenance",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	REQUIRE_NO_FAIL(connection.Query("ANALYZE"));
	connection.BeginTransaction();
	for (auto query : {
	         "SELECT a.x FROM stats_a a JOIN range(500) d(k) USING(k)",
	         "SELECT a.x FROM (SELECT x,k FROM stats_a) a JOIN range(500) d(k) USING(k)",
	         "SELECT a.x FROM (SELECT a.x,a.k,a.x%2 AS g FROM stats_a a JOIN stats_c c USING(k)) a "
	         "JOIN range(500) d(k) USING(k)",
	         "SELECT a.x FROM stats_a a JOIN (SELECT range AS k FROM range(500) LIMIT 10) d USING(k)",
	     }) {
		CAPTURE(query);
		auto plan = PlanStatisticsQuery(connection, query);
		auto optimized = PlanStatisticsQuery(connection, query);
		RelationStats reference;
		JoinOrderOptimizer optimizer(*connection.context);
		optimized = optimizer.Optimize(std::move(optimized), reference);
		REQUIRE(reference.stats_initialized);
		SetStatisticsTestCardinalities(*plan);
		MemoryStream before;
		BinarySerializer::Serialize(*plan, before);
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*plan);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == reference.cardinality);
		MemoryStream after;
		BinarySerializer::Serialize(*plan, after);
		REQUIRE(before.GetPosition() == after.GetPosition());
		REQUIRE(memcmp(before.GetData(), after.GetData(), before.GetPosition()) == 0);
	}
	connection.Rollback();
}

TEST_CASE("Standalone join estimates preserve positive fractional cardinalities", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	vector<pair<string, double>> queries {{"SELECT * FROM range(1) a(i) JOIN range(1) b(i) ON a.i<b.i", 0.5},
	                                      {"SELECT * FROM (SELECT * FROM range(1000) LIMIT 1) a "
	                                       "JOIN (SELECT * FROM range(1000) LIMIT 1) b USING(range)",
	                                       0.001},
	                                      {"SELECT a.i,b.i FROM "
	                                       "(SELECT a.i FROM range(1) a(i) JOIN range(1) b(i) ON a.i<b.i) a "
	                                       "LEFT JOIN (SELECT 0::BIGINT i FROM range(3)) b USING(i)",
	                                       1.5}};
	for (auto &entry : queries) {
		auto &query = entry.first;
		CAPTURE(query);
		auto plan = PlanStatisticsQuery(connection, query);
		auto reference_plan = PlanStatisticsQuery(connection, query);
		RelationStats reference_stats;
		JoinOrderOptimizer optimizer(*connection.context);
		reference_plan = optimizer.Optimize(std::move(reference_plan), reference_stats);
		REQUIRE(reference_stats.stats_initialized);
		REQUIRE(reference_stats.cardinality.GetDouble() == Approx(entry.second));
		REQUIRE(reference_stats.GetCardinalityForPlan() == 1);
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*plan);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == reference_stats.cardinality);
	}
	connection.Rollback();
}

TEST_CASE("Standalone join estimates preserve empty inputs", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	connection.BeginTransaction();
	vector<pair<string, idx_t>> queries {
	    {"SELECT a.x,b.y FROM (SELECT * FROM stats_a LIMIT 0) a CROSS JOIN stats_b b", 0},
	    {"SELECT a.x,b.y FROM stats_a a CROSS JOIN (SELECT * FROM stats_b LIMIT 0) b", 0},
	    {"SELECT a.x,b.y FROM (SELECT * FROM stats_a LIMIT 0) a JOIN stats_b b USING(k)", 0},
	    {"SELECT a.x,b.y FROM (SELECT * FROM stats_a LIMIT 0) a LEFT JOIN stats_b b USING(k)", 0},
	    {"SELECT a.x,b.y FROM stats_a a LEFT JOIN (SELECT * FROM stats_b LIMIT 0) b USING(k)", 1000},
	    {"SELECT b.y FROM (SELECT * FROM stats_a LIMIT 0) a CROSS JOIN stats_b b GROUP BY b.y", 0},
	    {"SELECT a.x FROM stats_a a SEMI JOIN "
	     "(SELECT b.k FROM (SELECT * FROM stats_c LIMIT 0) c CROSS JOIN stats_b b GROUP BY b.k) q USING(k)",
	     0},
	    {"SELECT a.x FROM stats_a a ANTI JOIN "
	     "(SELECT b.k FROM (SELECT * FROM stats_c LIMIT 0) c CROSS JOIN stats_b b GROUP BY b.k) q USING(k)",
	     1000}};
	for (bool empty_first : {false, true}) {
		string query = "SELECT 1 FROM ";
		const string empty = "(SELECT * FROM range(1) LIMIT 0) e";
		if (empty_first) {
			query += empty + " CROSS JOIN ";
		}
		for (idx_t i = 0; i < 18; i++) {
			if (i > 0) {
				query += " CROSS JOIN ";
			}
			query += "range(1000000000000000000) r" + to_string(i);
		}
		if (!empty_first) {
			query += " CROSS JOIN " + empty;
		}
		queries.emplace_back(std::move(query), 0);
	}
	for (auto &query : queries) {
		CAPTURE(query.first);
		auto plan = PlanStatisticsQuery(connection, query.first);
		SetStatisticsTestCardinalities(*plan);
		MemoryStream before;
		BinarySerializer::Serialize(*plan, before);
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*plan);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == query.second);
		MemoryStream after;
		BinarySerializer::Serialize(*plan, after);
		REQUIRE(before.GetPosition() == after.GetPosition());
		REQUIRE(memcmp(before.GetData(), after.GetData(), before.GetPosition()) == 0);
	}
	connection.Rollback();
}

TEST_CASE("Standalone join preparation declines unavailable predicate bindings", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (auto depth : {idx_t(0), idx_t(1)}) {
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		join->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(10)));
		join->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(20)));
		auto left_binding = ColumnBinding(TableIndex(depth == 0 ? 30 : 10), ProjectionIndex(0));
		join->conditions.emplace_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left_binding, depth),
		                              make_uniq<BoundColumnRefExpression>(
		                                  LogicalType::INTEGER, ColumnBinding(TableIndex(20), ProjectionIndex(0))),
		                              ExpressionType::COMPARE_EQUAL);
		RelationStatsExtractor extractor(*connection.context);
		auto stats = extractor.Extract(*join);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == 1);
		REQUIRE(stats->MatchesBindings(join->GetColumnBindings()));
		auto projection = LogicalProjection::CreateIdentity(TableIndex(40), std::move(join));
		RelationStatsExtractor projected_extractor(*connection.context);
		auto projected_stats = projected_extractor.Extract(*projection);
		REQUIRE(projected_stats);
		REQUIRE(projected_stats->cardinality == 1);
		REQUIRE(projected_stats->MatchesBindings(projection->GetColumnBindings()));
	}
}

TEST_CASE("Projected join columns use the first child that holds their binding", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto list_type = LogicalType::LIST(LogicalType::INTEGER);
	auto list_stats = make_shared_ptr<BaseStatistics>(ListStats::CreateEmpty(list_type));
	// Two right-hand rows each contain a list of length two.
	ListStats::MergeInLengths(*list_stats, 2, 2, 4);

	for (auto join_type : {JoinType::INNER, JoinType::LEFT}) {
		LogicalComparisonJoin join(join_type);
		// Both children expose binding (10, 0). Only the right child exposes the list at (10, 1).
		join.children.push_back(make_uniq<LogicalDummyScan>(TableIndex(10)));
		join.children.push_back(make_uniq<LogicalExpressionGet>(TableIndex(10),
		                                                        vector<LogicalType> {LogicalType::INTEGER, list_type},
		                                                        vector<vector<unique_ptr<Expression>>> {}));
		auto left = CreateStats(join.children[0]->GetColumnBindings(), {7}, 10);
		auto right = CreateStats(join.children[1]->GetColumnBindings(), {1, 2}, 2);
		right.columns[1].base_stats = list_stats;
		right.columns[1].list_stats = list_stats;
		auto result = RelationStatisticsHelper::ExtractOperatorStats(join, *connection.context, {left, right});
		REQUIRE(result);
		REQUIRE(result->cardinality == 10);
		REQUIRE(result->columns.size() == 3);
		REQUIRE(result->columns[1].total_domain.distinct_count == 7);
		auto &lists = result->columns[2];
		REQUIRE(lists.list_stats);
		auto total_length = ListStats::TotalListLength(*lists.list_stats);
		REQUIRE(total_length.IsValid());
		if (join_type == JoinType::INNER) {
			REQUIRE(total_length.GetIndex() == 20);
			REQUIRE(lists.base_stats == list_stats);
		} else {
			REQUIRE(total_length.GetIndex() == 4);
			REQUIRE_FALSE(lists.base_stats);
		}
	}
}

TEST_CASE("Repeated relation outputs share a normalized binding", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::SINGLE);
	join->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(10)));
	join->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(20)));
	join->left_projection_map = {ProjectionIndex(0), ProjectionIndex(0)};
	join->ResolveOperatorTypes();
	auto bindings = join->GetColumnBindings();
	REQUIRE(bindings.size() == 3);
	REQUIRE(bindings[0] == bindings[1]);

	RelationStatsExtractor extractor(*connection.context);
	auto stats = extractor.Extract(*join);
	REQUIRE(stats);
	REQUIRE(stats->MatchesBindings(bindings));
	auto product = make_uniq<LogicalCrossProduct>(std::move(join), make_uniq<LogicalDummyScan>(TableIndex(30)));
	QueryGraphManager graph(*connection.context);
	SECTION("Optimizing graph") {
		JoinOrderOptimizer optimizer(*connection.context);
		REQUIRE(graph.Build(optimizer, *product));
	}
	SECTION("Read-only graph") {
		REQUIRE(graph.BuildForEstimation(extractor, *product));
	}
	auto &manager = graph.relation_manager;
	ColumnBinding normalized;
	REQUIRE(manager.TryNormalizeBinding(bindings[0], normalized));
	REQUIRE(normalized == ColumnBinding(TableIndex(0), ProjectionIndex(0)));
	REQUIRE(manager.TryNormalizeBinding(bindings[2], normalized));
	REQUIRE(normalized == ColumnBinding(TableIndex(0), ProjectionIndex(2)));
	REQUIRE(manager.GetRelation(RelationIndex(0)).stats.MatchesBindings(bindings));
}

TEST_CASE("Read-only join estimation retains CTE unique keys", "[optimizer][relation_statistics][cte_unique_keys]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE stats_a AS SELECT i::INTEGER x, (i % 4)::INTEGER k FROM range(16) t(i)"));
	connection.BeginTransaction();
	auto definition = PlanStatisticsQuery(connection, "SELECT k,x FROM stats_a GROUP BY k,x");
	auto cte_index = TableIndex(10000);
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	for (idx_t i = 0; i < 2; i++) {
		join->children.push_back(make_uniq<LogicalCTERef>(
		    TableIndex(10001 + i), cte_index, vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
		    vector<Identifier> {"k", "x"}));
	}
	for (idx_t i = 0; i < 2; i++) {
		join->conditions.emplace_back(
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, join->children[0]->GetColumnBindings()[i]),
		    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, join->children[1]->GetColumnBindings()[i]),
		    ExpressionType::COMPARE_EQUAL);
	}
	join->ResolveOperatorTypes();
	RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
		return index == cte_index ? definition.get() : nullptr;
	});
	MemoryStream before;
	BinarySerializer::Serialize(*join, before);
	BinarySerializer::Serialize(*definition, before);
	RelationManager standalone(*connection.context);
	vector<reference<LogicalOperator>> standalone_filters;
	REQUIRE(standalone.ExtractJoinRelationsForEstimation(extractor, *join, standalone_filters));
	auto relations = standalone.GetRelationStats();
	REQUIRE(relations.size() == 2);
	REQUIRE(relations[0].columns[0].binding != relations[1].columns[0].binding);
	for (auto &stats : relations) {
		REQUIRE(stats.unique_keys.size() == 1);
		auto key = stats.unique_keys[0];
		std::sort(key.begin(), key.end());
		REQUIRE(key == (vector<idx_t> {0, 1}));
	}
	MemoryStream after;
	BinarySerializer::Serialize(*join, after);
	BinarySerializer::Serialize(*definition, after);
	REQUIRE(before.GetPosition() == after.GetPosition());
	REQUIRE(memcmp(before.GetData(), after.GetData(), before.GetPosition()) == 0);
	connection.Rollback();
}

TEST_CASE("Join preparation respects published distinctness policy",
          "[optimizer][relation_statistics][cte_unique_keys]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE stats_a(k INTEGER PRIMARY KEY)"));
	connection.BeginTransaction();
	auto leaf = PlanStatisticsQuery(connection, "SELECT * FROM stats_a");
	// Use a SEMI join as an opaque leaf whose keys depend on the propagation policy.
	auto join = make_uniq<LogicalComparisonJoin>(JoinType::SEMI);
	join->children.push_back(std::move(leaf));
	join->children.push_back(CreateProjectedDummy(TableIndex(10000), TableIndex(10001)));
	auto product =
	    make_uniq<LogicalCrossProduct>(std::move(join), CreateProjectedDummy(TableIndex(10002), TableIndex(10003)));
	product->ResolveOperatorTypes();
	RelationStatsExtractor walking(*connection.context);
	RelationProperties unary(DistinctnessPropagation::UNARY_OPERATORS, *connection.context);
	RelationProperties with_joins(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context);
	REQUIRE(unary.GetUniqueSets(*product->children[0]).empty());
	REQUIRE_FALSE(with_joins.GetUniqueSets(*product->children[0]).empty());
	RelationStatsExtractor published(
	    *connection.context, [&](LogicalOperator &op) { return walking.Extract(op); }, {}, unary);
	QueryGraphManager graph(*connection.context);
	REQUIRE(graph.BuildForEstimation(published, *product));
	REQUIRE(graph.relation_manager.GetRelation(RelationIndex(0)).stats.unique_keys.empty());
	connection.Rollback();
}

TEST_CASE("CTE uniqueness lookup is opt-in and scoped", "[optimizer][relation_statistics][cte_unique_keys]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE stats_a AS SELECT i::INTEGER x, (i % 4)::INTEGER k FROM range(16) t(i)"));
	connection.BeginTransaction();
	auto plan = PlanStatisticsQuery(connection, "WITH a AS MATERIALIZED (SELECT k,x FROM stats_a GROUP BY k,x),"
	                                            "b AS MATERIALIZED (SELECT x,k FROM a) SELECT * FROM b");
	RelationProperties original(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context);
	REQUIRE(original.GetUniqueSets(*plan).empty());
	CTEDefinitionScope scope;
	RelationProperties scoped(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context, scope);
	auto &keys = scoped.GetUniqueSets(*plan);
	REQUIRE(keys.size() == 1);
	REQUIRE(keys[0].size() == 2);
	auto &cte = plan->Cast<LogicalMaterializedCTE>();
	LogicalCTERef outside(TableIndex(10000), cte.table_index,
	                      vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                      vector<Identifier> {"k", "x"});
	REQUIRE(scoped.GetUniqueSets(outside).empty());
	CTEDefinitionScope cycle(scope, cte.table_index, outside);
	RelationProperties cyclic(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context, cycle);
	REQUIRE(cyclic.GetUniqueSets(outside).empty());
	LogicalCTERef recurring(TableIndex(10001), cte.table_index,
	                        vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                        vector<Identifier> {"k", "x"}, true);
	LogicalCTERef mismatched(TableIndex(10002), cte.table_index,
	                         vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER},
	                         vector<Identifier> {"k", "x", "extra"});
	CTEDefinitionScope definition(scope, cte.table_index, *plan);
	RelationProperties supplied(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context, definition);
	REQUIRE(supplied.GetUniqueSets(recurring).empty());
	REQUIRE(supplied.GetUniqueSets(mismatched).empty());
	auto requested_keys = [](LogicalCTERef &ref) {
		vector<unique_ptr<Expression>> expressions;
		auto bindings = ref.GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			expressions.push_back(make_uniq<BoundColumnRefExpression>(ref.chunk_types[i], bindings[i]));
		}
		return expressions;
	};
	REQUIRE_FALSE(cyclic.IsDistinctOn(outside, requested_keys(outside)));
	REQUIRE_FALSE(supplied.IsDistinctOn(recurring, requested_keys(recurring)));
	REQUIRE_FALSE(supplied.IsDistinctOn(mismatched, requested_keys(mismatched)));
	CTEDefinitionScope captured([&](TableIndex) -> optional_ptr<LogicalOperator> { return *plan; },
	                            [](const LogicalCTERef &) -> optional_ptr<LogicalOperator> { return nullptr; });
	REQUIRE(captured.Find(cte.table_index));
	REQUIRE_FALSE(captured.Find(outside));
	RelationProperties absent(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context, captured);
	REQUIRE(absent.GetUniqueSets(outside).empty());
	REQUIRE_FALSE(absent.IsDistinctOn(outside, requested_keys(outside)));
	CTEDefinitionScope local(captured, cte.table_index, *plan);
	REQUIRE(local.Find(outside).get() == plan.get());
	auto grouping_sets = PlanStatisticsQuery(
	    connection,
	    "WITH a AS MATERIALIZED (SELECT k,x FROM stats_a GROUP BY GROUPING SETS ((k,x),(k,x))) SELECT * FROM a");
	RelationProperties unknown(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, *connection.context, scope);
	REQUIRE(unknown.GetUniqueSets(*grouping_sets).empty());
	connection.Rollback();
}

TEST_CASE("Grouping aliases preserve ordered domain reductions", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE alias_domains(k INTEGER)"));
	connection.BeginTransaction();
	auto plan =
	    PlanStatisticsQuery(connection, "SELECT a,b,c,count(*) FROM "
	                                    "(SELECT x a,y b,y c FROM (SELECT k x,k y FROM alias_domains)) GROUP BY a,b,c");
	auto &aggregate = plan->children[0]->Cast<LogicalAggregate>();
	auto bindings = aggregate.children[0]->GetColumnBindings();
	REQUIRE(bindings.size() == 3);
	auto input = CreateStats(bindings, {10, 10, 10}, 10);
	auto p = CardinalityValue(4566650022153684.0) / CardinalityValue(4566650022153683.0);
	auto q = CardinalityValue(8935141660703064.0) / CardinalityValue(8935141660703064.0);
	input.columns[0].current_domain.distinct_count = p;
	input.columns[1].current_domain.distinct_count = q;
	input.columns[2].current_domain.distinct_count = CardinalityValue(1);
	// Rounded ties make min(P,min(Q,1)) differ from min(min(P,Q),1).
	REQUIRE_FALSE(p > q);
	REQUIRE_FALSE(q > CardinalityValue(1));
	REQUIRE(p > CardinalityValue(1));
	auto stats = RelationStatisticsHelper::ExtractAggregationStats(aggregate, input, *connection.context);
	REQUIRE(stats);
	REQUIRE(stats->cardinality > CardinalityValue(1));
	RelationStatsExtractor extractor(*connection.context);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], input, {0, 1, 2}, extractor) ==
	        stats->cardinality);
	// Both UNION arms prove b=c=d. Only the first proves a=b, so remove that merge and preserve (c,d), (b,c).
	auto partial = PlanStatisticsQuery(connection, "SELECT x a,y b,z c,z d FROM "
	                                               "(SELECT x,y,y z FROM (SELECT k x,k y FROM alias_domains)) "
	                                               "UNION ALL SELECT k+1,b,c,c FROM "
	                                               "(SELECT k,k b,k c FROM alias_domains)");
	RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS);
	auto common = properties.GetColumnAliases(*partial, {0, 1, 2, 3});
	REQUIRE(common.size() == 2);
	REQUIRE(common[0].representative == 2);
	REQUIRE(common[0].alias == 3);
	REQUIRE(common[1].representative == 1);
	REQUIRE(common[1].alias == 2);
	// A tuple comparison reduces the same shared class in requested column order: (b,c), (b,d).
	auto comparisons = ColumnAlias::CommonInColumnOrder(4, common, common);
	REQUIRE(comparisons.size() == 2);
	REQUIRE(comparisons[0].representative == 1);
	REQUIRE(comparisons[0].alias == 2);
	REQUIRE(comparisons[1].representative == 1);
	REQUIRE(comparisons[1].alias == 3);
	// A join merges the first two columns before the CTE proves that the third is also equal.
	// Its smaller domain must reach the live representative, not one already absorbed by the join.
	auto joined = PlanStatisticsQuery(connection, "WITH r AS MATERIALIZED (SELECT k x,k y FROM alias_domains) "
	                                              "SELECT a.k,r.x,r.y FROM alias_domains a JOIN r ON a.k=r.x");
	auto joined_stats = CreateStats(joined->GetColumnBindings(), {4, 4, 2}, 100);
	REQUIRE(RelationStatisticsHelper::EstimateGroupCardinality(*joined, joined_stats, {0, 1, 2}, extractor) == 2);
	connection.Rollback();
}

TEST_CASE("Grouping aliases respect local and captured CTE definitions", "[optimizer][relation_statistics]") {
	auto definition = [](TableIndex index, bool duplicate) {
		vector<unique_ptr<Expression>> expressions;
		for (idx_t i = 0; i < 2; i++) {
			expressions.push_back(make_uniq<BoundColumnRefExpression>(
			    LogicalType::INTEGER, ColumnBinding(TableIndex(duplicate ? 10 : 10 + i), ProjectionIndex(0))));
		}
		auto projection = make_uniq<LogicalProjection>(index, std::move(expressions));
		projection->children.push_back(make_uniq<LogicalCrossProduct>(make_uniq<LogicalDummyScan>(TableIndex(10)),
		                                                              make_uniq<LogicalDummyScan>(TableIndex(11))));
		return projection;
	};
	auto reader = [](TableIndex index = TableIndex(40)) {
		return make_uniq<LogicalCTERef>(index, TableIndex(50),
		                                vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
		                                vector<Identifier> {"a", "b"});
	};
	auto inner =
	    make_uniq<LogicalMaterializedCTE>(Identifier("inner"), TableIndex(50), 2, definition(TableIndex(20), true),
	                                      reader(), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	LogicalMaterializedCTE outer(Identifier("outer"), TableIndex(50), 2, definition(TableIndex(30), false),
	                             std::move(inner), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS);
	auto aliases = properties.GetColumnAliases(outer, {0, 1});
	REQUIRE(aliases.size() == 1);
	REQUIRE(aliases[0].representative == 0);
	REQUIRE(aliases[0].alias == 1);
	REQUIRE(properties.GetColumnAliases(*reader(), {0, 1}).empty());
	// Restore the enclosing definition before walking the next input in the same request.
	outer.children[1] = make_uniq<LogicalCrossProduct>(std::move(outer.children[1]), reader(TableIndex(41)));
	auto sibling_aliases = properties.GetColumnAliases(outer, {0, 1, 2, 3});
	REQUIRE(sibling_aliases.size() == 1);
	REQUIRE(sibling_aliases[0].representative == 0);
	REQUIRE(sibling_aliases[0].alias == 1);

	auto current_definition = definition(TableIndex(60), true);
	auto captured_definition = definition(TableIndex(70), false);
	idx_t expected_aliases = 0;
	SECTION("A captured definition replaces the current definition") {
	}
	SECTION("A captured missing definition does not use the current definition") {
		captured_definition.reset();
	}
	SECTION("Aliases from a captured definition remain available") {
		current_definition = definition(TableIndex(60), false);
		captured_definition = definition(TableIndex(70), true);
		expected_aliases = 1;
	}
	CTEDefinitionScope captured(
	    [&](TableIndex) -> optional_ptr<LogicalOperator> { return current_definition.get(); },
	    [&](const LogicalCTERef &) -> optional_ptr<LogicalOperator> { return captured_definition.get(); });
	RelationProperties supplied(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, nullptr, captured);
	REQUIRE(supplied.GetColumnAliases(*reader(), {0, 1}).size() == expected_aliases);
}

TEST_CASE("Standalone joins inside CTE definitions retain the caller snapshot", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	connection.BeginTransaction();
	auto definition = PlanStatisticsQuery(connection, "SELECT a.x,b.y FROM stats_a a JOIN stats_b b USING(k)");
	SetStatisticsTestCardinalities(*definition);
	auto cte_index = TableIndex(10000);
	auto first = make_uniq<LogicalCTERef>(TableIndex(10001), cte_index,
	                                      vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                                      vector<Identifier> {"x", "y"});
	auto second = make_uniq<LogicalCTERef>(TableIndex(10002), cte_index,
	                                       vector<LogicalType> {LogicalType::INTEGER, LogicalType::INTEGER},
	                                       vector<Identifier> {"x", "y"});
	LogicalSetOperation union_op(TableIndex(10003), 2, std::move(first), std::move(second),
	                             LogicalOperatorType::LOGICAL_UNION, true);
	idx_t lookups = 0;
	RelationStatsExtractor extractor(*connection.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
		REQUIRE(index == cte_index);
		lookups++;
		return *definition;
	});
	MemoryStream before;
	BinarySerializer::Serialize(*definition, before);
	auto stats = extractor.Extract(union_op);
	REQUIRE(stats);
	REQUIRE(stats->cardinality > 100000);
	auto definition_stats = extractor.Extract(*definition);
	REQUIRE(definition_stats);
	REQUIRE(stats->cardinality == 2 * definition_stats->cardinality);
	REQUIRE(lookups == 2);
	MemoryStream after;
	BinarySerializer::Serialize(*definition, after);
	REQUIRE(before.GetPosition() == after.GetPosition());
	REQUIRE(memcmp(before.GetData(), after.GetData(), before.GetPosition()) == 0);
	connection.Rollback();
}

TEST_CASE("Standalone joins retain projected and repeated output bindings", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	CreateStatisticsJoinTables(connection);
	connection.BeginTransaction();
	for (auto type : {"JOIN", "LEFT JOIN"}) {
		CAPTURE(type);
		auto plan =
		    PlanStatisticsQuery(connection, string("SELECT * FROM stats_a a ") + type + " stats_b b ON a.k=b.k");
		auto &join = plan->children[0]->Cast<LogicalComparisonJoin>();
		RelationStatsExtractor original(*connection.context);
		auto full = original.Extract(join);
		REQUIRE(full);
		join.left_projection_map = {ProjectionIndex(0)};
		join.right_projection_map = {ProjectionIndex(0), ProjectionIndex(0)};
		join.ResolveOperatorTypes();
		SetStatisticsTestCardinalities(join);
		MemoryStream before;
		BinarySerializer::Serialize(join, before);
		RelationStatsExtractor projected(*connection.context);
		auto stats = projected.Extract(join);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == full->cardinality);
		REQUIRE(stats->MatchesBindings(join.GetColumnBindings()));
		REQUIRE(stats->columns.size() == 3);
		REQUIRE(stats->columns[1].binding == stats->columns[2].binding);
		for (auto &column : stats->columns) {
			auto source = full->GetColumnStats(column.binding);
			REQUIRE(source);
			REQUIRE(column.current_domain.distinct_count == source->current_domain.distinct_count);
		}
		MemoryStream after;
		BinarySerializer::Serialize(join, after);
		REQUIRE(before.GetPosition() == after.GetPosition());
		REQUIRE(memcmp(before.GetData(), after.GetData(), before.GetPosition()) == 0);
	}
	connection.Rollback();
}

static unique_ptr<BoundAggregateExpression> BindDomainAggregate(ClientContext &context, const char *name,
                                                                unique_ptr<Expression> argument) {
	auto &catalog = Catalog::GetSystemCatalog(context);
	auto &entry = catalog.GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), name));
	auto function = entry.functions.GetFunctionByArguments(context, {argument->GetReturnType()});
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(argument));
	return FunctionBinder(context).BindAggregateFunction(function, std::move(children));
}

TEST_CASE("Singleton groups preserve the input current domain for first",
          "[optimizer][relation_statistics][selected_value_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE t(id INTEGER PRIMARY KEY, x INTEGER)"));
	connection.BeginTransaction();
	auto input = PlanStatisticsQuery(connection, "SELECT id, x FROM t");
	auto bindings = input->GetColumnBindings();
	auto stats = CreateStats(bindings, {64, 8}, 64);

	// Both aggregates select x from the same singleton groups. FILTER makes only
	// the second aggregate take the weaker selection rule.
	auto first = BindDomainAggregate(*connection.context, "first",
	                                 make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, bindings[1]));
	auto filtered = first->Copy();
	filtered->Cast<BoundAggregateExpression>().GetFilterMutable() =
	    make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(std::move(first));
	expressions.push_back(std::move(filtered));
	LogicalAggregate aggregate(TableIndex(20), TableIndex(30), std::move(expressions));
	aggregate.groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, bindings[0]));
	aggregate.children.push_back(std::move(input));

	auto result = RelationStatisticsHelper::ExtractAggregationStats(aggregate, stats, *connection.context);
	REQUIRE(result);
	REQUIRE(result->columns.size() == 3);
	REQUIRE(result->columns[1].current_domain.source == DistinctCountSource::EXACT);
	REQUIRE(result->columns[1].current_domain.distinct_count == 8);
	REQUIRE(result->columns[2].total_domain.source == DistinctCountSource::EXACT);
	REQUIRE(result->columns[2].current_domain.source == DistinctCountSource::CARDINALITY);
	connection.Rollback();
}

TEST_CASE("Selected aggregates preserve source domains without structural evidence",
          "[optimizer][relation_statistics][selected_value_statistics]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	auto group = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	auto value = ColumnBinding(TableIndex(10), ProjectionIndex(1));
	for (auto type : vector<LogicalType> {LogicalType::INTEGER, LogicalType::DECIMAL(12, 2), LogicalType::VARCHAR,
	                                      LogicalType::STRUCT({{"key", LogicalType::BIGINT}})}) {
		for (auto name : {"first", "last", "any_value", "arbitrary"}) {
			INFO(name << " " << type.ToString());
			auto expression =
			    BindDomainAggregate(*connection.context, name, make_uniq<BoundColumnRefExpression>(type, value));
			// Exercise the actual bound implementation after copying and rebinding,
			// including the DECIMAL specialization and the arbitrary alias.
			auto copy = expression->Copy();
			MemoryStream stream;
			BinarySerializer::Serialize(*copy, stream);
			stream.Rewind();
			bound_parameter_map_t parameters;
			auto restored = BinaryDeserializer::Deserialize<Expression>(stream, *connection.context, parameters);
			vector<unique_ptr<Expression>> expressions;
			expressions.push_back(std::move(copy));
			expressions.push_back(std::move(restored));
			LogicalAggregate aggregate(TableIndex(20), TableIndex(30), std::move(expressions));
			aggregate.groups.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, group));
			auto child = CreateStats({group, value}, {10, 100}, 100);
			child.columns[1].total_domain = DistinctCount(1000, DistinctCountSource::HLL);
			child.columns[1].semi_anti_join_domain_evidence.MarkUnique();
			child.columns[1].semi_anti_join_domain_evidence.TightenDomainBound(100);
			auto result = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child, *connection.context);
			REQUIRE(result);
			REQUIRE(result->columns.size() == 3);
			for (idx_t i = 1; i < result->columns.size(); i++) {
				const auto &selected = result->columns[i];
				REQUIRE(selected.total_domain.distinct_count == 1000);
				REQUIRE(selected.total_domain.source == DistinctCountSource::HLL);
				REQUIRE(selected.current_domain.distinct_count == MinValue(CardinalityValue(100), result->cardinality));
				REQUIRE(selected.current_domain.source == DistinctCountSource::CARDINALITY);
				REQUIRE_FALSE(selected.GetSupportedSemiAntiDomainSize());
			}
		}
	}
	connection.Rollback();
}

TEST_CASE("Selected aggregate domain propagation falls back without a proven source",
          "[optimizer][relation_statistics][selected_value_statistics]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	auto value = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	for (const auto &mode : {"plain", "sum", "constant", "cast", "state", "replaced", "missing", "filter",
	                         "type_mismatch", "collation_mismatch"}) {
		INFO(mode);
		auto type = string(mode) == "collation_mismatch" ? LogicalType::VARCHAR : LogicalType::INTEGER;
		unique_ptr<Expression> argument = make_uniq<BoundColumnRefExpression>(type, value);
		if (string(mode) == "constant") {
			argument = make_uniq<BoundConstantExpression>(Value::INTEGER(3));
		} else if (string(mode) == "cast") {
			argument =
			    BoundCastExpression::AddCastToType(*connection.context, std::move(argument), LogicalType::BIGINT);
		}
		auto expression =
		    BindDomainAggregate(*connection.context, string(mode) == "sum" ? "sum" : "first", std::move(argument));
		if (string(mode) == "type_mismatch") {
			expression->SetReturnType(LogicalType::BIGINT);
		} else if (string(mode) == "collation_mismatch") {
			expression->SetReturnType(LogicalType::VARCHAR_COLLATION("nocase"));
		} else if (string(mode) == "state") {
			expression->StateExportModeMutable() = AggregateStateExportMode::STATE_EXPORT;
		} else if (string(mode) == "replaced") {
			// Keep the name and original catalog definition of first, but execute min.
			auto replacement = BindDomainAggregate(*connection.context, "min", expression->GetChildren()[0]->Copy());
			auto &function = expression->FunctionMutable();
			auto definition = function.GetDefinition();
			function.ReplaceImplementation(replacement->Function());
			function.SetName("first");
			REQUIRE(function.GetDefinition() == definition);
		} else if (string(mode) == "filter") {
			expression->GetFilterMutable() = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
		}
		vector<unique_ptr<Expression>> expressions;
		expressions.push_back(std::move(expression));
		LogicalAggregate aggregate(TableIndex(20), TableIndex(30), std::move(expressions));
		auto child = string(mode) == "missing" ? CreateStats({}, {}, 100) : CreateStats({value}, {40}, 100);
		auto result = RelationStatisticsHelper::ExtractAggregationStats(aggregate, child, *connection.context);
		REQUIRE(result);
		REQUIRE(result->cardinality == 1);
		const bool selected = string(mode) == "plain" || string(mode) == "filter";
		REQUIRE(result->columns[0].total_domain.distinct_count == (selected ? 40 : 1));
		REQUIRE(result->columns[0].total_domain.source ==
		        (selected ? DistinctCountSource::EXACT : DistinctCountSource::CARDINALITY));
		REQUIRE(result->columns[0].current_domain.source == DistinctCountSource::CARDINALITY);
	}
	connection.Rollback();
}

static void SummarizeDomainTestPlan(LogicalOperator &root, DomainAnalysis &analysis) {
	vector<reference<LogicalOperator>> operators {root};
	for (idx_t index = 0; index < operators.size(); index++) {
		for (auto &child : operators[index].get().children) {
			operators.push_back(*child);
		}
	}
	for (auto entry = operators.rbegin(); entry != operators.rend(); ++entry) {
		entry->get().ResolveOperatorTypesFromChildren();
		analysis.Summarize(entry->get());
	}
}

TEST_CASE("Domain restriction choices use shared grouping aliases", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE alias_input AS SELECT (i%64)::INTEGER k, i::DOUBLE v FROM range(256) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE half_keys AS SELECT i::INTEGER k FROM range(32) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE quarter_keys AS SELECT i::INTEGER k FROM range(16) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("ANALYZE"));
	connection.BeginTransaction();
	for (auto keys : {"half_keys", "quarter_keys"}) {
		CAPTURE(keys);
		auto plan = PlanStatisticsQuery(
		    connection, string("SELECT p.x,p.y,sum(p.v) FROM (SELECT k x,k y,v FROM alias_input) p SEMI JOIN "
		                       "(SELECT k x,k y FROM ") +
		                    keys + ") q ON p.x=q.x AND p.y=q.y GROUP BY p.x,p.y");
		auto &aggregate = plan->children[0]->Cast<LogicalAggregate>();
		// Keep cost decisions independent of distinct-statistics sampling.
		vector<reference<LogicalOperator>> operators {*plan};
		for (idx_t index = 0; index < operators.size(); index++) {
			auto &op = operators[index].get();
			if (op.type == LogicalOperatorType::LOGICAL_GET) {
				auto &get = op.Cast<LogicalGet>();
				const bool input = get.returned_types.size() == 2;
				const idx_t distinct = input ? 64 : (string(keys) == "half_keys" ? 32 : 16);
				auto provider = CreateDomainProvider(get.table_index, input ? 256 : distinct,
				                                     DistinctCount(distinct, DistinctCountSource::HLL));
				provider->function.statistics = [](ClientContext &, const FunctionData *bind_data, column_t column) {
					const auto &data = bind_data->Cast<CardinalityProviderData>();
					auto result =
					    BaseStatistics::CreateUnknown(column == 0 ? LogicalType::INTEGER : LogicalType::DOUBLE);
					result.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
					result.SetDistinctCount(column == 0 ? data.domain.distinct_count.GetIndex() : 256);
					return result.ToUnique();
				};
				get.function = std::move(provider->function);
				get.bind_data = std::move(provider->bind_data);
			}
			for (auto &child : op.children) {
				operators.push_back(*child);
			}
		}
		DomainAnalysis analysis(*connection.context);
		SummarizeDomainTestPlan(*plan, analysis);
		DomainRestriction restriction(analysis, aggregate,
		                              {ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_EQUAL});
		REQUIRE(restriction.GetJoin());
		REQUIRE(restriction.CanRemove());
		DomainCostModel costs(analysis, aggregate);
		auto choice = costs.ChooseRestriction(restriction);
		// Removing a half-domain restriction saves its join work; a quarter-domain restriction
		// saves enough aggregate input work to keep. Both alternatives have one grouping dimension.
		REQUIRE(choice.restriction ==
		        (string(keys) == "half_keys" ? RestrictionAction::REMOVE : RestrictionAction::KEEP));
	}
	connection.Rollback();
}

TEST_CASE("Domain costing retains join predicate estimates", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE domain_ce_a AS SELECT i FROM range(1000) t(i)"));
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE domain_ce_b AS SELECT i FROM range(1000) t(i)"));
	connection.BeginTransaction();
	for (auto query : {
	         "SELECT a.i FROM domain_ce_a a, domain_ce_b b WHERE a.i=b.i AND b.i<10",
	         "SELECT a.i FROM domain_ce_a a JOIN domain_ce_b b ON a.i=b.i WHERE b.i<10",
	         "SELECT a.i FROM domain_ce_a a LEFT JOIN domain_ce_b b ON a.i=b.i WHERE a.i<10",
	     }) {
		CAPTURE(query);
		auto plan = PlanStatisticsQuery(connection, query);
		RelationStatsExtractor extractor(*connection.context);
		auto expected = extractor.Extract(*plan);
		REQUIRE(expected);
		DomainAnalysis analysis(*connection.context);
		SummarizeDomainTestPlan(*plan, analysis);
		auto actual = analysis.Stats(*plan);
		REQUIRE(actual);
		REQUIRE(actual->cardinality.GetDouble() == Approx(expected->cardinality.GetDouble()));
		REQUIRE(actual->cardinality < 1000);
	}
	connection.Rollback();
}

TEST_CASE("Domain join estimates reuse scans and bound overlapping work", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	for (idx_t depth : {idx_t(4), idx_t(31), idx_t(32), idx_t(80)}) {
		CAPTURE(depth);
		auto scan = CreateCardinalityProvider(100, 100);
		auto calls = scan->bind_data->Cast<CardinalityProviderData>().calls;
		unique_ptr<LogicalOperator> plan = std::move(scan);
		for (idx_t index = 0; index < depth; index++) {
			plan =
			    make_uniq<LogicalCrossProduct>(std::move(plan), make_uniq<LogicalDummyScan>(TableIndex(100 + index)));
		}
		DomainAnalysis analysis(*connection.context);
		SummarizeDomainTestPlan(*plan, analysis);
		REQUIRE(*calls == 0);
		auto stats = analysis.Stats(*plan);
		if (depth <= 31) {
			REQUIRE(stats);
			REQUIRE(stats->cardinality == 100);
		} else {
			REQUIRE_FALSE(stats);
		}
		REQUIRE(*calls == 1);
		vector<reference<LogicalOperator>> operators {*plan};
		for (idx_t index = 0; index < operators.size(); index++) {
			auto &op = operators[index].get();
			analysis.Stats(op);
			for (auto &child : op.children) {
				operators.push_back(*child);
			}
		}
		analysis.Invalidate(*plan);
		analysis.Refresh(*plan);
		auto refreshed = analysis.Stats(*plan);
		REQUIRE(bool(refreshed) == bool(stats));
		REQUIRE(*calls == 1);
	}
}

TEST_CASE("Deferred domain estimates retain CTE grouping evidence",
          "[optimizer][relation_statistics][cte_unique_keys]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(
	    connection.Query("CREATE TABLE stats_a AS SELECT i::INTEGER x, (i % 4)::INTEGER k FROM range(16) t(i)"));
	connection.BeginTransaction();
	for (auto projection : {"SELECT k,x,x AS v FROM a", "SELECT k,y AS x,y AS v FROM a"}) {
		CAPTURE(projection);
		auto plan = PlanStatisticsQuery(connection,
		                                string("WITH b AS MATERIALIZED ("
		                                       "WITH a AS MATERIALIZED (SELECT k,x,x AS y FROM stats_a GROUP BY k,x) "
		                                       "SELECT * EXCLUDE(v),first(v) FROM (") +
		                                    projection + ") q GROUP BY ALL) SELECT * FROM b");
		DomainAnalysis analysis(*connection.context);
		analysis.Initialize(*plan);
		analysis.Refresh(*plan);
		vector<reference<LogicalOperator>> operators {*plan};
		optional_ptr<LogicalAggregate> aggregate;
		for (idx_t index = 0; index < operators.size(); index++) {
			auto &op = operators[index].get();
			if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
				REQUIRE_FALSE(analysis.FindOwner(op.Cast<LogicalCTERef>().cte_index));
			}
			if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && !op.expressions.empty()) {
				REQUIRE_FALSE(aggregate);
				aggregate = op.Cast<LogicalAggregate>();
			}
			for (auto &child : op.children) {
				operators.push_back(*child);
			}
		}
		REQUIRE(aggregate);
		auto child = analysis.Stats(*aggregate->children[0]);
		REQUIRE(child);
		auto &argument = aggregate->expressions[0]->Cast<BoundAggregateExpression>().GetChildren()[0];
		auto column = child->GetColumnStats(argument->Cast<BoundColumnRefExpression>().Binding());
		REQUIRE(column);
		REQUIRE(column->current_domain.source != DistinctCountSource::CARDINALITY);
		auto stats = analysis.Stats(*aggregate);
		REQUIRE(stats);
		REQUIRE(stats->cardinality == child->cardinality);
		REQUIRE(stats->columns.back().current_domain.source == column->current_domain.source);
		REQUIRE(stats->columns.back().current_domain.distinct_count == column->current_domain.distinct_count);
	}
	connection.Rollback();
}

TEST_CASE("Domain binding lookup preserves the first occurrence", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	auto binding = ColumnBinding(TableIndex(10), ProjectionIndex(0));
	LogicalFilter filter;
	filter.projection_map = {ProjectionIndex(0), ProjectionIndex(0)};
	filter.children.push_back(make_uniq<LogicalDummyScan>(binding.table_index));
	DomainAnalysis analysis(*connection.context);
	SummarizeDomainTestPlan(filter, analysis);
	REQUIRE((analysis.Bindings(filter) == vector<ColumnBinding> {binding, binding}));
	REQUIRE(analysis.BindingIndex(filter, binding).GetIndex() == 0);
	ColumnBindingLayout default_layout(analysis.Bindings(filter));
	REQUIRE(default_layout.GetPosition(binding) == 1);
	ColumnBindingLayoutCache layouts(ColumnBindingLayout::DuplicatePosition::FIRST);
	REQUIRE(layouts.GetColumnCount(filter) == 2);
	REQUIRE(layouts.Get(filter)->GetPosition(binding) == 0);
	REQUIRE(layouts.GetColumnCount(filter) == layouts.Get(filter)->bindings.size());
	BoundColumnRefExpression direct(LogicalType::INTEGER, binding);
	BoundColumnRefExpression correlated(LogicalType::INTEGER, binding, 1);
	BoundReferenceExpression positional(LogicalType::INTEGER, 0);
	REQUIRE(layouts.Get(filter)->GetDirectColumnPosition(direct).GetIndex() == 0);
	REQUIRE_FALSE(layouts.Get(filter)->GetDirectColumnPosition(correlated).IsValid());
	REQUIRE_FALSE(layouts.Get(filter)->GetDirectColumnPosition(positional).IsValid());
	filter.projection_map.resize(1);
	layouts.Invalidate(filter);
	REQUIRE(layouts.Get(filter)->bindings.size() == 1);
	REQUIRE(layouts.GetColumnCount(filter) == 1);
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(direct.Copy());
	expressions.push_back(direct.Copy());
	LogicalProjection projection(TableIndex(30), std::move(expressions));
	REQUIRE(layouts.Get(projection)->bindings.size() == 2);
	REQUIRE(layouts.GetColumnCount(projection) == 2);
	projection.expressions.resize(1);
	layouts.Invalidate(projection);
	REQUIRE(layouts.GetColumnCount(projection) == 1);
	REQUIRE(layouts.Get(projection)->bindings.size() == 1);
	LogicalCrossProduct join(make_uniq<LogicalDummyScan>(TableIndex(20)), make_uniq<LogicalDummyScan>(TableIndex(21)));
	REQUIRE(layouts.GetColumnCount(join) == 2);
	auto joined_layout = layouts.Get(join);
	REQUIRE(layouts.GetColumnCount(join) == joined_layout->bindings.size());
	// Composed join outputs must not retain every growing prefix of a wide region.
	REQUIRE(joined_layout.use_count() == 1);

	class CountingScan : public LogicalDummyScan {
	public:
		CountingScan(TableIndex table, idx_t &calls) : LogicalDummyScan(table), calls(calls) {
		}

		vector<ColumnBinding> GetColumnBindings() override {
			calls++;
			return GenerateColumnBindings(table_index, types.size());
		}

	private:
		idx_t &calls;
	};
	struct JoinLayoutCase {
		JoinType type;
		idx_t left_reads;
		idx_t right_reads;
		idx_t columns;
	};
	for (auto test : {JoinLayoutCase {JoinType::INNER, 1, 1, 5}, JoinLayoutCase {JoinType::LEFT, 1, 1, 5},
	                  JoinLayoutCase {JoinType::RIGHT, 1, 1, 5}, JoinLayoutCase {JoinType::OUTER, 1, 1, 5},
	                  JoinLayoutCase {JoinType::SINGLE, 1, 1, 5}, JoinLayoutCase {JoinType::SEMI, 1, 0, 2},
	                  JoinLayoutCase {JoinType::ANTI, 1, 0, 2}, JoinLayoutCase {JoinType::MARK, 1, 0, 3},
	                  JoinLayoutCase {JoinType::RIGHT_SEMI, 0, 1, 3}, JoinLayoutCase {JoinType::RIGHT_ANTI, 0, 1, 3}}) {
		idx_t left_reads = 0, right_reads = 0;
		LogicalComparisonJoin comparison(test.type);
		comparison.children.push_back(make_uniq<CountingScan>(TableIndex(40), left_reads));
		comparison.children.push_back(make_uniq<CountingScan>(TableIndex(41), right_reads));
		comparison.children[0]->types = {LogicalType::INTEGER, LogicalType::VARCHAR};
		comparison.children[1]->types = {LogicalType::BOOLEAN, LogicalType::BIGINT};
		comparison.left_projection_map = {ProjectionIndex(1), ProjectionIndex(0)};
		comparison.right_projection_map = {ProjectionIndex(1), ProjectionIndex(0), ProjectionIndex(1)};
		comparison.mark_index = TableIndex(42);
		vector<ColumnBinding> expected_bindings;
		vector<LogicalType> expected_types;
		if (test.left_reads) {
			expected_bindings = {{TableIndex(40), ProjectionIndex(1)}, {TableIndex(40), ProjectionIndex(0)}};
			expected_types = {LogicalType::VARCHAR, LogicalType::INTEGER};
		}
		if (test.right_reads) {
			for (auto index : {1, 0, 1}) {
				expected_bindings.emplace_back(TableIndex(41), ProjectionIndex(index));
			}
			expected_types.insert(expected_types.end(),
			                      {LogicalType::BIGINT, LogicalType::BOOLEAN, LogicalType::BIGINT});
		}
		if (test.type == JoinType::MARK) {
			expected_bindings.emplace_back(TableIndex(42), ProjectionIndex(0));
			expected_types.push_back(LogicalType::BOOLEAN);
		}
		ColumnBindingLayoutCache counts(ColumnBindingLayout::DuplicatePosition::FIRST);
		REQUIRE(counts.GetColumnCount(comparison) == test.columns);
		REQUIRE(counts.GetColumnCount(comparison) == test.columns);
		REQUIRE(left_reads == 0);
		REQUIRE(right_reads == 0);
		REQUIRE(comparison.GetColumnBindings() == expected_bindings);
		REQUIRE(left_reads == test.left_reads);
		REQUIRE(right_reads == test.right_reads);
		comparison.ResolveOperatorTypesFromChildren();
		REQUIRE(comparison.types == expected_types);
		comparison.left_projection_map.clear();
		comparison.right_projection_map.clear();
		counts.Invalidate(comparison);
		REQUIRE(counts.GetColumnCount(comparison) ==
		        2 * (test.left_reads + test.right_reads) + (test.type == JoinType::MARK ? 1 : 0));
		REQUIRE(left_reads == 2 * test.left_reads);
		REQUIRE(right_reads == 2 * test.right_reads);
		REQUIRE(counts.GetColumnCount(comparison) == comparison.GetColumnBindings().size());
	}
}

TEST_CASE("Domain scan discovery shares source estimates for converging keys", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE domain_scan_support(i INTEGER)"));
	connection.BeginTransaction();
	auto table_plan = PlanStatisticsQuery(connection, "SELECT i FROM domain_scan_support");
	auto table = table_plan->children[0]->Cast<LogicalGet>().GetTable();
	REQUIRE(table);
	for (idx_t width : {idx_t(8), idx_t(64)}) {
		auto scan = CreateCardinalityProvider(100, 100);
		auto &data = scan->bind_data.write().Cast<CardinalityProviderData>();
		data.table = table;
		auto calls = data.calls;
		scan->function.get_table_entry = [](auto bind_data) -> optional_ptr<TableCatalogEntry> {
			return bind_data->template Cast<CardinalityProviderData>().table;
		};
		auto &original_scan = *scan;
		unique_ptr<LogicalOperator> chain = std::move(scan);
		for (idx_t depth = 0; depth < width; depth++) {
			auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
			join->children.push_back(std::move(chain));
			auto empty = make_uniq<LogicalProjection>(TableIndex(2000 + depth), vector<unique_ptr<Expression>> {});
			empty->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(100 + depth)));
			join->children.push_back(std::move(empty));
			chain = std::move(join);
		}
		vector<unique_ptr<Expression>> keys;
		for (idx_t index = 0; index < width; index++) {
			keys.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
		}
		auto left = make_uniq<LogicalProjection>(TableIndex(1000), std::move(keys));
		left->children.push_back(make_uniq<LogicalDummyScan>(TableIndex(1001)));
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		for (idx_t index = 0; index < width; index++) {
			join->conditions.emplace_back(
			    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
			                                        ColumnBinding(TableIndex(1000), ProjectionIndex(index))),
			    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER,
			                                        ColumnBinding(TableIndex(10), ProjectionIndex(0))),
			    ExpressionType::COMPARE_EQUAL);
		}
		join->children.push_back(std::move(left));
		join->children.push_back(std::move(chain));
		unique_ptr<LogicalOperator> plan = std::move(join);
		DomainAnalysis analysis(*connection.context);
		SummarizeDomainTestPlan(*plan, analysis);
		REQUIRE(analysis.Stats(original_scan));
		auto before = *calls;
		DomainScanSourceFinder finder(*connection.context, analysis, plan);
		for (idx_t round = 0; round < 2; round++) {
			for (idx_t key = 0; key < width; key++) {
				auto source = finder.Find(key);
				REQUIRE(source.input);
				REQUIRE(source.input->get() == &original_scan);
				REQUIRE(source.key == 0);
				REQUIRE(source.scan_rows == 100);
			}
			REQUIRE_FALSE(finder.Find(width + 1).input);
		}
		REQUIRE(*calls == before + 1);
	}
	connection.Commit();
}

TEST_CASE("Moved domain expressions require named local references", "[optimizer][relation_statistics]") {
	auto named = DomainExpressionScope::NAMED_COLUMNS_ONLY;
	BoundConstantExpression constant(Value::INTEGER(1));
	BoundColumnRefExpression column(LogicalType::INTEGER, ColumnBinding(TableIndex(10), ProjectionIndex(0)));
	BoundReferenceExpression positional(LogicalType::INTEGER, 1);
	REQUIRE(DomainExpression::IsSafe(constant, named));
	REQUIRE(DomainExpression::IsSafe(column, named));
	REQUIRE(DomainExpression::IsSafe(positional));
	REQUIRE_FALSE(DomainExpression::IsSafe(positional, named));
	auto predicate =
	    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, positional.Copy(), constant.Copy());
	REQUIRE_FALSE(DomainExpression::IsSafe(*predicate, named));

	auto ordered = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, constant.Copy(), constant.Copy());
	ordered->Cast<BoundFunctionExpression>().FunctionMutable().SetRequiresOrderedExecution(true);
	auto nested = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(ordered),
	                                                make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
	REQUIRE_FALSE(DomainExpression::IsSafe(*nested));

	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	auto plan = PlanStatisticsQuery(connection, "SELECT list_transform([i], lambda x: x) FROM range(1) t(i)");
	auto &lambda = *plan->expressions[0];
	REQUIRE(lambda.Cast<BoundFunctionExpression>().Function().HasBindLambdaCallback());
	REQUIRE_FALSE(DomainExpression::IsSafe(lambda));
	connection.Rollback();
}

TEST_CASE("Composite conditioning preserves repeated binding rank", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	auto ax = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	auto ax2 = ColumnBinding(TableIndex(0), ProjectionIndex(1));
	auto ay = ColumnBinding(TableIndex(0), ProjectionIndex(2));
	auto bx = ColumnBinding(TableIndex(1), ProjectionIndex(0));
	auto by = ColumnBinding(TableIndex(1), ProjectionIndex(1));
	auto cx = ColumnBinding(TableIndex(2), ProjectionIndex(0));
	auto dy = ColumnBinding(TableIndex(3), ProjectionIndex(0));
	for (auto equality :
	     {make_pair(ay, dy), make_pair(by, dy), make_pair(ax, cx), make_pair(ax2, cx), make_pair(ax, bx)}) {
		auto &left = sets.GetJoinRelation(RelationIndex(equality.first.table_index.index));
		auto &right = sets.GetJoinRelation(RelationIndex(equality.second.table_index.index));
		auto filter =
		    make_uniq<FilterInfo>(CreateJoinComparison(equality.first, equality.second, ExpressionType::COMPARE_EQUAL),
		                          sets.Union(left, right), filters.size());
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = equality.first;
		filter->right_binding = equality.second;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, equality.first, equality.second);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize({CreateStats({ax, ax2, ay}, {10, 10, 20}, 1000), CreateStats({bx, by}, {10, 20}, 1000),
	                      CreateStats({cx}, {10}, 1000), CreateStats({dy}, {20}, 1000)});
	auto &root = sets.GetJoinRelation(
	    unordered_set<RelationIndex> {RelationIndex(0), RelationIndex(1), RelationIndex(2), RelationIndex(3)});
	// X has four bindings and three connections; Y has three bindings and two connections.
	// The extra X binding must not make the implied X/Y subset acquire a separate composite discount.
	REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(2500000));
}

TEST_CASE("Equality factors retain binding-local fallback domains", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	auto &left = sets.GetJoinRelation(RelationIndex(0));
	auto &right = sets.GetJoinRelation(RelationIndex(1));
	auto &root = sets.Union(left, right);
	auto ax = ColumnBinding(TableIndex(0), ProjectionIndex(0));
	auto ay = ColumnBinding(TableIndex(0), ProjectionIndex(1));
	auto bx = ColumnBinding(TableIndex(1), ProjectionIndex(0));
	auto left_stats = CreateStats({ax, ay}, {10, 1000}, 1000);
	auto right_stats = CreateStats({bx}, {1000}, 1000);
	for (auto stats : {&left_stats, &right_stats}) {
		for (auto &column : stats->columns) {
			column.current_domain.source = DistinctCountSource::CARDINALITY;
			column.total_domain.source = DistinctCountSource::CARDINALITY;
		}
	}
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	for (auto binding : {ax, ay}) {
		auto filter = make_uniq<FilterInfo>(CreateJoinComparison(binding, bx, ExpressionType::COMPARE_EQUAL), root,
		                                    filters.size());
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = binding;
		filter->right_binding = bx;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, binding, bx);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize({left_stats, right_stats});
	// Both connections are required, but sharing a logical class does not make their local fallbacks equal.
	REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(100));
}

TEST_CASE("Inferred composite connections retain the conditional joint domain", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	ColumnBinding ax(TableIndex(0), ProjectionIndex(0)), ay(TableIndex(0), ProjectionIndex(1));
	ColumnBinding bx(TableIndex(1), ProjectionIndex(0)), by(TableIndex(1), ProjectionIndex(1));
	ColumnBinding cx(TableIndex(2), ProjectionIndex(0)), cy(TableIndex(2), ProjectionIndex(1));
	for (auto edge : {make_pair(ax, bx), make_pair(by, cy), make_pair(ax, cx), make_pair(ay, cy)}) {
		auto &left = sets.GetJoinRelation(RelationIndex(edge.first.table_index.index));
		auto &right = sets.GetJoinRelation(RelationIndex(edge.second.table_index.index));
		auto filter =
		    make_uniq<FilterInfo>(CreateJoinComparison(edge.first, edge.second, ExpressionType::COMPARE_EQUAL),
		                          sets.Union(left, right), filters.size());
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = edge.first;
		filter->right_binding = edge.second;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, edge.first, edge.second);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize(
	    {CreateStats({ax, ay}, {4, 4}, 8), CreateStats({bx, by}, {4, 4}, 8), CreateStats({cx, cy}, {4, 4}, 8)});
	auto &root =
	    sets.GetJoinRelation(unordered_set<RelationIndex> {RelationIndex(0), RelationIndex(1), RelationIndex(2)});
	// Two joint-domain factors of eight, rather than independent adjustments for each direct pair.
	REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(8));
}

TEST_CASE("Redundant fallback equalities preserve scalar rank", "[optimizer][relation_statistics]") {
	for (auto source : {DistinctCountSource::CARDINALITY, DistinctCountSource::EXACT}) {
		for (bool swap_domains : {false, true}) {
			for (bool reverse : {false, true}) {
				for (bool redundant : {false, true}) {
					CAPTURE(source, swap_domains, reverse, redundant);
					JoinRelationSetManager sets;
					JoinPredicateModel model;
					vector<unique_ptr<FilterInfo>> filters;
					ColumnBinding ax(TableIndex(0), ProjectionIndex(0)), ay(TableIndex(0), ProjectionIndex(1));
					ColumnBinding bx(TableIndex(1), ProjectionIndex(0)), cx(TableIndex(2), ProjectionIndex(0));
					vector<idx_t> domains = swap_domains ? vector<idx_t> {10, 1000} : vector<idx_t> {1000, 10};
					vector<RelationStats> stats {CreateStats({ax, ay}, domains, 1000), CreateStats({bx}, {1000}, 1000),
					                             CreateStats({cx}, {100}, 1000)};
					for (auto &relation : stats) {
						for (auto &column : relation.columns) {
							column.current_domain.source = source;
							column.total_domain.source = source;
						}
					}
					vector<pair<ColumnBinding, ColumnBinding>> edges {{ax, bx}, {bx, cx}, {ay, cx}};
					if (redundant) {
						edges.emplace_back(ay, bx);
					}
					if (reverse) {
						std::reverse(edges.begin(), edges.end());
					}
					for (auto &edge : edges) {
						auto &left = sets.GetJoinRelation(RelationIndex(edge.first.table_index.index));
						auto &right = sets.GetJoinRelation(RelationIndex(edge.second.table_index.index));
						auto filter = make_uniq<FilterInfo>(
						    CreateJoinComparison(edge.first, edge.second, ExpressionType::COMPARE_EQUAL),
						    sets.Union(left, right), filters.size());
						filter->SetLeftSet(left);
						filter->SetRightSet(right);
						filter->left_binding = edge.first;
						filter->right_binding = edge.second;
						model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, edge.first, edge.second);
						filters.push_back(std::move(filter));
					}
					model.BuildEqualityClosure();
					CardinalityEstimator estimator(sets, model);
					estimator.Initialize(stats);
					auto &root = sets.GetJoinRelation(
					    unordered_set<RelationIndex> {RelationIndex(0), RelationIndex(1), RelationIndex(2)});
					REQUIRE(estimator.EstimateCardinality(root).GetDouble() ==
					        Approx(source == DistinctCountSource::CARDINALITY ? 1000 : 1));
				}
			}
		}
	}
}

TEST_CASE("Disconnected fallback supports retain separate confidence bounds", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	vector<RelationStats> stats;
	auto binding = [](idx_t relation, idx_t column) {
		return ColumnBinding(TableIndex(relation), ProjectionIndex(column));
	};
	vector<pair<ColumnBinding, ColumnBinding>> edges {{binding(0, 0), binding(1, 0)},
	                                                  {binding(1, 1), binding(2, 0)},
	                                                  {binding(2, 1), binding(0, 1)},
	                                                  {binding(3, 0), binding(4, 0)}};
	for (idx_t i = 0; i < 5; i++) {
		auto rows = i < 3 ? idx_t(64) : idx_t(4096);
		stats.push_back(CreateStats({binding(i, 0), binding(i, 1), binding(i, 2)}, {rows, rows, 8}, rows));
		for (auto &column : stats.back().columns) {
			column.current_domain.source = DistinctCountSource::CARDINALITY;
			column.total_domain.source = DistinctCountSource::CARDINALITY;
		}
	}
	idx_t expected = 64 * 4096;
	SECTION("Both components lack domain evidence") {
	}
	SECTION("An observed domain protects its equality coordinate") {
		stats[0].columns[0].current_domain.source = DistinctCountSource::EXACT;
		stats[0].columns[0].total_domain.source = DistinctCountSource::EXACT;
		expected = 4096;
	}
	SECTION("A covered key excludes its component from the fallback bound") {
		stats[0].unique_keys.push_back({0});
		expected = 4096;
	}
	SECTION("An unused key does not establish distinctness for the equalities") {
		stats[0].unique_keys.push_back({2});
	}
	SECTION("An observed equality between fallback components keeps its selectivity") {
		for (auto relation : {0, 3}) {
			stats[relation].columns[2].current_domain.source = DistinctCountSource::EXACT;
			stats[relation].columns[2].total_domain.source = DistinctCountSource::EXACT;
		}
		edges.emplace_back(binding(0, 2), binding(3, 2));
		expected /= 8;
	}
	SECTION("A mixed composite factor retains its observed coordinate") {
		for (auto relation : {0, 1}) {
			stats[relation].columns[2].current_domain.source = DistinctCountSource::EXACT;
			stats[relation].columns[2].total_domain.source = DistinctCountSource::EXACT;
		}
		edges.emplace_back(binding(0, 2), binding(1, 2));
		expected /= 8;
		SECTION("No covered key") {
		}
		SECTION("Both coordinates together cover a key") {
			stats[0].unique_keys.push_back({0, 2});
			expected = 4096;
		}
	}
	for (auto edge : edges) {
		auto &left = sets.GetJoinRelation(RelationIndex(edge.first.table_index.index));
		auto &right = sets.GetJoinRelation(RelationIndex(edge.second.table_index.index));
		auto filter =
		    make_uniq<FilterInfo>(CreateJoinComparison(edge.first, edge.second, ExpressionType::COMPARE_EQUAL),
		                          sets.Union(left, right), filters.size());
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = edge.first;
		filter->right_binding = edge.second;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, edge.first, edge.second);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize(stats);
	auto &root = sets.GetJoinRelation(unordered_set<RelationIndex> {
	    RelationIndex(0), RelationIndex(1), RelationIndex(2), RelationIndex(3), RelationIndex(4)});
	REQUIRE(estimator.EstimateCardinality(root).GetDouble() == Approx(expected));
}

TEST_CASE("Mixed fallback factors preserve repeated scalar rank", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	vector<RelationStats> stats;
	auto binding = [](idx_t relation, idx_t column) {
		return ColumnBinding(TableIndex(relation), ProjectionIndex(column));
	};
	for (idx_t i = 0; i < 2; i++) {
		stats.push_back(
		    CreateStats({binding(i, 0), binding(i, 1), binding(i, 2), binding(i, 3)}, {64, 64, 16, 16}, 64));
		for (idx_t column = 0; column < 2; column++) {
			stats.back().columns[column].current_domain.source = DistinctCountSource::CARDINALITY;
			stats.back().columns[column].total_domain.source = DistinctCountSource::CARDINALITY;
		}
	}
	auto &left = sets.GetJoinRelation(RelationIndex(0));
	auto &right = sets.GetJoinRelation(RelationIndex(1));
	auto &pair = sets.Union(left, right);
	for (auto columns : {make_pair(0, 0), make_pair(1, 0), make_pair(2, 2), make_pair(3, 3)}) {
		auto lhs = binding(0, columns.first);
		auto rhs = binding(1, columns.second);
		auto filter =
		    make_uniq<FilterInfo>(CreateJoinComparison(lhs, rhs, ExpressionType::COMPARE_EQUAL), pair, filters.size());
		filter->SetLeftSet(left);
		filter->SetRightSet(right);
		filter->left_binding = lhs;
		filter->right_binding = rhs;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, lhs, rhs);
		filters.push_back(std::move(filter));
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize(stats);
	// The fallback bound retains the same-input rank; observed domains remain scalar on both sides of the ratio.
	REQUIRE(estimator.EstimateCardinality(pair).GetDouble() == Approx(1.0 / 256));
}

TEST_CASE("Expression equality accounting recognizes only available identical operands",
          "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	connection.BeginTransaction();
	JoinRelationSetManager sets;
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	vector<RelationStats> stats;
	for (idx_t i = 0; i < 3; i++) {
		stats.push_back(CreateStats({ColumnBinding(TableIndex(i), ProjectionIndex(0))}, {100}, 1000));
	}
	auto a = stats[0].columns[0].binding;
	auto c = stats[1].columns[0].binding;
	auto p = stats[2].columns[0].binding;
	auto add = [&](ColumnBinding left, ColumnBinding right, unique_ptr<Expression> comparison,
	               ColumnBinding right_equality) {
		auto &lhs = sets.GetJoinRelation(RelationIndex(left.table_index.index));
		auto &rhs = sets.GetJoinRelation(RelationIndex(right.table_index.index));
		auto filter = make_uniq<FilterInfo>(std::move(comparison), sets.Union(lhs, rhs), filters.size());
		filter->SetLeftSet(lhs);
		filter->SetRightSet(rhs);
		filter->left_binding = left;
		filter->right_binding = right;
		model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, left, right_equality);
		filters.push_back(std::move(filter));
	};
	auto shifted = [&](ColumnBinding left, int32_t offset) {
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, p));
		arguments.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(offset)));
		auto expression =
		    FunctionBinder(*connection.context).BindScalarFunction(DEFAULT_SCHEMA, "-", std::move(arguments));
		return BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
		                                         make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, left),
		                                         std::move(expression));
	};
	add(a, c, CreateJoinComparison(a, c, ExpressionType::COMPARE_EQUAL), c);
	add(a, p, shifted(a, 52), ColumnBinding());
	idx_t expected = 100000;
	CardinalityStage stage;
	SECTION("Spanning tree") {
	}
	SECTION("Repeated expression closes a redundant cycle") {
		add(c, p, shifted(c, 52), ColumnBinding());
	}
	SECTION("Different expressions retain separate connections") {
		add(c, p, shifted(c, 51), ColumnBinding());
		expected = 1000;
	}
	SECTION("Deferred column equality cannot deduplicate either remaining connection") {
		add(c, p, shifted(c, 52), ColumnBinding());
		stage.deferred_filters.insert(0);
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize(stats);
	auto &root = sets.Union(sets.Union(sets.GetJoinRelation(RelationIndex(0)), sets.GetJoinRelation(RelationIndex(1))),
	                        sets.GetJoinRelation(RelationIndex(2)));
	auto projected = estimator.ProjectStageStats(root, {}, stage, stats, {}, {});
	REQUIRE(projected);
	REQUIRE(projected->cardinality.GetIndex() == expected);
}

TEST_CASE("Composite factors share only applicable eligible relation bounds", "[optimizer][relation_statistics]") {
	JoinRelationSetManager sets;
	JoinPredicateModel model;
	vector<unique_ptr<FilterInfo>> filters;
	vector<RelationStats> stats;
	for (idx_t i = 0; i < 3; i++) {
		stats.push_back(CreateStats(
		    {ColumnBinding(TableIndex(i), ProjectionIndex(0)), ColumnBinding(TableIndex(i), ProjectionIndex(1))},
		    {100, 10}, i == 2 ? 500 : 10000));
	}
	auto add_pair = [&](idx_t relation) {
		auto &left = sets.GetJoinRelation(RelationIndex(0));
		auto &right = sets.GetJoinRelation(RelationIndex(relation));
		for (idx_t column = 0; column < 2; column++) {
			auto a = stats[0].columns[column].binding;
			auto b = stats[relation].columns[column].binding;
			auto filter = make_uniq<FilterInfo>(CreateJoinComparison(a, b, ExpressionType::COMPARE_EQUAL),
			                                    sets.Union(left, right), filters.size());
			filter->SetLeftSet(left);
			filter->SetRightSet(right);
			filter->left_binding = a;
			filter->right_binding = b;
			model.RegisterPredicate(*filter, JoinPredicateClass::INNER_EQUALITY, a, b);
			filters.push_back(std::move(filter));
		}
	};
	add_pair(1);
	add_pair(2);
	idx_t expected = 200000;
	CardinalityStage stage;
	SECTION("A third relation bounds the shared tuple") {
	}
	SECTION("A relation missing a coordinate cannot bound the tuple") {
		stage.deferred_filters.insert(3);
		expected = 2500000;
	}
	SECTION("An ineligible small bound does not suppress an eligible one") {
		stats.push_back(CreateStats(
		    {ColumnBinding(TableIndex(3), ProjectionIndex(0)), ColumnBinding(TableIndex(3), ProjectionIndex(1))},
		    {10, 10}, 10));
		add_pair(3);
		expected = 4000;
	}
	model.BuildEqualityClosure();
	CardinalityEstimator estimator(sets, model);
	estimator.Initialize(stats);
	unordered_set<RelationIndex> relations;
	for (idx_t i = 0; i < stats.size(); i++) {
		relations.insert(RelationIndex(i));
	}
	auto &root = sets.GetJoinRelation(relations);
	auto projected = estimator.ProjectStageStats(root, {}, stage, stats, {}, {});
	REQUIRE(projected);
	REQUIRE(projected->cardinality.GetIndex() == expected);
}

TEST_CASE("Tuple restriction costing removes only common alias dimensions", "[optimizer][relation_statistics]") {
	DuckDB db;
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CREATE TABLE tuple_domains(k INTEGER, x INTEGER)"));
	connection.BeginTransaction();
	string input_query = "SELECT k a,k b FROM tuple_domains";
	string key_query = input_query;
	bool common_alias = true;
	idx_t input_rows = 100;
	idx_t key_rows = 4;
	idx_t key_domain = 2;
	SECTION("Projection aliases in both inputs") {
	}
	SECTION("Equality aliases in both inputs") {
		input_query = "SELECT l.k a,r.k b FROM tuple_domains l JOIN tuple_domains r ON l.k=r.k";
		key_query = input_query;
	}
	SECTION("Only input keys are aliases") {
		key_query = "SELECT k a,x b FROM tuple_domains";
		common_alias = false;
	}
	SECTION("Only demand keys are aliases") {
		input_query = "SELECT k a,x b FROM tuple_domains";
		common_alias = false;
	}
	SECTION("Current rows do not cap the pre-filter total") {
		input_rows = key_rows = key_domain = 1;
	}
	string conditions = "i.a=d.a AND i.b=d.b";
	SECTION("Common classes have different representatives") {
		input_query = "SELECT k a,k b,k c FROM tuple_domains";
		key_query = "SELECT x a,k b,k c FROM tuple_domains";
		conditions += " AND i.c=d.c";
		common_alias = false;
	}
	auto plan = PlanStatisticsQuery(connection, "SELECT * FROM (" + input_query + ") i SEMI JOIN (" + key_query +
	                                                ") d ON " + conditions);
	auto &restriction = plan->children[0]->Cast<LogicalComparisonJoin>();
	vector<idx_t> totals(restriction.conditions.size(), 4);
	auto input = CreateStats(restriction.children[0]->GetColumnBindings(), totals, 100);
	auto keys = CreateStats(restriction.children[1]->GetColumnBindings(), totals, 100);
	// Half of each key domain survives; the totals still describe four values.
	input.cardinality = input_rows;
	input.row_retention = CardinalityValue(input_rows) / CardinalityValue(100);
	input.CapCurrentDomainsToCardinality();
	keys.cardinality = key_rows;
	keys.row_retention = CardinalityValue(key_rows) / CardinalityValue(8);
	for (auto &column : keys.columns) {
		column.current_domain = DistinctCount(key_domain, DistinctCountSource::EXACT);
	}
	RelationStatsExtractor extractor(*connection.context);
	auto estimate = RelationStatisticsHelper::EstimateTupleDomainRestriction(restriction, input, keys, extractor);
	REQUIRE(estimate);
	if (common_alias) {
		REQUIRE(estimate->rows == static_cast<double>(input_rows * key_domain) / 4);
		REQUIRE(estimate->groups == MinValue(estimate->rows, static_cast<double>(key_domain)));
	} else {
		// A one-sided alias still selects tuples from two independent comparison dimensions.
		REQUIRE(estimate->rows > 10);
		REQUIRE(estimate->rows < 25);
	}
	connection.Rollback();
}
