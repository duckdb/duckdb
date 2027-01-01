#include "duckdb/optimizer/nearest_join_top_n.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_nearest_join.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

NearestJoinTopN::NearestJoinTopN(Optimizer &optimizer) : optimizer(optimizer) {
}

bool NearestJoinTopN::CanOptimize(LogicalNearestJoin &join) {
	if (join.children[0]->type != LogicalOperatorType::LOGICAL_DUMMY_SCAN || join.join_type != JoinType::INNER ||
	    join.HasKeys() || join.HasProjectionMap()) {
		return false;
	}
	if (join.nearest_count > NumericCast<idx_t>(NumericLimits<int64_t>::Maximum())) {
		return false;
	}
	unordered_set<TableIndex> left_tables;
	LogicalJoin::GetTableReferences(*join.children[0], left_tables);
	bool references_left = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    join.GetRanking(), [&](const BoundColumnRefExpression &colref) {
		    references_left |= left_tables.count(colref.Binding().table_index) > 0;
	    });
	return !references_left;
}

unique_ptr<LogicalOperator> NearestJoinTopN::Rewrite(LogicalNearestJoin &join, ColumnBindingReplacer &replacer) {
	auto &context = optimizer.context;
	auto &binder = optimizer.binder;

	auto &left = *join.children[0];
	left.ResolveOperatorTypes();
	const auto left_bindings = left.GetColumnBindings();
	const auto left_types = left.types;
	const auto left_count = left_bindings.size();

	auto target = std::move(join.children[1]);
	target->ResolveOperatorTypes();
	const auto target_bindings = target->GetColumnBindings();
	const auto target_types = target->types;
	const auto target_count = target_bindings.size();

	// compute the ranking once per row of the target
	auto ranking = std::move(join.GetRankingMutable());
	const auto ranking_type = ranking->GetReturnType();
	const auto ranked_index = binder.GenerateTableIndex();
	vector<unique_ptr<Expression>> ranked_list;
	for (idx_t i = 0; i < target_count; i++) {
		ranked_list.push_back(make_uniq<BoundColumnRefExpression>(target_types[i], target_bindings[i]));
	}
	ranked_list.push_back(std::move(ranking));
	const ColumnBinding ranking_binding(ranked_index, ProjectionIndex(target_count));
	const auto has_target_cardinality = target->has_estimated_cardinality;
	const auto target_cardinality = target->estimated_cardinality;
	const auto limit_cardinality = MinValue<idx_t>(target_cardinality, join.nearest_count);
	unique_ptr<LogicalOperator> result = make_uniq<LogicalProjection>(ranked_index, std::move(ranked_list));
	result->children.push_back(std::move(target));
	if (has_target_cardinality) {
		result->SetEstimatedCardinality(target_cardinality);
	}

	if (!join.include_null_rankings) {
		auto is_not_null =
		    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
		is_not_null->GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(ranking_type, ranking_binding));
		auto filter = make_uniq<LogicalFilter>(std::move(is_not_null));
		filter->children.push_back(std::move(result));
		if (has_target_cardinality) {
			filter->SetEstimatedCardinality(target_cardinality);
		}
		result = std::move(filter);
	}

	// sort by the collation of the ranking
	unique_ptr<Expression> sort_key = make_uniq<BoundColumnRefExpression>(ranking_type, ranking_binding);
	ExpressionBinder::PushCollation(context, sort_key, ranking_type);
	vector<BoundOrderByNode> orders;
	orders.emplace_back(join.order_type, OrderByNullType::NULLS_LAST, std::move(sort_key));
	auto order = make_uniq<LogicalOrder>(std::move(orders));
	order->children.push_back(std::move(result));
	if (has_target_cardinality) {
		order->SetEstimatedCardinality(target_cardinality);
	}

	auto limit = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(NumericCast<int64_t>(join.nearest_count)),
	                                     BoundLimitNode());
	limit->children.push_back(std::move(order));
	if (has_target_cardinality) {
		limit->SetEstimatedCardinality(limit_cardinality);
	}

	// the columns of the join: the single left row, the target and the ranking if it is output
	const auto output_index = binder.GenerateTableIndex();
	vector<unique_ptr<Expression>> output_list;
	auto add_replacement = [&](const ColumnBinding &old_binding) {
		replacer.replacement_bindings.emplace_back(
		    old_binding, ColumnBinding(output_index, ProjectionIndex(output_list.size() - 1)));
	};
	for (idx_t i = 0; i < left_count; i++) {
		// the dummy scan returns a NULL
		output_list.push_back(make_uniq<BoundConstantExpression>(Value(left_types[i])));
		add_replacement(left_bindings[i]);
	}
	for (idx_t i = 0; i < target_count; i++) {
		output_list.push_back(
		    make_uniq<BoundColumnRefExpression>(target_types[i], ColumnBinding(ranked_index, ProjectionIndex(i))));
		add_replacement(target_bindings[i]);
	}
	if (join.OutputsRanking()) {
		output_list.push_back(make_uniq<BoundColumnRefExpression>(ranking_type, ranking_binding));
		add_replacement(join.GetRankingBinding());
	}
	auto output = make_uniq<LogicalProjection>(output_index, std::move(output_list));
	output->children.push_back(std::move(limit));
	if (has_target_cardinality) {
		output->SetEstimatedCardinality(limit_cardinality);
	}
	return std::move(output);
}

void NearestJoinTopN::VisitOperator(unique_ptr<LogicalOperator> &op, unique_ptr<LogicalOperator> &root) {
	for (auto &child : op->children) {
		VisitOperator(child, root);
	}
	if (op->type != LogicalOperatorType::LOGICAL_NEAREST_JOIN) {
		return;
	}
	auto &join = op->Cast<LogicalNearestJoin>();
	if (!CanOptimize(join)) {
		return;
	}
	ColumnBindingReplacer replacer;
	op = Rewrite(join, replacer);
	// the operators above the join refer to the columns of the target
	replacer.stop_operator = op.get();
	replacer.VisitOperator(*root);
}

void NearestJoinTopN::Optimize(unique_ptr<LogicalOperator> &plan) {
	VisitOperator(plan, plan);
}

} // namespace duckdb
