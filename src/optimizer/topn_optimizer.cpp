#include "duckdb/optimizer/topn_optimizer.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/sorting/topn_heap.hpp"

namespace duckdb {

TopN::TopN(ClientContext &context_p) : context(context_p) {
}

bool TopN::CanOptimize(LogicalOperator &op, optional_ptr<ClientContext> context) {
	if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
		auto &limit = op.Cast<LogicalLimit>();

		if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) {
			// we need LIMIT to be present AND be a constant value for us to be able to use Top-N
			return false;
		}
		if (limit.offset_val.Type() == LimitNodeType::EXPRESSION_VALUE) {
			// we need offset to be either not set (i.e. limit without offset) OR have offset be
			return false;
		}

		auto child_op = op.children[0].get();
		if (context) {
			// estimate child cardinality if the context is available
			child_op->EstimateCardinality(*context);
		}

		if (child_op->has_estimated_cardinality) {
			// only check if we should switch to full sorting if we have estimated cardinality
			auto constant_limit = limit.limit_val.GetConstantValue();
			if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
				constant_limit += limit.offset_val.GetConstantValue();
			}
			if (!TopNHeap::CanOptimize(constant_limit, child_op->estimated_cardinality)) {
				return false;
			}
		}

		while (child_op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			D_ASSERT(!child_op->children.empty());
			child_op = child_op->children[0].get();
		}

		return child_op->type == LogicalOperatorType::LOGICAL_ORDER_BY;
	}
	return false;
}

shared_ptr<DynamicFilterData> TopN::PushDynamicFilterIntoScans(ClientContext &context, LogicalOperator &child,
                                                               ColumnBinding binding, const LogicalType &type,
                                                               bool nulls_first, ExpressionType comparison_type) {
	vector<JoinFilterPushdownBinding> columns;
	JoinFilterPushdownBinding column;
	column.probe_column_index = binding;
	columns.push_back(std::move(column));
	vector<PushdownFilterTarget> pushdown_targets;
	JoinFilterPushdownOptimizer::GetPushdownFilterTargets(child, columns, pushdown_targets);
	if (pushdown_targets.empty()) {
		// no pushdown targets
		return nullptr;
	}
	for (auto &target : pushdown_targets) {
		auto &pushed_column = target.columns[0];
		if (pushed_column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION ||
		    RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(pushed_column) ||
		    RuntimeFilterCastUtil::GetRuntimeFilterInputType(pushed_column, type) != type) {
			// the pushed expression cannot be reconstructed on top of the raw scan value in the sort
			// key's type (e.g. a non-integral cast or a VARIANT in between), or the cast chain is not
			// order-preserving (an explicit TRY_CAST, or a cast that can throw) - bail out
			return nullptr;
		}
		bool preserves_cast_errors = false;
		RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(context, pushed_column, preserves_cast_errors);
		if (preserves_cast_errors) {
			// the reconstructed expression can raise an error for a row that the filter would otherwise skip
			return nullptr;
		}
	}
	// found pushdown targets! generate dynamic filters
	Value minimum_value = type.InternalType() == PhysicalType::VARCHAR ? Value("") : Value::MinimumValue(type);
	auto filter_data = make_shared_ptr<DynamicFilterData>(comparison_type, std::move(minimum_value));

	for (auto &target : pushdown_targets) {
		auto &get = target.get;
		D_ASSERT(target.columns.size() == 1);
		auto &pushed_column = target.columns[0];
		auto col_binding = pushed_column.probe_column_index;

		// reconstruct the sort key on top of the raw scan column (an order-preserving cast chain,
		// possibly empty), and evaluate the dynamic filter on the reconstructed value so the boundary
		// constant - which is built in the sort key's type - is compared against values in that same
		// type
		bool preserves_cast_errors = false;
		auto filter_input =
		    RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(context, pushed_column, preserves_cast_errors);
		D_ASSERT(filter_input->GetReturnType() == type);
		D_ASSERT(!preserves_cast_errors);

		// create the actual dynamic filter
		auto pushed_expr = CreateDynamicFilterExpression(filter_data, type, filter_input->Copy());
		if (nulls_first) {
			// rows whose sort key evaluates to NULL must not be dropped by the filter: with
			// NULLS FIRST they can be part of the top-N
			auto or_filter = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
			auto is_null =
			    ExpressionFilter::CreateNullCheckExpression(std::move(filter_input), ExpressionType::OPERATOR_IS_NULL);
			or_filter->GetChildrenMutable().push_back(std::move(is_null));
			or_filter->GetChildrenMutable().push_back(std::move(pushed_expr));
			pushed_expr = std::move(or_filter);
		}

		// push the filter into the table scan
		get.table_filters.PushFilter(col_binding.column_index,
		                             make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
		                                 std::move(pushed_expr), pushed_column.storage_type)));
	}
	return filter_data;
}

void TopN::PushdownDynamicFilters(LogicalTopN &op) {
	// pushdown dynamic filters through the Top-N operator
	bool nulls_first = op.orders[0].null_order == OrderByNullType::NULLS_FIRST;
	auto &type = op.orders[0].expression->GetReturnType();
	if (!TypeIsNumeric(type.InternalType()) && type.id() != LogicalTypeId::VARCHAR) {
		// only supported for numeric and varchar types
		return;
	}
	if (op.orders[0].expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		// we can only pushdown on ORDER BY [col] currently
		return;
	}
	if (op.dynamic_filter) {
		// dynamic filter is already set
		return;
	}
	auto &colref = op.orders[0].expression->Cast<BoundColumnRefExpression>();
	ExpressionType comparison_type;
	if (op.orders[0].type == OrderType::ASCENDING) {
		// for ascending order, we want the lowest N elements, so we filter on C <= [boundary]
		// if we only have a single order clause, we can filter on C < boundary
		comparison_type =
		    op.orders.size() == 1 ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_LESSTHANOREQUALTO;
	} else {
		// for descending order, we want the highest N elements, so we filter on C >= [boundary]
		// if we only have a single order clause, we can filter on C > boundary
		comparison_type =
		    op.orders.size() == 1 ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	}
	// put the filter into the Top-N clause
	op.dynamic_filter =
	    PushDynamicFilterIntoScans(context, *op.children[0], colref.Binding(), type, nulls_first, comparison_type);
}

// Return true if skipping this expression on discarded rows cannot hide errors or change side effects.
static bool CanSkipJoinExpression(const Expression &expression) {
	return DomainExpression::DirectColumn(expression) ||
	       DomainExpression::IsSafe(expression, DomainExpressionScope::NAMED_COLUMNS_ONLY);
}

// Check both join inputs because changing the build side can skip work on either side.
static bool IsJoinInputSafeForTopNPushdown(const LogicalOperator &input) {
	switch (input.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		const auto &scan = input.Cast<LogicalGet>();
		return scan.GetTable() && !scan.has_pushed_projection && !scan.extra_info.sample_options &&
		       scan.children.empty() && scan.CanReorderFilters();
	}
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		for (const auto &expression : input.expressions) {
			if (!CanSkipJoinExpression(*expression)) {
				return false;
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_UNION:
		if (!input.Cast<LogicalSetOperation>().setop_all) {
			return false;
		}
		break;
	default:
		return false;
	}
	for (const auto &child : input.children) {
		if (!IsJoinInputSafeForTopNPushdown(*child)) {
			return false;
		}
	}
	return true;
}

// Add a Top-N before the outer join when we can safely reduce the number of rows it processes.
// Use the row estimates and settings from context to decide whether to change the plan in place.
static void TryAddTopNBelowOuterJoin(ClientContext &context, LogicalTopN &final_topn) {
	// Check LIMIT and OFFSET before adding them to avoid overflow. Skip offsets adjusted by row group pruning.
	if (!final_topn.limit || final_topn.limit > TopNHeap::SMALL_TOP_N_THRESHOLD ||
	    final_topn.offset > TopNHeap::SMALL_TOP_N_THRESHOLD - final_topn.limit ||
	    final_topn.unpruned_offset.IsValid()) {
		return;
	}
	auto &topn_child = *final_topn.children[0];
	if (topn_child.type != LogicalOperatorType::LOGICAL_PROJECTION ||
	    topn_child.children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	const auto &projection = topn_child.Cast<LogicalProjection>();
	auto &join = topn_child.children[0]->Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) {
		return;
	}

	// Every row on the preserved side produces at least one result, even without a match.
	auto &preserved_input = join.children[join.join_type == JoinType::LEFT ? 0 : 1];
	// Filters keep the scan's column bindings. Leave them below the new Top-N so they run first.
	optional_ptr<const LogicalOperator> preserved_scan = *preserved_input;
	while (preserved_scan->type == LogicalOperatorType::LOGICAL_FILTER) {
		preserved_scan = *preserved_scan->children[0];
	}
	const auto input_limit = final_topn.limit + final_topn.offset;
	// Only pay for a second Top-N when it keeps at most 1% of the estimated scan rows.
	if (preserved_scan->type != LogicalOperatorType::LOGICAL_GET ||
	    input_limit > preserved_input->EstimateCardinality(context) / 100) {
		return;
	}

	// Limiting the input could skip a failing cast in a join key or a volatile expression in the projection.
	for (const auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    !CanSkipJoinExpression(condition.GetLHS()) || !CanSkipJoinExpression(condition.GetRHS())) {
			return;
		}
	}
	for (const auto &projected_expression : projection.expressions) {
		if (!CanSkipJoinExpression(*projected_expression)) {
			return;
		}
	}

	// Resolve each ORDER BY key through the projection. All keys must come from the preserved scan.
	const auto preserved_table_index = preserved_scan->Cast<LogicalGet>().table_index;
	vector<BoundOrderByNode> input_sort_keys;
	for (const auto &sort_key : final_topn.orders) {
		auto projected_column = DomainExpression::DirectColumn(*sort_key.expression);
		if (!projected_column) {
			return;
		}
		auto source_column = DomainExpression::DirectColumn(projection.GetExpression(projected_column->Binding()));
		if (!source_column || source_column->Binding().table_index != preserved_table_index) {
			return;
		}
		input_sort_keys.emplace_back(sort_key.type, sort_key.null_order, source_column->Copy());
	}
	if (!IsJoinInputSafeForTopNPushdown(*join.children[0]) || !IsJoinInputSafeForTopNPushdown(*join.children[1])) {
		return;
	}

	// Keep the best LIMIT + OFFSET rows. Each yields at least one result with the same sort keys.
	// One row can have multiple matches, so apply the final LIMIT and OFFSET after the join.
	auto input_topn = make_uniq<LogicalTopN>(std::move(input_sort_keys), input_limit, 0);
	input_topn->SetEstimatedCardinality(input_limit);
	input_topn->AddChild(std::move(preserved_input));
	preserved_input = std::move(input_topn);

	// Build/probe selection ran before Top-N and may now prefer building on the preserved side.
	if (!Optimizer::OptimizerDisabled(context, OptimizerType::BUILD_SIDE_PROBE_SIDE)) {
		BuildProbeSideOptimizer(context, join).VisitOperator(join);
	}
}

unique_ptr<LogicalOperator> TopN::Optimize(unique_ptr<LogicalOperator> op) {
	if (CanOptimize(*op, &context)) {
		vector<unique_ptr<LogicalOperator>> projections;

		// traverse operator tree and collect all projection nodes until we reach
		// the order by operator

		auto child = std::move(op->children[0]);
		// collect all projections until we get to the order by
		while (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			D_ASSERT(!child->children.empty());
			auto tmp = std::move(child->children[0]);
			projections.push_back(std::move(child));
			child = std::move(tmp);
		}
		D_ASSERT(child->type == LogicalOperatorType::LOGICAL_ORDER_BY);
		auto &order_by = child->Cast<LogicalOrder>();

		// Move order by operator into children of limit operator
		op->children[0] = std::move(child);

		auto &limit = op->Cast<LogicalLimit>();
		auto limit_val = limit.limit_val.GetConstantValue();
		idx_t offset_val = 0;
		if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			offset_val = limit.offset_val.GetConstantValue();
		}
		auto topn = make_uniq<LogicalTopN>(std::move(order_by.orders), limit_val, offset_val);
		topn->unpruned_offset = limit.unpruned_offset;
		topn->AddChild(std::move(order_by.children[0]));
		auto cardinality = limit_val;
		if (topn->children[0]->has_estimated_cardinality && topn->children[0]->estimated_cardinality < limit_val) {
			cardinality = topn->children[0]->estimated_cardinality;
		}
		topn->SetEstimatedCardinality(cardinality);
		TryAddTopNBelowOuterJoin(context, *topn);
		op = std::move(topn);

		// reconstruct all projection nodes above limit operator
		while (!projections.empty()) {
			auto node = std::move(projections.back());
			node->children[0] = std::move(op);
			op = std::move(node);
			projections.pop_back();
		}
	}
	if (op->type == LogicalOperatorType::LOGICAL_TOP_N) {
		PushdownDynamicFilters(op->Cast<LogicalTopN>());
	}

	for (auto &child : op->children) {
		child = Optimize(std::move(child));
	}
	return op;
}

} // namespace duckdb
