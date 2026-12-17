#include "duckdb/common/set.hpp"
#include "duckdb/common/sorting/topn_heap.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/join/physical_cross_product.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/projection/physical_unnest.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/aggregate/minmax_n_helpers.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/window/rows_functions.hpp"
#include "duckdb/optimizer/topn_optimizer.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_nearest_join.hpp"

namespace duckdb {

static unique_ptr<Expression> CreateIsNotNull(unique_ptr<Expression> child) {
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	result->GetChildrenMutable().push_back(std::move(child));
	return std::move(result);
}

static unique_ptr<Expression> CreateRowNumber(ClientContext &context) {
	auto row_number = GetBuiltinWindowFunction(context, RowNumberFun::Name, {})->Bind(context);
	D_ASSERT(row_number->GetReturnType() == LogicalType::BIGINT);
	row_number->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
	row_number->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;
	row_number->SetAlias("row_number");
	return std::move(row_number);
}

static unique_ptr<Expression> CreateRowNumberReference(idx_t index) {
	return make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, index);
}

//! One side of a nearest join. Its rows are numbered and kept once, the pairs and the join of the matches scan them.
struct NearestJoinSide {
	//! The side with the row number as its last column
	optional_ptr<PhysicalOperator> input;
	shared_ptr<ColumnDataCollection> rows;
	vector<const_reference<PhysicalOperator>> scans;
	//! The columns of the side that the ranking references
	vector<idx_t> ranking_columns;

	idx_t RowNumberIndex() const {
		return input->GetTypes().size() - 1;
	}
	//! The index of a ranking column in the scan of the ranking columns
	idx_t ScanIndex(idx_t column) const {
		for (idx_t i = 0; i < ranking_columns.size(); i++) {
			if (ranking_columns[i] == column) {
				return 1 + i;
			}
		}
		throw InternalException("Column is not a ranking column of the nearest join");
	}
};

static NearestJoinSide PlanNearestJoinSide(PhysicalPlanGenerator &planner, ClientContext &context,
                                           PhysicalOperator &child, const set<idx_t> &ranking_columns) {
	NearestJoinSide side;
	side.ranking_columns.insert(side.ranking_columns.end(), ranking_columns.begin(), ranking_columns.end());

	// number the rows
	vector<unique_ptr<Expression>> window_select;
	window_select.push_back(CreateRowNumber(context));
	auto input_types = child.GetTypes();
	input_types.push_back(LogicalType::BIGINT);
	auto &window =
	    planner.Make<PhysicalStreamingWindow>(input_types, std::move(window_select), child.estimated_cardinality);
	window.children.push_back(child);
	side.input = window;
	side.rows = make_shared_ptr<ColumnDataCollection>(context, input_types);
	return side;
}

//! Scans the rows of a side: [side, row number]
static PhysicalOperator &ScanNearestJoinSide(PhysicalPlanGenerator &planner, NearestJoinSide &side) {
	auto &scan = planner.Make<PhysicalColumnDataScan>(side.input->GetTypes(), PhysicalOperatorType::CTE_SCAN,
	                                                  side.input->estimated_cardinality, TableIndex());
	scan.Cast<PhysicalColumnDataScan>().collection = side.rows.get();
	side.scans.push_back(scan);
	return scan;
}

//! Scans the columns of a side that the pairs need: [row number, ranking columns, keys]
static PhysicalOperator &ScanNearestJoinRankingColumns(PhysicalPlanGenerator &planner, NearestJoinSide &side,
                                                       vector<unique_ptr<Expression>> keys) {
	auto &scan = ScanNearestJoinSide(planner, side);
	auto &input_types = scan.GetTypes();
	vector<LogicalType> types;
	vector<unique_ptr<Expression>> select_list;
	types.push_back(LogicalType::BIGINT);
	select_list.push_back(CreateRowNumberReference(side.RowNumberIndex()));
	for (auto column : side.ranking_columns) {
		types.push_back(input_types[column]);
		select_list.push_back(make_uniq<BoundReferenceExpression>(input_types[column], column));
	}
	for (auto &key : keys) {
		types.push_back(key->GetReturnType());
		select_list.push_back(std::move(key));
	}
	auto &result =
	    planner.Make<PhysicalProjection>(std::move(types), std::move(select_list), scan.estimated_cardinality);
	result.children.push_back(scan);
	return result;
}

//! Joins the rows of a side to their matches: [side, row number, matches]
static PhysicalOperator &JoinNearestJoinSide(PhysicalPlanGenerator &planner, NearestJoinSide &side,
                                             PhysicalOperator &matches, idx_t row_number_index, JoinType join_type,
                                             idx_t cardinality) {
	auto &scan = ScanNearestJoinSide(planner, side);
	LogicalComparisonJoin join_op(join_type);
	join_op.types = scan.GetTypes();
	auto &match_types = matches.GetTypes();
	join_op.types.insert(join_op.types.end(), match_types.begin(), match_types.end());
	vector<JoinCondition> conditions;
	conditions.emplace_back(CreateRowNumberReference(side.RowNumberIndex()), CreateRowNumberReference(row_number_index),
	                        ExpressionType::COMPARE_EQUAL);
	return planner.Make<PhysicalHashJoin>(join_op, scan, matches, std::move(conditions), join_type, cardinality);
}

//! Keeps the rows of a side while the plan that scans them runs
static PhysicalOperator &MaterializeNearestJoinSide(PhysicalPlanGenerator &planner, NearestJoinSide &side,
                                                    PhysicalOperator &plan, const char *name) {
	auto &result = planner.Make<PhysicalCTE>(Identifier(name), TableIndex(), plan.GetTypes(), *side.input, plan,
	                                         plan.estimated_cardinality);
	auto &cte = result.Cast<PhysicalCTE>();
	cte.working_table = side.rows;
	cte.cte_scans = side.scans;
	return result;
}

//! The ranked pairs of a nearest join: [left row number, right row number, ranking]
static constexpr idx_t PAIR_LEFT_INDEX = 0;
static constexpr idx_t PAIR_RIGHT_INDEX = 1;
static constexpr idx_t PAIR_RANKING_INDEX = 2;

static PhysicalOperator &ProjectNearestJoinMatches(PhysicalPlanGenerator &planner, PhysicalOperator &input,
                                                   idx_t right_index, idx_t cardinality) {
	vector<LogicalType> types {LogicalType::BIGINT, LogicalType::BIGINT};
	vector<unique_ptr<Expression>> select_list;
	select_list.push_back(CreateRowNumberReference(PAIR_LEFT_INDEX));
	select_list.push_back(CreateRowNumberReference(right_index));
	auto &result = planner.Make<PhysicalProjection>(std::move(types), std::move(select_list), cardinality);
	result.children.push_back(input);
	return result;
}

//! Keeps the top-k pairs of every left row with an aggregate
//!
//!	∏ left row number, right row number
//!	|
//!	UNNEST matches
//!	|
//!	Γ left row number; arg_min/max_nulls_last(right row number, ranking, k) AS matches
static PhysicalOperator &PlanAggregateTopK(PhysicalPlanGenerator &planner, ClientContext &context,
                                           LogicalNearestJoin &op, PhysicalOperator &pairs, idx_t cardinality) {
	auto &pair_types = pairs.GetTypes();
	vector<unique_ptr<Expression>> top_k_children;
	top_k_children.push_back(CreateRowNumberReference(PAIR_RIGHT_INDEX));
	top_k_children.push_back(make_uniq<BoundReferenceExpression>(pair_types[PAIR_RANKING_INDEX], PAIR_RANKING_INDEX));
	top_k_children.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(op.nearest_count))));
	auto top_k_name = op.order_type == OrderType::DESCENDING ? "arg_max_nulls_last" : "arg_min_nulls_last";
	vector<LogicalType> top_k_types;
	for (auto &child : top_k_children) {
		top_k_types.push_back(child->GetReturnType());
	}
	auto top_k_function = GetBuiltinAggregateFunction(context, Identifier(top_k_name), top_k_types);
	FunctionBinder function_binder(context);
	auto top_k = function_binder.BindAggregateFunction(top_k_function, std::move(top_k_children));
	const auto matches_type = top_k->GetReturnType();
	D_ASSERT(ListType::GetChildType(matches_type) == LogicalType::BIGINT);

	// project the left row number and the arguments of the aggregate
	vector<LogicalType> args_types;
	vector<unique_ptr<Expression>> args_list;
	args_types.push_back(LogicalType::BIGINT);
	args_list.push_back(CreateRowNumberReference(PAIR_LEFT_INDEX));
	for (auto &child : top_k->Cast<BoundAggregateExpression>().GetChildrenMutable()) {
		const auto child_type = child->GetReturnType();
		args_types.push_back(child_type);
		args_list.push_back(std::move(child));
		child = make_uniq<BoundReferenceExpression>(child_type, args_list.size() - 1);
	}
	auto &args = planner.Make<PhysicalProjection>(args_types, std::move(args_list), cardinality);
	args.children.push_back(pairs);

	vector<LogicalType> aggregate_types {LogicalType::BIGINT, matches_type};
	vector<unique_ptr<Expression>> groups;
	vector<unique_ptr<Expression>> aggregates;
	groups.push_back(CreateRowNumberReference(PAIR_LEFT_INDEX));
	aggregates.push_back(std::move(top_k));
	auto &aggregate = planner.Make<PhysicalHashAggregate>(context, aggregate_types, std::move(aggregates),
	                                                      std::move(groups), op.children[0]->estimated_cardinality);
	aggregate.children.push_back(args);

	vector<unique_ptr<Expression>> unnest_list;
	auto unnest_expr = make_uniq<BoundUnnestExpression>(LogicalType::BIGINT);
	unnest_expr->ChildMutable() = make_uniq<BoundReferenceExpression>(matches_type, 1ULL);
	unnest_list.push_back(std::move(unnest_expr));
	auto unnest_types = aggregate_types;
	unnest_types.push_back(LogicalType::BIGINT);
	auto &unnest = planner.Make<PhysicalUnnest>(unnest_types, std::move(unnest_list), cardinality);
	unnest.children.push_back(aggregate);
	return ProjectNearestJoinMatches(planner, unnest, unnest_types.size() - 1, cardinality);
}

//! Keeps the top-k pairs of every left row by sorting them
//!
//!	∏ left row number, right row number
//!	|
//!	σ rank <= k
//!	|
//!	W row_number() OVER (PARTITION BY left row number ORDER BY ranking NULLS LAST) AS rank
static PhysicalOperator &PlanSortedTopK(PhysicalPlanGenerator &planner, ClientContext &context, LogicalNearestJoin &op,
                                        PhysicalOperator &pairs, idx_t cardinality) {
	// sort by the collation of the ranking
	auto &ranking_type = pairs.GetTypes()[PAIR_RANKING_INDEX];
	unique_ptr<Expression> sort_key = make_uniq<BoundReferenceExpression>(ranking_type, PAIR_RANKING_INDEX);
	ExpressionBinder::PushCollation(context, sort_key, ranking_type);
	vector<LogicalType> keyed_types {LogicalType::BIGINT, LogicalType::BIGINT, sort_key->GetReturnType()};
	vector<unique_ptr<Expression>> keyed_list;
	keyed_list.push_back(CreateRowNumberReference(PAIR_LEFT_INDEX));
	keyed_list.push_back(CreateRowNumberReference(PAIR_RIGHT_INDEX));
	keyed_list.push_back(std::move(sort_key));
	auto &keyed = planner.Make<PhysicalProjection>(keyed_types, std::move(keyed_list), cardinality);
	keyed.children.push_back(pairs);

	auto rank = CreateRowNumber(context);
	auto &rank_window = rank->Cast<BoundWindowExpression>();
	rank_window.PartitionsMutable().push_back(CreateRowNumberReference(PAIR_LEFT_INDEX));
	rank_window.OrderByMutable().emplace_back(
	    op.order_type, OrderByNullType::NULLS_LAST,
	    make_uniq<BoundReferenceExpression>(keyed_types[PAIR_RANKING_INDEX], PAIR_RANKING_INDEX));
	vector<unique_ptr<Expression>> window_select;
	window_select.push_back(std::move(rank));
	auto window_types = keyed_types;
	const auto rank_index = window_types.size();
	window_types.push_back(LogicalType::BIGINT);
	auto &window = planner.Make<PhysicalWindow>(context, window_types, std::move(window_select), cardinality,
	                                            optional_idx(op.nearest_count));
	window.children.push_back(keyed);

	vector<unique_ptr<Expression>> filters;
	auto nearest_count = make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(op.nearest_count)));
	filters.push_back(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_LESSTHANOREQUALTO, CreateRowNumberReference(rank_index), std::move(nearest_count)));
	auto &filter = planner.Make<PhysicalFilter>(window_types, std::move(filters), cardinality);
	filter.children.push_back(window);
	return ProjectNearestJoinMatches(planner, filter, PAIR_RIGHT_INDEX, cardinality);
}

//! Ranks the right side once, for a left side of a single row that the ranking does not reference
//!
//!	∏ left, right(, ranking)
//!	|
//!	× ── L
//!	|
//!	TOP N ranking NULLS LAST, k
//!	|
//!	σ ranking IS NOT NULL
//!	|
//!	∏ right, ranking ── R
// a single left row that the ranking does not reference only needs the top-k rows of the right side
static bool IsSingleRowNearestJoin(LogicalNearestJoin &op) {
	if (op.children[0]->type != LogicalOperatorType::LOGICAL_DUMMY_SCAN || op.join_type != JoinType::INNER ||
	    op.HasKeys()) {
		return false;
	}
	const auto left_count = op.children[0]->types.size();
	bool references_left = false;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    op.GetRanking(), [&](const BoundReferenceExpression &ref) { references_left |= ref.Index() < left_count; });
	return !references_left && TopNHeap::CanOptimize(op.nearest_count, op.children[1]->estimated_cardinality);
}

// lets the scans of the target skip rows that cannot be among the top-k, if the ranking is a column of the target
static shared_ptr<DynamicFilterData> PushNearestDynamicFilter(ClientContext &context, LogicalNearestJoin &op) {
	auto &ranking = op.GetRanking();
	auto &type = ranking.GetReturnType();
	if (ranking.GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return nullptr;
	}
	if (!TypeIsNumeric(type.InternalType()) && type.id() != LogicalTypeId::VARCHAR) {
		return nullptr;
	}
	auto sort_key = ranking.Copy();
	ExpressionBinder::PushCollation(context, sort_key, type);
	if (sort_key->GetExpressionClass() != ExpressionClass::BOUND_REF) {
		// the sort order is not the order of the column
		return nullptr;
	}
	const auto left_count = op.children[0]->types.size();
	const auto bindings = op.children[1]->GetColumnBindings();
	const auto &binding = bindings[ranking.Cast<BoundReferenceExpression>().Index() - left_count];
	const auto comparison_type =
	    op.order_type == OrderType::ASCENDING ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_GREATERTHAN;
	return TopN::PushDynamicFilterIntoScans(context, *op.children[1], binding, type, false, comparison_type);
}

static PhysicalOperator &PlanSingleRowNearestJoin(PhysicalPlanGenerator &planner, ClientContext &context,
                                                  LogicalNearestJoin &op, PhysicalOperator &left,
                                                  PhysicalOperator &right,
                                                  shared_ptr<DynamicFilterData> dynamic_filter) {
	const auto left_types = left.GetTypes();
	const auto right_types = right.GetTypes();
	const auto left_count = left_types.size();
	const auto right_count = right_types.size();
	const auto cardinality = op.estimated_cardinality;

	auto ranking = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
	    op.GetRanking().Copy(),
	    [&](const BoundReferenceExpression &ref) { return ref.WithIndex(ref.Index() - left_count); });
	const auto ranking_type = ranking->GetReturnType();
	auto ranked_types = right_types;
	ranked_types.push_back(ranking_type);
	vector<unique_ptr<Expression>> ranked_list;
	for (idx_t i = 0; i < right_count; i++) {
		ranked_list.push_back(make_uniq<BoundReferenceExpression>(right_types[i], i));
	}
	ranked_list.push_back(std::move(ranking));
	reference<PhysicalOperator> ranked =
	    planner.Make<PhysicalProjection>(ranked_types, std::move(ranked_list), right.estimated_cardinality);
	ranked.get().children.push_back(right);

	if (!op.include_null_rankings) {
		vector<unique_ptr<Expression>> filters;
		filters.push_back(CreateIsNotNull(make_uniq<BoundReferenceExpression>(ranking_type, right_count)));
		auto &filter = planner.Make<PhysicalFilter>(ranked_types, std::move(filters), right.estimated_cardinality);
		filter.children.push_back(ranked);
		ranked = filter;
	}

	// sort by the collation of the ranking
	unique_ptr<Expression> sort_key = make_uniq<BoundReferenceExpression>(ranking_type, right_count);
	ExpressionBinder::PushCollation(context, sort_key, ranking_type);
	vector<BoundOrderByNode> orders;
	orders.emplace_back(op.order_type, OrderByNullType::NULLS_LAST, std::move(sort_key));
	auto &top_n = planner.Make<PhysicalTopN>(context, ranked_types, std::move(orders), op.nearest_count, 0ULL,
	                                         std::move(dynamic_filter), cardinality);
	top_n.children.push_back(ranked);

	auto product_types = left_types;
	product_types.insert(product_types.end(), ranked_types.begin(), ranked_types.end());
	auto &product = planner.Make<PhysicalCrossProduct>(product_types, left, top_n, cardinality);

	const auto result_count = left_count + right_count + (op.OutputsRanking() ? 1 : 0);
	vector<LogicalType> result_types;
	vector<unique_ptr<Expression>> result_list;
	for (idx_t i = 0; i < result_count; i++) {
		result_types.push_back(product_types[i]);
		result_list.push_back(make_uniq<BoundReferenceExpression>(product_types[i], i));
	}
	auto &result = planner.Make<PhysicalProjection>(std::move(result_types), std::move(result_list), cardinality);
	result.children.push_back(product);
	return result;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalNearestJoin &op) {
	// Brute-force fallback: rank all pairs and keep the top-k right rows of every left row.
	// The pairs only hold row numbers and the columns of the ranking, the matches are joined back to both sides.
	//
	//		 CTE R = W(row number) ── R
	//		 CTE L = W(row number) ── L
	//		 |
	//		 ∏ left, right, ranking
	//		 |
	//		 ⨝ left row number (INNER or LEFT)
	//		 ├── scan of L
	//		 └── ⨝ right row number
	//		     ├── scan of R
	//		     └── top-k per left row number: aggregate, or sort if k is too large for the aggregate
	//		         |
	//		         σ ranking IS NOT NULL
	//		         |
	//		         ∏ left row number, right row number, ranking
	//		         |
	//		         × ── ranking columns of L, ranking columns of R (joined on the keys, if any)
	D_ASSERT(op.children.size() == 2);
	D_ASSERT(op.join_type == JoinType::INNER || op.join_type == JoinType::LEFT);

	// the dynamic filter has to be pushed into the target before it is planned
	const auto single_row = IsSingleRowNearestJoin(op);
	auto dynamic_filter = single_row ? PushNearestDynamicFilter(context, op) : nullptr;

	auto &left = CreatePlanRecursive(*op.children[0]);
	auto &right = CreatePlanRecursive(*op.children[1]);
	if (single_row) {
		return PlanSingleRowNearestJoin(*this, context, op, left, right, std::move(dynamic_filter));
	}
	// use the types of the planned children, planning can change them
	const auto left_types = left.GetTypes();
	const auto right_types = right.GetTypes();
	const auto left_count = left_types.size();
	const auto right_count = right_types.size();
	const auto cardinality = op.estimated_cardinality;

	set<idx_t> left_ranking_columns;
	set<idx_t> right_ranking_columns;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(
	    op.GetRanking(), [&](const BoundReferenceExpression &ref) {
		    if (ref.Index() < left_count) {
			    left_ranking_columns.insert(ref.Index());
		    } else {
			    right_ranking_columns.insert(ref.Index() - left_count);
		    }
	    });
	auto left_side = PlanNearestJoinSide(*this, context, left, left_ranking_columns);
	auto right_side = PlanNearestJoinSide(*this, context, right, right_ranking_columns);

	// the keys of a side refer to the columns of that side
	vector<unique_ptr<Expression>> left_keys;
	vector<unique_ptr<Expression>> right_keys;
	for (idx_t i = 0; i < op.KeyCount(); i++) {
		left_keys.push_back(op.GetLeftKey(i).Copy());
		right_keys.push_back(ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
		    op.GetRightKey(i).Copy(),
		    [&](const BoundReferenceExpression &ref) { return ref.WithIndex(ref.Index() - left_count); }));
	}
	const auto left_key_offset = 1 + left_side.ranking_columns.size();
	const auto right_key_offset = 1 + right_side.ranking_columns.size();

	// pair the rows that agree on the keys, the smaller side is kept
	const bool build_left = left.estimated_cardinality < right.estimated_cardinality;
	auto &left_pairs = ScanNearestJoinRankingColumns(*this, left_side, std::move(left_keys));
	auto &right_pairs = ScanNearestJoinRankingColumns(*this, right_side, std::move(right_keys));
	auto &probe = build_left ? right_pairs : left_pairs;
	auto &build = build_left ? left_pairs : right_pairs;
	auto product_types = probe.GetTypes();
	const auto build_offset = product_types.size();
	product_types.insert(product_types.end(), build.GetTypes().begin(), build.GetTypes().end());
	const auto left_offset = build_left ? build_offset : 0;
	const auto right_offset = build_left ? 0 : build_offset;
	optional_ptr<PhysicalOperator> product;
	if (op.HasKeys()) {
		const auto probe_key_offset = build_left ? right_key_offset : left_key_offset;
		const auto build_key_offset = build_left ? left_key_offset : right_key_offset;
		LogicalComparisonJoin join_op(JoinType::INNER);
		join_op.types = product_types;
		vector<JoinCondition> conditions;
		for (idx_t i = 0; i < op.KeyCount(); i++) {
			auto &key_type = probe.GetTypes()[probe_key_offset + i];
			conditions.emplace_back(make_uniq<BoundReferenceExpression>(key_type, probe_key_offset + i),
			                        make_uniq<BoundReferenceExpression>(key_type, build_key_offset + i),
			                        ExpressionType::COMPARE_NOT_DISTINCT_FROM);
		}
		product = Make<PhysicalHashJoin>(join_op, probe, build, std::move(conditions), JoinType::INNER, cardinality);
	} else {
		product = Make<PhysicalCrossProduct>(product_types, probe, build, cardinality);
	}

	// rank the pairs, the ranking refers to [left, right]
	auto ranking = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
	    op.GetRanking().Copy(), [&](const BoundReferenceExpression &ref) {
		    if (ref.Index() < left_count) {
			    return ref.WithIndex(left_offset + left_side.ScanIndex(ref.Index()));
		    }
		    return ref.WithIndex(right_offset + right_side.ScanIndex(ref.Index() - left_count));
	    });
	vector<LogicalType> pair_types {LogicalType::BIGINT, LogicalType::BIGINT, ranking->GetReturnType()};
	vector<unique_ptr<Expression>> pair_list;
	pair_list.push_back(CreateRowNumberReference(left_offset));
	pair_list.push_back(CreateRowNumberReference(right_offset));
	pair_list.push_back(std::move(ranking));
	reference<PhysicalOperator> pairs = Make<PhysicalProjection>(pair_types, std::move(pair_list), cardinality);
	pairs.get().children.push_back(*product);

	// right rows with a NULL ranking only match if include_null_rankings is set
	if (!op.include_null_rankings) {
		vector<unique_ptr<Expression>> filters;
		filters.push_back(
		    CreateIsNotNull(make_uniq<BoundReferenceExpression>(pair_types[PAIR_RANKING_INDEX], PAIR_RANKING_INDEX)));
		auto &filter = Make<PhysicalFilter>(pair_types, std::move(filters), cardinality);
		filter.children.push_back(pairs);
		pairs = filter;
	}

	// the aggregate limits k
	auto &matches = op.nearest_count < NumericCast<idx_t>(MIN_MAX_N_MAX_VALUE)
	                    ? PlanAggregateTopK(*this, context, op, pairs, cardinality)
	                    : PlanSortedTopK(*this, context, op, pairs, cardinality);

	// join the matches back: [right, right row number, left row number, right row number]
	auto &right_matches =
	    JoinNearestJoinSide(*this, right_side, matches, PAIR_RIGHT_INDEX, JoinType::INNER, cardinality);
	// [left, left row number, right, right row number, left row number, right row number]
	const auto right_offset_in_join = left_count + 1;
	const auto match_index = right_offset_in_join + right_count + 1 + PAIR_LEFT_INDEX;
	auto &joined = JoinNearestJoinSide(*this, left_side, right_matches, right_count + 1 + PAIR_LEFT_INDEX, op.join_type,
	                                   cardinality);

	vector<LogicalType> result_types;
	vector<unique_ptr<Expression>> result_list;
	for (idx_t i = 0; i < left_count; i++) {
		result_types.push_back(left_types[i]);
		result_list.push_back(make_uniq<BoundReferenceExpression>(left_types[i], i));
	}
	for (idx_t i = 0; i < right_count; i++) {
		result_types.push_back(right_types[i]);
		result_list.push_back(make_uniq<BoundReferenceExpression>(right_types[i], right_offset_in_join + i));
	}
	if (op.OutputsRanking()) {
		auto result_ranking = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
		    std::move(op.GetRankingMutable()), [&](const BoundReferenceExpression &ref) {
			    if (ref.Index() < left_count) {
				    return ref.Copy();
			    }
			    return ref.WithIndex(right_offset_in_join + ref.Index() - left_count);
		    });
		if (op.join_type == JoinType::LEFT) {
			// the ranking is not evaluated for left rows without a match
			auto null_ranking = make_uniq<BoundConstantExpression>(Value(result_ranking->GetReturnType()));
			result_ranking = make_uniq<BoundCaseExpression>(CreateIsNotNull(CreateRowNumberReference(match_index)),
			                                                std::move(result_ranking), std::move(null_ranking));
		}
		result_types.push_back(result_ranking->GetReturnType());
		result_list.push_back(std::move(result_ranking));
	}
	auto &result = Make<PhysicalProjection>(std::move(result_types), std::move(result_list), cardinality);
	result.children.push_back(joined);
	auto &left_rows = MaterializeNearestJoinSide(*this, left_side, result, "nearest_join_left");
	return MaterializeNearestJoinSide(*this, right_side, left_rows, "nearest_join_right");
}

} // namespace duckdb
