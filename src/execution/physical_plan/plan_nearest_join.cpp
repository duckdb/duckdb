#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/join/physical_blockwise_nl_join.hpp"
#include "duckdb/execution/operator/join/physical_cross_product.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/projection/physical_unnest.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/aggregate/minmax_n_helpers.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/window/rows_functions.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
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

//! Whether a top-k aggregate can return the matches. The aggregate limits k, and it stores the matches as sort keys,
//! which do not keep the sign of a floating point zero.
static bool CanAggregateMatches(idx_t nearest_count, const vector<LogicalType> &match_types) {
	if (nearest_count >= NumericCast<idx_t>(MIN_MAX_N_MAX_VALUE)) {
		return false;
	}
	for (auto &type : match_types) {
		if (TypeVisitor::Contains(type, LogicalTypeId::FLOAT) || TypeVisitor::Contains(type, LogicalTypeId::DOUBLE)) {
			return false;
		}
	}
	return true;
}

//! The ranked pairs of a nearest join: [pk, left, right, ranking]
struct NearestJoinPairs {
	vector<LogicalType> types;
	idx_t left_count;
	idx_t right_count;
	//! Whether the ranking is returned as the last column of a match, after the right columns
	bool output_ranking;
	idx_t cardinality;

	idx_t PkIndex() const {
		return 0;
	}
	idx_t LeftIndex(idx_t left_column) const {
		return 1 + left_column;
	}
	idx_t RankingIndex() const {
		return LeftIndex(left_count) + right_count;
	}
	idx_t MatchCount() const {
		return right_count + (output_ranking ? 1 : 0);
	}
	idx_t MatchIndex(idx_t match_column) const {
		return LeftIndex(left_count) + match_column;
	}
	unique_ptr<Expression> Reference(idx_t index) const {
		return make_uniq<BoundReferenceExpression>(types[index], index);
	}
};

//! Keeps the top-k pairs of every left row with an aggregate
//!
//!	∏ left, match
//!	|
//!	UNNEST matches
//!	|
//!	Γ pk; first(left), arg_min/max_nulls_last(struct_pack(match), ranking, k) AS matches
//!	|
//!	∏ pk, left, struct_pack(match), ranking, k
static PhysicalOperator &PlanAggregateTopK(PhysicalPlanGenerator &planner, ClientContext &context,
                                           LogicalNearestJoin &op, PhysicalOperator &input,
                                           const NearestJoinPairs &pairs) {
	const auto pk_type = pairs.types[pairs.PkIndex()];
	const auto left_count = pairs.left_count;
	FunctionBinder function_binder(context);

	// bind the aggregate computing the matches of every left row
	unique_ptr<Expression> match;
	const auto match_count = pairs.MatchCount();
	if (match_count == 0) {
		match = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
	} else {
		vector<unique_ptr<Expression>> struct_children;
		for (idx_t i = 0; i < match_count; i++) {
			auto child = pairs.Reference(pairs.MatchIndex(i));
			child->SetAlias(Identifier(StringUtil::Format("c%llu", i)));
			struct_children.push_back(std::move(child));
		}
		match = BindBuiltinScalarFunction(context, Identifier("struct_pack"), std::move(struct_children));
	}
	const auto match_type = match->GetReturnType();
	vector<unique_ptr<Expression>> top_k_children;
	top_k_children.push_back(std::move(match));
	top_k_children.push_back(pairs.Reference(pairs.RankingIndex()));
	top_k_children.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(op.nearest_count))));
	auto top_k_name = op.order_type == OrderType::DESCENDING ? "arg_max_nulls_last" : "arg_min_nulls_last";
	vector<LogicalType> top_k_types;
	for (auto &child : top_k_children) {
		top_k_types.push_back(child->GetReturnType());
	}
	auto top_k_function = GetBuiltinAggregateFunction(context, Identifier(top_k_name), top_k_types);
	auto top_k = function_binder.BindAggregateFunction(top_k_function, std::move(top_k_children));
	const auto matches_type = top_k->GetReturnType();
	D_ASSERT(ListType::GetChildType(matches_type) == match_type);

	// project the pk, the left columns and the arguments of the aggregate
	vector<LogicalType> args_types;
	vector<unique_ptr<Expression>> args_list;
	for (idx_t i = 0; i < pairs.LeftIndex(left_count); i++) {
		args_types.push_back(pairs.types[i]);
		args_list.push_back(pairs.Reference(i));
	}
	for (auto &child : top_k->Cast<BoundAggregateExpression>().GetChildrenMutable()) {
		const auto child_type = child->GetReturnType();
		args_types.push_back(child_type);
		args_list.push_back(std::move(child));
		child = make_uniq<BoundReferenceExpression>(child_type, args_list.size() - 1);
	}
	auto &args = planner.Make<PhysicalProjection>(args_types, std::move(args_list), pairs.cardinality);
	args.children.push_back(input);

	// aggregate per left row
	vector<LogicalType> aggregate_types;
	vector<unique_ptr<Expression>> groups;
	vector<unique_ptr<Expression>> aggregates;
	aggregate_types.push_back(pk_type);
	groups.push_back(make_uniq<BoundReferenceExpression>(pk_type, pairs.PkIndex()));
	for (idx_t i = 0; i < left_count; i++) {
		auto &left_type = pairs.types[pairs.LeftIndex(i)];
		vector<unique_ptr<Expression>> first_children;
		first_children.push_back(pairs.Reference(pairs.LeftIndex(i)));
		auto first =
		    GetBuiltinAggregateFunction(context, FirstFun::Name, {left_type})->Bind(context, std::move(first_children));
		D_ASSERT(first->GetReturnType() == left_type);
		aggregate_types.push_back(left_type);
		aggregates.push_back(std::move(first));
	}
	aggregate_types.push_back(matches_type);
	aggregates.push_back(std::move(top_k));
	auto &aggregate = planner.Make<PhysicalHashAggregate>(context, aggregate_types, std::move(aggregates),
	                                                      std::move(groups), op.children[0]->estimated_cardinality);
	aggregate.children.push_back(args);

	// unnest the matches
	const auto matches_index = aggregate_types.size() - 1;
	vector<unique_ptr<Expression>> unnest_list;
	auto unnest_expr = make_uniq<BoundUnnestExpression>(match_type);
	unnest_expr->ChildMutable() = make_uniq<BoundReferenceExpression>(matches_type, matches_index);
	unnest_list.push_back(std::move(unnest_expr));
	auto unnest_types = aggregate_types;
	unnest_types.push_back(match_type);
	auto &unnest = planner.Make<PhysicalUnnest>(unnest_types, std::move(unnest_list), pairs.cardinality);
	unnest.children.push_back(aggregate);

	// project the left columns and the fields of the matches
	const auto match_index = unnest_types.size() - 1;
	vector<LogicalType> result_types;
	vector<unique_ptr<Expression>> result_list;
	for (idx_t i = 0; i < left_count; i++) {
		result_types.push_back(aggregate_types[pairs.LeftIndex(i)]);
		result_list.push_back(make_uniq<BoundReferenceExpression>(result_types.back(), pairs.LeftIndex(i)));
	}
	if (match_count > 0) {
		auto struct_extract =
		    GetBuiltinScalarFunction(context, Identifier("struct_extract"), {match_type, LogicalType::VARCHAR});
		auto &fields = StructType::GetChildTypes(match_type);
		D_ASSERT(fields.size() == match_count);
		for (idx_t i = 0; i < match_count; i++) {
			vector<unique_ptr<Expression>> extract_children;
			extract_children.push_back(make_uniq<BoundReferenceExpression>(match_type, match_index));
			extract_children.push_back(make_uniq<BoundConstantExpression>(Value(fields[i].first)));
			auto field = function_binder.BindScalarFunction(struct_extract, std::move(extract_children));
			result_types.push_back(field->GetReturnType());
			result_list.push_back(std::move(field));
		}
	}
	auto &result = planner.Make<PhysicalProjection>(std::move(result_types), std::move(result_list), pairs.cardinality);
	result.children.push_back(unnest);
	return result;
}

//! Keeps the top-k pairs of every left row by sorting them
//!
//!	∏ left, match
//!	|
//!	σ rank <= k
//!	|
//!	W row_number() OVER (PARTITION BY pk ORDER BY ranking NULLS LAST) AS rank
static PhysicalOperator &PlanSortedTopK(PhysicalPlanGenerator &planner, ClientContext &context, LogicalNearestJoin &op,
                                        PhysicalOperator &input, const NearestJoinPairs &pairs) {
	auto rank = CreateRowNumber(context);
	const auto rank_type = rank->GetReturnType();
	auto &rank_window = rank->Cast<BoundWindowExpression>();
	rank_window.PartitionsMutable().push_back(pairs.Reference(pairs.PkIndex()));
	rank_window.OrderByMutable().emplace_back(op.order_type, OrderByNullType::NULLS_LAST,
	                                          pairs.Reference(pairs.RankingIndex()));
	vector<unique_ptr<Expression>> window_select;
	window_select.push_back(std::move(rank));
	auto window_types = pairs.types;
	const auto rank_index = window_types.size();
	window_types.push_back(rank_type);
	auto &window = planner.Make<PhysicalWindow>(context, window_types, std::move(window_select), pairs.cardinality,
	                                            optional_idx(op.nearest_count));
	window.children.push_back(input);

	vector<unique_ptr<Expression>> filters;
	auto nearest_count = make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(op.nearest_count)));
	filters.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO,
	                                                    make_uniq<BoundReferenceExpression>(rank_type, rank_index),
	                                                    std::move(nearest_count)));
	auto &filter = planner.Make<PhysicalFilter>(window_types, std::move(filters), pairs.cardinality);
	filter.children.push_back(window);

	vector<LogicalType> result_types;
	vector<unique_ptr<Expression>> result_list;
	for (idx_t i = pairs.LeftIndex(0); i < pairs.MatchIndex(pairs.MatchCount()); i++) {
		result_types.push_back(pairs.types[i]);
		result_list.push_back(pairs.Reference(i));
	}
	auto &result = planner.Make<PhysicalProjection>(std::move(result_types), std::move(result_list), pairs.cardinality);
	result.children.push_back(filter);
	return result;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalNearestJoin &op) {
	// Brute-force fallback: rank all pairs and keep the top-k right rows of every left row.
	// A row number primary key keeps duplicate left rows apart.
	//
	//		 top-k per pk: aggregate, or sort if the aggregate cannot return the matches
	//		 |
	//		 σ ranking IS NOT NULL (INNER only)
	//		 |
	//		 ∏ pk, left, right, ranking
	//		 |
	//		 ⨝ cross product (INNER) or nested loop join ON ranking IS NOT NULL (LEFT)
	//		 ├── W(pk) ── L
	//		 └── R
	D_ASSERT(op.children.size() == 2);
	D_ASSERT(op.join_type == JoinType::INNER || op.join_type == JoinType::LEFT);

	auto &left = CreatePlanRecursive(*op.children[0]);
	reference<PhysicalOperator> right = CreatePlanRecursive(*op.children[1]);
	// use the types of the planned children, planning can change them
	const auto left_types = left.GetTypes();
	const auto right_types = right.get().GetTypes();
	const auto left_count = left_types.size();
	const auto right_count = right_types.size();

	// the ranking is not evaluated for left rows without a match: mark the rows of the right side
	const bool mark_right = op.join_type == JoinType::LEFT;
	auto right_width = right_count;
	if (mark_right) {
		vector<LogicalType> marked_types = right_types;
		marked_types.push_back(LogicalType::BOOLEAN);
		vector<unique_ptr<Expression>> marked_list;
		for (idx_t i = 0; i < right_count; i++) {
			marked_list.push_back(make_uniq<BoundReferenceExpression>(right_types[i], i));
		}
		marked_list.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		auto &marked = Make<PhysicalProjection>(std::move(marked_types), std::move(marked_list),
		                                        right.get().estimated_cardinality);
		marked.children.push_back(right);
		right = marked;
		right_width++;
	}
	const auto cardinality = op.estimated_cardinality;

	// add a primary key to the left side
	vector<unique_ptr<Expression>> window_select;
	auto pk = CreateRowNumber(context);
	const auto pk_type = pk->GetReturnType();
	window_select.push_back(std::move(pk));
	auto window_types = left_types;
	window_types.push_back(pk_type);
	auto &window = Make<PhysicalStreamingWindow>(window_types, std::move(window_select), left.estimated_cardinality);
	window.children.push_back(left);

	// materialize the smaller side of the join
	const bool build_left = left.estimated_cardinality < right.get().estimated_cardinality;
	vector<LogicalType> join_types;
	idx_t left_offset, pk_index, right_offset;
	if (build_left) {
		join_types = right.get().GetTypes();
		join_types.insert(join_types.end(), window_types.begin(), window_types.end());
		right_offset = 0;
		left_offset = right_width;
		pk_index = right_width + left_count;
	} else {
		join_types = window_types;
		auto &join_right_types = right.get().GetTypes();
		join_types.insert(join_types.end(), join_right_types.begin(), join_right_types.end());
		left_offset = 0;
		pk_index = left_count;
		right_offset = left_count + 1;
	}
	auto &probe = build_left ? right.get() : window;
	auto &build = build_left ? window : right.get();

	// the ranking refers to [left, right], remap it to the join layout
	auto ranking = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(
	    std::move(op.GetRankingMutable()), [&](const BoundReferenceExpression &ref) {
		    if (ref.Index() < left_count) {
			    return ref.WithIndex(left_offset + ref.Index());
		    }
		    return ref.WithIndex(right_offset + ref.Index() - left_count);
	    });

	// right rows with a NULL ranking only match if include_null_rankings is set
	const bool filter_null_rankings = !op.include_null_rankings;
	optional_ptr<PhysicalOperator> join;
	if (op.join_type == JoinType::INNER) {
		join = Make<PhysicalCrossProduct>(join_types, probe, build, cardinality);
	} else {
		// left rows without a match produce a single row with NULLs for the right side
		LogicalAnyJoin join_op(build_left ? JoinType::RIGHT : JoinType::LEFT);
		join_op.types = join_types;
		auto condition = filter_null_rankings ? CreateIsNotNull(ranking->Copy())
		                                      : make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		join =
		    Make<PhysicalBlockwiseNLJoin>(join_op, probe, build, std::move(condition), join_op.join_type, cardinality);
	}
	if (mark_right) {
		auto marker = make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, right_offset + right_count);
		auto null_ranking = make_uniq<BoundConstantExpression>(Value(ranking->GetReturnType()));
		ranking = make_uniq<BoundCaseExpression>(CreateIsNotNull(std::move(marker)), std::move(ranking),
		                                         std::move(null_ranking));
	}

	// rank the pairs, evaluating the ranking once
	NearestJoinPairs pairs;
	pairs.left_count = left_count;
	pairs.right_count = right_count;
	pairs.output_ranking = op.OutputsRanking();
	pairs.cardinality = cardinality;
	vector<unique_ptr<Expression>> pairs_list;
	pairs.types.push_back(pk_type);
	pairs_list.push_back(make_uniq<BoundReferenceExpression>(pk_type, pk_index));
	for (idx_t i = 0; i < left_count; i++) {
		pairs.types.push_back(left_types[i]);
		pairs_list.push_back(make_uniq<BoundReferenceExpression>(left_types[i], left_offset + i));
	}
	for (idx_t i = 0; i < right_count; i++) {
		pairs.types.push_back(right_types[i]);
		pairs_list.push_back(make_uniq<BoundReferenceExpression>(right_types[i], right_offset + i));
	}
	pairs.types.push_back(ranking->GetReturnType());
	pairs_list.push_back(std::move(ranking));
	reference<PhysicalOperator> ranked = Make<PhysicalProjection>(pairs.types, std::move(pairs_list), cardinality);
	ranked.get().children.push_back(*join);

	if (op.join_type == JoinType::INNER && filter_null_rankings) {
		vector<unique_ptr<Expression>> filters;
		filters.push_back(CreateIsNotNull(pairs.Reference(pairs.RankingIndex())));
		auto &filter = Make<PhysicalFilter>(pairs.types, std::move(filters), cardinality);
		filter.children.push_back(ranked);
		ranked = filter;
	}

	vector<LogicalType> match_types;
	for (idx_t i = 0; i < pairs.MatchCount(); i++) {
		match_types.push_back(pairs.types[pairs.MatchIndex(i)]);
	}
	if (CanAggregateMatches(op.nearest_count, match_types)) {
		return PlanAggregateTopK(*this, context, op, ranked, pairs);
	}
	return PlanSortedTopK(*this, context, op, ranked, pairs);
}

} // namespace duckdb
