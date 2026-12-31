#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/recursive_join_planning.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"

#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/row/tuple_data_layout.hpp"
#include "duckdb/execution/ht_entry.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/main/settings/optimizer.hpp"

namespace duckdb {

struct JoinFilterBuildSideHeuristics {
	static constexpr idx_t MIN_FILTER_TARGET_CARDINALITY = 1000000;
	static constexpr idx_t MAX_BUILD_TO_TARGET_RATIO = 64;
	static constexpr idx_t SEMI_JOIN_FILTER_TARGET_RATIO = 3;
};

static void GetRowidBindings(LogicalOperator &op, vector<ColumnBinding> &bindings) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto get_bindings = get.GetColumnBindings();
		auto &column_ids = get.GetColumnIds();
		bool has_row_id = false;
		for (auto &col_id : column_ids) {
			if (col_id.IsRowIdColumn()) {
				has_row_id = true;
				break;
			}
		}
		if (has_row_id) {
			for (auto &binding : get_bindings) {
				bindings.push_back(binding);
			}
		}
	}
	for (auto &child : op.children) {
		GetRowidBindings(*child, bindings);
	}
}

BuildProbeSideOptimizer::BuildProbeSideOptimizer(ClientContext &context, LogicalOperator &op,
                                                 optional_ptr<Binder> binder)
    : context(context), binder(binder),
      statistics(context, [this](TableIndex index) { return cte_scope ? cte_scope->Find(index) : nullptr; }) {
	// If any column bindings are a row_id, there is a good chance the statement is an insert/delete/update statement.
	// As an initialization step, we travers the plan and find which bindings are row_id bindings.
	// When we eventually do our build side probe side optimizations, if we get to a join where the left and right
	// cardinalities are the same, we prefer to have the child with the rowid bindings in the probe side.
	GetRowidBindings(op, preferred_on_probe_side);
	op.ResolveOperatorTypes();
}

static void FlipChildren(LogicalOperator &op) {
	std::swap(op.children[0], op.children[1]);
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN: {
		auto &join = op.Cast<LogicalComparisonJoin>();
		join.join_type = InverseJoinType(join.join_type);
		for (idx_t i = 0; i < join.conditions.size(); i++) {
			auto &cond = join.conditions[i];
			if (cond.IsComparison()) {
				auto left_expr = cond.RightReference()->Copy();
				auto right_expr = cond.LeftReference()->Copy();
				auto flipped_comparison = FlipComparisonExpression(cond.GetComparisonType());

				join.conditions[i] = JoinCondition(std::move(left_expr), std::move(right_expr), flipped_comparison);
			}
		}
		std::swap(join.left_projection_map, join.right_projection_map);
		return;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN: {
		auto &join = op.Cast<LogicalAnyJoin>();
		join.join_type = InverseJoinType(join.join_type);
		std::swap(join.left_projection_map, join.right_projection_map);
		return;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		// don't need to do anything here
		return;
	}
	default:
		throw InternalException("Flipping children, but children were not flipped");
	}
}

static inline idx_t ComputeOverlappingBindings(const vector<ColumnBinding> &haystack,
                                               const vector<ColumnBinding> &needles) {
	idx_t result = 0;
	for (auto &needle : needles) {
		if (std::find(haystack.begin(), haystack.end(), needle) != haystack.end()) {
			result++;
		}
	}
	return result;
}

static idx_t MaxDynamicFilterTargetCardinality(LogicalOperator &op, const Expression &expr) {
	JoinFilterPushdownBinding column;
	if (!column.Pushdown(expr)) {
		return 0;
	}

	vector<JoinFilterPushdownBinding> columns;
	columns.push_back(std::move(column));
	vector<PushdownFilterTarget> targets;
	JoinFilterPushdownOptimizer::GetPushdownFilterTargets(op, columns, targets, EqualityPropagation::ENABLED);

	// Dynamic filters are applied at the scan target found here. Estimate the work that the
	// filter can avoid at that point, even if later filters reduce the cardinality at the join.
	idx_t result = 0;
	for (auto &target : targets) {
		auto &get = target.get;
		result = MaxValue(result, get.has_estimated_cardinality ? get.estimated_cardinality : idx_t(0));
	}
	return result;
}

static double EstimateFilterMatchFraction(const RelationColumnStats &probe, const RelationColumnStats &build,
                                          CardinalityValue build_row_retention) {
	auto build_domain = build.GetSupportedSemiAntiDomainSize();
	// Row retention describes filtering since the latest source; grouping establishes a new source.
	if (!build_domain && build_row_retention < 1) {
		build_domain = build.current_domain.distinct_count;
	}
	auto total_domain = RelationStatisticsHelper::SelectTotalDomain({probe.total_domain, build.total_domain});
	if (!build_domain || !total_domain || !total_domain->CanEstimateCoverage() ||
	    total_domain->distinct_count.IsZero()) {
		return 1;
	}
	auto probe_domain = total_domain->distinct_count;
	auto probe_bound = probe.semi_anti_join_domain_evidence.GetDomainBound();
	if (probe_bound.IsValid()) {
		probe_domain = MinValue(probe_domain, CardinalityValue(probe_bound.GetIndex()));
	}
	if (probe_domain.IsZero()) {
		return 1;
	}
	return MinValue(CardinalityValue(1), *build_domain / probe_domain).GetDouble();
}

static double DynamicFilterBuildBonus(LogicalComparisonJoin &join, const idx_t probe_idx, const idx_t build_idx,
                                      const idx_t build_cardinality, RelationStatsExtractor &statistics) {
	if (!JoinFilterPushdownOptimizer::IsFiltering(join.children[build_idx])) {
		return 1;
	}
	const bool filtered_input =
	    JoinFilterPushdownOptimizer::IsFiltering(join.children[build_idx], GroupingTraversal::STOP);
	optional_ptr<const RelationStats> probe;
	optional_ptr<const RelationStats> build;
	double max_avoided_rows = 0;
	for (auto &cond : join.conditions) {
		if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		auto &probe_expr = probe_idx == 0 ? cond.GetLHS() : cond.GetRHS();
		auto &build_expr = build_idx == 0 ? cond.GetLHS() : cond.GetRHS();
		auto target_rows = MaxDynamicFilterTargetCardinality(*join.children[probe_idx], probe_expr);
		if (target_rows < JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY ||
		    build_cardinality > target_rows / JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO) {
			continue;
		}
		// Preserve the existing bonus for filters outside grouped inputs.
		if (filtered_input) {
			max_avoided_rows = MaxValue(max_avoided_rows, static_cast<double>(target_rows));
			continue;
		}
		if (probe_expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    build_expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			continue;
		}
		if (!probe) {
			probe = statistics.Extract(*join.children[probe_idx]);
			build = statistics.Extract(*join.children[build_idx]);
			if (!probe || !build) {
				return 1;
			}
		}
		auto probe_column = probe->GetColumnStats(probe_expr.Cast<BoundColumnRefExpression>().Binding());
		auto build_column = build->GetColumnStats(build_expr.Cast<BoundColumnRefExpression>().Binding());
		if (!probe_column || !build_column) {
			continue;
		}
		auto match_fraction = EstimateFilterMatchFraction(*probe_column, *build_column, build->row_retention);
		if (match_fraction >= 1) {
			continue;
		}
		// A single-key estimate avoids multiplying selectivities of correlated keys.
		max_avoided_rows = MaxValue(max_avoided_rows, static_cast<double>(target_rows) * (1 - match_fraction));
	}
	if (max_avoided_rows < JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY) {
		return 1;
	}
	if (build_cardinality > 0 && static_cast<double>(build_cardinality) >
	                                 max_avoided_rows / JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO) {
		return 1;
	}
	return max_avoided_rows / static_cast<double>(MaxValue<idx_t>(build_cardinality, 1));
}

static idx_t MaxDynamicFilterTargetCardinality(LogicalComparisonJoin &join, const idx_t probe_idx) {
	idx_t max_target_cardinality = 0;
	for (auto &cond : join.conditions) {
		if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		auto &probe_expr = probe_idx == 0 ? cond.GetLHS() : cond.GetRHS();
		max_target_cardinality =
		    MaxValue(max_target_cardinality, MaxDynamicFilterTargetCardinality(*join.children[probe_idx], probe_expr));
	}
	return max_target_cardinality;
}

BuildSize BuildProbeSideOptimizer::GetBuildSizes(const LogicalOperator &op, const idx_t lhs_cardinality,
                                                 const idx_t rhs_cardinality) {
	BuildSize ret;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN: {
		ret.left_side = GetBuildSize(op.children[0]->types, lhs_cardinality);
		ret.right_side = GetBuildSize(op.children[1]->types, rhs_cardinality);
		return ret;
	}
	default:
		break;
	}
	return ret;
}

double BuildProbeSideOptimizer::GetBuildSize(vector<LogicalType> types, const idx_t cardinality) {
	// Row width in the hash table
	types.push_back(LogicalType::HASH);
	auto tuple_layout = TupleDataLayout();
	tuple_layout.Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	auto row_width = tuple_layout.GetRowWidth();

	for (const auto &type : types) {
		TypeVisitor::VisitReplace(type, [&](const LogicalType &visited_type) {
			// Penalty for variable-size types (we don't have statistics here yet)
			switch (visited_type.InternalType()) {
			case PhysicalType::VARCHAR:
				row_width += 8;
				break;
			case PhysicalType::LIST:
			case PhysicalType::ARRAY:
				row_width += 32;
				break;
			default:
				break;
			}

			// Penalty for number of (recursive) columns
			row_width += COLUMN_COUNT_PENALTY;

			return visited_type;
		});
	}

	// There is also a cost of NextPowerOfTwo(count * 2) * sizeof(ht_entry_t) per tuple in the hash table
	// This is a not a smooth cost function, so instead we do the average, which is ~3 * sizeof(ht_entry_t)
	row_width += 3 * sizeof(ht_entry_t);

	return MaxValue<double>(static_cast<double>(row_width) * static_cast<double>(cardinality), sizeof(ht_entry_t));
}

idx_t BuildProbeSideOptimizer::ChildHasJoins(LogicalOperator &op) {
	if (op.children.empty()) {
		return 0;
	} else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	           op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
	           op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return 1 + ChildHasJoins(*op.children[0]) + ChildHasJoins(*op.children[1]);
	}
	return ChildHasJoins(*op.children[0]);
}

bool BuildProbeSideOptimizer::TryFlipJoinChildren(LogicalOperator &op) {
	auto recursive_preference = GetRecursiveProbeSidePreference(op);
	if (recursive_preference != RecursiveProbeSidePreference::NONE) {
		if (recursive_preference == RecursiveProbeSidePreference::SWAP) {
			FlipChildren(op);
			return true;
		}
		return false;
	}

	auto &left_child = *op.children[0];
	auto &right_child = *op.children[1];
	const auto lhs_cardinality = left_child.has_estimated_cardinality ? left_child.estimated_cardinality
	                                                                  : left_child.EstimateCardinality(context);
	const auto rhs_cardinality = right_child.has_estimated_cardinality ? right_child.estimated_cardinality
	                                                                   : right_child.EstimateCardinality(context);

	auto build_sizes = GetBuildSizes(op, lhs_cardinality, rhs_cardinality);
	auto &left_side_build_cost = build_sizes.left_side;
	auto &right_side_build_cost = build_sizes.right_side;

	bool swap = false;

	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (JoinFilterPushdownUtil::JoinTypeIsSupported(join.join_type)) {
			right_side_build_cost /= DynamicFilterBuildBonus(join, 0, 1, rhs_cardinality, statistics);
		}
		if (HasInverseJoinType(join.join_type) &&
		    JoinFilterPushdownUtil::JoinTypeIsSupported(InverseJoinType(join.join_type))) {
			left_side_build_cost /= DynamicFilterBuildBonus(join, 1, 0, lhs_cardinality, statistics);
		}
		if (join.join_type == JoinType::SEMI && JoinFilterPushdownOptimizer::IsFiltering(join.children[0])) {
			// SEMI joins often have a filtered domain on the LHS and a larger RHS with residual filters. If flipping
			// lets that domain generate a runtime filter for a much larger RHS scan, prefer the domain build side.
			auto right_filter_target = MaxDynamicFilterTargetCardinality(join, 1);
			if (right_filter_target >= JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY &&
			    right_filter_target / JoinFilterBuildSideHeuristics::SEMI_JOIN_FILTER_TARGET_RATIO > lhs_cardinality &&
			    right_filter_target / JoinFilterBuildSideHeuristics::SEMI_JOIN_FILTER_TARGET_RATIO > rhs_cardinality) {
				swap = true;
			}
		}
	}

	idx_t left_child_joins = ChildHasJoins(*op.children[0]);
	idx_t right_child_joins = ChildHasJoins(*op.children[1]);
	// if the right child is a table scan, and the left child has joins, we should prefer the left child
	// to be the build side. Since the tuples of the left side will already have been built on/be in flight,
	// it will be faster to build on them again.
	if (right_child_joins == 0 && left_child_joins > 0) {
		right_side_build_cost *= (1 + PREFER_RIGHT_DEEP_PENALTY);
	}

	// RHS is build side.
	// if right_side metric is larger than left_side metric, then right_side is more costly to build on
	// than the lhs. So we swap
	if (right_side_build_cost > left_side_build_cost) {
		swap = true;
	}

	// swap for preferred on probe side
	if (rhs_cardinality == lhs_cardinality && !preferred_on_probe_side.empty()) {
		// inspect final bindings, we prefer them on the probe side
		auto bindings_left = left_child.GetColumnBindings();
		auto bindings_right = right_child.GetColumnBindings();
		auto bindings_in_left = ComputeOverlappingBindings(bindings_left, preferred_on_probe_side);
		auto bindings_in_right = ComputeOverlappingBindings(bindings_right, preferred_on_probe_side);
		// (if the sides are planning to be swapped AND
		// if more projected bindings are in the left (meaning right/build side after the swap)
		// then swap them back. The projected bindings stay in the left/probe side.)
		// OR
		// (if the sides are planning not to be swapped AND
		// if more projected bindings are in the right (meaning right/build)
		// then swap them. The projected bindings are swapped to the left/probe side.)
		if ((swap && bindings_in_left > bindings_in_right) || (!swap && bindings_in_right > bindings_in_left)) {
			swap = !swap;
		}
	}

	if (swap) {
		FlipChildren(op);
	}
	return swap;
}

RecursiveProbeSidePreference BuildProbeSideOptimizer::GetRecursiveProbeSidePreference(const LogicalOperator &op) const {
	if (active_recursive_cte_indexes.empty() || op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return RecursiveProbeSidePreference::NONE;
	}

	auto &join = op.Cast<LogicalComparisonJoin>();
	idx_t has_range = 0;
	bool prefer_range_joins = Settings::Get<PreferRangeJoinsSetting>(context);
	if (!join.HasEquality(has_range) || prefer_range_joins) {
		return RecursiveProbeSidePreference::NONE;
	}

	auto left = RecursiveJoinProperties::Extract(*op.children[0], active_recursive_cte_indexes);
	auto right = RecursiveJoinProperties::Extract(*op.children[1], active_recursive_cte_indexes);
	if (CanPlaceRecursiveProbe(join.join_type, left, right)) {
		return RecursiveProbeSidePreference::KEEP;
	}

	if (!HasInverseJoinType(join.join_type)) {
		return RecursiveProbeSidePreference::NONE;
	}

	if (CanPlaceRecursiveProbe(InverseJoinType(join.join_type), right, left)) {
		return RecursiveProbeSidePreference::SWAP;
	}

	return RecursiveProbeSidePreference::NONE;
}

static optional_ptr<LogicalOperator> FindCorrelatedDomainAttachment(LogicalCTE &cte) {
	if (cte.correlated_columns.empty()) {
		return nullptr;
	}

	auto correlated_column_count = cte.correlated_columns.size();
	auto anchor_bindings = cte.children[0]->GetColumnBindings();
	if (anchor_bindings.size() != cte.column_count || anchor_bindings.size() < correlated_column_count) {
		return nullptr;
	}

	vector<ColumnBinding> correlated_bindings(
	    anchor_bindings.end() - NumericCast<vector<ColumnBinding>::difference_type>(correlated_column_count),
	    anchor_bindings.end());
	auto current = cte.children[0].get();
	while (current->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = current->Cast<LogicalProjection>();
		for (auto &binding : correlated_bindings) {
			if (binding.table_index != projection.table_index ||
			    binding.column_index.GetIndexUnsafe() >= projection.expressions.size()) {
				return nullptr;
			}
			auto &expression = projection.GetExpression(binding);
			if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return nullptr;
			}
			auto &column_ref = expression.Cast<BoundColumnRefExpression>();
			if (column_ref.Depth() != 0) {
				return nullptr;
			}
			binding = column_ref.Binding();
		}
		if (projection.children.size() != 1) {
			return nullptr;
		}
		current = projection.children[0].get();
	}

	if (current->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return nullptr;
	}
	auto domain_bindings = current->children[1]->GetColumnBindings();
	if (domain_bindings != correlated_bindings) {
		return nullptr;
	}
	return current;
}

//! A SEMI / ANTI join on one inequality only needs the MAX (for < and <=) or MIN (for > and >=) of its right side
bool BuildProbeSideOptimizer::IsFilteredInput(const LogicalOperator &op) const {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return op.Cast<LogicalGet>().table_filters.HasFilters();
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_TOP_N:
		return true;
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto definition = cte_scope ? cte_scope->Find(op.Cast<LogicalCTERef>().cte_index) : nullptr;
		return definition && IsFilteredInput(*definition);
	}
	default:
		break;
	}
	for (auto &child : op.children) {
		if (IsFilteredInput(*child)) {
			return true;
		}
	}
	return false;
}

bool BuildProbeSideOptimizer::IsUnstableInput(const LogicalOperator &op) const {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto definition = cte_scope ? cte_scope->Find(op.Cast<LogicalCTERef>().cte_index) : nullptr;
		if (definition && IsUnstableInput(*definition)) {
			return true;
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET &&
	    op.Cast<LogicalGet>().function.stability == FunctionStability::VOLATILE) {
		return true;
	}
	bool unstable = op.HasSideEffects();
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		unstable = unstable || (*expr)->IsVolatile() || (*expr)->CanThrow();
	});
	for (idx_t i = 0; i < op.children.size() && !unstable; i++) {
		unstable = IsUnstableInput(*op.children[i]);
	}
	return unstable;
}

bool BuildProbeSideOptimizer::CanReduceInequalityBuildSide(LogicalComparisonJoin &join) const {
	if (join.conditions.size() != 1 || !join.conditions[0].IsComparison()) {
		return false;
	}
	auto &condition = join.conditions[0];
	switch (condition.GetComparisonType()) {
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		break;
	default:
		return false;
	}
	// other types can order differently in MIN/MAX than in a comparison (collations, nested NULLs)
	const auto &type = condition.GetRHS().GetReturnType();
	if (!type.IsNumeric() && type.id() != LogicalTypeId::DATE && type.id() != LogicalTypeId::TIMESTAMP &&
	    type.id() != LogicalTypeId::TIMESTAMP_TZ) {
		return false;
	}
	// a recursive CTE builds a right side that does not read it only once, but runs an aggregate in every iteration
	if (!active_recursive_cte_indexes.empty() &&
	    !RecursiveJoinProperties::Extract(*join.children[1], active_recursive_cte_indexes).depends_on_recursive_input) {
		return false;
	}
	// the right side is already a single row
	if (join.children[1]->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
	    join.children[1]->Cast<LogicalAggregate>().groups.empty()) {
		return false;
	}
	// the aggregate reads the right side even when the left side is empty
	return !condition.GetRHS().IsVolatile() && !condition.GetRHS().CanThrow() && !IsUnstableInput(*join.children[1]);
}

static void ReduceInequalityBuildSide(ClientContext &context, Binder &binder, LogicalComparisonJoin &join) {
	auto &condition = join.conditions[0];
	const auto comparison = condition.GetComparisonType();
	const bool is_max =
	    comparison == ExpressionType::COMPARE_LESSTHAN || comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO;
	const auto type = condition.GetRHS().GetReturnType();

	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(condition.GetRHS().Copy());
	FunctionBinder function_binder(context);
	auto extremum = function_binder.BindAggregateFunction(
	    GetBuiltinAggregateFunction(context, is_max ? MaxFun::Name : MinFun::Name, {type}), std::move(arguments));

	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(std::move(extremum));
	const auto group_index = binder.GenerateTableIndex();
	const auto aggregate_index = binder.GenerateTableIndex();
	auto aggregate = make_uniq<LogicalAggregate>(group_index, aggregate_index, std::move(aggregates));
	aggregate->AddChild(std::move(join.children[1]));
	aggregate->SetEstimatedCardinality(1);

	// an empty input yields one NULL row: drop it, so an empty right side stays empty and the left side is not run
	auto is_not_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	is_not_null->GetChildrenMutable().push_back(
	    make_uniq<BoundColumnRefExpression>(type, ColumnBinding(aggregate_index, ProjectionIndex(0))));
	auto filter = make_uniq<LogicalFilter>();
	filter->expressions.push_back(std::move(is_not_null));
	filter->AddChild(std::move(aggregate));
	filter->SetEstimatedCardinality(1);
	filter->ResolveOperatorTypes();

	join.children[1] = std::move(filter);
	join.right_projection_map.clear();
	condition.RightReference() =
	    make_uniq<BoundColumnRefExpression>(type, ColumnBinding(aggregate_index, ProjectionIndex(0)));
}

void BuildProbeSideOptimizer::OptimizeSemiAntiJoin(LogicalComparisonJoin &join) {
	// flip only where a physical operator implements the flipped join: the hash join on an equality, and the
	// piecewise merge join for a RIGHT SEMI join on a single range condition
	idx_t has_range = 0;
	bool prefer_range_joins = Settings::Get<PreferRangeJoinsSetting>(context);
	const bool has_equality = join.HasEquality(has_range);
	const bool single_range = join.join_type == JoinType::SEMI && join.conditions.size() == 1 && has_range == 1;
	const bool flipped = ((has_equality && !prefer_range_joins) || single_range) && TryFlipJoinChildren(join);

	if (flipped) {
		// the LHS is now the build side: a small or filtered one skips most of the RHS through runtime filters
		auto &build = *join.children[1];
		const auto build_cardinality =
		    build.has_estimated_cardinality ? build.estimated_cardinality : build.EstimateCardinality(context);
		if (has_equality || build_cardinality <= MAX_RANGE_SEMI_BUILD_CARDINALITY || IsFilteredInput(build)) {
			return;
		}
		FlipChildren(join);
		if (!binder || !CanReduceInequalityBuildSide(join)) {
			FlipChildren(join);
			return;
		}
	} else if (!binder || !CanReduceInequalityBuildSide(join)) {
		return;
	}
	ReduceInequalityBuildSide(context, *binder, join);
}

void BuildProbeSideOptimizer::VisitOperator(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		VisitOperator(*cte.children[0]);
		CTEDefinitionScope outer_scope(cte_scope);
		CTEDefinitionScope scope(outer_scope, cte.table_index, *cte.children[0]);
		auto outer = cte_scope;
		cte_scope = scope;
		VisitOperator(*cte.children[1]);
		cte_scope = outer;
		statistics.Invalidate(op);
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		auto &cte = op.Cast<LogicalCTE>();
		auto domain_attachment = FindCorrelatedDomainAttachment(cte);
		if (domain_attachment) {
			// FlattenDependentJoins appends the correlation domain to the recursive anchor. Optimize both inputs while
			// preserving the orientation of this generated attachment.
			VisitOperatorChildren(*domain_attachment);
		} else {
			VisitOperator(*op.children[0]);
		}
		active_recursive_cte_indexes.insert(cte.table_index);
		VisitOperator(*op.children[1]);
		active_recursive_cte_indexes.erase(cte.table_index);
		return;
	}

	VisitOperatorChildren(op);

	// then the currentoperator
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_DELIM_JOIN: {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (HasInverseJoinType(join.join_type)) {
			join.delim_flipped = TryFlipJoinChildren(join);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = op.Cast<LogicalComparisonJoin>();
		switch (join.join_type) {
		case JoinType::SEMI:
		case JoinType::ANTI:
			OptimizeSemiAntiJoin(join);
			break;
		default:
			if (HasInverseJoinType(join.join_type)) {
				TryFlipJoinChildren(op);
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN: {
		auto &join = op.Cast<LogicalJoin>();
		// We do not yet support the RIGHT_SEMI or RIGHT_ANTI join types for these, so don't try to flip
		switch (join.join_type) {
		case JoinType::SEMI:
		case JoinType::ANTI:
			break; // RIGHT_SEMI/RIGHT_ANTI not supported yet for ANY/ASOF
		default:
			// We cannot flip projection maps are set (YET), but not flipping is worse than just clearing them
			// They will be set in the 2nd round of ColumnLifetimeAnalyzer
			join.left_projection_map.clear();
			join.right_projection_map.clear();
			TryFlipJoinChildren(op);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		TryFlipJoinChildren(op);
		break;
	}
	default:
		break;
	}
	statistics.Invalidate(op);
}

} // namespace duckdb
