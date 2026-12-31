#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/optimizer/runtime_filter_cast.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/cte_write_targets.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

FilterPushdown::FilterPushdown(Optimizer &optimizer, ProjectionMode projection_mode)
    : optimizer(optimizer), combiner(optimizer.context), projection_mode(projection_mode) {
}

FilterPushdown::FilterPushdown(const FilterPushdown &parent, ProjectionMode projection_mode)
    : FilterPushdown(parent.optimizer, projection_mode) {
	cte_state = parent.cte_state;
	write_targets = parent.write_targets;
	use_parameter_values = parent.use_parameter_values;
}

FilterPushdown FilterPushdown::CreateChildPushdown() const {
	return CreateChildPushdown(projection_mode);
}

FilterPushdown FilterPushdown::CreateChildPushdown(ProjectionMode mode) const {
	return FilterPushdown(*this, mode);
}

bool FilterPushdown::BarrierCanPassThrough(LogicalOperatorType type) {
	switch (type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
		return true;
	default:
		return false;
	}
}

static unique_ptr<Expression> TryCreateJoinPrefilter(ClientContext &context, const Expression &predicate) {
	// Replace one fallible cast. The entire guard must then be safe to evaluate before the join.
	auto guard = predicate.Copy();
	unique_ptr<Expression> input_valid;
	unique_ptr<Expression> safe_cast;
	ExpressionIterator::EnumerateExpression(guard, [&](unique_ptr<Expression> &node) {
		if (safe_cast || !RuntimeFilterCastUtil::IsBuiltinCast(*node)) {
			return;
		}
		auto &cast = node->Cast<BoundFunctionExpression>();
		auto &input = BoundCastExpression::Child(cast);
		const auto &source = input.GetReturnType();
		const auto &target = cast.GetReturnType();
		if (source.id() != LogicalTypeId::VARCHAR || (!target.IsNumeric() && target.id() != LogicalTypeId::DATE) ||
		    BoundCastExpression::IsTryCast(cast) ||
		    CastFunctionSet::Get(context).CanOverrideDefaultCast(source, target) ||
		    BoundCastExpression::CastCanThrow(source, target, true)) {
			return;
		}
		input_valid = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN,
		                                                 input.Copy());
		node = BoundCastExpression::Create(input.Copy(), target, BoundCastExpression::GetBoundCast(cast).Copy(), true);
		safe_cast = node->Copy();
	});
	if (!safe_cast || guard->CanThrow()) {
		return nullptr;
	}
	// For a strict comparison to a non-NULL constant we can avoid a second conversion.
	if (BoundComparisonExpression::IsComparison(*guard) &&
	    guard->GetExpressionType() != ExpressionType::COMPARE_DISTINCT_FROM &&
	    guard->GetExpressionType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		auto &comparison = guard->Cast<BoundFunctionExpression>();
		auto &right = BoundComparisonExpression::Right(comparison);
		if (BoundComparisonExpression::Left(comparison).Equals(*safe_cast) &&
		    right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		    !right.Cast<BoundConstantExpression>().GetValue().IsNull()) {
			return make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN,
			                                          std::move(guard), std::move(input_valid));
		}
	}
	// Keep conversion failures for the original predicate to raise on matching rows.
	auto cast_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN,
	                                                    std::move(safe_cast));
	auto failed = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(input_valid),
	                                                    std::move(cast_null));
	return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(guard), std::move(failed));
}

// A pruning callback can rule out a scan without running its fallible row function.
static bool TryPruneJoinInput(ClientContext &context, LogicalOperator &input, const Expression &predicate,
                              const CTEWriteTargets &write_targets) {
	if (input.type != LogicalOperatorType::LOGICAL_GET || !ExpressionFilter::CanPruneWithCallback(predicate) ||
	    !predicate.IsConsistent()) {
		return false;
	}
	auto &get = input.Cast<LogicalGet>();
	auto column = get.GetExpressionColumn(predicate);
	if (!column.IsValid() || !write_targets.CanUseStatistics(get)) {
		return false;
	}
	auto filter = get.BindPushdownExpression(context, predicate);
	if (!filter || filter->GetColumnIndexes().size() != 1 || filter->GetColumnIndexes()[0] != column ||
	    !ExpressionFilter::CanPruneWithCallback(*filter->expr)) {
		return false;
	}
	auto &id = get.GetColumnIndex(column);
	auto stats = StatisticsPropagator::GetColumnStatistics(context, get, id);
	if (stats && stats->GetType() == get.GetColumnType(id)) {
		auto truth = ExpressionFilter::CheckRowStatistics(context, *filter->expr, *stats);
		if (truth == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		    truth == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
			return true;
		}
	}
	// Only use the callback for group pruning. The original predicate stays above the join.
	auto hint = CreateOptionalFilterExpression(std::move(filter->expr), get.GetColumnType(id));
	get.table_filters.PushFilter(column, make_uniq<ExpressionFilter>(std::move(hint)));
	return false;
}

vector<unique_ptr<Expression>> FilterPushdown::ExtractBarrierFilters() {
	vector<unique_ptr<Expression>> result;
	for (idx_t i = 0; i < filters.size(); i++) {
		if (!filters[i]->has_barrier) {
			continue;
		}
		result.push_back(std::move(filters[i]->filter));
		filters.erase_at(i);
		i--;
	}
	return result;
}

vector<unique_ptr<Expression>> FilterPushdown::ExtractJoinFilters(unique_ptr<LogicalOperator> &op,
                                                                  const unordered_set<TableIndex> &left_bindings,
                                                                  const unordered_set<TableIndex> &right_bindings,
                                                                  bool has_computed_key) {
	vector<unique_ptr<Expression>> result;
	for (idx_t i = 0; i < filters.size(); i++) {
		auto &filter = *filters[i];
		if (!filter.filter->CanThrow()) {
			continue;
		}
		// One join input may itself contain several tables.
		auto side = JoinSide::GetJoinSide(filter.bindings, left_bindings, right_bindings);
		if (side == JoinSide::LEFT || side == JoinSide::RIGHT) {
			if (!filter.filter->IsVolatile()) {
				if (!StatisticsPropagator::CanThrow(optimizer, op, *filter.filter, *write_targets)) {
					continue;
				}
				auto &input = *op->children[side == JoinSide::LEFT ? 0 : 1];
				if (TryPruneJoinInput(GetContext(), input, *filter.filter, *write_targets)) {
					filter.filter = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
				} else if (auto prefilter = TryCreateJoinPrefilter(GetContext(), *filter.filter)) {
					result.push_back(std::move(filter.filter));
					filter.filter = std::move(prefilter);
					continue;
				}
			}
		} else if (!has_computed_key) {
			// Keep predicates spanning both inputs available to form join conditions.
			continue;
		}
		result.push_back(std::move(filter.filter));
		filters.erase_at(i--);
	}
	return result;
}

unique_ptr<LogicalOperator> FilterPushdown::Rewrite(unique_ptr<LogicalOperator> op) {
	D_ASSERT(!combiner.HasFilters());
	if (!write_targets) {
		write_targets = make_shared_ptr<CTEWriteTargets>(*op);
	}
	if (!BarrierCanPassThrough(op->type)) {
		auto deferred = ExtractBarrierFilters();
		if (!deferred.empty()) {
			auto result = Rewrite(std::move(op));
			return AddLogicalFilter(std::move(result), std::move(deferred));
		}
	}
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return PushdownAggregate(std::move(op));
	case LogicalOperatorType::LOGICAL_FILTER:
		return PushdownFilter(std::move(op));
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		unordered_set<TableIndex> left_bindings, right_bindings;
		if (!filters.empty()) {
			LogicalJoin::GetTableReferences(*op->children[0], left_bindings);
			LogicalJoin::GetTableReferences(*op->children[1], right_bindings);
		}
		auto deferred = ExtractJoinFilters(op, left_bindings, right_bindings, false);
		auto result = PushdownCrossProduct(std::move(op), left_bindings, right_bindings);
		return AddLogicalFilter(std::move(result), std::move(deferred));
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		return PushdownJoin(std::move(op));
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return PushdownProjection(std::move(op));
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_UNION:
		return PushdownSetOperation(std::move(op));
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		// we can just push directly through these operations without any rewriting
		RewriteChild(*op, 0);
		return op;
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		return PushdownRecursiveCTE(std::move(op));
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return PushdownMaterializedCTE(std::move(op));
	case LogicalOperatorType::LOGICAL_GET:
		return PushdownGet(std::move(op));
	case LogicalOperatorType::LOGICAL_LIMIT:
		return PushdownLimit(std::move(op));
	case LogicalOperatorType::LOGICAL_WINDOW:
		return PushdownWindow(std::move(op));
	case LogicalOperatorType::LOGICAL_UNNEST:
		return PushdownUnnest(std::move(op));
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
		return PushdownSecureView(std::move(op));
	case LogicalOperatorType::LOGICAL_PREPARE:
		return PushdownPrepare(std::move(op));
	default:
		return FinishPushdown(std::move(op));
	}
}

ClientContext &FilterPushdown::GetContext() {
	return optimizer.GetContext();
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownJoin(unique_ptr<LogicalOperator> op) {
	D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	         op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN || op->type == LogicalOperatorType::LOGICAL_ANY_JOIN ||
	         op->type == LogicalOperatorType::LOGICAL_DELIM_JOIN);
	auto &join = op->Cast<LogicalJoin>();

	// Filters must not change the rows seen by volatile join conditions.
	if (op->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		if (op->Cast<LogicalAnyJoin>().condition->IsVolatile()) {
			return FinishPushdown(std::move(op));
		}
	} else {
		for (auto &condition : op->Cast<LogicalComparisonJoin>().conditions) {
			if (condition.IsComparison() ? condition.GetLHS().IsVolatile() || condition.GetRHS().IsVolatile()
			                             : condition.GetJoinExpression().IsVolatile()) {
				return FinishPushdown(std::move(op));
			}
		}
	}

	unordered_set<TableIndex> left_bindings, right_bindings;
	LogicalJoin::GetTableReferences(*op->children[0], left_bindings);
	LogicalJoin::GetTableReferences(*op->children[1], right_bindings);

	// every branch keeps the join's projection maps on the operator it returns: the join itself when it survives,
	// the re-created join in PushdownInnerJoin, or a filter carrying the map when a side replaces the join
	switch (join.join_type) {
	case JoinType::OUTER:
		return PushdownOuterJoin(std::move(op), left_bindings, right_bindings);
	case JoinType::INNER:
		//	AsOf joins can't push anything into the RHS, so treat it as a left join
		if (op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
			return PushdownLeftJoin(std::move(op), left_bindings, right_bindings);
		}
		return PushdownInnerJoin(std::move(op), left_bindings, right_bindings);
	case JoinType::LEFT:
		return PushdownLeftJoin(std::move(op), left_bindings, right_bindings);
	case JoinType::MARK:
		return PushdownMarkJoin(std::move(op), left_bindings, right_bindings);
	case JoinType::SINGLE:
		return PushdownSingleJoin(std::move(op), left_bindings, right_bindings);
	case JoinType::SEMI:
	case JoinType::ANTI:
		return PushdownFilterJoin(std::move(op));
	default:
		// unsupported join type: stop pushing down
		return FinishPushdown(std::move(op));
	}
}
FilterResult FilterPushdown::PushFilters() {
	for (auto &f : filters) {
		auto result = combiner.AddFilter(std::move(f->filter));
		D_ASSERT(result != FilterResult::UNSUPPORTED);
		if (result == FilterResult::UNSATISFIABLE) {
			// one of the filters is unsatisfiable - abort filter pushdown
			return FilterResult::UNSATISFIABLE;
		}
	}
	filters.clear();
	return FilterResult::SUCCESS;
}

FilterResult FilterPushdown::AddFilter(unique_ptr<Expression> expr) {
	if (PushFilters() == FilterResult::UNSATISFIABLE) {
		return FilterResult::UNSATISFIABLE;
	}
	return combiner.AddConjuncts(std::move(expr));
}

void FilterPushdown::GenerateFilters() {
	if (!filters.empty()) {
		D_ASSERT(!combiner.HasFilters());
		return;
	}
	combiner.GenerateFilters([&](unique_ptr<Expression> filter) {
		auto f = make_uniq<Filter>();
		f->filter = std::move(filter);
		f->ExtractBindings();
		filters.push_back(std::move(f));
	});
}

unique_ptr<LogicalOperator> FilterPushdown::AddLogicalFilter(unique_ptr<LogicalOperator> op,
                                                             vector<unique_ptr<Expression>> expressions) {
	if (expressions.empty()) {
		// No left expressions, so needn't to add an extra filter operator.
		return op;
	}
	FilterCombiner::DeduplicateFilters(expressions);
	// barred expressions are evaluated after every other expression in the filter, so that they never run on rows
	// that one of the other expressions removes
	std::stable_partition(expressions.begin(), expressions.end(),
	                      [](const unique_ptr<Expression> &expr) { return !ExpressionBarrier::Contains(*expr); });
	auto filter = make_uniq<LogicalFilter>();
	if (op->has_estimated_cardinality) {
		// set the filter's estimated cardinality as the child op's.
		// if the filter is created during the filter pushdown optimization, the estimated cardinality will be later
		// overridden during the join order optimization to a more accurate one.
		// if the filter is created during the statistics propagation, the estimated cardinality won't be set unless set
		// here. assuming the filters introduced during the statistics propagation have little effect in reducing the
		// cardinality, we adopt the the cardinality of the child. this could be improved by MinMax info from the
		// statistics propagation
		filter->SetEstimatedCardinality(op->estimated_cardinality);
	}
	filter->expressions = std::move(expressions);
	filter->children.push_back(std::move(op));
	return std::move(filter);
}

unique_ptr<LogicalOperator> FilterPushdown::PushFinalFilters(unique_ptr<LogicalOperator> op) {
	vector<unique_ptr<Expression>> expressions;
	for (auto &f : filters) {
		expressions.push_back(std::move(f->filter));
	}

	return AddLogicalFilter(std::move(op), std::move(expressions));
}

unique_ptr<LogicalOperator> FilterPushdown::PushFiltersIntoDelimJoin(unique_ptr<LogicalOperator> op) {
	for (idx_t i = 0; i < filters.size(); i++) {
		auto &f = *filters[i];
		for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
			auto pushdown = CreateChildPushdown();

			// check if filter bindings can be applied to the child bindings.
			auto child_bindings = op->children[child_idx]->GetColumnBindings();
			unordered_set<TableIndex> child_bindings_table;
			for (auto &binding : child_bindings) {
				child_bindings_table.insert(binding.table_index);
			}

			// Check if ALL bindings of the filter are present in the child
			bool should_push = true;
			for (auto &binding : f.bindings) {
				if (child_bindings_table.find(binding) == child_bindings_table.end()) {
					should_push = false;
					break;
				}
			}

			if (!should_push) {
				continue;
			}

			// copy the filter
			auto filter_copy = f.filter->Copy();
			if (pushdown.AddFilter(std::move(filter_copy)) == FilterResult::UNSATISFIABLE) {
				return make_uniq<LogicalEmptyResult>(std::move(op));
			}

			// push the filter into the child.
			pushdown.GenerateFilters();
			pushdown.RewriteChild(*op, child_idx);

			// Don't push same filter again
			filters.erase_at(i);
			i--;
			break;
		}
	}
	return op;
}

unique_ptr<LogicalOperator> FilterPushdown::PushdownPrepare(unique_ptr<LogicalOperator> op) {
	// a prepare that serves this execution holds its values in the parameters
	use_parameter_values = op->Cast<LogicalPrepare>().serves_execution;
	return FinishPushdown(std::move(op));
}

unique_ptr<LogicalOperator> FilterPushdown::FinishPushdown(unique_ptr<LogicalOperator> op) {
	// unhandled type, first perform filter pushdown in its children
	for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
		auto pushdown = CreateChildPushdown();
		pushdown.RewriteChild(*op, child_idx);
	}
	// now push any existing filters
	return PushFinalFilters(std::move(op));
}

void FilterPushdown::RewriteChild(LogicalOperator &op, idx_t child_idx) {
	auto projection_map = LogicalOperatorVisitor::GetProjectionMap(op, child_idx);
	if (!projection_map || projection_map->empty()) {
		op.children[child_idx] = Rewrite(std::move(op.children[child_idx]));
		return;
	}
	auto child_bindings_before = op.children[child_idx]->GetColumnBindings();
	op.children[child_idx] = Rewrite(std::move(op.children[child_idx]));
	LogicalOperatorVisitor::RemapProjectionMap(*projection_map, child_bindings_before,
	                                           op.children[child_idx]->GetColumnBindings());
}

void FilterPushdown::Filter::ExtractBindings() {
	bindings.clear();
	LogicalJoin::GetExpressionBindings(*filter, bindings);
	ExtractBarrier();
}

void FilterPushdown::Filter::ExtractBarrier() {
	has_barrier = ExpressionBarrier::Contains(*filter);
}

} // namespace duckdb
