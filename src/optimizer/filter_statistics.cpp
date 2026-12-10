#include "duckdb/optimizer/filter_statistics.hpp"

#include "duckdb/function/scalar/operators.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

namespace duckdb {

FilterStatisticsOptimizer::FilterStatisticsOptimizer(Optimizer &optimizer) : optimizer(optimizer) {
}

static bool HasMultipleBindings(const Expression &expr) {
	unordered_set<TableIndex> bindings;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &ref) {
		if (ref.Depth() == 0) {
			bindings.insert(ref.Binding().table_index);
		}
	});
	return bindings.size() > 1;
}

// Prove the checked addition on a copy, using only the original scan's column bounds.
static bool AdditionIsSafeOnScan(ClientContext &context, LogicalGet &get, const BoundFunctionExpression &addition) {
	vector<BaseStatistics> operands;
	for (const auto &child : addition.GetChildren()) {
		if (child->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			operands.push_back(BaseStatistics::FromConstant(child->Cast<BoundConstantExpression>().GetValue()));
			continue;
		}
		if (child->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
		const auto &ref = child->Cast<BoundColumnRefExpression>();
		if (ref.Depth() != 0 || ref.Binding().table_index != get.table_index) {
			return false;
		}
		auto stats =
		    StatisticsPropagator::GetColumnStatistics(context, get, get.GetColumnIndex(ref.Binding().column_index));
		if (!stats || stats->GetType() != ref.GetReturnType()) {
			return false;
		}
		operands.push_back(std::move(*stats));
	}
	auto copy = addition.Copy();
	auto &sum = copy->Cast<BoundFunctionExpression>();
	FunctionStatisticsInput input(sum, sum.BindInfoMutable(), operands, &copy);
	sum.Function().GetStatisticsCallback()(context, input);
	return !copy->CanThrow();
}

static void PushDownSafeAddition(ClientContext &context, unique_ptr<LogicalOperator> &op) {
	auto &filter = op->Cast<LogicalFilter>();
	if (filter.HasProjectionMap() || filter.expressions.size() != 1 ||
	    filter.children[0]->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = filter.children[0]->Cast<LogicalComparisonJoin>();
	const auto &predicate = *filter.expressions.front();
	if (join.join_type != JoinType::INNER || !BoundComparisonExpression::IsComparison(predicate) ||
	    !predicate.CanThrow() || ExpressionBarrier::Contains(predicate) || predicate.IsVolatile()) {
		return;
	}
	const auto &comparison = predicate.Cast<BoundFunctionExpression>();
	const auto &left = BoundComparisonExpression::Left(comparison);
	const auto &right = BoundComparisonExpression::Right(comparison);
	const bool constant_left = left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
	const auto &sum = constant_left ? right : left;
	if ((!constant_left && right.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) ||
	    sum.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION || !sum.GetReturnType().IsSigned()) {
		return;
	}
	const auto &addition = sum.Cast<BoundFunctionExpression>();
	if (addition.Function().GetName() != "+" || addition.GetChildren().size() != 2 ||
	    addition.Function().GetStatisticsCallback() !=
	        AddFunction::GetFunction(sum.GetReturnType(), sum.GetReturnType()).GetStatisticsCallback()) {
		return;
	}
	if (!FilterPushdown::HasUnfilteredInputsAndSafeConditions(join)) {
		return;
	}
	for (auto &input : join.children) {
		if (AdditionIsSafeOnScan(context, input->Cast<LogicalGet>(), addition)) {
			// The proof belongs to this input. Move the checked predicate without mirroring it to equivalent keys.
			auto join_op = std::move(filter.children[0]);
			filter.children[0] = std::move(input);
			input = std::move(op);
			op = std::move(join_op);
			return;
		}
	}
}

static void InspectFilters(ClientContext &context, unique_ptr<LogicalOperator> &op, bool pushdown,
                           bool &has_multi_binding_filter) {
	for (auto &child : op->children) {
		InspectFilters(context, child, pushdown, has_multi_binding_filter);
	}
	if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
		for (auto &expr : op->expressions) {
			has_multi_binding_filter = has_multi_binding_filter || HasMultipleBindings(*expr);
		}
		if (pushdown) {
			PushDownSafeAddition(context, op);
		}
	}
}

bool FilterStatisticsOptimizer::ContainsDelimJoin(const LogicalOperator &op) const {
	if (op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
		return true;
	}
	for (auto &child : op.children) {
		if (ContainsDelimJoin(*child)) {
			return true;
		}
	}
	return false;
}

//! Collects the columns that the filters and join conditions of the plan read
static void GetComparedBindings(LogicalOperator &op, column_binding_set_t &bindings) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN: {
		auto add_binding = [&](const BoundColumnRefExpression &ref) {
			if (ref.Depth() == 0) {
				bindings.insert(ref.Binding());
			}
		};
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(**expr, add_binding);
		});
		break;
	}
	default:
		break;
	}
	for (auto &child : op.children) {
		GetComparedBindings(*child, bindings);
	}
}

//! Adds the columns that the compared columns are computed from, so that a comparison above a projection, an
//! aggregate, a set operation or a reference to a materialized CTE is traced to the scans below it.
//! Columns that any other operator computes (a window, an unnest, a recursive CTE, ...) are not traced: a comparison
//! with such a column is only folded by the statistics propagation that runs after the join order.
static void AddSourceBindings(LogicalOperator &op, column_binding_set_t &bindings,
                              unordered_map<TableIndex, vector<ColumnBinding>> &cte_bindings) {
	auto is_compared = [&](TableIndex table_index, idx_t column_idx) {
		return bindings.find(ColumnBinding(table_index, ProjectionIndex(column_idx))) != bindings.end();
	};
	auto add_sources = [&](const Expression &expr) {
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &ref) {
			if (ref.Depth() == 0) {
				bindings.insert(ref.Binding());
			}
		});
	};
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			if (is_compared(projection.table_index, i)) {
				add_sources(*projection.expressions[i]);
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggregate = op.Cast<LogicalAggregate>();
		for (idx_t i = 0; i < aggregate.groups.size(); i++) {
			if (is_compared(aggregate.group_index, i)) {
				add_sources(*aggregate.groups[i]);
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT: {
		auto &setop = op.Cast<LogicalSetOperation>();
		for (auto &child : setop.children) {
			auto child_bindings = child->GetColumnBindings();
			for (idx_t i = 0; i < MinValue<idx_t>(setop.column_count, child_bindings.size()); i++) {
				if (is_compared(setop.table_index, i)) {
					bindings.insert(child_bindings[i]);
				}
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
		// the references to the CTE are in the query that uses it: trace that before the definition
		cte_bindings[op.Cast<LogicalMaterializedCTE>().table_index] = op.children[0]->GetColumnBindings();
		AddSourceBindings(*op.children[1], bindings, cte_bindings);
		AddSourceBindings(*op.children[0], bindings, cte_bindings);
		return;
	}
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &cte_ref = op.Cast<LogicalCTERef>();
		auto entry = cte_bindings.find(cte_ref.cte_index);
		if (entry == cte_bindings.end()) {
			break;
		}
		auto &definition_bindings = entry->second;
		for (idx_t i = 0; i < MinValue<idx_t>(cte_ref.chunk_types.size(), definition_bindings.size()); i++) {
			if (is_compared(cte_ref.table_index, i)) {
				bindings.insert(definition_bindings[i]);
			}
		}
		break;
	}
	default:
		break;
	}
	for (auto &child : op.children) {
		AddSourceBindings(*child, bindings, cte_bindings);
	}
}

//! Whether a scan of the plan emits one of the bindings from a column that holds only NULLs
static bool ScansAllNullBinding(ClientContext &context, LogicalOperator &op, const column_binding_set_t &bindings) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto &column_ids = get.GetColumnIds();
		for (idx_t i = 0; i < column_ids.size(); i++) {
			if (bindings.find(ColumnBinding(get.table_index, ProjectionIndex(i))) == bindings.end()) {
				continue;
			}
			auto stats = StatisticsPropagator::GetColumnStatistics(context, get, column_ids[i]);
			if (StatisticsPropagator::HasNoValidValue(stats.get())) {
				return true;
			}
		}
	}
	for (auto &child : op.children) {
		if (ScansAllNullBinding(context, *child, bindings)) {
			return true;
		}
	}
	return false;
}

bool FilterStatisticsOptimizer::ComparesAllNullColumn(LogicalOperator &plan) const {
	column_binding_set_t bindings;
	GetComparedBindings(plan, bindings);
	if (bindings.empty()) {
		return false;
	}
	unordered_map<TableIndex, vector<ColumnBinding>> cte_bindings;
	AddSourceBindings(plan, bindings, cte_bindings);
	return ScansAllNullBinding(optimizer.context, plan, bindings);
}

bool FilterStatisticsOptimizer::Optimize(unique_ptr<LogicalOperator> &plan) {
	if (optimizer.OptimizerDisabled(OptimizerType::STATISTICS_PROPAGATION) || ContainsDelimJoin(*plan)) {
		return false;
	}
	// a comparison with a column that holds only NULLs never passes: propagating the statistics here removes
	// the filters and joins on it before the join order is chosen
	bool has_multi_binding_filter = false;
	InspectFilters(optimizer.context, plan, !optimizer.OptimizerDisabled(OptimizerType::FILTER_PUSHDOWN),
	               has_multi_binding_filter);
	if (!has_multi_binding_filter && !ComparesAllNullColumn(*plan)) {
		return false;
	}

	bool filter_bindings_changed = false;
	optimizer.RunOptimizer(OptimizerType::STATISTICS_PROPAGATION, [&]() {
		StatisticsPropagator propagator(optimizer, plan, StatisticsPropagationMode::FILTER_SIMPLIFICATION);
		propagator.PropagateStatistics(plan);
		filter_bindings_changed = propagator.FilterBindingsChanged();
	});
	return filter_bindings_changed;
}

} // namespace duckdb
