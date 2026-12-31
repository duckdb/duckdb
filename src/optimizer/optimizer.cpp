#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain_optimizer.hpp"

#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/column_lifetime_analyzer.hpp"
#include "duckdb/optimizer/common_aggregate_optimizer.hpp"
#include "duckdb/optimizer/constant_or_null_simplification.hpp"
#include "duckdb/optimizer/constant_propagation.hpp"
#include "duckdb/optimizer/cse_optimizer.hpp"
#include "duckdb/optimizer/cte_inlining.hpp"
#include "duckdb/optimizer/cte_join_filter_pusher.hpp"
#include "duckdb/optimizer/deliminator.hpp"
#include "duckdb/optimizer/multi_stage_aggregate_rewriter.hpp"
#include "duckdb/optimizer/empty_result_pullup.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/optimizer/filter_statistics.hpp"
#include "duckdb/optimizer/filter_pullup.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/group_by_top_key.hpp"
#include "duckdb/optimizer/grouping_sets_optimizer.hpp"
#include "duckdb/optimizer/in_clause_rewriter.hpp"
#include "duckdb/optimizer/join_elimination.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/optimizer/join_simplification.hpp"
#include "duckdb/optimizer/limit_pushdown.hpp"
#include "duckdb/optimizer/mark_join_simplifier.hpp"
#include "duckdb/optimizer/regex_range_filter.hpp"
#include "duckdb/optimizer/remove_duplicate_groups.hpp"
#include "duckdb/optimizer/remove_redundant_distinct.hpp"
#include "duckdb/optimizer/remove_redundant_order.hpp"
#include "duckdb/optimizer/remove_redundant_order_keys.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/optimizer/row_group_pruner.hpp"
#include "duckdb/optimizer/sampling_pushdown.hpp"
#include "duckdb/optimizer/scalar_aggregate_merger.hpp"
#include "duckdb/optimizer/scalar_fn_pushdown.hpp"
#include "duckdb/optimizer/self_join_aggregate.hpp"
#include "duckdb/optimizer/set_operation_aggregate.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/optimizer/aggregate_function_rewriter.hpp"
#include "duckdb/optimizer/aggregate_reuse.hpp"
#include "duckdb/optimizer/topn_optimizer.hpp"
#include "duckdb/optimizer/topn_window_elimination.hpp"
#include "duckdb/optimizer/type_pushdown.hpp"
#include "duckdb/optimizer/unnest_rewriter.hpp"
#include "duckdb/optimizer/late_materialization.hpp"
#include "duckdb/optimizer/common_subplan_optimizer.hpp"
#include "duckdb/optimizer/partitioned_execution.hpp"
#include "duckdb/optimizer/window_join_pushdown.hpp"
#include "duckdb/optimizer/window_self_join.hpp"
#include "duckdb/optimizer/window_fusion.hpp"
#include "duckdb/optimizer/row_number_rewriter.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/optimizer/partial_aggregate_pushdown.hpp"
#include "duckdb/optimizer/projection_pullup.hpp"
#include "duckdb/optimizer/projection_placement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_plan_verifier.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/main/settings/optimizer.hpp"
#include "duckdb/optimizer/disjunctive_join_rewriter.hpp"

namespace duckdb {

Optimizer::Optimizer(Binder &binder, ClientContext &context)
    : context(context), binder(binder), rewriter(context),
      enable_optimizer(Settings::Get<EnableOptimizerSetting>(context)),
      verify_column_bindings(Settings::Get<DebugVerifyColumnBindingsSetting>(context)) {
}

ClientContext &Optimizer::GetContext() {
	return context;
}

bool Optimizer::OptimizerDisabled(OptimizerType type) {
	return !enable_optimizer || DBConfig::GetConfig(context).IsOptimizerDisabled(type);
}

bool Optimizer::OptimizerDisabled(ClientContext &context_p, OptimizerType type) {
	if (!Settings::Get<EnableOptimizerSetting>(context_p)) {
		// all optimizes are disabled
		return true;
	}
	auto &config = DBConfig::GetConfig(context_p);
	return config.IsOptimizerDisabled(type);
}

MetricsTimer Optimizer::StartProfiler(OptimizerType type) {
	auto &profiler = QueryProfiler::Get(context);
	if (!profiler.IsEnabled()) {
		return MetricsTimer();
	}
	return profiler.StartTimerInternal("optimizer." + StringUtil::Lower(EnumUtil::ToString(type)));
}

void Optimizer::RunOptimizer(OptimizerType type, const std::function<void()> &callback) {
	context.InterruptCheck();

	if (OptimizerDisabled(type)) {
		// optimizer is marked as disabled: skip
		return;
	}
	{
		auto optimizer_timer = StartProfiler(type);
		callback();
	}
	if (plan) {
		Verify(*plan);
	}
}

void Optimizer::Verify(LogicalOperator &op) {
	if (verify_column_bindings) {
		LogicalPlanVerifier::Verify(context, op);
	}
}

// RemoveUnusedColumns renumbers bindings, so RemapProjectionMap can match a stale binding to a
// different column rather than dropping it
static void ClearProjectionMaps(LogicalOperator &op) {
	for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
		if (auto projection_map = LogicalOperatorVisitor::GetProjectionMap(op, child_index)) {
			projection_map->clear();
		}
		ClearProjectionMaps(*op.children[child_index]);
	}
}

static bool HasMaterializedCTE(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		return true;
	}
	for (auto &child : op.children) {
		if (HasMaterializedCTE(*child)) {
			return true;
		}
	}
	return false;
}

static bool HasOnlyLeafExpressions(const LogicalOperator &op) {
	bool only_leaves = true;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expression) {
		switch ((*expression)->GetExpressionClass()) {
		case ExpressionClass::BOUND_COLUMN_REF:
		case ExpressionClass::BOUND_CONSTANT:
		case ExpressionClass::BOUND_PARAMETER:
			break;
		default:
			only_leaves = false;
			break;
		}
	});
	return only_leaves;
}

static bool ReadsAllColumns(const LogicalOperator &projection) {
	auto &input = *projection.children[0];
	if (input.type == LogicalOperatorType::LOGICAL_DUMMY_SCAN || input.type == LogicalOperatorType::LOGICAL_INSERT) {
		return true;
	}
	column_binding_set_t read_columns;
	for (auto &expression : projection.expressions) {
		if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			read_columns.insert(expression->Cast<BoundColumnRefExpression>().Binding());
		}
	}
	return read_columns.size() == input.GetColumnBindings().size();
}

//! Returns the source of a plan that only passes given rows on, or nullptr
static optional_ptr<LogicalOperator> FindGivenRows(LogicalOperator &op) {
	optional_ptr<LogicalOperator> source;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
		source = op;
		break;
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		if (op.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
			source = op;
		}
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_PREPARE:
	case LogicalOperatorType::LOGICAL_EXPLAIN:
		if (!op.children.empty()) {
			source = FindGivenRows(*op.children[0]);
		}
		break;
	default:
		break;
	}
	if (!source || !HasOnlyLeafExpressions(op)) {
		return nullptr;
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && !ReadsAllColumns(op)) {
		return nullptr;
	}
	return source;
}

static void EstimateGivenRows(ClientContext &context, LogicalOperator &plan, LogicalOperator &source) {
	source.SetEstimatedCardinality(source.type == LogicalOperatorType::LOGICAL_CHUNK_GET
	                                   ? source.Cast<LogicalColumnDataGet>().collection->Count()
	                                   : source.EstimateCardinality(context));
	for (optional_ptr<LogicalOperator> op = plan; op != &source; op = op->children[0]) {
		// stores the estimate in the operator
		op->EstimateCardinality(context);
	}
}

void Optimizer::RunBuiltInOptimizers() {
	switch (plan->type) {
	case LogicalOperatorType::LOGICAL_TRANSACTION:
	case LogicalOperatorType::LOGICAL_PRAGMA:
	case LogicalOperatorType::LOGICAL_SET:
	case LogicalOperatorType::LOGICAL_RESET:
	case LogicalOperatorType::LOGICAL_ATTACH:
	case LogicalOperatorType::LOGICAL_DETACH:
	case LogicalOperatorType::LOGICAL_LOAD:
	case LogicalOperatorType::LOGICAL_VACUUM:
	case LogicalOperatorType::LOGICAL_CONNECT:
	case LogicalOperatorType::LOGICAL_DISCONNECT:
	case LogicalOperatorType::LOGICAL_EXTERNAL_RESOURCE:
	case LogicalOperatorType::LOGICAL_ALTER:
	case LogicalOperatorType::LOGICAL_DROP:
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
	case LogicalOperatorType::LOGICAL_CREATE_SEQUENCE:
	case LogicalOperatorType::LOGICAL_CREATE_VIEW:
	case LogicalOperatorType::LOGICAL_CREATE_SCHEMA:
	case LogicalOperatorType::LOGICAL_CREATE_MACRO:
	case LogicalOperatorType::LOGICAL_CREATE_TYPE:
	case LogicalOperatorType::LOGICAL_CREATE_TRIGGER:
	case LogicalOperatorType::LOGICAL_UPDATE_EXTENSIONS:
	case LogicalOperatorType::LOGICAL_CREATE_SECRET:
	case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR:
		// skip optimizing simple & often-occurring plans unaffected by rewrites
		if (plan->children.empty() && plan->expressions.empty()) {
			return;
		}
		break;
	default:
		break;
	}
	// determine which secure views may expose the statistics of their contents - this runs before any rewrites so
	// that the filters the optimizer pushes into a view are not mistaken for the view restricting its own rows
	LogicalSecureView::AnalyzeStatistics(*plan);

	// first we perform expression rewrites using the ExpressionRewriter
	// this does not change the logical plan structure, but only simplifies the expression trees
	RunOptimizer(OptimizerType::EXPRESSION_REWRITER, [&]() {
		rewriter.VisitOperator(*plan);
		ConstantOrNullSimplification constant_or_null_simplification(context);
		plan = constant_or_null_simplification.Optimize(std::move(plan));
	});

	// the other optimizers have no choice in a plan that only passes given rows on
	auto given_rows = FindGivenRows(*plan);
	if (given_rows) {
		EstimateGivenRows(context, *plan, *given_rows);
		plan->ResolveOperatorTypes();
		return;
	}

	// try to inline CTEs instead of materialization
	RunOptimizer(OptimizerType::CTE_INLINING, [&]() {
		CTEInlining cte_inlining(*this);
		plan = cte_inlining.Optimize(std::move(plan));
	});

	// Rewrites a self-join on equal keys and one inequality, read only through its keys by a parent that ignores
	// duplicates, into GROUP BY keys HAVING min(x) <> max(x) over one scan. Runs before filter pushdown, which
	// would move the join's filters into the scans and hide the pattern
	RunOptimizer(OptimizerType::SELF_JOIN_AGGREGATE, [&]() {
		SelfJoinAggregate self_join_aggregate(*this);
		plan = self_join_aggregate.Optimize(std::move(plan));
	});

	// An INNER join against a relation that only predicates read, and that they compare with one other relation
	// only, becomes a SEMI join on that relation when repeated rows do not matter. Runs before filter pushdown,
	// which then pushes the remaining filters below the SEMI join
	RunOptimizer(OptimizerType::JOIN_TO_SEMI_JOIN, [&]() {
		JoinSimplification join_simplification(context, JoinSimplificationPhase::BEFORE_FILTER_PUSHDOWN);
		join_simplification.Optimize(plan);
	});

	// computes sibling scalar aggregates over the same table(s) in one pass, while their predicates are still filters
	RunOptimizer(OptimizerType::SCALAR_AGGREGATE_MERGE, [&]() {
		ScalarAggregateMerger scalar_aggregate_merger(*this);
		scalar_aggregate_merger.Optimize(plan);
	});

	// Rewrites AVG(x) -> SUM(x)/COUNT(x) and SUM(x+C) -> SUM(x) + C*COUNT(x)
	RunOptimizer(OptimizerType::AGGREGATE_FUNCTION_REWRITER, [&]() {
		AggregateFunctionRewriter aggregate_function_rewriter(*this);
		aggregate_function_rewriter.Optimize(plan);
	});

	// remove ORDER BY operators whose order is discarded by the operators above them
	RunOptimizer(OptimizerType::REDUNDANT_ORDER, [&]() {
		RemoveRedundantOrder remove_redundant_order;
		remove_redundant_order.Optimize(plan);
	});

	RunOptimizer(OptimizerType::CONSTANT_PROPAGATION, [&]() {
		ConstantPropagation constant_propagation(context);
		constant_propagation.Optimize(*plan);
	});

	// perform filter pullup
	RunOptimizer(OptimizerType::FILTER_PULLUP, [&]() {
		FilterPullup filter_pullup(context);
		plan = filter_pullup.Rewrite(std::move(plan));
	});

	// Simplify constant-input MARK joins before filter pushdown.
	RunOptimizer(OptimizerType::MARK_JOIN_SIMPLIFIER, [&]() {
		MarkJoinSimplifier mark_simplifier(*this);
		mark_simplifier.OptimizeConstantInput(plan);
	});

	// perform filter pushdown
	RunOptimizer(OptimizerType::FILTER_PUSHDOWN, [&]() {
		FilterPushdown filter_pushdown(*this);
		plan = filter_pushdown.Rewrite(std::move(plan));
	});

	// Expose filtering joins before choosing aggregate key domains.
	RunOptimizer(OptimizerType::MARK_JOIN_SIMPLIFIER, [&]() {
		MarkJoinSimplifier mark_simplifier(*this);
		mark_simplifier.Optimize(plan);
	});

	bool filter_bindings_changed = false;
	if (!plan->CTEContainsDML()) {
		RunOptimizer(OptimizerType::DUPLICATE_ELIMINATED_DOMAIN, [&]() {
			DuplicateEliminatedDomainOptimizer domain_optimizer(*this);
			domain_optimizer.Optimize(plan);
		});

		FilterStatisticsOptimizer filter_statistics(*this);
		filter_bindings_changed = filter_statistics.Optimize(plan);
	}
	if (filter_bindings_changed ||
	    (!OptimizerDisabled(OptimizerType::CTE_FILTER_PUSHER) && HasMaterializedCTE(*plan))) {
		RunOptimizer(OptimizerType::FILTER_PUSHDOWN,
		             [&]() { plan = FilterPushdown::RewriteAndRestrictCTEs(*this, std::move(plan)); });
	}

	// Add costed correlation-domain joins after scalar restrictions have reached the CTE producers.
	RunOptimizer(OptimizerType::CTE_FILTER_PUSHER, [&]() {
		CTEJoinFilterPusher cte_join_filter_pusher(*this);
		cte_join_filter_pusher.Optimize(*plan);
	});
	CTEFilterDependency::Clear(*plan);

	RunOptimizer(OptimizerType::REGEX_RANGE, [&]() {
		RegexRangeFilter regex_opt(context);
		plan = regex_opt.Rewrite(std::move(plan));
	});

	RunOptimizer(OptimizerType::IN_CLAUSE, [&]() {
		InClauseRewriter ic_rewriter(context, *this);
		plan = ic_rewriter.Rewrite(std::move(plan));
	});

	// removes any redundant DelimGets/DelimJoins
	RunOptimizer(OptimizerType::DELIMINATOR, [&]() {
		Deliminator deliminator(context);
		plan = deliminator.Optimize(std::move(plan));
	});

	// rewrite aggregates over multiple grouping sets (ROLLUP/CUBE/GROUPING SETS) into explicit aggregate plans
	RunOptimizer(OptimizerType::GROUPING_SETS, [&]() {
		GroupingSetsOptimizer grouping_sets_optimizer(*this);
		grouping_sets_optimizer.VisitOperator(plan);
	});

	// Optional aggregate recipes own their optimizer strategy; DISTINCT remains controlled by its dedicated setting.
	MultiStageAggregateRewriter aggregate_rewriter(*this, AggregateRewritePolicy::UNCONDITIONAL,
	                                               !OptimizerDisabled(OptimizerType::DISTINCT_AGGREGATE_REWRITE));
	aggregate_rewriter.VisitOperator(plan);

	if (aggregate_rewriter.HasNewFilters()) {
		// Branching exposes filters shared by all aggregates in each branch.
		RunOptimizer(OptimizerType::FILTER_PUSHDOWN,
		             [&]() { plan = FilterPushdown::RewriteAndRestrictCTEs(*this, std::move(plan)); });
		RunOptimizer(OptimizerType::CTE_FILTER_PUSHER, [&]() {
			CTEJoinFilterPusher cte_join_filter_pusher(*this);
			cte_join_filter_pusher.Optimize(*plan);
		});
		CTEFilterDependency::Clear(*plan);
	}

	RunOptimizer(OptimizerType::DISJUNCTIVE_JOIN_REWRITER, [&]() {
		DisjunctiveJoinRewriter disjunctive_join_rewriter(binder);
		plan = disjunctive_join_rewriter.Optimize(std::move(plan));
	});

	// try to inline CTEs instead of materialization
	RunOptimizer(OptimizerType::CTE_INLINING, [&]() {
		CTEInlining cte_inlining(*this);
		plan = cte_inlining.Optimize(std::move(plan));
	});

	// Pulls up empty results
	RunOptimizer(OptimizerType::EMPTY_RESULT_PULLUP, [&]() {
		EmptyResultPullup empty_result_pullup;
		plan = empty_result_pullup.Optimize(std::move(plan));
	});

	// Chooses how EXCEPT ALL / INTERSECT ALL run, which are set operations until here so that the filters could be
	// moved around them: one aggregate over the UNION ALL of both children, or a join of the numbered rows. The join
	// order, statistics propagation and compressed materialization then see that aggregate or join. Disabling the
	// optimizer type only takes the aggregate away
	const bool use_set_operation_aggregate = !OptimizerDisabled(OptimizerType::SET_OPERATION_AGGREGATE);
	const auto lower_set_operations = [&]() {
		SetOperationAggregate set_operation_aggregate(*this, use_set_operation_aggregate);
		plan = set_operation_aggregate.Optimize(std::move(plan));
	};
	if (use_set_operation_aggregate) {
		RunOptimizer(OptimizerType::SET_OPERATION_AGGREGATE, lower_set_operations);
	} else {
		lower_set_operations();
	}

	// Replaces some window computations with self-joins
	RunOptimizer(OptimizerType::WINDOW_SELF_JOIN, [&]() {
		WindowSelfJoinOptimizer window_self_join_optimizer(*this);
		plan = window_self_join_optimizer.Optimize(std::move(plan));
	});

	// IN-clause rewriting and delim elimination can expose more filtered markers.
	RunOptimizer(OptimizerType::MARK_JOIN_SIMPLIFIER, [&]() {
		MarkJoinSimplifier mark_simplifier(*this);
		mark_simplifier.Optimize(plan);
	});

	// Pull up projection from joins
	RunOptimizer(OptimizerType::PROJECTION_PULLUP, [&]() { ProjectionPullup::Optimize(*this, plan); });

	// Push down joins against windows
	RunOptimizer(OptimizerType::WINDOW_JOIN_PUSHDOWN, [&]() {
		WindowJoinPushdown optimizer;
		plan = optimizer.Optimize(std::move(plan));
	});

	// Simplifies FULL OUTER -> LEFT/RIGHT OUTER -> INNER if NULLs are filtered anyway
	RunOptimizer(OptimizerType::OUTER_JOIN_SIMPLIFICATION, [&]() {
		JoinSimplification join_simplification(context, JoinSimplificationPhase::AFTER_FILTER_PUSHDOWN);
		join_simplification.Optimize(plan);
	});

	// removes duplicate eliminations (DISTINCT, GROUP BY without aggregates) over an input that is already distinct
	RunOptimizer(OptimizerType::REDUNDANT_DISTINCT, [&]() {
		RemoveRedundantDistinct remove_redundant_distinct;
		remove_redundant_distinct.VisitOperator(plan);
	});

	// removes the outer joins that can be removed before the join order is chosen, so that the join order sees the
	// plan without them; a second run after UNUSED_COLUMNS removes the ones only column pruning exposes
	RunOptimizer(OptimizerType::JOIN_ELIMINATION, [&]() {
		JoinElimination join_elimination;
		plan = join_elimination.Optimize(std::move(plan));
	});

	// then we perform the join ordering optimization
	// this also rewrites cross products + filters into joins and performs filter pushdowns
	RunOptimizer(OptimizerType::JOIN_ORDER, [&]() {
		JoinOrderOptimizer optimizer(context);
		plan = optimizer.Optimize(std::move(plan));
	});

	// Reuse exact aggregate payloads exposed by filtering SEMI joins.
	RunOptimizer(OptimizerType::AGGREGATE_REUSE, [&]() {
		plan->ResolveOperatorTypes();
		AggregateReuseOptimizer aggregate_reuse(*this);
		aggregate_reuse.CollectCTEs(*plan);
		aggregate_reuse.VisitOperator(plan);
	});

	// Pre-aggregate SUM/COUNT below joins when GROUP BY is on dimension columns
	// and the fact side dominates cardinality — reduces probe-side work.
	RunOptimizer(OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN, [&]() {
		PartialAggregatePushdown partial_aggregate_pushdown(*this, *plan);
		partial_aggregate_pushdown.VisitOperator(plan);
	});

	// Rewrites f(CASE WHEN c THEN x END) -> f(x) FILTER (WHERE c). Runs after the rewrites that match aggregates
	// without a filter (aggregate reuse, partial aggregate pushdown), so that these still see the CASE.
	RunOptimizer(OptimizerType::CASE_TO_FILTER_AGGREGATE, [&]() {
		AggregateFunctionRewriter aggregate_function_rewriter(*this);
		// DML CTEs can invalidate the table statistics captured during planning.
		aggregate_function_rewriter.RewriteCaseToFilter(plan, !plan->CTEContainsDML());
	});

	RunOptimizer(OptimizerType::REDUNDANT_ORDER_KEYS, [&]() {
		RemoveRedundantOrderKeys remove_redundant_order_keys;
		remove_redundant_order_keys.Optimize(*plan);
	});

	// rewrites UNNESTs in DelimJoins by moving them to the projection
	RunOptimizer(OptimizerType::UNNEST_REWRITER, [&]() {
		UnnestRewriter unnest_rewriter(context);
		plan = unnest_rewriter.Optimize(std::move(plan));
	});

	// removes unused columns
	RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&]() {
		RemoveUnusedColumns unused(*this);
		unused.VisitOperator(plan);
	});

	// a join whose inner side was only read by columns that nothing reads can be removed now; the columns that only
	// that join read are pruned in turn
	bool removed_join = false;
	RunOptimizer(OptimizerType::JOIN_ELIMINATION, [&]() {
		JoinElimination join_elimination;
		plan = join_elimination.Optimize(std::move(plan));
		removed_join = join_elimination.RemovedJoin();
	});
	if (removed_join) {
		RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&]() {
			RemoveUnusedColumns unused(*this);
			unused.VisitOperator(plan);
		});
	}

	// Remove duplicate groups from aggregates
	RunOptimizer(OptimizerType::DUPLICATE_GROUPS, [&]() {
		RemoveDuplicateGroups remove(*this);
		remove.VisitOperator(*plan);
	});

	// then we extract common subexpressions inside the different operators
	RunOptimizer(OptimizerType::COMMON_SUBEXPRESSIONS, [&]() {
		CommonSubExpressionOptimizer cse_optimizer(binder);
		cse_optimizer.VisitOperator(*plan);
	});

	// creates projection maps so unused columns are projected out early
	RunOptimizer(OptimizerType::COLUMN_LIFETIME, [&]() {
		ColumnLifetimeAnalyzer column_lifetime(*this, *plan, true);
		column_lifetime.VisitOperator(*plan);
	});

	// Once we know the column lifetime, we have more information regarding
	// what relations should be the build side/probe side.
	RunOptimizer(OptimizerType::BUILD_SIDE_PROBE_SIDE, [&]() {
		BuildProbeSideOptimizer build_probe_side_optimizer(context, *plan);
		build_probe_side_optimizer.VisitOperator(*plan);
	});

	// convert common subplans into materialized CTEs
	// Skip when the plan contains a DML CTE: table statistics are stale at plan
	// time and could cause incorrect deduplication of scans across a DML boundary.
	if (!plan->CTEContainsDML()) {
		RunOptimizer(OptimizerType::COMMON_SUBPLAN, [&]() {
			CommonSubplanOptimizer common_subplan_optimizer(*this);
			plan = common_subplan_optimizer.Optimize(std::move(plan));
		});
	}

	// pushes LIMIT below PROJECTION
	RunOptimizer(OptimizerType::LIMIT_PUSHDOWN, [&]() {
		LimitPushdown limit_pushdown;
		plan = limit_pushdown.Optimize(std::move(plan));
	});

	// order row groups by their statistics and prune them for ORDER BY + LIMIT/OFFSET
	// Skip when the plan contains a DML CTE. The row groups to skip for the OFFSET are chosen from the
	// row group statistics at plan time, which the DML CTE can invalidate before the scan runs.
	if (!plan->CTEContainsDML()) {
		RunOptimizer(OptimizerType::ROW_GROUP_PRUNER, [&]() {
			RowGroupPruner row_group_pruner(context);
			plan = row_group_pruner.Optimize(std::move(plan));
		});
	}

	// perform sampling pushdown
	RunOptimizer(OptimizerType::SAMPLING_PUSHDOWN, [&]() {
		SamplingPushdown sampling_pushdown(context);
		plan = sampling_pushdown.Optimize(std::move(plan));
	});

	// transform ORDER BY + LIMIT to TopN
	RunOptimizer(OptimizerType::TOP_N, [&]() {
		TopN topn(context);
		plan = topn.Optimize(std::move(plan));
	});

	// try to use late materialization
	RunOptimizer(OptimizerType::LATE_MATERIALIZATION, [&]() {
		LateMaterialization late_materialization(*this);
		plan = late_materialization.Optimize(std::move(plan));
	});

	// perform statistics propagation
	// DML CTEs can invalidate the table statistics captured during planning.
	column_binding_map_t<unique_ptr<BaseStatistics>> statistics_map;
	bool propagated_statistics = false;
	bool removed_expressions = false;
	if (!plan->CTEContainsDML()) {
		RunOptimizer(OptimizerType::STATISTICS_PROPAGATION, [&]() {
			StatisticsPropagator propagator(*this, plan);
			propagator.PropagateStatistics(plan);
			statistics_map = propagator.GetStatisticsMap();
			propagated_statistics = true;
			removed_expressions = propagator.HasRemovedExpressions();
		});
	}
	if (propagated_statistics) {
		MultiStageAggregateRewriter costed_rewriter(*this, AggregateRewritePolicy::COST_BASED, false, statistics_map);
		costed_rewriter.VisitOperator(plan);
		if (costed_rewriter.WasChanged()) {
			StatisticsPropagator propagator(*this, plan);
			propagator.PropagateStatistics(plan);
			statistics_map = propagator.GetStatisticsMap();
			removed_expressions |= propagator.HasRemovedExpressions();
		}
		RunOptimizer(OptimizerType::PROJECTION_PLACEMENT, [&]() {
			ProjectionPlacementOptimizer projection_placement(*this, statistics_map);
			projection_placement.Optimize(plan);
		});
	}

	// rewrite row_number window function + filter on row_number to aggregate
	bool topn_used_late_materialization = false;
	RunOptimizer(OptimizerType::TOP_N_WINDOW_ELIMINATION, [&]() {
		TopNWindowElimination topn_window_elimination(context, *this, &statistics_map);
		plan = topn_window_elimination.Optimize(std::move(plan));
		topn_used_late_materialization = topn_window_elimination.UsedLateMaterialization();
	});

	// rewrite unique ranking window function + filters to a fused operator
	RunOptimizer(OptimizerType::WINDOW_FUSION, [&]() {
		WindowFusion window_fusion(context, &statistics_map);
		plan = window_fusion.Optimize(std::move(plan));
	});

	// remove duplicate aggregates
	RunOptimizer(OptimizerType::COMMON_AGGREGATE, [&]() {
		CommonAggregateOptimizer common_aggregate;
		common_aggregate.VisitOperator(*plan);
	});

	// statistics propagation removes filters, join conditions and aggregate children that it proves redundant.
	// this can leave columns in a scan that nothing references any more - prune them again. so does a top-N rewrite
	// with late materialization, which reads the payload in a second scan
	if (removed_expressions || topn_used_late_materialization) {
		RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&]() {
			ClearProjectionMaps(*plan);
			RemoveUnusedColumns unused(*this);
			unused.VisitOperator(plan);
		});
	}

	// creates projection maps so unused columns are projected out early
	RunOptimizer(OptimizerType::COLUMN_LIFETIME, [&]() {
		ColumnLifetimeAnalyzer column_lifetime(*this, *plan, true);
		column_lifetime.VisitOperator(*plan);
	});

	// apply simple expression heuristics to get an initial reordering
	RunOptimizer(OptimizerType::REORDER_FILTER, [&]() {
		ExpressionHeuristics expression_heuristics(*this);
		plan = expression_heuristics.Rewrite(std::move(plan));
	});

	// split pipelines into partitions and union them back together
	// DML CTEs can invalidate the table statistics captured during planning.
	if (!plan->CTEContainsDML()) {
		RunOptimizer(OptimizerType::PARTITIONED_EXECUTION, [&]() {
			PartitionedExecution partitioned_execution(*this, plan);
			partitioned_execution.Optimize(plan);
		});
	}

	// Generate join filters before row-number and scan-expression rewrites.
	RunOptimizer(OptimizerType::JOIN_FILTER_PUSHDOWN, [&]() {
		JoinFilterPushdownOptimizer join_filter_pushdown(*this);
		join_filter_pushdown.Optimize(*plan);
	});

	// Rewrite ROW_NUMBER() OVER() window functions to use the row_number virtual column
	RunOptimizer(OptimizerType::ROW_NUMBER_REWRITER, [&]() {
		RowNumberRewriter window_rewriter;
		plan = window_rewriter.Optimize(std::move(plan));
	});

	// Push down type casts in SELECT e.g. SELECT num::UHUGEINT to file readers.
	RunOptimizer(OptimizerType::TYPE_PUSHDOWN, [&] {
		TypePushdown type_pushdown(context);
		plan = type_pushdown.Optimize(std::move(plan));
	});

	// Pushdown scalar functions in SELECT like SELECT strlen(str) to readers
	RunOptimizer(OptimizerType::SCALAR_FN_PUSHDOWN, [&] {
		ScalarFnPushdown fn_pushdown(context);
		plan = fn_pushdown.Optimize(std::move(plan));
	});

	// Bounds the input of grouped aggregates whose Top-N orders by the group keys, and turns a LIMIT over a grouped
	// aggregate into such a Top-N. Runs last: the filter is placed below the finished aggregate.
	RunOptimizer(OptimizerType::GROUP_BY_TOP_KEY, [&]() {
		GroupByTopKey group_by_top_key(*this);
		plan = group_by_top_key.Optimize(std::move(plan));
	});
}

unique_ptr<LogicalOperator> Optimizer::LowerMandatoryAggregateRewrites(unique_ptr<LogicalOperator> plan_p) {
	Verify(*plan_p);
	GroupingSetsOptimizer grouping_sets_optimizer(*this, true);
	grouping_sets_optimizer.VisitOperator(plan_p);
	MultiStageAggregateRewriter aggregate_rewriter(*this, AggregateRewritePolicy::MANDATORY);
	aggregate_rewriter.VisitOperator(plan_p);
	Verify(*plan_p);
	return plan_p;
}

unique_ptr<LogicalOperator> Optimizer::Optimize(unique_ptr<LogicalOperator> plan_p) {
	plan_p = LowerMandatoryAggregateRewrites(std::move(plan_p));
	if (!enable_optimizer) {
		CTEFilterDependency::Clear(*plan_p);
		return plan_p;
	}
	Verify(*plan_p);

	this->plan = std::move(plan_p);

	for (auto &pre_optimizer_extension : OptimizerExtension::Iterate(context)) {
		RunOptimizer(OptimizerType::EXTENSION, [&]() {
			OptimizerExtensionInput input {GetContext(), *this, pre_optimizer_extension.optimizer_info.get()};
			if (pre_optimizer_extension.pre_optimize_function) {
				CTEFilterDependency::Clear(*plan);
				pre_optimizer_extension.pre_optimize_function(input, plan);
			}
		});
	}

	RunBuiltInOptimizers();

	for (auto &optimizer_extension : OptimizerExtension::Iterate(context)) {
		RunOptimizer(OptimizerType::EXTENSION, [&]() {
			OptimizerExtensionInput input {GetContext(), *this, optimizer_extension.optimizer_info.get()};
			if (optimizer_extension.optimize_function) {
				optimizer_extension.optimize_function(input, plan);
			}
		});
	}

	Planner::VerifyPlan(context, plan);

	return std::move(plan);
}

unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, unique_ptr<Expression> c1,
                                                     Identifier alias) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(c1));
	return BindScalarFunction(name, std::move(children), std::move(alias));
}

unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, unique_ptr<Expression> c1,
                                                     unique_ptr<Expression> c2, Identifier alias) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(c1));
	children.push_back(std::move(c2));
	return BindScalarFunction(name, std::move(children), std::move(alias));
}

unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, unique_ptr<Expression> c1,
                                                     unique_ptr<Expression> c2, unique_ptr<Expression> c3) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(c1));
	children.push_back(std::move(c2));
	children.push_back(std::move(c3));
	return BindScalarFunction(name, std::move(children));
}

unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, vector<unique_ptr<Expression>> children,
                                                     Identifier alias) {
	FunctionBinder binder(context);
	ErrorData error;
	auto expr = binder.BindScalarFunction(Identifier::DefaultSchema(), name, std::move(children), error, false, nullptr,
	                                      std::move(alias));
	if (error.HasError()) {
		throw InternalException("Optimizer exception - failed to bind function %s: %s", name, error.Message());
	}
	return expr;
}

} // namespace duckdb
