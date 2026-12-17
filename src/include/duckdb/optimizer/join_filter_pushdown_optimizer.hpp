//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_filter_pushdown_optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"

namespace duckdb {
class Optimizer;
class LogicalCTERef;
class LogicalFilter;
class LogicalRecursiveCTE;
class LogicalAggregate;
class FilterTargetCacheState;

//! A single-column expression traced through the plan. Only BindTarget can turn it into a runtime filter input.
struct JoinFilterPushdownBinding {
	JoinFilterPushdownBinding() = default;
	explicit JoinFilterPushdownBinding(JoinFilterPushdownColumn column);

	JoinFilterPushdownBinding Copy() const;
	bool Pushdown(const Expression &expr);
	optional<JoinFilterPushdownColumn> BindTarget(const LogicalType &type) const;

	idx_t join_filter_idx = DConstants::INVALID_INDEX;
	ColumnBinding probe_column_index;

private:
	friend struct FilterColumnHash;
	friend struct FilterColumnEquality;

	JoinFilterPushdownMode mode = JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION;
	unique_ptr<Expression> input_expression;
};

//! Scan-target availability for grouping keys in the current logical plan.
class JoinFilterTargetCache {
public:
	JoinFilterTargetCache();
	~JoinFilterTargetCache();

	bool HasTargets(LogicalAggregate &aggregate);
	void Invalidate(const LogicalOperator &op);

private:
	unique_ptr<FilterTargetCacheState> state;
};

enum class EqualityPropagation { DISABLED, ENABLED };
enum class GroupingTraversal { DESCEND, STOP };

//! The JoinFilterPushdownOptimizer links comparison joins to data sources to enable dynamic execution-time filter
//! pushdown
class JoinFilterPushdownOptimizer : public LogicalOperatorVisitor {
public:
	explicit JoinFilterPushdownOptimizer(Optimizer &optimizer);

public:
	void Optimize(LogicalOperator &op);
	void VisitOperator(LogicalOperator &op) override;
	//! Find scan targets independently for each column, allowing both NULL-retaining and NULL-rejecting filters.
	//! Equality propagation can return multiple equivalent columns per scan; single-column callers leave it disabled.
	//! Only the join filter pushdown continues into secure views (cross_secure_views): the other callers act on what
	//! they find, e.g. a target's estimated cardinality, which must not depend on a view's contents
	static void GetPushdownFilterTargets(LogicalOperator &op, const vector<JoinFilterPushdownBinding> &columns,
	                                     vector<PushdownFilterTarget> &targets,
	                                     EqualityPropagation equality_propagation = EqualityPropagation::DISABLED,
	                                     bool cross_secure_views = false);
	//! The targets a join filter reaches, through secure views, along equalities, and into the seed of a recursive
	//! CTE on its invariant columns. The map caches the invariant columns of each CTE between calls on one plan
	static void GetPushdownFilterTargets(LogicalOperator &op, const vector<JoinFilterPushdownBinding> &columns,
	                                     vector<PushdownFilterTarget> &targets,
	                                     reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns);

	static bool IsFiltering(const unique_ptr<LogicalOperator> &op,
	                        GroupingTraversal grouping = GroupingTraversal::DESCEND);
	static bool CanGenerateJoinFilters(const LogicalComparisonJoin &join);
	//! The scan that receives an OR of composite Bloom filters from the two LEFT joins below the filter
	//! (GenerateLeftJoinAlternatives), or nullptr when the filter does not generate the alternatives
	static optional_ptr<LogicalOperator>
	GetLeftJoinAlternativeTarget(Optimizer &optimizer, LogicalFilter &filter,
	                             reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns);

private:
	class CTEFilterCollector;
	void GenerateCTEFilters(LogicalOperator &op);
	void GenerateJoinFilters(LogicalComparisonJoin &join);
	void GenerateLeftJoinAlternatives(LogicalFilter &filter);
	static void GetCTEFilterTargets(LogicalOperator &op, const vector<JoinFilterPushdownBinding> &columns,
	                                reference_map_t<LogicalCTERef, vector<JoinFilterPushdownColumn>> &targets);

private:
	Optimizer &optimizer;
	bool use_scan_statistics = false;
	//! Preserve the proof when several joins install dynamic filters on the same seed.
	reference_map_t<LogicalRecursiveCTE, vector<bool>> invariant_columns;
	reference_map_t<LogicalComparisonJoin, vector<JoinFilterPushdownFilter>> cte_filters;
};
} // namespace duckdb
