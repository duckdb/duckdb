#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"

#include "duckdb/common/reference_map.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/scalar/compressed_materialization_utils.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/optimizer/cte_filter_helpers.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"

namespace duckdb {

struct FilterTarget {
	FilterTarget(LogicalOperator &op, vector<JoinFilterPushdownColumn> columns, bool can_push_composite)
	    : op(op), columns(std::move(columns)), can_push_composite(can_push_composite) {
	}

	LogicalOperator &op;
	vector<JoinFilterPushdownColumn> columns;
	bool can_push_composite;
};

struct JoinFilterTargets {
	vector<idx_t> conditions;
	vector<FilterTarget> scans;
};

struct FilterTargets {
	explicit FilterTargets(bool collect_p) : collect(collect_p) {
	}

	void Add(LogicalOperator &op, vector<JoinFilterPushdownColumn> columns, bool can_push_composite = false) {
		found = true;
		if (collect) {
			targets.emplace_back(op, std::move(columns), can_push_composite);
		}
	}

	void Merge(FilterTargets &other) {
		found |= other.found;
		for (auto &target : other.targets) {
			targets.push_back(std::move(target));
		}
	}

	bool Complete() const {
		return found && !collect;
	}

	const bool collect;
	bool found = false;
	vector<FilterTarget> targets;
};

JoinFilterPushdownOptimizer::JoinFilterPushdownOptimizer(Optimizer &optimizer) : optimizer(optimizer) {
}

static bool IsJoinFilterPushdownIntegralType(const LogicalType &type) {
	return type.IsIntegral() && GetTypeIdSize(type.InternalType()) <= GetTypeIdSize(PhysicalType::INT64);
}

static bool IsJoinFilterPushdownIntegralCast(const LogicalType &src, const LogicalType &tgt) {
	return IsJoinFilterPushdownIntegralType(src) && IsJoinFilterPushdownIntegralType(tgt);
}

static bool IsJoinFilterPushdownVariantIntegralCast(const LogicalType &src, const LogicalType &tgt) {
	if (src.id() == LogicalTypeId::VARIANT) {
		return IsJoinFilterPushdownIntegralType(tgt);
	}
	if (tgt.id() == LogicalTypeId::VARIANT) {
		return IsJoinFilterPushdownIntegralType(src);
	}
	return false;
}

struct JoinFilterExpressionPath {
	ColumnBinding binding;
	JoinFilterPushdownMode mode = JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION;
	unique_ptr<Expression> input_expression;
	bool has_struct_extract = false;
};

static void CopyJoinFilterExpression(const Expression &expr, JoinFilterExpressionPath &path) {
	auto result = expr.Copy();
	result->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] = std::move(path.input_expression);
	path.input_expression = std::move(result);
}

static bool PushdownJoinFilterExpressionInternal(const Expression &expr, JoinFilterExpressionPath &path,
                                                 bool allow_struct = false) {
	const auto &return_type = expr.GetReturnType();
	if (return_type.IsNested() && return_type.id() != LogicalTypeId::VARIANT &&
	    !(allow_struct && StructType::IsStruct(return_type))) {
		return false;
	}
	if (return_type.id() == LogicalTypeId::INTERVAL || expr.IsVolatile()) {
		return false;
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF: {
		auto &colref = expr.Cast<BoundColumnRefExpression>();
		if (colref.Depth() != 0) {
			return false;
		}
		path.binding = colref.Binding();
		path.input_expression = make_uniq<BoundReferenceExpression>(return_type, idx_t(0));
		return true;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto &function = expr.Cast<BoundFunctionExpression>();
		if (!BoundCastExpression::IsCast(expr)) {
			idx_t child_idx;
			if (TryGetStructExtractChildIndex(function, child_idx) && !function.GetChildren().empty() &&
			    StructType::IsStruct(function.GetChildren()[0]->GetReturnType())) {
				if (!PushdownJoinFilterExpressionInternal(*function.GetChildren()[0], path, true)) {
					return false;
				}
				path.has_struct_extract = true;
			} else {
				if (function.Function().GetName() != "variant_normalize" || function.GetChildren().size() != 1 ||
				    !PushdownJoinFilterExpressionInternal(*function.GetChildren()[0], path)) {
					return false;
				}
			}
		} else {
			const auto &source = BoundCastExpression::Child(function).GetReturnType();
			const auto &target = function.GetReturnType();
			if ((!IsJoinFilterPushdownIntegralCast(source, target) &&
			     !IsJoinFilterPushdownVariantIntegralCast(source, target)) ||
			    !PushdownJoinFilterExpressionInternal(BoundCastExpression::Child(function), path)) {
				return false;
			}
			if (target.id() == LogicalTypeId::VARIANT) {
				path.mode = JoinFilterPushdownMode::STORAGE_ONLY;
			}
		}
		CopyJoinFilterExpression(expr, path);
		return true;
	}
	default:
		return false;
	}
}

static bool RuntimeFilterInputMatchesType(const Expression &expr, const LogicalType &type) {
	bool found_reference = false;
	bool matches = true;
	ExpressionIterator::VisitExpressionClass(expr, ExpressionClass::BOUND_REF, [&](const Expression &child) {
		found_reference = true;
		auto &ref = child.Cast<BoundReferenceExpression>();
		matches &= ref.Index() == 0 && ref.GetReturnType() == type;
	});
	return found_reference && matches;
}

static bool RuntimeFilterInputHasStructExtract(const Expression &expr) {
	bool result = false;
	ExpressionIterator::VisitExpressionClass(expr, ExpressionClass::BOUND_FUNCTION, [&](const Expression &child) {
		idx_t child_idx;
		result |= TryGetStructExtractChildIndex(child.Cast<BoundFunctionExpression>(), child_idx);
	});
	return result;
}

bool JoinFilterPushdownUtil::PushdownJoinFilterExpression(const Expression &expr, JoinFilterPushdownColumn &filter) {
	JoinFilterExpressionPath path;
	if (!PushdownJoinFilterExpressionInternal(expr, path, filter.input_expression != nullptr)) {
		return false;
	}
	if (filter.input_expression && !RuntimeFilterInputMatchesType(*filter.input_expression, expr.GetReturnType())) {
		return false;
	}
	const auto storage_only =
	    path.mode == JoinFilterPushdownMode::STORAGE_ONLY || filter.mode == JoinFilterPushdownMode::STORAGE_ONLY;
	if (storage_only && (path.has_struct_extract ||
	                     (filter.input_expression && RuntimeFilterInputHasStructExtract(*filter.input_expression)))) {
		return false;
	}
	filter.probe_column_index = path.binding;
	if (storage_only) {
		filter.mode = JoinFilterPushdownMode::STORAGE_ONLY;
		filter.input_expression.reset();
		return true;
	}
	if (filter.input_expression) {
		auto combined = filter.input_expression->Copy();
		ExpressionFilter::ReplaceExpressionRecursive(combined, *path.input_expression);
		filter.input_expression = std::move(combined);
	} else {
		filter.input_expression = std::move(path.input_expression);
	}
	return true;
}

bool JoinFilterPushdownUtil::JoinTypeIsSupported(JoinType join_type) {
	switch (join_type) {
	case JoinType::MARK:
	case JoinType::SINGLE:
	case JoinType::LEFT:
	case JoinType::OUTER:
	case JoinType::ANTI:
	case JoinType::RIGHT_ANTI:
		// cannot generate join filters for these join types
		// mark/single - cannot change cardinality of probe side
		// left/outer always need to include every row from probe side
		// anti - the probe rows without a match are the result
		// right_anti - join filters are generated (see CanGenerateJoinFilters), but the build side optimizer, which
		// asks this function as well, does not take them into account
		return false;
	default:
		return true;
	}
}

struct FilterColumnHash {
	static hash_t HashWithBinding(const JoinFilterPushdownColumn &column, ColumnBinding binding) {
		auto result = CombineHash(Hash(column.join_filter_idx), ColumnBindingHashFunction()(binding));
		result = CombineHash(result, column.storage_type.Hash());
		result = CombineHash(result, Hash(uint8_t(column.mode)));
		if (column.input_expression) {
			result = CombineHash(result, column.input_expression->Hash());
		}
		return result;
	}

	hash_t operator()(const JoinFilterPushdownColumn &column) const {
		return HashWithBinding(column, column.probe_column_index);
	}
};

struct FilterColumnEquality {
	static bool EqualsIgnoringBinding(const JoinFilterPushdownColumn &a, const JoinFilterPushdownColumn &b) {
		if (a.join_filter_idx != b.join_filter_idx || a.storage_type != b.storage_type || a.mode != b.mode ||
		    bool(a.input_expression) != bool(b.input_expression)) {
			return false;
		}
		return !a.input_expression || a.input_expression->Equals(*b.input_expression);
	}

	bool operator()(const JoinFilterPushdownColumn &a, const JoinFilterPushdownColumn &b) const {
		return a.probe_column_index == b.probe_column_index && EqualsIgnoringBinding(a, b);
	}
};

using filter_column_set_t = unordered_set<JoinFilterPushdownColumn, FilterColumnHash, FilterColumnEquality>;
using filter_equality_graph_t = column_binding_map_t<vector<ColumnBinding>>;

enum class FilterTargetMode : uint8_t { SCANS, CTE_REFERENCES };

class FilterTargetCacheState {
public:
	using group_targets_t = unordered_map<JoinFilterPushdownColumn, bool, FilterColumnHash, FilterColumnEquality>;
	reference_map_t<const LogicalOperator, group_targets_t> grouped_targets;
	reference_map_t<const LogicalOperator, bool> skippable_subtrees;
};

class FilterTargetFinder {
public:
	explicit FilterTargetFinder(FilterTargetMode mode,
	                            EqualityPropagation equality_propagation = EqualityPropagation::DISABLED,
	                            bool cross_secure_views = false, optional_ptr<FilterTargetCacheState> cache = nullptr)
	    : mode(mode), equality_propagation(equality_propagation), cross_secure_views(cross_secure_views), cache(cache) {
	}

	explicit FilterTargetFinder(reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns_p)
	    : FilterTargetFinder(FilterTargetMode::SCANS, EqualityPropagation::ENABLED, true) {
		invariant_columns = invariant_columns_p;
	}

	void Find(LogicalOperator &op, const vector<JoinFilterPushdownColumn> &columns, FilterTargets &targets) {
		FindTargets(op, FilterColumns(columns), targets);
	}

	static JoinFilterTargets PrepareProbeTargets(LogicalComparisonJoin &join,
	                                             reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns);

	bool HasGroupTargets(LogicalAggregate &aggregate, vector<JoinFilterPushdownColumn> &group_columns);

private:
	//! Borrowed for synchronous traversal; remapped columns start without an expansion region.
	struct FilterColumns {
		explicit FilterColumns(const vector<JoinFilterPushdownColumn> &columns,
		                       optional_ptr<const filter_equality_graph_t> expanded_for = nullptr)
		    : columns(columns), expanded_for(expanded_for) {
		}

		const vector<JoinFilterPushdownColumn> &columns;
		const optional_ptr<const filter_equality_graph_t> expanded_for;
		bool can_push_composite = false;

		FilterColumns Remap(const vector<JoinFilterPushdownColumn> &new_columns,
		                    optional_ptr<const filter_equality_graph_t> region = nullptr) const {
			FilterColumns result(new_columns, region);
			result.can_push_composite = can_push_composite;
			return result;
		}
	};

	void FindTargets(LogicalOperator &op, FilterColumns state, FilterTargets &targets);
	void FindJoinFilterTargets(LogicalOperator &op, const FilterColumns &state, FilterTargets &targets);
	void FindSetOperationFilterTargets(LogicalSetOperation &setop, const vector<JoinFilterPushdownColumn> &columns,
	                                   FilterTargets &targets);
	void FindWindowFilterTargets(LogicalWindow &window, const vector<JoinFilterPushdownColumn> &columns,
	                             FilterTargets &targets);
	static void FindScanFilterTargets(LogicalGet &get, const FilterColumns &state, FilterTargets &targets);
	static void PushdownProjectionColumns(LogicalProjection &proj, const vector<JoinFilterPushdownColumn> &columns,
	                                      vector<JoinFilterPushdownColumn> &projected_columns);
	static void PushdownAggregateColumns(LogicalAggregate &aggr, const vector<JoinFilterPushdownColumn> &columns,
	                                     vector<JoinFilterPushdownColumn> &group_columns);
	static vector<JoinFilterPushdownColumn>
	ExpandEquivalentFilterColumns(const filter_equality_graph_t &equalities,
	                              const vector<JoinFilterPushdownColumn> &columns);
	static void AddFilterEquality(filter_equality_graph_t &equalities, ColumnBinding lhs, ColumnBinding rhs);
	static void CollectJoinFilterEqualities(const LogicalComparisonJoin &join, filter_equality_graph_t &equalities);
	static bool OperatorHasVolatileExpressions(const LogicalOperator &op);
	static bool FilterTargetPreservesLeftInput(JoinType type);
	static bool FilterTargetPreservesRightInput(JoinType type);

	const filter_equality_graph_t &GetEqualities(const LogicalOperator &op);
	void CollectEqualities(const LogicalOperator &op, const shared_ptr<filter_equality_graph_t> &graph);
	bool CanPropagateEqualities(JoinType join_type) const;
	bool CanTraverse(LogicalOperator &op) const;
	bool CanSkipSubtree(LogicalOperator &op);
	bool CanSkipSubtreeInternal(LogicalOperator &op);

private:
	const FilterTargetMode mode;
	const EqualityPropagation equality_propagation;
	const bool cross_secure_views;
	optional_ptr<FilterTargetCacheState> cache;
	optional_ptr<reference_map_t<LogicalRecursiveCTE, vector<bool>>> invariant_columns;
	reference_map_t<const LogicalOperator, bool> skippable_subtrees;
	reference_map_t<const LogicalOperator, shared_ptr<filter_equality_graph_t>> equality_graphs;
	unordered_set<TableIndex> skippable_ctes;
};

void FilterTargetFinder::PushdownProjectionColumns(LogicalProjection &proj,
                                                   const vector<JoinFilterPushdownColumn> &columns,
                                                   vector<JoinFilterPushdownColumn> &projected_columns) {
	for (auto &filter : columns) {
		if (filter.probe_column_index.table_index != proj.table_index) {
			continue;
		}
		auto candidate = filter.Copy();
		auto &expr = proj.GetExpression(candidate.probe_column_index);
		if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(expr, candidate)) {
			continue;
		}
		projected_columns.push_back(std::move(candidate));
	}
}

void FilterTargetFinder::PushdownAggregateColumns(LogicalAggregate &aggr,
                                                  const vector<JoinFilterPushdownColumn> &columns,
                                                  vector<JoinFilterPushdownColumn> &group_columns) {
	for (auto &filter : columns) {
		if (filter.probe_column_index.table_index != aggr.group_index) {
			continue;
		}
		const auto group_index = filter.probe_column_index.column_index;
		bool present_in_all = true;
		for (auto &grouping_set : aggr.grouping_sets) {
			present_in_all &= grouping_set.count(group_index) != 0;
		}
		if (!present_in_all) {
			continue;
		}
		auto candidate = filter.Copy();
		auto &expr = aggr.GetGroupExpression(group_index);
		if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(expr, candidate)) {
			continue;
		}
		group_columns.push_back(std::move(candidate));
	}
}

void FilterTargetFinder::AddFilterEquality(filter_equality_graph_t &equalities, ColumnBinding lhs, ColumnBinding rhs) {
	equalities[lhs].push_back(rhs);
	equalities[rhs].push_back(lhs);
}

void FilterTargetFinder::CollectJoinFilterEqualities(const LogicalComparisonJoin &join,
                                                     filter_equality_graph_t &equalities) {
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    condition.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    condition.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			continue;
		}
		auto &lhs = condition.GetLHS().Cast<BoundColumnRefExpression>();
		auto &rhs = condition.GetRHS().Cast<BoundColumnRefExpression>();
		if (lhs.Depth() == 0 && rhs.Depth() == 0 && lhs.GetReturnType() == rhs.GetReturnType()) {
			AddFilterEquality(equalities, lhs.Binding(), rhs.Binding());
		}
	}
}

void FilterTargetFinder::FindScanFilterTargets(LogicalGet &get, const FilterColumns &state, FilterTargets &targets) {
	if (!get.function.filter_pushdown || get.ordinality_idx.IsValid() || get.extra_info.sample_options) {
		return;
	}
	const unordered_set<ProjectionIndex> projected(get.projection_ids.begin(), get.projection_ids.end());
	vector<JoinFilterPushdownColumn> accepted_columns;
	filter_column_set_t seen;
	for (auto &input_filter : state.columns) {
		const auto &binding = input_filter.probe_column_index;
		if (binding.table_index != get.table_index || !binding.column_index.IsValid() ||
		    binding.column_index >= get.GetColumnIds().size() ||
		    (!projected.empty() && !projected.count(binding.column_index))) {
			continue;
		}
		const auto &column_id = get.GetColumnIndex(binding);
		if (get.function.supports_pushdown_type &&
		    !get.function.supports_pushdown_type(*get.bind_data, column_id.GetPrimaryIndex())) {
			continue;
		}
		auto filter = input_filter.Copy();
		filter.storage_type = get.GetColumnType(column_id);
		if (filter.input_expression && !RuntimeFilterInputMatchesType(*filter.input_expression, filter.storage_type)) {
			continue;
		}
		const auto reconstructed_type = RuntimeFilterCastUtil::GetRuntimeFilterInputType(filter, filter.storage_type);
		if (filter.storage_type.id() == LogicalTypeId::VARIANT &&
		    filter.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
		    reconstructed_type.id() == LogicalTypeId::VARIANT) {
			continue;
		}
		auto inserted = seen.insert(std::move(filter));
		if (inserted.second) {
			accepted_columns.push_back(inserted.first->Copy());
		}
	}
	if (!accepted_columns.empty()) {
		targets.Add(get, std::move(accepted_columns), state.can_push_composite);
	}
}

bool FilterTargetFinder::OperatorHasVolatileExpressions(const LogicalOperator &op) {
	bool result = false;
	LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](const unique_ptr<Expression> *expr) { result |= (*expr)->IsVolatile(); });
	return result;
}

void FilterTargetFinder::FindSetOperationFilterTargets(LogicalSetOperation &setop,
                                                       const vector<JoinFilterPushdownColumn> &columns,
                                                       FilterTargets &targets) {
	for (auto &child : setop.children) {
		vector<JoinFilterPushdownColumn> child_columns;
		const auto child_bindings = child->GetColumnBindings();
		for (auto &filter : columns) {
			if (filter.probe_column_index.table_index != setop.table_index) {
				continue;
			}
			auto candidate = filter.Copy();
			candidate.probe_column_index = child_bindings[filter.probe_column_index.column_index];
			child_columns.push_back(std::move(candidate));
		}
		FindTargets(*child, FilterColumns(child_columns), targets);
		// INTERSECT can match a collated witness and an empty right side can skip the left input.
		if (targets.Complete() || setop.type == LogicalOperatorType::LOGICAL_EXCEPT ||
		    (setop.type == LogicalOperatorType::LOGICAL_INTERSECT && mode == FilterTargetMode::CTE_REFERENCES)) {
			break;
		}
	}
}

bool FilterTargetFinder::FilterTargetPreservesLeftInput(JoinType type) {
	switch (type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		return true;
	default:
		// Filtering a NULL-generating input can create new unmatched rows.
		return false;
	}
}

bool FilterTargetFinder::FilterTargetPreservesRightInput(JoinType type) {
	switch (type) {
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		return true;
	default:
		return false;
	}
}

const filter_equality_graph_t &FilterTargetFinder::GetEqualities(const LogicalOperator &op) {
	auto entry = equality_graphs.find(op);
	if (entry != equality_graphs.end()) {
		return *entry->second;
	}
	auto graph = make_shared_ptr<filter_equality_graph_t>();
	CollectEqualities(op, graph);
	return *graph;
}

bool FilterTargetFinder::CanPropagateEqualities(JoinType type) const {
	// A semi join's matching witness shares its equality key with the surviving output row.
	return type == JoinType::INNER ||
	       (mode == FilterTargetMode::CTE_REFERENCES && (type == JoinType::SEMI || type == JoinType::RIGHT_SEMI));
}

bool FilterTargetFinder::CanTraverse(LogicalOperator &op) const {
	if (mode == FilterTargetMode::CTE_REFERENCES) {
		return ClassifyLogicalOperatorLocalRepeatability(op) == LogicalOperatorRepeatability::REPEATABLE;
	}
	return !OperatorHasVolatileExpressions(op);
}

bool FilterTargetFinder::CanSkipSubtree(LogicalOperator &op) {
	auto &skippable = cache ? cache->skippable_subtrees : skippable_subtrees;
	auto entry = skippable.find(op);
	if (entry != skippable.end()) {
		return entry->second;
	}
	const auto result = CanSkipSubtreeInternal(op);
	skippable.emplace(op, result);
	return result;
}

void FilterTargetFinder::CollectEqualities(const LogicalOperator &op,
                                           const shared_ptr<filter_equality_graph_t> &graph) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (!CanPropagateEqualities(join.join_type)) {
			return;
		}
		CollectJoinFilterEqualities(join, *graph);
		break;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			auto &expr = *projection.expressions[i];
			if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				continue;
			}
			auto &column = expr.Cast<BoundColumnRefExpression>();
			if (column.Depth() == 0) {
				AddFilterEquality(*graph, ColumnBinding(projection.table_index, ProjectionIndex(i)), column.Binding());
			}
		}
		break;
	}
	default:
		return;
	}
	equality_graphs.emplace(op, graph);
	for (auto &child : op.children) {
		CollectEqualities(*child, graph);
	}
}

bool FilterTargetFinder::CanSkipSubtreeInternal(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		return skippable_ctes.count(op.Cast<LogicalCTERef>().cte_index) != 0;
	}
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE || op.HasLocalSideEffects() || !CanTraverse(op)) {
		return false;
	}
	for (auto &child : op.children) {
		if (!CanSkipSubtree(*child)) {
			return false;
		}
	}
	return true;
}

// The traversal borrows only from its immutable input columns, never from the growing worklist.
// Copies become owned filter columns only after equality expansion has finished.
struct EquivalentFilterColumn {
	reference<const JoinFilterPushdownColumn> source;
	ColumnBinding binding;

	struct Hash {
		hash_t operator()(const EquivalentFilterColumn &column) const {
			return FilterColumnHash::HashWithBinding(column.source.get(), column.binding);
		}
	};
	struct Equality {
		bool operator()(const EquivalentFilterColumn &a, const EquivalentFilterColumn &b) const {
			return a.binding == b.binding &&
			       FilterColumnEquality::EqualsIgnoringBinding(a.source.get(), b.source.get());
		}
	};
};

vector<JoinFilterPushdownColumn>
FilterTargetFinder::ExpandEquivalentFilterColumns(const filter_equality_graph_t &equalities,
                                                  const vector<JoinFilterPushdownColumn> &columns) {
	D_ASSERT(!equalities.empty());
	vector<EquivalentFilterColumn> pending;
	unordered_set<EquivalentFilterColumn, EquivalentFilterColumn::Hash, EquivalentFilterColumn::Equality> seen;
	for (auto &column : columns) {
		EquivalentFilterColumn initial {column, column.probe_column_index};
		if (seen.insert(initial).second) {
			pending.push_back(initial);
		}
	}
	for (idx_t i = 0; i < pending.size(); i++) {
		auto entry = equalities.find(pending[i].binding);
		if (entry == equalities.end()) {
			continue;
		}
		for (auto &binding : entry->second) {
			auto inferred = pending[i];
			inferred.binding = binding;
			if (seen.insert(inferred).second) {
				pending.push_back(inferred);
			}
		}
	}
	vector<JoinFilterPushdownColumn> result;
	result.reserve(pending.size());
	for (auto &column : pending) {
		auto inferred = column.source.get().Copy();
		inferred.probe_column_index = column.binding;
		result.push_back(std::move(inferred));
	}
	return result;
}

void FilterTargetFinder::FindJoinFilterTargets(LogicalOperator &op, const FilterColumns &state,
                                               FilterTargets &targets) {
	const bool both_inputs = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
	                         CanPropagateEqualities(op.Cast<LogicalComparisonJoin>().join_type);
	if (!both_inputs) {
		const auto join_type = op.Cast<LogicalComparisonJoin>().join_type;
		if (FilterTargetPreservesRightInput(join_type)) {
			FilterTargets right_targets(targets.collect);
			FindTargets(*op.children[1], state, right_targets);
			// An empty build can skip the probe input, including expressions outside the filtered branch.
			if (right_targets.found && CanSkipSubtree(*op.children[0])) {
				targets.Merge(right_targets);
			}
			return;
		}
		if (!FilterTargetPreservesLeftInput(join_type)) {
			return;
		}
	}
	optional_ptr<const filter_equality_graph_t> equalities;
	if (both_inputs && equality_propagation == EqualityPropagation::ENABLED) {
		equalities = GetEqualities(op);
	}
	const auto needs_expansion = equalities && state.expanded_for.get() != equalities.get() && !equalities->empty();
	vector<JoinFilterPushdownColumn> expanded_columns;
	if (needs_expansion) {
		expanded_columns = ExpandEquivalentFilterColumns(*equalities, state.columns);
	}
	// Remapping creates fresh state; unchanged columns share their expansion within the same equality region.
	const auto child_state = state.Remap(needs_expansion ? expanded_columns : state.columns, equalities);
	FindTargets(*op.children[0], child_state, targets);
	if (!both_inputs || targets.Complete()) {
		return;
	}
	FilterTargets right_targets(targets.collect);
	FindTargets(*op.children[1], child_state, right_targets);
	// An empty build can skip the probe input, including expressions outside the filtered branch.
	if (right_targets.found && CanSkipSubtree(*op.children[0])) {
		targets.Merge(right_targets);
	}
}

void FilterTargetFinder::FindWindowFilterTargets(LogicalWindow &window, const vector<JoinFilterPushdownColumn> &columns,
                                                 FilterTargets &targets) {
	vector<JoinFilterPushdownColumn> partition_columns;
	for (auto &filter : columns) {
		bool shared_partition = filter.probe_column_index.table_index != window.window_index;
		for (auto &expr : window.expressions) {
			bool found = false;
			for (auto &partition : expr->Cast<BoundWindowExpression>().Partitions()) {
				if (partition->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
					continue;
				}
				auto &column = partition->Cast<BoundColumnRefExpression>();
				found |= column.Depth() == 0 && column.Binding() == filter.probe_column_index;
			}
			shared_partition &= found;
		}
		if (shared_partition) {
			partition_columns.push_back(filter.Copy());
		}
	}
	FindTargets(*window.children[0], FilterColumns(partition_columns), targets);
}

// Materialization chose the integral representation from the statistics at this operator. Its operand can
// still throw, and neither narrowing casts nor offset compressors can be evaluated on arbitrary scan rows.
static bool MaterializationCanThrow(const Expression &expr) {
	if (!expr.CanThrow()) {
		return false;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return true;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	auto &children = function.GetChildren();
	if (children.empty() || !IsJoinFilterPushdownIntegralType(children[0]->GetReturnType()) ||
	    !IsJoinFilterPushdownIntegralType(expr.GetReturnType())) {
		return true;
	}
	switch (CMUtils::GetExpressionType(function)) {
	case CMExpressionType::CAST:
		return !RuntimeFilterCastUtil::IsBuiltinCast(expr) || children[0]->CanThrow();
	case CMExpressionType::COMPRESS:
		// Integral offset compression checks the proven range in assertion builds.
		return children.size() != 2 || children[1]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
		       children[0]->CanThrow();
	default:
		return true;
	}
}

// Column remapping proves where each key comes from. A tuple filter also has to preserve evaluation
// of intervening expressions and the cardinality check of a SINGLE join.
static bool CanPushCompositeFilterThrough(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if (op.Cast<LogicalComparisonJoin>().join_type == JoinType::SINGLE) {
			return false;
		}
		break;
	default:
		return false;
	}
	bool can_reorder = true;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		can_reorder &= !MaterializationCanThrow(**expr) && !ExpressionBarrier::Contains(**expr);
	});
	return can_reorder;
}

void FilterTargetFinder::FindTargets(LogicalOperator &op, FilterColumns state, FilterTargets &targets) {
	const auto &columns = state.columns;
	if (columns.empty() || !CanTraverse(op)) {
		return;
	}
	state.can_push_composite = state.can_push_composite && CanPushCompositeFilterThrough(op);
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		if (mode == FilterTargetMode::SCANS) {
			FindScanFilterTargets(op.Cast<LogicalGet>(), state, targets);
		}
		break;
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		if (mode != FilterTargetMode::CTE_REFERENCES) {
			break;
		}
		auto &ref = op.Cast<LogicalCTERef>();
		if (ref.is_recurring || ref.correlated_columns != 0) {
			break;
		}
		vector<JoinFilterPushdownColumn> accepted;
		for (auto &input_column : columns) {
			if (input_column.probe_column_index.table_index != ref.table_index ||
			    !input_column.probe_column_index.column_index.IsValid() ||
			    input_column.probe_column_index.column_index.GetIndex() >= ref.chunk_types.size()) {
				continue;
			}
			auto column = input_column.Copy();
			column.storage_type = ref.chunk_types[column.probe_column_index.column_index.GetIndex()];
			if (column.storage_type.id() == LogicalTypeId::VARIANT &&
			    RuntimeFilterCastUtil::GetRuntimeFilterInputType(column, column.storage_type).id() ==
			        LogicalTypeId::VARIANT &&
			    column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION) {
				continue;
			}
			accepted.push_back(std::move(column));
		}
		if (!accepted.empty()) {
			targets.Add(ref, std::move(accepted));
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		vector<JoinFilterPushdownColumn> projected_columns;
		PushdownProjectionColumns(op.Cast<LogicalProjection>(), columns, projected_columns);
		FindTargets(*op.children[0], state.Remap(projected_columns), targets);
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		vector<JoinFilterPushdownColumn> group_columns;
		auto &aggregate = op.Cast<LogicalAggregate>();
		PushdownAggregateColumns(aggregate, columns, group_columns);
		if (cache) {
			targets.found |= HasGroupTargets(aggregate, group_columns);
		} else {
			FindTargets(*op.children[0], state.Remap(group_columns), targets);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_ANY_JOIN: {
		auto &join = op.Cast<LogicalAnyJoin>();
		// Only remove left rows where that cannot introduce null-extended rows or change volatile predicates.
		if (join.join_type != JoinType::INNER || join.condition->IsVolatile()) {
			break;
		}
		FindTargets(*join.children[0], state, targets);
		break;
	}
	case LogicalOperatorType::LOGICAL_UNNEST: {
		vector<JoinFilterPushdownColumn> input_columns;
		for (auto &filter : columns) {
			if (filter.probe_column_index.table_index != op.Cast<LogicalUnnest>().unnest_index) {
				input_columns.push_back(filter.Copy());
			}
		}
		FindTargets(*op.children[0], FilterColumns(input_columns), targets);
		break;
	}
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_UNION:
		FindSetOperationFilterTargets(op.Cast<LogicalSetOperation>(), columns, targets);
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		FindJoinFilterTargets(op, state, targets);
		break;
	case LogicalOperatorType::LOGICAL_WINDOW:
		FindWindowFilterTargets(op.Cast<LogicalWindow>(), columns, targets);
		break;
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
		if (!invariant_columns) {
			break;
		}
		auto &cte = op.Cast<LogicalRecursiveCTE>();
		auto entry = invariant_columns->find(cte);
		if (entry == invariant_columns->end()) {
			entry = invariant_columns->emplace(cte, CTEFilterInfo::GetInvariantRecursiveColumns(cte)).first;
		}
		auto &invariant = entry->second;
		if (invariant.empty()) {
			break;
		}
		auto seed_bindings = cte.children[0]->GetColumnBindings();
		vector<JoinFilterPushdownColumn> seed_columns;
		for (auto &column : columns) {
			auto binding = column.probe_column_index;
			if (binding.table_index == cte.table_index && invariant[binding.column_index]) {
				auto candidate = column.Copy();
				candidate.probe_column_index = seed_bindings[binding.column_index];
				seed_columns.push_back(std::move(candidate));
			}
		}
		FindTargets(*cte.children[0], FilterColumns(seed_columns), targets);
		break;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		if (CanSkipSubtree(*op.children[0])) {
			if (mode == FilterTargetMode::CTE_REFERENCES) {
				// An empty build may skip readers of this effect-free producer.
				skippable_ctes.insert(op.Cast<LogicalMaterializedCTE>().table_index);
			}
			FindTargets(*op.children[1], state, targets);
		}
		break;
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_FILTER:
		FindTargets(*op.children[0], state, targets);
		break;
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
		if (!cross_secure_views) {
			break;
		}
		// a join filter enters the view as a pushed WHERE filter would, and needs no barrier: it cannot fail, as a cast
		// that can fail is a TRY_CAST that keeps the rows it cannot convert for the join
		// (PreserveRuntimeFilterCastErrors)
		FindTargets(*op.children[0], state, targets);
		break;
	default:
		break;
	}
}

bool FilterTargetFinder::HasGroupTargets(LogicalAggregate &aggregate, vector<JoinFilterPushdownColumn> &group_columns) {
	// Group remapping starts a new equality region, independent of the path used to reach the aggregate.
	auto &answers = cache->grouped_targets[aggregate];
	for (auto &column : group_columns) {
		auto entry = answers.find(column);
		if (entry != answers.end()) {
			if (entry->second) {
				return true;
			}
			continue;
		}
		vector<JoinFilterPushdownColumn> input;
		input.push_back(std::move(column));
		FilterTargets result(false);
		FindTargets(*aggregate.children[0], FilterColumns(input), result);
		answers.emplace(std::move(input[0]), result.found);
		if (result.found) {
			return true;
		}
	}
	return false;
}

JoinFilterTargetCache::JoinFilterTargetCache() : state(make_uniq<FilterTargetCacheState>()) {
}

JoinFilterTargetCache::~JoinFilterTargetCache() = default;

bool JoinFilterTargetCache::HasTargets(LogicalAggregate &aggregate) {
	D_ASSERT(aggregate.groups.size() == 1);
	JoinFilterPushdownColumn column;
	if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(*aggregate.groups[0], column)) {
		return false;
	}
	vector<JoinFilterPushdownColumn> group_columns;
	group_columns.push_back(std::move(column));
	FilterTargetFinder finder(FilterTargetMode::SCANS, EqualityPropagation::ENABLED, false, state.get());
	return finder.HasGroupTargets(aggregate, group_columns);
}

void JoinFilterTargetCache::Invalidate(const LogicalOperator &op) {
	state->grouped_targets.erase(op);
	state->skippable_subtrees.erase(op);
}

void JoinFilterPushdownOptimizer::GetPushdownFilterTargets(LogicalOperator &op,
                                                           const vector<JoinFilterPushdownColumn> &columns,
                                                           vector<PushdownFilterTarget> &targets,
                                                           EqualityPropagation equality_propagation,
                                                           bool cross_secure_views) {
	FilterTargetFinder finder(FilterTargetMode::SCANS, equality_propagation, cross_secure_views);
	FilterTargets result(true);
	finder.Find(op, columns, result);
	for (auto &target : result.targets) {
		targets.emplace_back(target.op.Cast<LogicalGet>(), std::move(target.columns));
	}
}

void JoinFilterPushdownOptimizer::GetCTEFilterTargets(
    LogicalOperator &op, const vector<JoinFilterPushdownColumn> &columns,
    reference_map_t<LogicalCTERef, vector<JoinFilterPushdownColumn>> &targets) {
	FilterTargetFinder finder(FilterTargetMode::CTE_REFERENCES, EqualityPropagation::ENABLED);
	FilterTargets result(true);
	finder.Find(op, columns, result);
	for (auto &target : result.targets) {
		auto &cte_columns = targets[target.op.Cast<LogicalCTERef>()];
		for (auto &column : target.columns) {
			cte_columns.push_back(std::move(column));
		}
	}
}

bool JoinFilterPushdownOptimizer::IsFiltering(const unique_ptr<LogicalOperator> &op, GroupingTraversal grouping) {
	if (grouping == GroupingTraversal::STOP && (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
	                                            op->type == LogicalOperatorType::LOGICAL_DISTINCT)) {
		return false;
	}
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op->Cast<LogicalGet>();
		return get.table_filters.HasFilters();
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		return true;
	}
	case LogicalOperatorType::LOGICAL_TOP_N: {
		return true;
	}
	default:
		for (const unique_ptr<LogicalOperator> &child : op->children) {
			if (IsFiltering(child, grouping)) {
				return true;
			}
		}
		return false;
	}
}

//! Collect the casts of input (outermost first) when it is a chain of built-in integral casts over the scan value
static bool GetIntegralCastChain(ClientContext &context, const Expression &input,
                                 vector<reference<const BoundFunctionExpression>> &casts) {
	auto &cast_functions = CastFunctionSet::Get(context);
	optional_ptr<const Expression> current = &input;
	while (BoundCastExpression::IsCast(*current)) {
		auto &cast = current->Cast<BoundFunctionExpression>();
		const auto &source_type = BoundCastExpression::Child(cast).GetReturnType();
		const auto &target_type = cast.GetReturnType();
		if (!IsJoinFilterPushdownIntegralType(source_type) || !IsJoinFilterPushdownIntegralType(target_type) ||
		    !RuntimeFilterCastUtil::IsBuiltinCast(cast) ||
		    cast_functions.CanOverrideDefaultCast(source_type, target_type)) {
			return false;
		}
		casts.push_back(cast);
		current = BoundCastExpression::Child(cast);
	}
	return current->GetExpressionClass() == ExpressionClass::BOUND_REF;
}

//! Prove from the statistics of the scanned column that every cast of the filter input succeeds and returns its
//! input value. A built-in integral cast returns the value of every input its target type can represent, and the
//! represented values of an integral type are a contiguous range, so the column's min/max decide it.
static void ProveValuePreservingInput(ClientContext &context, LogicalGet &get, JoinFilterPushdownColumn &column) {
	if (column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION || !column.input_expression ||
	    !IsJoinFilterPushdownIntegralType(column.storage_type)) {
		return;
	}
	vector<reference<const BoundFunctionExpression>> casts;
	if (!GetIntegralCastChain(context, *column.input_expression, casts) || casts.empty()) {
		return;
	}
	// the filter values have the outermost target type and are compared in the storage type
	auto &filter_type = column.input_expression->GetReturnType();
	if (!Value::MinimumValue(filter_type).DefaultTryCastAs(column.storage_type, nullptr, true) ||
	    !Value::MaximumValue(filter_type).DefaultTryCastAs(column.storage_type, nullptr, true)) {
		return;
	}
	auto &column_index = column.probe_column_index.column_index;
	auto stats = StatisticsPropagator::GetColumnStatistics(context, get, get.GetColumnIndex(column_index));
	if (!stats) {
		return;
	}
	// optional filters are wrapped in a function and do not narrow the statistics
	auto filter = get.table_filters.TryGetFilterByColumnIndex(column_index);
	if (filter) {
		StatisticsPropagator::UpdateFilterStatistics(*stats, *filter);
	}
	if (!NumericStats::HasMinMax(*stats)) {
		return;
	}
	auto min = NumericStats::Min(*stats);
	auto max = NumericStats::Max(*stats);
	for (idx_t i = casts.size(); i > 0; i--) {
		auto &target_type = casts[i - 1].get().GetReturnType();
		auto cast_min = min.DefaultTryCastAs(target_type, nullptr, true);
		auto cast_max = max.DefaultTryCastAs(target_type, nullptr, true);
		if (!cast_min || !cast_max) {
			return;
		}
		min = std::move(*cast_min);
		max = std::move(*cast_max);
	}
	column.value_preserving_input = true;
}

static void SimplifyJoinFilterCastChain(ClientContext &context, JoinFilterPushdownColumn &column,
                                        ExpressionType comparison) {
	if (comparison != ExpressionType::COMPARE_EQUAL || column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION ||
	    !IsJoinFilterPushdownIntegralType(column.storage_type) || !column.input_expression) {
		return;
	}
	auto &cast_functions = CastFunctionSet::Get(context);
	vector<reference<const BoundFunctionExpression>> casts;
	if (!GetIntegralCastChain(context, *column.input_expression, casts) || casts.size() < 2 ||
	    cast_functions.CanOverrideDefaultCast(column.storage_type, column.input_expression->GetReturnType())) {
		return;
	}
	// Successful integer casts preserve the value; extra filter matches are harmless.
	auto target_type = column.input_expression->GetReturnType();
	column.input_expression = make_uniq<BoundReferenceExpression>(column.storage_type, idx_t(0));
	if (target_type != column.storage_type) {
		column.input_expression =
		    BoundCastExpression::AddCastToType(context, std::move(column.input_expression), target_type, true);
	}
}

bool JoinFilterPushdownOptimizer::CanGenerateJoinFilters(const LogicalComparisonJoin &join) {
	// a RIGHT ANTI join emits the build rows without a match: its probe rows only mark build rows as matched.
	// a probe row whose key is not in the build side cannot mark anything, so it can be filtered out like for
	// a RIGHT SEMI join
	if (join.join_type != JoinType::RIGHT_ANTI && !JoinFilterPushdownUtil::JoinTypeIsSupported(join.join_type)) {
		return false;
	}
	for (auto &condition : join.conditions) {
		auto &expression = condition.IsComparison() ? condition.GetLHS() : condition.GetJoinExpression();
		if (expression.IsVolatile()) {
			return false;
		}
	}
	return true;
}

static bool CanAdaptScanFilters(const LogicalGet &get) {
	return get.children.empty() && !get.has_pushed_projection && !get.ordinality_idx.IsValid() &&
	       !get.table_filters.HasMultiColumnFilters();
}

static bool IsScanKeyConstraint(const LogicalGet &get, ProjectionIndex column_index, const TableFilter &filter) {
	if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
		return false;
	}
	auto &expression = filter.Cast<ExpressionFilter>();
	if (expression.GetColumnIndexes().size() > 1) {
		return false;
	}
	auto &column = get.GetColumnIds()[column_index];
	if (column.IsVirtualColumn() || column.HasChildren() || column.IsPushdownExtract()) {
		return false;
	}
	auto &type = get.GetColumnType(column);
	if (!type.EqualValuesAreIdentical()) {
		return false;
	}
	BoundReferenceExpression key(type, idx_t(0));
	return FilterCombiner::CanMatchExpression(*expression.expr) &&
	       FilterCombiner::IsKeyConstraint(*expression.expr, {key});
}

static void MakeRedundantProbeFiltersAdaptive(LogicalComparisonJoin &join) {
	if (join.join_type != JoinType::INNER || join.children[0]->type != LogicalOperatorType::LOGICAL_GET ||
	    join.children[1]->type != LogicalOperatorType::LOGICAL_GET || !join.expressions.empty()) {
		return;
	}
	auto &probe = join.children[0]->Cast<LogicalGet>();
	auto &build = join.children[1]->Cast<LogicalGet>();
	if (!CanAdaptScanFilters(probe) || !CanAdaptScanFilters(build) || !probe.table_filters.HasFilters() ||
	    !build.table_filters.HasFilters()) {
		return;
	}
	// Computed conditions may have been simplified using the probe filter's statistics.
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    condition.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    condition.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    condition.GetLHS().GetReturnType() != condition.GetRHS().GetReturnType()) {
			return;
		}
	}
	// Pausing a probe filter must not expose unsafe scan expressions to additional rows.
	for (auto &entry : probe.table_filters.ColumnFilters()) {
		if (!IsScanKeyConstraint(probe, entry.GetIndex(), entry.Filter())) {
			return;
		}
	}
	for (auto &condition : join.conditions) {
		auto &probe_key = condition.GetLHS().Cast<BoundColumnRefExpression>();
		auto &build_key = condition.GetRHS().Cast<BoundColumnRefExpression>();
		if (probe_key.Depth() != 0 || build_key.Depth() != 0 || probe_key.Binding().table_index != probe.table_index ||
		    build_key.Binding().table_index != build.table_index) {
			continue;
		}
		auto probe_column = probe_key.Binding().column_index;
		auto build_column = build_key.Binding().column_index;
		auto probe_filter = probe.table_filters.TryGetFilterByColumnIndex(probe_column);
		auto build_filter = build.table_filters.TryGetFilterByColumnIndex(build_column);
		if (!probe_filter || !build_filter || !IsScanKeyConstraint(build, build_column, *build_filter)) {
			continue;
		}
		auto &probe_expression = probe_filter->Cast<ExpressionFilter>();
		auto &build_expression = build_filter->Cast<ExpressionFilter>();
		if (!probe_expression.expr->Equals(*build_expression.expr)) {
			continue;
		}
		// The build predicate and equality still enforce this constraint on every output row.
		probe.table_filters.SetFilterByColumnIndex(
		    probe_column,
		    ExpressionFilter::CreateSelectivityOptionalFilter(probe_expression.expr->Copy(), probe_key.GetReturnType(),
		                                                      SelectivityOptionalFilterType::MIN_MAX));
	}
}

static bool IsMaterializationRoundTrip(ClientContext &context, const JoinFilterPushdownColumn &column) {
	if (!column.input_expression || !BoundCastExpression::IsCast(*column.input_expression) ||
	    column.storage_type != column.input_expression->GetReturnType()) {
		return false;
	}
	vector<reference<const BoundFunctionExpression>> casts;
	return GetIntegralCastChain(context, *column.input_expression, casts) && casts.size() == 2 &&
	       CMUtils::GetExpressionType(casts[0].get()) == CMExpressionType::CAST &&
	       CMUtils::GetExpressionType(casts[1].get()) == CMExpressionType::CAST &&
	       CMUtils::CompressesInput(casts[1].get());
}

// A full equality key can reuse the join hash. A subset needs its own build-side hash.
enum class CompositeFilterKeys { FULL_JOIN_KEY, AVAILABLE_KEYS };

static optional<JoinFilterPushdownFilter::Composite>
CreateCompositeFilter(ClientContext &context, const FilterTarget &target, const LogicalComparisonJoin &join,
                      const vector<idx_t> &conditions, CompositeFilterKeys key_policy) {
	if (!target.can_push_composite || target.columns.size() < 2) {
		return nullopt;
	}
	auto &get = target.op.Cast<LogicalGet>();
	auto table = get.GetTable();
	if (!table || !table->IsDuckTable() || !get.CanReorderFilters()) {
		return nullopt;
	}
	// Keep one safe scan expression per equality, even if equality propagation found multiple bindings.
	vector<unique_ptr<Expression>> scan_keys(join.conditions.size());
	for (auto &column : target.columns) {
		const auto idx = conditions[column.join_filter_idx];
		const auto &condition = join.conditions[idx];
		if (scan_keys[idx] || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION) {
			continue;
		}
		bool preserves_cast_errors = false;
		// A materialized group key restored to the original integral type hashes as the raw key.
		// Cancel the inverse casts here so the scan never evaluates a narrowing cast on extra rows.
		auto input =
		    IsMaterializationRoundTrip(context, column)
		        ? make_uniq<BoundReferenceExpression>(column.storage_type, idx_t(0))
		        : RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(context, column, preserves_cast_errors);
		if (preserves_cast_errors || input->CanThrow() ||
		    input->GetReturnType() != condition.GetLHS().GetReturnType()) {
			continue;
		}
		BoundColumnRefExpression reference(column.storage_type, column.probe_column_index);
		ExpressionFilter::ReplaceExpressionRecursive(input, reference);
		scan_keys[idx] = std::move(input);
	}
	vector<LogicalType> key_types;
	vector<unique_ptr<Expression>> keys;
	vector<idx_t> selected_keys;
	idx_t equality_count = 0;
	for (idx_t i = 0; i < join.conditions.size(); i++) {
		auto &condition = join.conditions[i];
		if (!condition.IsComparison() || condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			return nullopt;
		}
		const auto &probe = condition.GetLHS();
		if (probe.IsVolatile() || probe.CanThrow() || ExpressionBarrier::Contains(probe)) {
			return nullopt;
		}
		if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		equality_count++;
		if (!scan_keys[i]) {
			continue;
		}
		key_types.push_back(scan_keys[i]->GetReturnType());
		keys.push_back(std::move(scan_keys[i]));
		selected_keys.push_back(i);
	}
	if (keys.size() < 2 || (key_policy == CompositeFilterKeys::FULL_JOIN_KEY && keys.size() != equality_count)) {
		return nullopt;
	}
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::BF, threshold, vectors);
	auto bloom = BoundScalarFunction(BloomFilterScalarFun::GetFunction(key_types));
	auto data = make_uniq<BloomFilterFunctionData>(nullptr, false, "tuple", LogicalType::HASH, threshold, vectors);
	BoundFunctionExpression expression(std::move(bloom), std::move(keys), std::move(data));
	auto filter = get.BindPushdownExpression(context, expression);
	// The build hashes keys in join order. A reader rewrite must preserve that same tuple.
	if (!filter) {
		return nullopt;
	}
	const auto &indexes = filter->GetColumnIndexes();
	if (!expression.Equals(
	        *filter->ToExpression(get, array_ptr<const ProjectionIndex>(indexes.data(), indexes.size())))) {
		return nullopt;
	}
	if (selected_keys.size() == equality_count) {
		selected_keys.clear(); // The hash stored in every build row covers the whole tuple.
	}
	return JoinFilterPushdownFilter::Composite {std::move(filter), std::move(selected_keys)};
}

JoinFilterTargets
FilterTargetFinder::PrepareProbeTargets(LogicalComparisonJoin &join,
                                        reference_map_t<LogicalRecursiveCTE, vector<bool>> &invariant_columns) {
	// Record condition indices in the order the physical hash join will use.
	PhysicalComparisonJoin::ReorderConditions(join.conditions);
	JoinFilterTargets result;
	vector<JoinFilterPushdownColumn> columns;
	for (idx_t cond_idx = 0; cond_idx < join.conditions.size(); cond_idx++) {
		auto &cond = join.conditions[cond_idx];
		if (!cond.IsComparison()) {
			continue;
		}
		switch (cond.GetComparisonType()) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			break;
		default:
			continue;
		}

		JoinFilterPushdownColumn column;
		if (!JoinFilterPushdownUtil::PushdownJoinFilterExpression(cond.GetLHS(), column)) {
			continue;
		}
		column.join_filter_idx = result.conditions.size();
		columns.push_back(std::move(column));
		result.conditions.push_back(cond_idx);
	}

	FilterTargetFinder finder(invariant_columns);
	FilterColumns state(columns);
	state.can_push_composite = columns.size() >= 2;
	FilterTargets targets(true);
	finder.FindTargets(*join.children[0], state, targets);
	result.scans = std::move(targets.targets);
	return result;
}

void JoinFilterPushdownOptimizer::GenerateJoinFilters(LogicalComparisonJoin &join) {
	const auto can_pushdown = CanGenerateJoinFilters(join);
	const auto can_collect_probe_bounds =
	    join.conditions.size() == 1 && join.conditions[0].IsComparison() &&
	    join.conditions[0].GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
	    !join.conditions[0].GetLHS().IsVolatile() &&
	    PrefixRangeFilter::SupportedType(join.conditions[0].GetRHS().GetReturnType()) &&
	    (!can_pushdown || join.conditions[0].GetRHS().GetReturnType().IsIntegral());
	if (!can_pushdown && !can_collect_probe_bounds) {
		return;
	}
	JoinFilterTargets targets;
	if (can_pushdown) {
		MakeRedundantProbeFiltersAdaptive(join);
		targets = FilterTargetFinder::PrepareProbeTargets(join, invariant_columns);
	}
	auto pushdown_info = make_uniq<JoinFilterPushdownInfo>();
	pushdown_info->join_condition = std::move(targets.conditions);
	if (pushdown_info->join_condition.empty() && !can_collect_probe_bounds) {
		return;
	}
	for (auto &target : targets.scans) {
		auto &get = target.op.Cast<LogicalGet>();
		JoinFilterPushdownFilter get_filter;
		if (targets.scans.size() == 1) {
			get_filter.composite_filter =
			    CreateCompositeFilter(optimizer.GetContext(), target, join, pushdown_info->join_condition,
			                          CompositeFilterKeys::FULL_JOIN_KEY);
		}
		vector<JoinFilterPushdownColumn> get_columns;
		for (auto &column : target.columns) {
			const auto comparison =
			    join.conditions[pushdown_info->join_condition[column.join_filter_idx]].GetComparisonType();
			if (comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM &&
			    column.mode != JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION) {
				continue;
			}
			if (use_scan_statistics) {
				ProveValuePreservingInput(optimizer.GetContext(), get, column);
			}
			SimplifyJoinFilterCastChain(optimizer.GetContext(), column, comparison);
			get_columns.push_back(std::move(column));
		}
		if (get_columns.empty()) {
			continue;
		}
		// pushdown info can be applied to this LogicalGet - push the dynamic table filter set
		if (!get.dynamic_filters) {
			get.dynamic_filters = make_shared_ptr<DynamicTableFilterSet>();
		}

		get_filter.dynamic_filters = get.dynamic_filters;
		get_filter.columns = std::move(get_columns);
		get_filter.estimated_scan_cardinality = get.EstimateRuntimeFilterInput();
		pushdown_info->probe_info.push_back(std::move(get_filter));
	}

	auto cte_entry = cte_filters.find(join);
	if (cte_entry != cte_filters.end()) {
		for (auto &filter : cte_entry->second) {
			for (auto &column : filter.columns) {
				auto condition_idx = column.join_filter_idx;
				auto entry = std::find(pushdown_info->join_condition.begin(), pushdown_info->join_condition.end(),
				                       condition_idx);
				D_ASSERT(entry != pushdown_info->join_condition.end());
				column.join_filter_idx = NumericCast<idx_t>(entry - pushdown_info->join_condition.begin());
				SimplifyJoinFilterCastChain(optimizer.GetContext(), column, ExpressionType::COMPARE_EQUAL);
			}
			pushdown_info->probe_info.push_back(std::move(filter));
		}
	}

	if (pushdown_info->probe_info.empty()) {
		if (!can_collect_probe_bounds) {
			return;
		}
		// A join-local probe filter can use the build bounds even when pushdown found no destination.
		auto &context = optimizer.GetContext();
		if (!JoinFilterPushdownUtil::CanBuildProbeFilter(join.children[1]->EstimateCardinality(context),
		                                                 join.children[0]->EstimateCardinality(context))) {
			return;
		}
		pushdown_info->join_condition = {0};
	}

	// set up the min/max aggregates for each of the filters
	auto &context = optimizer.GetContext();
	for (auto &join_condition : pushdown_info->join_condition) {
		for (const auto &aggr_name : {MinFun::Name, MaxFun::Name}) {
			FunctionBinder function_binder(context);
			vector<unique_ptr<Expression>> aggr_children;
			aggr_children.push_back(join.conditions[join_condition].GetRHS().Copy());
			// the one-argument overload of the min/max set is the plain aggregate, min(x, n) takes two
			auto aggr = GetBuiltinAggregateFunction(context, aggr_name, {aggr_children[0]->GetReturnType()});
			auto aggr_expr = function_binder.BindAggregateFunction(aggr, std::move(aggr_children), nullptr,
			                                                       AggregateType::NON_DISTINCT);
			if (aggr_expr->GetChildren().size() != 1) {
				// min/max with collation - not supported
				return;
			}
			pushdown_info->min_max_aggregates.push_back(std::move(aggr_expr));
		}
	}
	const idx_t child_idx = join.children[1]->type == LogicalOperatorType::LOGICAL_DELIM_GET ? 0 : 1;
	pushdown_info->build_side_has_filter = IsFiltering(join.children[child_idx]);

	// set up the filter pushdown in the join itself
	join.filter_pushdown = std::move(pushdown_info);
}

static optional_ptr<LogicalComparisonJoin> GetLeftJoin(LogicalOperator &op,
                                                       vector<reference<LogicalProjection>> &projections) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op.Cast<LogicalProjection>();
		for (auto &expr : projection.expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				continue;
			}
			auto input = CMUtils::GetWrappedInput(*expr);
			if (!input || input->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
			    CMUtils::CompressesInput(*expr) || expr->CanThrow() || expr->IsVolatile() ||
			    ExpressionBarrier::Contains(*expr)) {
				return nullptr;
			}
		}
		projections.push_back(projection);
		return GetLeftJoin(*projection.children[0], projections);
	}
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return nullptr;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	return join.join_type == JoinType::LEFT && join.conditions.size() >= 2 && !join.filter_pushdown ? &join : nullptr;
}

static bool FilterRequiresLeftJoinMatch(Optimizer &optimizer, const Expression &expr,
                                        const unordered_set<TableIndex> &nullable,
                                        const vector<reference<LogicalProjection>> &projections) {
	if (projections.empty()) {
		return FilterPushdown::FilterRemovesNull(optimizer, expr, nullable);
	}
	// A projection may expose both preserved and NULL-extended columns under the same table index.
	auto predicate = expr.Copy();
	for (auto &entry : projections) {
		auto &projection = entry.get();
		predicate = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
		    std::move(predicate), [&](const BoundColumnRefExpression &ref) -> unique_ptr<Expression> {
			    if (ref.Depth() != 0 || ref.Binding().table_index != projection.table_index) {
				    return nullptr;
			    }
			    return projection.GetExpression(ref.Binding()).Copy();
		    });
	}
	return FilterPushdown::FilterRemovesNull(optimizer, *predicate, nullable);
}

static void AttachLeftJoinFilter(LogicalComparisonJoin &join, LogicalGet &scan,
                                 JoinFilterPushdownFilter::Composite tuple,
                                 shared_ptr<DynamicTableFilterSet> alternative) {
	auto pushdown = make_uniq<JoinFilterPushdownInfo>();
	JoinFilterPushdownFilter filter;
	filter.dynamic_filters = std::move(alternative);
	filter.estimated_scan_cardinality = scan.EstimateRuntimeFilterInput();
	filter.composite_filter = std::move(tuple);
	pushdown->probe_info.push_back(std::move(filter));
	pushdown->build_side_has_filter = JoinFilterPushdownOptimizer::IsFiltering(join.children[1]);
	join.filter_pushdown = std::move(pushdown);
}

void JoinFilterPushdownOptimizer::GenerateLeftJoinAlternatives(LogicalFilter &filter) {
	vector<reference<LogicalProjection>> projections;
	auto upper = GetLeftJoin(*filter.children[0], projections);
	if (!upper) {
		return;
	}
	auto lower = GetLeftJoin(*upper->children[0], projections);
	if (!lower) {
		return;
	}
	// If both joins miss, all right-side bindings are NULL. At least one build must match for the row to survive.
	unordered_set<TableIndex> nullable;
	LogicalJoin::GetTableReferences(*upper->children[1], nullable);
	LogicalJoin::GetTableReferences(*lower->children[1], nullable);
	bool requires_match = false;
	for (auto &expr : filter.expressions) {
		if (expr->IsVolatile() || expr->CanThrow() || ExpressionBarrier::Contains(*expr)) {
			return;
		}
		requires_match = requires_match || FilterRequiresLeftJoinMatch(optimizer, *expr, nullable, projections);
	}
	if (!requires_match) {
		return;
	}
	auto first = FilterTargetFinder::PrepareProbeTargets(*lower, invariant_columns);
	if (first.scans.empty()) {
		return;
	}
	auto second = FilterTargetFinder::PrepareProbeTargets(*upper, invariant_columns);
	reference_map_t<LogicalOperator, reference<FilterTarget>> upper_targets;
	for (auto &target : second.scans) {
		upper_targets.emplace(target.op, target);
	}
	auto &context = optimizer.GetContext();
	for (auto &target : first.scans) {
		auto entry = upper_targets.find(target.op);
		if (entry == upper_targets.end()) {
			continue;
		}
		auto lhs =
		    CreateCompositeFilter(context, target, *lower, first.conditions, CompositeFilterKeys::AVAILABLE_KEYS);
		if (!lhs) {
			continue;
		}
		auto rhs = CreateCompositeFilter(context, entry->second.get(), *upper, second.conditions,
		                                 CompositeFilterKeys::AVAILABLE_KEYS);
		if (!rhs) {
			continue;
		}
		auto &scan = target.op.Cast<LogicalGet>();
		const auto &inputs = lhs->predicate->GetColumnIndexes();
		const auto &rhs_inputs = rhs->predicate->GetColumnIndexes();
		if (inputs != rhs_inputs) {
			if (!std::is_permutation(inputs.begin(), inputs.end(), rhs_inputs.begin(), rhs_inputs.end())) {
				continue;
			}
			// Both arms read the same scan slots. Preserve each build's hash order by rebinding its references.
			auto logical = rhs->predicate->ToExpression(scan, {rhs_inputs.data(), rhs_inputs.size()});
			auto rebound = ExpressionFilter::ToScanExpression(std::move(logical), scan, {inputs.data(), inputs.size()});
			rhs->predicate = make_uniq<ExpressionFilter>(std::move(rebound), inputs);
		}
		if (!scan.dynamic_filters) {
			scan.dynamic_filters = make_shared_ptr<DynamicTableFilterSet>();
		}
		auto arms = scan.dynamic_filters->AddDisjunction(inputs, 2);
		AttachLeftJoinFilter(*lower, scan, std::move(*lhs), std::move(arms[0]));
		AttachLeftJoinFilter(*upper, scan, std::move(*rhs), std::move(arms[1]));
		return;
	}
}

void JoinFilterPushdownOptimizer::VisitOperator(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		// Runtime filters disable build-side reuse across recursive iterations.
		VisitOperator(*op.children[0]);
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		// A multi-key LEFT join cannot generate direct filters, including when it contributes to a disjunction.
		GenerateJoinFilters(op.Cast<LogicalComparisonJoin>());
	} else if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		GenerateLeftJoinAlternatives(op.Cast<LogicalFilter>());
	}
	LogicalOperatorVisitor::VisitOperator(op);
}

} // namespace duckdb
