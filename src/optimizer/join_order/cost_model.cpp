#include "duckdb/optimizer/join_order/cost_model.hpp"
#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/join_order/join_order_operator.hpp"
#include "duckdb/optimizer/join_order/relation_manager.hpp"
#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/main/settings/optimizer.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

CostModel::CostModel(CardinalityEstimator &cardinality_estimator) : cardinality_estimator(cardinality_estimator) {
}

CardinalityEstimator &CostModel::GetCardinalityEstimator() {
	return cardinality_estimator;
}

double CostModel::ComputeCost(const DPJoinNode &left, const DPJoinNode &right,
                              optional_ptr<JoinOrderOperator> join_operator, JoinRelationSet &output) {
	auto input_cost = join_operator && join_operator->type == JoinOrderOperatorType::LEFT
	                      ? cardinality_estimator.EstimateCardinalityForCost(right.set).GetDouble()
	                      : 0;
	// Keep fractional INNER estimates distinct when comparing join orders.
	auto output_rows = !join_operator || join_operator->type == JoinOrderOperatorType::INNER
	                       ? cardinality_estimator.EstimateCardinality(output).GetDouble()
	                       : cardinality_estimator.EstimateCardinalityForCost(output).GetDouble();
	return left.cost + right.cost + input_cost + output_rows;
}

double CostModel::ComputeCostLowerBound(const DPJoinNode &left, const DPJoinNode &right, double output_rows) {
	return MaxValue(0.0, left.cost - left.scan_cost) + MaxValue(0.0, right.cost - right.scan_cost) + output_rows;
}

void CostModel::InitializeScanCosts(ClientContext &context, RelationManager &relations,
                                    const JoinPredicateModel &predicates) {
	if (relations.HasRecursiveRelations() ||
	    Optimizer::OptimizerDisabled(context, OptimizerType::JOIN_FILTER_PUSHDOWN) ||
	    Optimizer::OptimizerDisabled(context, OptimizerType::BUILD_SIDE_PROBE_SIDE) ||
	    Settings::Get<PreferRangeJoinsSetting>(context)) {
		return;
	}
	double largest_source = 0;
	for (auto &entry : relations.GetColumnSources()) {
		largest_source = MaxValue(largest_source, double(entry.second.direct.source_cardinality));
	}
	if (largest_source < JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY) {
		return;
	}
	unordered_set<TableIndex> large_sources;
	for (auto &entry : relations.GetColumnSources()) {
		auto &source = entry.second.direct;
		if (double(source.source_cardinality) >=
		    largest_source / JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO) {
			large_sources.insert(source.binding.table_index);
		}
	}
	// Independent dimension filters do not model the correlations between comparable sources.
	if (large_sources.size() != 1) {
		return;
	}
	scan_relations = relations;
	relation_source_rows.resize(relations.NumRelations(), 0);
	filtering_relations.resize(relations.NumRelations(), false);
	vector<bool> has_source(relations.NumRelations(), false);
	for (auto &entry : relations.GetColumnSources()) {
		auto index = JoinOrderUtil::GetBindingRelation(entry.first).index;
		relation_source_rows[index] =
		    MaxValue(relation_source_rows[index], double(entry.second.direct.source_cardinality));
		has_source[index] = true;
	}
	for (idx_t i = 0; i < relations.NumRelations(); i++) {
		auto &relation = relations.GetRelation(RelationIndex(i));
		relation.op.ResolveOperatorTypes();
		filtering_relations[i] = JoinFilterPushdownOptimizer::IsFiltering(relation.op);
		if (!has_source[i]) {
			relation_source_rows[i] = relation.stats.max_cardinality.IsValid()
			                              ? double(relation.stats.max_cardinality.GetIndex())
			                              : double(NumericLimits<idx_t>::Maximum());
		}
	}
	for (auto &entry : relations.GetColumnSources()) {
		auto &source = entry.second.direct;
		if (source.scan_cardinality.GetDouble() < JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY ||
		    !source.domain.CanEstimateCoverage() || source.domain.distinct_count.GetDouble() <= 0) {
			continue;
		}
		auto &relation = relations.GetRelation(JoinOrderUtil::GetBindingRelation(entry.first));
		auto index = entry.first.column_index.GetIndex();
		BoundColumnRefExpression expression(relation.op.types[index], relation.stats.columns[index].binding);
		vector<PushdownFilterTarget> targets;
		JoinFilterBuildSideHeuristics::GetFilterTargets(relation.op, expression, targets);
		for (auto &target : targets) {
			if (target.get.table_index == source.binding.table_index) {
				scan_sources.emplace(entry.first, source);
				scan_rows.emplace(source.binding.table_index, source.scan_cardinality.GetDouble());
				break;
			}
		}
	}
	if (scan_sources.empty()) {
		scan_relations = nullptr;
		return;
	}
	scan_predicates.resize(predicates.GetPredicates().size(), false);
	for (auto &entry : predicates.GetPredicates()) {
		auto &predicate = entry.get();
		scan_predicates[predicate.GetIndex()] = predicate.GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
		                                        predicate.HasValidEqualityBindings() && !predicate.IsVolatile() &&
		                                        !predicate.GetFilter().filter->CanThrow() &&
		                                        (scan_sources.count(predicate.GetEqualityBinding(true)) ||
		                                         scan_sources.count(predicate.GetEqualityBinding(false)));
	}
}

void CostModel::InitializeLeafScanCost(DPJoinNode &node) {
	unordered_set<TableIndex> scans;
	for (auto &entry : scan_sources) {
		if (node.set.Contains(JoinOrderUtil::GetBindingRelation(entry.first)) &&
		    scans.insert(entry.second.binding.table_index).second) {
			node.scan_cost += scan_rows.at(entry.second.binding.table_index);
		}
	}
	node.cost += node.scan_cost;
}

double CostModel::FilterTargetRows(const DPJoinNode &node, const vector<reference<JoinPredicate>> &predicates) const {
	double rows = 0;
	for (auto &predicate : predicates) {
		if (!scan_predicates[predicate.get().GetIndex()]) {
			continue;
		}
		for (bool left : {true, false}) {
			auto binding = predicate.get().GetEqualityBinding(left);
			auto entry = scan_sources.find(binding);
			if (entry != scan_sources.end() && node.set.Contains(JoinOrderUtil::GetBindingRelation(binding))) {
				rows = MaxValue(rows, scan_rows.at(entry->second.binding.table_index));
			}
		}
	}
	return rows;
}

double CostModel::ScanBuildSize(const DPJoinNode &node) {
	auto entry = scan_row_widths.find(node.set);
	if (entry == scan_row_widths.end()) {
		vector<LogicalType> types;
		for (idx_t i = 0; i < node.set.count; i++) {
			auto &op = scan_relations->GetRelation(node.set.relations[i]).op;
			types.insert(types.end(), op.types.begin(), op.types.end());
		}
		entry = scan_row_widths.emplace(node.set, BuildProbeSideOptimizer::GetBuildSize(std::move(types), 1)).first;
	}
	return entry->second * node.cardinality.GetDouble();
}

double CostModel::MaxBuildSourceRows(const DPJoinNode &node) const {
	double rows = 0;
	for (idx_t i = 0; i < node.set.count; i++) {
		rows = MaxValue(rows, relation_source_rows[node.set.relations[i].index]);
	}
	return rows;
}

bool CostModel::HasFilteringBuild(const DPJoinNode &node) const {
	for (idx_t i = 0; i < node.set.count; i++) {
		if (filtering_relations[node.set.relations[i].index]) {
			return true;
		}
	}
	return false;
}

void CostModel::UpdateScanCost(DPJoinNode &result, const DPJoinNode &left, const DPJoinNode &right) {
	if (!scan_relations || (left.scan_cost == 0 && right.scan_cost == 0 && left.runtime_filter_selectivity.empty() &&
	                        right.runtime_filter_selectivity.empty())) {
		return;
	}
	result.runtime_filter_selectivity = left.runtime_filter_selectivity;
	for (auto &entry : right.runtime_filter_selectivity) {
		auto inserted = result.runtime_filter_selectivity.emplace(entry);
		if (!inserted.second) {
			inserted.first->second = MinValue(inserted.first->second, entry.second);
		}
	}
	optional_ptr<const DPJoinNode> probe;
	optional_ptr<const DPJoinNode> build;
	if (result.join_operator && result.join_operator->type == JoinOrderOperatorType::SEMI) {
		probe = left;
		build = right;
	} else if (!result.join_operator || result.join_operator->type == JoinOrderOperatorType::INNER) {
		auto left_size = ScanBuildSize(left);
		auto right_size = ScanBuildSize(right);
		auto adjust = [](double size, double rows, double source_rows, double target, bool filtering) {
			if (filtering && target >= JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY &&
			    MaxValue(rows, source_rows) <= target / JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO) {
				return size * MaxValue(rows, 1.0) / target;
			}
			return size;
		};
		left_size = adjust(left_size, left.cardinality.GetDouble(), MaxBuildSourceRows(left),
		                   FilterTargetRows(right, result.predicates), HasFilteringBuild(left));
		right_size = adjust(right_size, right.cardinality.GetDouble(), MaxBuildSourceRows(right),
		                    FilterTargetRows(left, result.predicates), HasFilteringBuild(right));
		probe = left_size < right_size ? right : left;
		build = left_size < right_size ? left : right;
	}
	if (probe && HasFilteringBuild(*build)) {
		for (auto &predicate_ref : result.predicates) {
			auto &predicate = predicate_ref.get();
			if (!scan_predicates[predicate.GetIndex()]) {
				continue;
			}
			auto lhs = predicate.GetEqualityBinding(true);
			auto rhs = predicate.GetEqualityBinding(false);
			if (!probe->set.Contains(JoinOrderUtil::GetBindingRelation(lhs))) {
				std::swap(lhs, rhs);
			}
			auto source = scan_sources.find(lhs);
			if (source == scan_sources.end() || !build->set.Contains(JoinOrderUtil::GetBindingRelation(rhs))) {
				continue;
			}
			const auto target_rows = scan_rows.at(source->second.binding.table_index);
			// A small intermediate estimate alone does not make a large source a cheap filter build.
			if (target_rows < JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY ||
			    MaxValue(build->cardinality.GetDouble(), MaxBuildSourceRows(*build)) >
			        target_rows / JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO) {
				continue;
			}
			auto &stats = scan_relations->GetRelation(JoinOrderUtil::GetBindingRelation(rhs)).stats;
			auto &domain = stats.columns[rhs.column_index.GetIndex()].total_domain;
			if (!domain.CanEstimateCoverage()) {
				continue;
			}
			const auto build_domain = MinValue(domain.distinct_count.GetDouble(), build->cardinality.GetDouble());
			auto selectivity =
			    MinValue(1.0, MaxValue(0.0, build_domain / source->second.domain.distinct_count.GetDouble()));
			auto inserted = result.runtime_filter_selectivity.emplace(source->second.binding, selectivity);
			if (!inserted.second) {
				inserted.first->second = MinValue(inserted.first->second, selectivity);
			}
		}
	}
	unordered_set<TableIndex> scans;
	result.scan_cost = 0;
	for (auto &entry : scan_sources) {
		auto scan = entry.second.binding.table_index;
		if (!result.set.Contains(JoinOrderUtil::GetBindingRelation(entry.first)) || !scans.insert(scan).second) {
			continue;
		}
		auto rows = scan_rows.at(scan);
		double selectivity = 1;
		for (auto &filter : result.runtime_filter_selectivity) {
			if (filter.first.table_index == scan) {
				selectivity = MinValue(selectivity, filter.second);
			}
		}
		result.scan_cost += rows * selectivity;
	}
	result.cost = MaxValue(0.0, result.cost - left.scan_cost - right.scan_cost) + result.scan_cost;
}

void CostModel::InitializeRecursiveMemory(ClientContext &context, RelationManager &relations) {
	if (!relations.HasRecursiveRelations() || Settings::Get<PreferRangeJoinsSetting>(context)) {
		return;
	}
	for (idx_t i = 0; i < relations.NumRelations(); i++) {
		if (relations.GetRelation(RelationIndex(i)).recursive_properties.build.correlation_sensitive) {
			return;
		}
	}
	recursive_relations = relations;
	memory_budget = static_cast<double>(BufferManager::GetBufferManager(context).GetOperatorMemoryLimit());
}

double CostModel::GetBuildSize(const DPJoinNode &node) {
	auto entry = row_widths.find(node.set);
	if (entry == row_widths.end()) {
		vector<LogicalType> types;
		for (idx_t i = 0; i < node.set.count; i++) {
			auto &relation = recursive_relations->GetRelation(node.set.relations[i]);
			types.insert(types.end(), relation.op.types.begin(), relation.op.types.end());
		}
		entry = row_widths.emplace(node.set, BuildProbeSideOptimizer::GetBuildSize(std::move(types), 1)).first;
	}
	return entry->second * node.cardinality.GetDouble();
}

static bool HasHashKey(const DPJoinNode &node, const DPJoinNode &left, const DPJoinNode &right) {
	for (auto &predicate_ref : node.predicates) {
		auto &predicate = predicate_ref.get();
		if (predicate.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		    predicate.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			continue;
		}
		auto lhs = predicate.GetLeftSetOptional();
		auto rhs = predicate.GetRightSetOptional();
		if (!lhs || !rhs || lhs->Empty() || rhs->Empty()) {
			continue;
		}
		if ((JoinRelationSet::IsSubset(left.set, *lhs) && JoinRelationSet::IsSubset(right.set, *rhs)) ||
		    (JoinRelationSet::IsSubset(right.set, *lhs) && JoinRelationSet::IsSubset(left.set, *rhs))) {
			return true;
		}
	}
	return false;
}

void CostModel::UpdateBuildMemory(DPJoinNode &result, const DPJoinNode &left, const DPJoinNode &right) {
	auto &properties = result.recursive_properties;
	const auto &left_properties = left.recursive_properties;
	const auto &right_properties = right.recursive_properties;
	properties.depends_on_recursive_input =
	    left_properties.depends_on_recursive_input || right_properties.depends_on_recursive_input;
	properties.build.correlation_sensitive =
	    left_properties.build.correlation_sensitive || right_properties.build.correlation_sensitive;
	properties.build.repeatable = left_properties.build.repeatable && right_properties.build.repeatable;
	for (auto &predicate : result.predicates) {
		properties.build.repeatable &= !predicate.get().IsVolatile();
	}
	if (!recursive_relations) {
		return;
	}
	result.retained_build_size = left.retained_build_size + right.retained_build_size;
	double build_size = 0;
	if (HasHashKey(result, left, right)) {
		optional_ptr<const DPJoinNode> build;
		if (CanPlaceRecursiveProbe(JoinType::INNER, left_properties, right_properties)) {
			build = right;
		} else if (CanPlaceRecursiveProbe(JoinType::INNER, right_properties, left_properties)) {
			build = left;
		} else {
			build = GetBuildSize(left) < GetBuildSize(right) ? left : right;
		}
		build_size = GetBuildSize(*build);
		if (!build->recursive_properties.depends_on_recursive_input && build->recursive_properties.build.repeatable) {
			result.retained_build_size += build_size;
		}
	}
	result.peak_build_size = build_size + MaxValue(left.peak_build_size + right.retained_build_size,
	                                               right.peak_build_size + left.retained_build_size);
}

JoinPlanCost CostModel::GetCost(const DPJoinNode &node) const {
	// Prefer plans whose estimated live hash builds fit the configured budget.
	auto excess = recursive_relations ? MaxValue(0.0, node.peak_build_size - memory_budget) : 0;
	return {node.cost, excess};
}

} // namespace duckdb
