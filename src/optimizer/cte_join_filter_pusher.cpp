#include "duckdb/optimizer/cte_join_filter_pusher.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/optimizer/cte_join_filter_collector.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator_deep_copy.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"

#include <cmath>

namespace duckdb {

static bool CanAffordCTEJoinSource(ClientContext &context, LogicalOperator &op, CardinalityValue target_cardinality) {
	if (op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		return op.children.size() == 1 && CanAffordCTEJoinSource(context, *op.children[0], target_cardinality);
	}
	if (op.type != LogicalOperatorType::LOGICAL_GET || !op.children.empty()) {
		return false;
	}
	auto &get = op.Cast<LogicalGet>();
	if (!get.function.cardinality || !get.bind_data) {
		return false;
	}
	// Bound the copied scan before filters; its output cardinality only bounds the hash build.
	TableFunctionCardinalityInput input(context, get.bind_data.get());
	auto stats = get.function.cardinality(input);
	return stats && stats->has_estimated_cardinality && stats->estimated_cardinality <= target_cardinality;
}

CTEJoinFilterPusher::CTEJoinFilterPusher(Optimizer &optimizer) : optimizer(optimizer) {
}

bool CTEJoinFilterPusher::HasValidDependency(const MaterializedCTEInfo &info) {
	auto &cte = info.materialized_cte.Cast<LogicalMaterializedCTE>();
	return cte.filter_dependency && cte.filter_dependency->MatchesConsumers(info.references);
}

void CTEJoinFilterPusher::FindCandidates(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		auto info = make_uniq<MaterializedCTEInfo>(op, cte_info_map.size());
		auto &cte_info = *info;
		cte_info_map.insert(cte.table_index, std::move(info));
		FindCandidates(*op.children[0]);
		cte_info.consumer_begin = cte_info_map.size();
		FindCandidates(*op.children[1]);
		cte_info.consumer_end = cte_info_map.size();
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = op.Cast<LogicalCTERef>();
		auto entry = cte_info_map.find(ref.cte_index);
		if (entry != cte_info_map.end()) {
			entry->second->references.push_back(ref);
		}
		return;
	}
	for (auto &child : op.children) {
		FindCandidates(*child);
	}
}

void CTEJoinFilterPusher::Optimize(LogicalOperator &op) {
	// Bound the hash build and require a substantial reduction in retained keys.
	static constexpr double MAX_SOURCE_RATIO = 0.25;
	static constexpr double MAX_KEY_RATIO = 0.5;
	if (op.type == LogicalOperatorType::LOGICAL_PREPARE) {
		parameter_data = op.Cast<LogicalPrepare>().prepared->value_map;
	}
	unordered_map<TableIndex, TableIndex> join_targets;
	cte_info_map.clear();
	FindCandidates(op);
	for (auto &entry : cte_info_map) {
		if (HasValidDependency(*entry.second)) {
			auto &cte = entry.second->materialized_cte.Cast<LogicalMaterializedCTE>();
			join_targets.emplace(cte.table_index, cte.filter_dependency->row_scan);
		}
	}
	if (join_targets.empty()) {
		return;
	}
	auto join_filters = CTEJoinFilterCollector::Collect(op, join_targets);
	if (join_filters.empty()) {
		return;
	}

	unordered_map<TableIndex, vector<reference<CTEJoinFilter>>> filters_by_target;
	for (auto &filter : join_filters) {
		filters_by_target[filter.target].push_back(filter);
	}
	vector<TableIndex> targets;
	for (auto &entry : cte_info_map) {
		auto target = entry.second->materialized_cte.Cast<LogicalMaterializedCTE>().table_index;
		if (filters_by_target.count(target)) {
			targets.push_back(target);
		}
	}
	unordered_map<TableIndex, RelationStats> restricted_stats;
	for (auto target : targets) {
		auto target_entry = cte_info_map.find(target);
		if (target_entry == cte_info_map.end() || !HasValidDependency(*target_entry->second)) {
			continue;
		}
		auto &info = *target_entry->second;
		auto &cte = info.materialized_cte.Cast<LogicalMaterializedCTE>();
		RelationStatsExtractor extractor(optimizer.context, [&](TableIndex index) -> optional_ptr<LogicalOperator> {
			auto entry = cte_info_map.find(index);
			return entry == cte_info_map.end() ? nullptr : entry->second->materialized_cte.children[0].get();
		});
		auto target_stats = extractor.Extract(*cte.children[0]);
		if (!target_stats || target_stats->cardinality == 0) {
			continue;
		}
		optional_ptr<CTEJoinFilter> best;
		CardinalityValue best_fraction(1);
		CardinalityValue best_source_count(0);
		for (auto &filter_ref : filters_by_target.at(target)) {
			auto &filter = filter_ref.get();
			if (filter.target_scan != cte.filter_dependency->row_scan) {
				continue;
			}
			optional_ptr<const RelationStats> source_stats;
			if (filter.source_parent) {
				// A copyable source subtree only reads base tables, so it is valid in any CTE definition.
				auto &source = *filter.source_parent->children[filter.source_child];
				if (!CanAffordCTEJoinSource(optimizer.context, source, target_stats->cardinality)) {
					continue;
				}
				source_stats = extractor.Extract(source);
			} else {
				auto source_entry = cte_info_map.find(filter.source);
				if (source_entry == cte_info_map.end() || !source_entry->second->IsVisibleTo(info)) {
					continue;
				}
				auto &source_cte = source_entry->second->materialized_cte;
				auto cached = restricted_stats.find(filter.source);
				source_stats =
				    cached == restricted_stats.end() ? extractor.Extract(*source_cte.children[0]) : &cached->second;
			}
			// The hash build should be small relative to the input being restricted.
			if (!source_stats || source_stats->cardinality > target_stats->cardinality * MAX_SOURCE_RATIO) {
				continue;
			}
			CardinalityValue fraction(1);
			bool valid_columns = true;
			for (idx_t i = 0; i < filter.comparisons.size(); i++) {
				auto source_col = filter.source_keys[i].column.GetIndex();
				auto target_col = filter.target_keys[i].column.GetIndex();
				if (source_col >= source_stats->columns.size() || target_col >= target_stats->columns.size()) {
					valid_columns = false;
					break;
				}
				auto &source_distinct = source_stats->columns[source_col].total_domain;
				auto &target_distinct = target_stats->columns[target_col].total_domain;
				if (!target_distinct.CanEstimateCoverage() || target_distinct.distinct_count == 0) {
					continue;
				}
				auto source_count = MinValue(source_distinct.distinct_count, source_stats->cardinality);
				auto target_count = MinValue(target_distinct.distinct_count, target_stats->cardinality);
				if (target_count.IsZero()) {
					valid_columns = false;
					break;
				}
				fraction = MinValue(fraction, source_count / target_count);
			}
			if (valid_columns && fraction <= MAX_KEY_RATIO &&
			    (!best || fraction < best_fraction ||
			     (fraction == best_fraction && source_stats->cardinality < best_source_count))) {
				best = filter;
				best_fraction = fraction;
				best_source_count = source_stats->cardinality;
			}
		}
		if (!best) {
			continue;
		}
		unique_ptr<LogicalOperator> source_plan;
		if (best->source_parent) {
			LogicalOperatorDeepCopy deep_copy(optimizer.binder, parameter_data);
			try {
				source_plan = deep_copy.DeepCopy(best->source_parent->children[best->source_child]);
			} catch (NotImplementedException &) {
				continue;
			}
		} else {
			auto &source_cte = cte_info_map[best->source]->materialized_cte;
			source_cte.children[0]->ResolveOperatorTypes();
			auto &cte_types = source_cte.children[0]->types;
			vector<Identifier> names;
			for (idx_t i = 0; i < cte_types.size(); i++) {
				names.emplace_back("key_" + to_string(i));
			}
			source_plan = make_uniq<LogicalCTERef>(optimizer.binder.GenerateTableIndex(), best->source, cte_types,
			                                       std::move(names));
		}
		source_plan->ResolveOperatorTypes();
		auto &source_types = source_plan->types;
		auto source_bindings = source_plan->GetColumnBindings();
		auto target_bindings = cte.children[0]->GetColumnBindings();
		cte.children[0]->ResolveOperatorTypes();
		auto join = make_uniq<LogicalComparisonJoin>(JoinType::SEMI);
		for (idx_t i = 0; i < best->comparisons.size(); i++) {
			auto source_col = best->source_keys[i].column.GetIndex();
			auto target_col = best->target_keys[i].column.GetIndex();
			join->conditions.emplace_back(
			    best->target_keys[i].BindExpression(cte.children[0]->types[target_col], target_bindings[target_col]),
			    best->source_keys[i].BindExpression(source_types[source_col], source_bindings[source_col]),
			    best->comparisons[i]);
		}
		auto stats = *target_stats;
		RelationStatisticsHelper::ApplyCardinality(stats, stats.cardinality * best_fraction);
		for (auto &column : stats.columns) {
			column.semi_anti_join_domain_evidence.Invalidate();
		}
		restricted_stats.emplace(target, std::move(stats));
		join->children.push_back(std::move(cte.children[0]));
		join->children.push_back(std::move(source_plan));
		// SEMI insertion preserves the CTE definitions; only its new reader changes the inventory.
		if (!best->source_parent) {
			cte_info_map[best->source]->references.push_back(join->children[1]->Cast<LogicalCTERef>());
		}
		cte.children[0] = std::move(join);
	}
	return;
}

} // namespace duckdb
