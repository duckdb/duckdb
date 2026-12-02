#include "duckdb/optimizer/join_filter_pushdown_optimizer.hpp"
#include "duckdb/optimizer/cte_filter_helpers.hpp"

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"

namespace duckdb {

void JoinFilterPushdownOptimizer::Optimize(LogicalOperator &op) {
	// A DML CTE can invalidate the scan statistics before the scan runs.
	use_scan_statistics = !op.CTEContainsDML();
	if (!CTEFilterInfo::ContainsRecursiveCTE(op)) {
		GenerateCTEFilters(op);
	}
	VisitOperator(op);
}

//! This phase only registers runtime filters; operator structure and consumer identities stay fixed.
class JoinFilterPushdownOptimizer::CTEFilterCollector {
	struct Contribution {
		LogicalComparisonJoin &join;
		idx_t consumer_idx;
		JoinFilterPushdownColumn column;
	};

	struct Producer {
		explicit Producer(unique_ptr<CTEFilterInfo> info_p) : info(std::move(info_p)) {
			for (auto &consumer : info->consumers) {
				consumer_indexes.emplace(consumer.ref.table_index, consumer_indexes.size());
			}
		}

		unique_ptr<CTEFilterInfo> info;
		unordered_map<TableIndex, idx_t> consumer_indexes;
		reference_map_t<LogicalGet, map<ProjectionIndex, vector<Contribution>>> contributions;
	};

public:
	explicit CTEFilterCollector(JoinFilterPushdownOptimizer &pushdown) : pushdown(pushdown) {
	}

	void Generate(LogicalOperator &op) {
		auto ctes = CTEFilterInfo::Collect(op);
		bool has_shared_cte = false;
		for (auto &entry : ctes) {
			has_shared_cte |= entry.second->consumers.size() >= 2;
		}
		if (!has_shared_cte) {
			return;
		}
		op.ResolveOperatorTypes();
		for (auto &entry : ctes) {
			auto &info = *entry.second;
			bool eligible = info.consumers.size() >= 2;
			for (auto &consumer : info.consumers) {
				eligible &= !consumer.ref.is_recurring && consumer.ref.correlated_columns == 0;
			}
			if (eligible && info.ValidateProducerBindings()) {
				producers.emplace(entry.first, make_uniq<Producer>(std::move(entry.second)));
			}
		}
		if (!producers.empty()) {
			CollectJoins(op);
			Finalize(op);
		}
	}

private:
	JoinFilterPushdownOptimizer &pushdown;
	unordered_map<TableIndex, unique_ptr<Producer>> producers;
	unordered_set<TableIndex> active_consumers;

	void CollectJoins(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			auto &cte = op.Cast<LogicalMaterializedCTE>();
			CollectJoins(*cte.children[0]);
			if (producers.count(cte.table_index)) {
				active_consumers.insert(cte.table_index);
			}
			CollectJoins(*cte.children[1]);
			active_consumers.erase(cte.table_index);
			return;
		}
		if (!active_consumers.empty() && op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			CollectJoin(op.Cast<LogicalComparisonJoin>());
		}
		for (auto &child : op.children) {
			CollectJoins(*child);
		}
	}

	void CollectJoin(LogicalComparisonJoin &join) {
		if (!CanGenerateJoinFilters(join)) {
			return;
		}
		PhysicalComparisonJoin::ReorderConditions(join.conditions);
		vector<JoinFilterPushdownColumn> columns;
		for (idx_t i = 0; i < join.conditions.size(); i++) {
			auto &condition = join.conditions[i];
			JoinFilterPushdownColumn column;
			if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
			    !JoinFilterPushdownUtil::PushdownJoinFilterExpression(condition.GetLHS(), column)) {
				continue;
			}
			column.join_filter_idx = i;
			columns.push_back(std::move(column));
		}
		if (columns.empty()) {
			return;
		}
		reference_map_t<LogicalCTERef, vector<JoinFilterPushdownColumn>> targets;
		GetCTEFilterTargets(*join.children[0], columns, targets);
		for (auto &target : targets) {
			auto &ref = target.first.get();
			auto entry = producers.find(ref.cte_index);
			// The contributing join must lie inside this CTE's consumer subtree.
			if (entry == producers.end() || !active_consumers.count(ref.cte_index)) {
				continue;
			}
			auto &producer = *entry->second;
			auto consumer = producer.consumer_indexes.find(ref.table_index);
			if (consumer != producer.consumer_indexes.end()) {
				CollectTargets(join, producer, consumer->second, target.second);
			}
		}
	}

	void CollectTargets(LogicalComparisonJoin &join, Producer &producer, idx_t consumer_idx,
	                    vector<JoinFilterPushdownColumn> &columns) {
		for (auto &column : columns) {
			column.probe_column_index =
			    producer.info->producer_bindings.at(column.probe_column_index.column_index.GetIndex());
			vector<JoinFilterPushdownColumn> producer_columns;
			producer_columns.push_back(std::move(column));
			vector<PushdownFilterTarget> scans;
			GetPushdownFilterTargets(*producer.info->cte.children[0], producer_columns, scans);
			for (auto &scan : scans) {
				for (auto &scan_column : scan.columns) {
					auto index = scan_column.probe_column_index.column_index;
					producer.contributions[scan.get][index].push_back({join, consumer_idx, std::move(scan_column)});
				}
			}
		}
	}

	void Finalize(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			auto &cte = op.Cast<LogicalMaterializedCTE>();
			Finalize(*cte.children[1]);
			auto entry = producers.find(cte.table_index);
			if (entry != producers.end()) {
				FinalizeProducer(*entry->second);
			}
			Finalize(*cte.children[0]);
			return;
		}
		for (auto &child : op.children) {
			Finalize(*child);
		}
	}

	void FinalizeProducer(Producer &producer) {
		for (auto &scan : producer.contributions) {
			auto &get = scan.first.get();
			for (auto &entry : scan.second) {
				vector<bool> covered(producer.info->consumers.size(), false);
				for (auto &contribution : entry.second) {
					covered[contribution.consumer_idx] = true;
				}
				if (std::find(covered.begin(), covered.end(), false) != covered.end()) {
					continue;
				}
				if (!get.dynamic_filters) {
					get.dynamic_filters = make_shared_ptr<DynamicTableFilterSet>();
				}
				auto alternatives = get.dynamic_filters->AddDisjunction(entry.first, producer.info->consumers.size());
				for (auto &contribution : entry.second) {
					JoinFilterPushdownFilter filter;
					filter.dynamic_filters = alternatives[contribution.consumer_idx];
					filter.columns.push_back(std::move(contribution.column));
					filter.estimated_scan_cardinality = get.has_estimated_cardinality ? get.estimated_cardinality : 0;
					pushdown.cte_filters[contribution.join].push_back(std::move(filter));
				}
			}
		}
	}
};

void JoinFilterPushdownOptimizer::GenerateCTEFilters(LogicalOperator &op) {
	CTEFilterCollector collector(*this);
	collector.Generate(op);
}

} // namespace duckdb
