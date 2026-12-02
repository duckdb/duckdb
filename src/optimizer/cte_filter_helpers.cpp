#include "duckdb/optimizer/cte_filter_helpers.hpp"

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"

namespace duckdb {

CTEFilterInfo::CTEFilterInfo(LogicalMaterializedCTE &cte) : cte(cte) {
}

bool CTEFilterInfo::ContainsRecursiveCTE(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		return true;
	}
	for (auto &child : op.children) {
		if (ContainsRecursiveCTE(*child)) {
			return true;
		}
	}
	return false;
}

void CTEFilterInfo::Collect(LogicalOperator &op, optional_ptr<LogicalOperator> parent,
                            unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> &ctes) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		auto inserted = ctes.emplace(cte.table_index, make_uniq<CTEFilterInfo>(cte));
		D_ASSERT(inserted.second);
	} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = op.Cast<LogicalCTERef>();
		auto entry = ctes.find(ref.cte_index);
		if (entry != ctes.end()) {
			optional_ptr<LogicalFilter> filter;
			if (parent && parent->type == LogicalOperatorType::LOGICAL_FILTER) {
				filter = parent->Cast<LogicalFilter>();
			}
			entry->second->consumers.push_back({ref, filter});
		}
	}
	for (auto &child : op.children) {
		Collect(*child, op, ctes);
	}
}

unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> CTEFilterInfo::Collect(LogicalOperator &root) {
	unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> result;
	Collect(root, nullptr, result);
	return result;
}

bool CTEFilterInfo::ValidateProducerBindings() {
	auto &producer = *cte.children[0];
	producer_bindings = producer.GetColumnBindings();
	if (producer_bindings.size() != producer.types.size()) {
		return false;
	}
	unordered_set<TableIndex> scan_indexes;
	for (auto &consumer : consumers) {
		auto &ref = consumer.ref;
		if (ref.chunk_types != producer.types || !scan_indexes.insert(ref.table_index).second) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
