#include "duckdb/optimizer/cte_filter_helpers.hpp"

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"

namespace duckdb {

CTEFilterInfo::Consumer::Consumer(LogicalCTERef &ref, optional_ptr<LogicalOperator> parent) : ref(ref) {
	if (parent && parent->type == LogicalOperatorType::LOGICAL_FILTER) {
		filter = parent->Cast<LogicalFilter>();
	}
}

CTEFilterInfo::CTEFilterInfo(LogicalMaterializedCTE &cte) : cte(cte) {
}

static void GatherLocalCTEInfo(const LogicalOperator &op, unordered_set<TableIndex> &definitions,
                               unordered_set<TableIndex> &references) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_TRAMPOLINE:
		definitions.insert(op.Cast<LogicalCTE>().table_index);
		break;
	case LogicalOperatorType::LOGICAL_CTE_REF:
		references.insert(op.Cast<LogicalCTERef>().cte_index);
		break;
	default:
		break;
	}
	for (const auto &child : op.children) {
		GatherLocalCTEInfo(*child, definitions, references);
	}
}

bool CTEFilterInfo::HasExternalCTEReferences(const LogicalOperator &op) {
	unordered_set<TableIndex> definitions;
	unordered_set<TableIndex> references;
	GatherLocalCTEInfo(op, definitions, references);
	for (const auto &cte_index : references) {
		if (!definitions.count(cte_index)) {
			return true;
		}
	}
	return false;
}

bool CTEFilterInfo::ContainsRecursiveCTE(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE || op.type == LogicalOperatorType::LOGICAL_TRAMPOLINE) {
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
			entry->second->consumers.emplace_back(ref, parent);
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
	consumer_indexes.clear();
	producer_bindings = producer.GetColumnBindings();
	if (producer_bindings.size() != producer.types.size()) {
		return false;
	}
	for (idx_t i = 0; i < consumers.size(); i++) {
		auto &ref = consumers[i].ref;
		if (ref.chunk_types != producer.types || !consumer_indexes.emplace(ref.table_index, i).second) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
