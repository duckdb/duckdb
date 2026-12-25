#include "duckdb/optimizer/cte_filter_helpers.hpp"

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_expression.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_recursive_cte.hpp"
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
		(void)inserted;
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

struct RecursiveColumnSource {
	TableIndex cte_index;
	column_binding_map_t<ProjectionIndex> columns;
};

// Track columns forwarded unchanged from a single CTE reader through row-local operators.
static bool FindRecursiveColumnSource(LogicalOperator &op, RecursiveColumnSource &source) {
	if (ClassifyLogicalOperatorLocalRepeatability(op) != LogicalOperatorRepeatability::REPEATABLE) {
		return false;
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &ref = op.Cast<LogicalCTERef>();
		if (ref.is_recurring || ref.correlated_columns) {
			return false;
		}
		source.cte_index = ref.cte_index;
		for (auto &binding : ref.GetColumnBindings()) {
			source.columns.emplace(binding, binding.column_index);
		}
		return true;
	}
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		return op.children.empty() && !get.extra_info.sample_options && get.GetTable();
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		return FindRecursiveColumnSource(*op.children[0], source);
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &proj = op.Cast<LogicalProjection>();
		if (!FindRecursiveColumnSource(*proj.children[0], source)) {
			return false;
		}
		column_binding_map_t<ProjectionIndex> projected;
		for (idx_t i = 0; i < proj.expressions.size(); i++) {
			auto ref = DomainExpression::DirectColumn(*proj.expressions[i]);
			if (ref) {
				auto it = source.columns.find(ref->Binding());
				if (it != source.columns.end()) {
					projected.emplace(ColumnBinding(proj.table_index, ProjectionIndex(i)), it->second);
				}
			}
		}
		source.columns = std::move(projected);
		return true;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		RecursiveColumnSource producer;
		if (!FindRecursiveColumnSource(*cte.children[1], source) || source.cte_index != cte.table_index ||
		    !FindRecursiveColumnSource(*cte.children[0], producer)) {
			return false;
		}
		auto outputs = cte.children[0]->GetColumnBindings();
		column_binding_map_t<ProjectionIndex> forwarded;
		for (auto &entry : source.columns) {
			auto it = producer.columns.find(outputs.at(entry.second));
			if (it != producer.columns.end()) {
				forwarded.emplace(entry.first, it->second);
			}
		}
		source.cte_index = producer.cte_index;
		source.columns = std::move(forwarded);
		return true;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN: {
		auto type = op.Cast<LogicalJoin>().join_type;
		if (type != JoinType::INNER && type != JoinType::SEMI && type != JoinType::ANTI &&
		    type != JoinType::RIGHT_SEMI && type != JoinType::RIGHT_ANTI) {
			return false;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		break;
	default:
		return false;
	}
	for (idx_t i = 0; i < op.children.size(); i++) {
		RecursiveColumnSource child;
		if (!FindRecursiveColumnSource(*op.children[i], child)) {
			return false;
		}
		if (child.cte_index.IsValid()) {
			if (source.cte_index.IsValid() ||
			    (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT && !op.Cast<LogicalJoin>().ProjectsInput(i))) {
				return false;
			}
			source = std::move(child);
		}
	}
	return true;
}

vector<bool> CTEFilterInfo::GetInvariantRecursiveColumns(LogicalRecursiveCTE &cte) {
	if (!cte.union_all || cte.ref_recurring || !cte.key_targets.empty() || !cte.payload_aggregates.empty() ||
	    !cte.correlated_columns.empty()) {
		return {};
	}
	// Restricting the seed could eliminate the last reader of an external, possibly volatile CTE.
	RecursiveColumnSource source;
	auto &step = *cte.children[1];
	if (!FindRecursiveColumnSource(step, source) || source.cte_index != cte.table_index || source.columns.empty() ||
	    !LogicalSubtreeIsRepeatable(*cte.children[0]) || HasExternalCTEReferences(*cte.children[0])) {
		return {};
	}
	// An output is invariant only if the recursive step forwards the same input position.
	auto bindings = step.GetColumnBindings();
	vector<bool> invariant(bindings.size(), false);
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto it = source.columns.find(bindings[i]);
		invariant[i] = it != source.columns.end() && it->second == ProjectionIndex(i);
	}
	return invariant;
}

} // namespace duckdb
