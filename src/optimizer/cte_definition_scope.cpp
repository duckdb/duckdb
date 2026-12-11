#include "duckdb/optimizer/cte_definition_scope.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"

namespace duckdb {

optional_ptr<LogicalOperator> CTEDefinitionScope::Find(const LogicalCTERef &reference) const {
	return Find(reference.cte_index, reference);
}

ScopedCTEDefinitions::ScopedCTEDefinitions(optional_ptr<const CTEDefinitionScope> &active_scope,
                                           optional_ptr<const CTEDefinitionScope> outer)
    : active_scope(active_scope), previous_scope(active_scope), outer(outer),
      scope(
          [this](TableIndex index) {
	          auto entry = definitions.find(index);
	          return entry == definitions.end() ? (this->outer ? this->outer->Find(index) : nullptr)
	                                            : optional_ptr<LogicalOperator>(entry->second);
          },
          [this](const LogicalCTERef &reference) {
	          auto entry = definitions.find(reference.cte_index);
	          return entry == definitions.end() ? (this->outer ? this->outer->Find(reference) : nullptr)
	                                            : optional_ptr<LogicalOperator>(entry->second);
          }) {
	active_scope = scope;
}

ScopedCTEDefinitions::~ScopedCTEDefinitions() {
	active_scope = previous_scope;
}

optional_ptr<LogicalOperator> ScopedCTEDefinitions::Push(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE || op.children.size() != 2) {
		return nullptr;
	}
	auto index = op.Cast<LogicalMaterializedCTE>().table_index;
	auto entry = definitions.find(index);
	optional_ptr<LogicalOperator> previous = entry == definitions.end() ? nullptr : &entry->second.get();
	definitions.insert_or_assign(index, *op.children[0]);
	return previous;
}

void ScopedCTEDefinitions::Pop(LogicalOperator &op, optional_ptr<LogicalOperator> previous) {
	if (op.type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE || op.children.size() != 2) {
		return;
	}
	auto index = op.Cast<LogicalMaterializedCTE>().table_index;
	if (previous) {
		definitions.insert_or_assign(index, *previous);
	} else {
		definitions.erase(index);
	}
}

} // namespace duckdb
