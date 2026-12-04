#include "duckdb/optimizer/relation_properties.hpp"

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

struct MappedAlias {
	idx_t representative;
	optional_idx position;
};

static void MergeColumnAliases(vector<MappedAlias> &aliases, vector<ColumnAlias> &equivalences) {
	unordered_map<idx_t, idx_t> positions;
	positions.reserve(aliases.size());
	idx_t count = 0;
	for (auto &alias : aliases) {
		if (!alias.position.IsValid()) {
			aliases[count++] = alias;
			continue;
		}
		auto entry = positions.emplace(alias.position.GetIndex(), alias.representative);
		if (entry.second) {
			aliases[count++] = alias;
		} else {
			D_ASSERT(entry.first->second < alias.representative);
			equivalences.push_back({entry.first->second, alias.representative});
		}
	}
	aliases.resize(count);
}

static optional_ptr<LogicalOperator> MapJoinAliases(LogicalOperator &join, vector<MappedAlias> &aliases,
                                                    ColumnBindingLayoutCache &layouts) {
	auto output = layouts.Get(join);
	const auto &bindings = output->bindings;
	for (auto &child : join.children) {
		auto layout = layouts.Get(*child);
		vector<MappedAlias> mapped;
		mapped.reserve(aliases.size());
		for (auto alias : aliases) {
			if (alias.position.IsValid()) {
				if (alias.position.GetIndex() >= bindings.size()) {
					return nullptr;
				}
				alias.position = layout->TryGetPosition(bindings[alias.position.GetIndex()]);
				if (!alias.position.IsValid()) {
					break;
				}
			}
			mapped.push_back(alias);
		}
		if (mapped.size() == aliases.size()) {
			aliases = std::move(mapped);
			return child.get();
		}
	}
	return nullptr;
}

vector<ColumnAlias> RelationProperties::GetColumnAliases(LogicalOperator &input, const vector<idx_t> &columns) {
	vector<ColumnAlias> equivalences;
	vector<MappedAlias> aliases;
	equivalences.reserve(columns.size());
	aliases.reserve(columns.size());
	for (idx_t i = 0; i < columns.size(); i++) {
		aliases.push_back({i, optional_idx(columns[i])});
	}
	MergeColumnAliases(aliases, equivalences);
	optional_ptr<LogicalOperator> current = input;
	auto active_scope = cte_scope;
	ScopedCTEDefinitions definitions(active_scope, cte_scope);
	static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
	for (idx_t visited = 0; visited < MAX_VISITED_OPERATORS; visited++) {
		auto &op = *current;
		idx_t mapped_count = 0;
		for (auto &alias : aliases) {
			mapped_count += alias.position.IsValid();
		}
		if (mapped_count < 2) {
			break;
		}
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1) {
			auto layout = layouts.Get(*op.children[0]);
			for (auto &alias : aliases) {
				if (alias.position.IsValid()) {
					auto index = alias.position.GetIndex();
					alias.position = index < op.expressions.size()
					                     ? layout->GetDirectColumnPosition(*op.expressions[index])
					                     : optional_idx();
				}
			}
			// Unsupported expressions stop independently; already-proven aliases remain equal.
			MergeColumnAliases(aliases, equivalences);
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto definition = ref.is_recurring ? nullptr : active_scope->Find(ref.cte_index);
			if (definition && layouts.Get(*definition)->bindings.size() == ref.chunk_types.size()) {
				current = definition;
				continue;
			}
		}
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
			definitions.Push(op);
			current = *op.children[1];
			continue;
		}
		if ((op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_ORDER_BY) &&
		    op.children.size() == 1) {
			const auto &projection_map = op.type == LogicalOperatorType::LOGICAL_FILTER
			                                 ? op.Cast<LogicalFilter>().projection_map
			                                 : op.Cast<LogicalOrder>().projection_map;
			if (!projection_map.empty()) {
				for (auto &alias : aliases) {
					if (alias.position.IsValid()) {
						auto index = alias.position.GetIndex();
						alias.position = index < projection_map.size() ? optional_idx(projection_map[index].GetIndex())
						                                               : optional_idx();
					}
				}
				MergeColumnAliases(aliases, equivalences);
			}
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_LIMIT && op.children.size() == 1) {
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		    op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			auto child = MapJoinAliases(op, aliases, layouts);
			if (child) {
				MergeColumnAliases(aliases, equivalences);
				current = child;
				continue;
			}
		}
		break;
	}
	return equivalences;
}

} // namespace duckdb
