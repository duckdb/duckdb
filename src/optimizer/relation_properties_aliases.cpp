#include "duckdb/optimizer/relation_properties.hpp"

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

class ColumnAliasResolver {
public:
	ColumnAliasResolver(ColumnBindingLayoutCache &layouts, optional_ptr<const CTEDefinitionScope> outer_scope)
	    : layouts(layouts), outer_scope(outer_scope) {
	}

public:
	vector<ColumnAlias> Resolve(LogicalOperator &input, const vector<idx_t> &columns) {
		vector<ColumnAlias> equivalences;
		vector<MappedAlias> aliases;
		equivalences.reserve(columns.size());
		aliases.reserve(columns.size());
		for (idx_t i = 0; i < columns.size(); i++) {
			aliases.push_back({i, optional_idx(columns[i])});
		}
		MergeColumnAliases(aliases, equivalences);
		vector<AliasRequest> pending;
		pending.push_back({input, std::move(aliases)});
		auto active_scope = outer_scope;
		ScopedCTEDefinitions definitions(active_scope, outer_scope);
		static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
		idx_t visited = 0;
		while (!pending.empty() && visited < MAX_VISITED_OPERATORS) {
			auto request = std::move(pending.back());
			pending.pop_back();
			auto &op = request.op.get();
			if (request.type == AliasRequestType::RESTORE_SCOPE) {
				definitions.Pop(op, request.previous_definition);
				continue;
			}
			visited++;
			auto &aliases = request.aliases;
			MergeColumnAliases(aliases, equivalences);
			idx_t mapped_count = 0;
			for (auto &alias : aliases) {
				mapped_count += alias.position.IsValid();
			}
			if (mapped_count < 2) {
				continue;
			}
			if (TryMapUnaryAliases(op, aliases, equivalences)) {
				pending.push_back({*op.children[0], std::move(aliases)});
				continue;
			}
			if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
				auto &ref = op.Cast<LogicalCTERef>();
				auto definition = ref.is_recurring ? nullptr : active_scope->Find(ref.cte_index);
				if (definition && layouts.Get(*definition)->bindings.size() == ref.chunk_types.size()) {
					pending.push_back({*definition, std::move(aliases)});
					continue;
				}
			}
			if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
				auto previous = definitions.Push(op);
				pending.push_back({op, {}, AliasRequestType::RESTORE_SCOPE, previous});
				pending.push_back({*op.children[1], std::move(aliases)});
				continue;
			}
			if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
			    op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
				AddJoinAliasRequests(op, aliases, pending);
			}
		}
		return equivalences;
	}

private:
	struct MappedAlias {
		idx_t representative;
		optional_idx position;
	};

	enum class AliasRequestType { TRACE, RESTORE_SCOPE };

	struct AliasRequest {
		reference<LogicalOperator> op;
		vector<MappedAlias> aliases;
		AliasRequestType type = AliasRequestType::TRACE;
		optional_ptr<LogicalOperator> previous_definition;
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

	bool TryMapUnaryAliases(LogicalOperator &op, vector<MappedAlias> &aliases, vector<ColumnAlias> &equivalences) {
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
			return true;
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
			return true;
		}
		if (op.type == LogicalOperatorType::LOGICAL_LIMIT && op.children.size() == 1) {
			return true;
		}
		return false;
	}

	void AddJoinAliasRequests(LogicalOperator &join, const vector<MappedAlias> &aliases,
	                          vector<AliasRequest> &pending) {
		auto output = layouts.Get(join);
		// Each input is a separate row stream. Visit the left one first to preserve discovery order.
		for (idx_t child_index = join.children.size(); child_index-- > 0;) {
			auto &child = *join.children[child_index];
			auto layout = layouts.Get(child);
			vector<MappedAlias> mapped;
			for (auto alias : aliases) {
				if (!alias.position.IsValid() || alias.position.GetIndex() >= output->bindings.size()) {
					continue;
				}
				alias.position = layout->TryGetPosition(output->bindings[alias.position.GetIndex()]);
				if (alias.position.IsValid()) {
					mapped.push_back(alias);
				}
			}
			if (mapped.size() > 1) {
				pending.push_back({child, std::move(mapped)});
			}
		}
	}

private:
	ColumnBindingLayoutCache &layouts;
	const optional_ptr<const CTEDefinitionScope> outer_scope;
};

vector<ColumnAlias> RelationProperties::GetColumnAliases(LogicalOperator &input, const vector<idx_t> &columns) {
	ColumnAliasResolver resolver(layouts, cte_scope);
	return resolver.Resolve(input, columns);
}

} // namespace duckdb
