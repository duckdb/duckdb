#include "duckdb/optimizer/relation_properties.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

namespace duckdb {

static vector<idx_t> AliasRepresentatives(idx_t count, const vector<ColumnAlias> &aliases) {
	vector<idx_t> representatives;
	representatives.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		representatives.push_back(i);
	}
	// Later merges can absorb earlier representatives. Resolve them first.
	for (idx_t i = aliases.size(); i-- > 0;) {
		representatives[aliases[i].alias] = representatives[aliases[i].representative];
	}
	return representatives;
}

static vector<idx_t> CommonAliasRepresentatives(idx_t count, const vector<ColumnAlias> &left,
                                                const vector<ColumnAlias> &right) {
	if (left.empty() || right.empty()) {
		return {};
	}
	auto left_representatives = AliasRepresentatives(count, left);
	auto right_representatives = AliasRepresentatives(count, right);
	map<pair<idx_t, idx_t>, idx_t> representatives;
	for (idx_t i = 0; i < count; i++) {
		// Two columns belong together only if both streams put them in the same class.
		auto entry = representatives.emplace(make_pair(left_representatives[i], right_representatives[i]), i);
		left_representatives[i] = entry.first->second;
	}
	return left_representatives;
}

vector<ColumnAlias> ColumnAlias::CommonInColumnOrder(idx_t column_count, const vector<ColumnAlias> &left,
                                                     const vector<ColumnAlias> &right) {
	auto representatives = CommonAliasRepresentatives(column_count, left, right);
	vector<ColumnAlias> common;
	for (idx_t i = 0; i < representatives.size(); i++) {
		if (representatives[i] != i) {
			common.push_back({representatives[i], i});
		}
	}
	return common;
}

static void RetainCommonInMergeOrder(idx_t column_count, vector<ColumnAlias> &common,
                                     const vector<ColumnAlias> &next_arm) {
	auto representatives = CommonAliasRepresentatives(column_count, common, next_arm);
	if (representatives.empty()) {
		common.clear();
		return;
	}
	idx_t kept = 0;
	for (auto merge : common) {
		auto representative = representatives[merge.alias];
		if (representative == merge.alias) {
			continue;
		}
		// Keep the first arm's merge order. Redirect a merge only if its parent left the class.
		if (representative != representatives[merge.representative]) {
			merge.representative = representative;
		}
		common[kept++] = merge;
	}
	common.resize(kept);
}

class ColumnAliasResolver {
public:
	ColumnAliasResolver(ColumnBindingLayoutCache &layouts, optional_ptr<const CTEDefinitionScope> outer_scope)
	    : layouts(layouts), outer_scope(outer_scope) {
	}

public:
	vector<ColumnAlias> Resolve(LogicalOperator &input, const vector<idx_t> &columns) {
		vector<MappedAlias> aliases;
		result.reserve(columns.size());
		aliases.reserve(columns.size());
		for (idx_t i = 0; i < columns.size(); i++) {
			aliases.push_back({i, optional_idx(columns[i])});
		}
		MergeColumnAliases(aliases, result);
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
			if (request.type == AliasRequestType::NEXT_UNION_ARM) {
				AdvanceUnionArm(std::move(request), pending, columns.size());
				continue;
			}
			visited++;
			auto &equivalences = CurrentProofs();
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
				auto definition = ref.is_recurring ? nullptr : active_scope->Find(ref);
				if (definition && layouts.GetColumnCount(*definition) == ref.chunk_types.size()) {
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
			if (op.type == LogicalOperatorType::LOGICAL_UNION && op.Cast<LogicalSetOperation>().setop_all &&
			    !op.children.empty()) {
				unions.emplace_back();
				pending.push_back({op, std::move(aliases), AliasRequestType::NEXT_UNION_ARM});
				continue;
			}
			if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
			    op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
				AddJoinAliasRequests(op, aliases, pending, equivalences);
			}
		}
		// Both inputs can establish further aliases. Replay their overlapping proofs using only live
		// representatives, so a numerical consumer never combines a redundant factor twice.
		NormalizeAliasMerges(columns.size(), result);
		return std::move(result);
	}

private:
	struct MappedAlias {
		idx_t representative;
		optional_idx position;
	};

	enum class AliasRequestType { TRACE, RESTORE_SCOPE, NEXT_UNION_ARM };

	struct AliasRequest {
		reference<LogicalOperator> op;
		vector<MappedAlias> aliases;
		AliasRequestType type = AliasRequestType::TRACE;
		optional_ptr<LogicalOperator> previous_definition;
	};

	struct UnionAliases {
		void FinishArm(idx_t column_count) {
			NormalizeAliasMerges(column_count, arm);
			if (next_arm == 1) {
				common = std::move(arm);
			} else {
				RetainCommonInMergeOrder(column_count, common, arm);
			}
			arm.clear();
		}

		idx_t next_arm = 0;
		vector<ColumnAlias> arm;
		vector<ColumnAlias> common;
	};

	vector<ColumnAlias> &CurrentProofs() {
		return unions.empty() ? result : unions.back().arm;
	}

	//! Publish only after every arm has contributed. Unfinished unions keep their proofs private at the visit limit.
	void AdvanceUnionArm(AliasRequest request, vector<AliasRequest> &pending, idx_t column_count) {
		auto &state = unions.back();
		auto &children = request.op.get().children;
		if (state.next_arm > 0) {
			state.FinishArm(column_count);
			if (state.common.empty() || state.next_arm == children.size()) {
				auto common = std::move(state.common);
				unions.pop_back();
				auto &parent = CurrentProofs();
				parent.insert(parent.end(), common.begin(), common.end());
				return;
			}
		}
		AliasRequest arm {*children[state.next_arm++], request.aliases};
		pending.push_back(std::move(request));
		pending.push_back(std::move(arm));
	}

	static void NormalizeAliasMerges(idx_t column_count, vector<ColumnAlias> &equivalences) {
		if (equivalences.empty()) {
			return;
		}
		vector<idx_t> parents;
		parents.reserve(column_count);
		for (idx_t i = 0; i < column_count; i++) {
			parents.push_back(i);
		}
		auto find = [&](idx_t index) {
			while (parents[index] != index) {
				parents[index] = parents[parents[index]];
				index = parents[index];
			}
			return index;
		};
		idx_t count = 0;
		for (auto &alias : equivalences) {
			D_ASSERT(alias.representative < column_count && alias.alias < column_count);
			auto left = find(alias.representative);
			auto right = find(alias.alias);
			if (left != right) {
				auto representative = MinValue(left, right);
				auto redundant = MaxValue(left, right);
				parents[redundant] = representative;
				equivalences[count++] = {representative, redundant};
			}
		}
		equivalences.resize(count);
	}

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

	void AddJoinEqualities(LogicalOperator &op, const ColumnBindingLayout &output, const vector<MappedAlias> &aliases,
	                       vector<ColumnAlias> &equivalences) {
		if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			return;
		}
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::INNER) {
			return;
		}
		unordered_map<idx_t, idx_t> requested_columns;
		requested_columns.reserve(aliases.size());
		for (auto &alias : aliases) {
			if (alias.position.IsValid()) {
				requested_columns.emplace(alias.position.GetIndex(), alias.representative);
			}
		}
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison() ||
			    (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
			     condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
				continue;
			}
			auto &left = condition.GetLHS();
			auto &right = condition.GetRHS();
			if (!left.GetReturnType().EqualsIncludingCollation(right.GetReturnType()) ||
			    !left.GetReturnType().EqualValuesAreIdentical()) {
				continue;
			}
			auto left_position = output.GetDirectColumnPosition(left);
			auto right_position = output.GetDirectColumnPosition(right);
			if (!left_position.IsValid() || !right_position.IsValid()) {
				continue;
			}
			auto lhs = requested_columns.find(left_position.GetIndex());
			auto rhs = requested_columns.find(right_position.GetIndex());
			if (lhs != requested_columns.end() && rhs != requested_columns.end()) {
				equivalences.push_back({lhs->second, rhs->second});
			}
		}
	}

	void AddJoinAliasRequests(LogicalOperator &join, const vector<MappedAlias> &aliases, vector<AliasRequest> &pending,
	                          vector<ColumnAlias> &equivalences) {
		auto output = layouts.Get(join);
		AddJoinEqualities(join, *output, aliases, equivalences);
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

	vector<ColumnAlias> result;
	vector<UnionAliases> unions;
};

vector<ColumnAlias> RelationProperties::GetColumnAliases(LogicalOperator &input, const vector<idx_t> &columns) {
	ColumnAliasResolver resolver(layouts, cte_scope);
	return resolver.Resolve(input, columns);
}

vector<ColumnAlias> RelationProperties::GetDirectColumnAliases(LogicalOperator &input,
                                                               const vector<unique_ptr<Expression>> &expressions) {
	auto layout = layouts.Get(input);
	vector<idx_t> columns;
	vector<idx_t> expression_indices;
	for (idx_t i = 0; i < expressions.size(); i++) {
		auto position = layout->GetDirectColumnPosition(*expressions[i]);
		if (position.IsValid()) {
			columns.push_back(position.GetIndex());
			expression_indices.push_back(i);
		}
	}
	if (columns.size() < 2) {
		return {};
	}
	auto aliases = GetColumnAliases(input, columns);
	for (auto &merge : aliases) {
		merge.representative = expression_indices[merge.representative];
		merge.alias = expression_indices[merge.alias];
	}
	return aliases;
}

} // namespace duckdb
