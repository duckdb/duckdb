#include "duckdb/optimizer/join_order/equality_selectivity.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"

#include <algorithm>

namespace duckdb {

void EqualitySelectivity::AddValue(idx_t group, idx_t value) {
	auto relation = values[value].relation;
	auto &members = classes[group].values[relation];
	if (members.empty()) {
		relation_classes[relation].push_back(group);
	}
	members.push_back(value);
}

EqualitySelectivity::EqualitySelectivity(const vector<EqualitySelectivityInput> &equalities) {
	column_binding_map_t<idx_t> column_values;
	expression_map_t<idx_t> expression_values;
	auto resolve_value = [&](const JoinPredicate &predicate, bool left) {
		auto binding = predicate.GetEqualityBinding(left);
		if (binding.table_index.IsValid()) {
			auto entry = column_values.emplace(binding, values.size());
			if (entry.second) {
				values.push_back({RelationIndex(binding.table_index.index), binding});
			}
			return entry.first->second;
		}
		auto &comparison = predicate.GetFilter().filter->Cast<BoundFunctionExpression>();
		auto &operand =
		    left ? BoundComparisonExpression::Left(comparison) : BoundComparisonExpression::Right(comparison);
		auto entry = expression_values.emplace(operand, values.size());
		if (entry.second) {
			auto &relations = left ? predicate.GetLeftSet() : predicate.GetRightSet();
			D_ASSERT(relations.count == 1);
			values.push_back({relations.relations[0], ColumnBinding()});
		}
		return entry.first->second;
	};
	Connections available;
	vector<EqualitySelectivityTerm> terms;
	terms.reserve(equalities.size());
	for (auto &input : equalities) {
		auto left = resolve_value(input.predicate, true);
		auto right = resolve_value(input.predicate, false);
		terms.push_back({left, right, input.domain});
		available.Connect(left, right);
	}
	for (idx_t i = 0; i < terms.size(); i++) {
		auto equality = terms[i];
		auto group = available.GetGroup(equality.left_value);
		equality.equality_class = group;
		direct_terms[equalities[i].relations].push_back(equality);
		auto &entry = classes[group];
		entry.domain = MaxValue(entry.domain, equality.domain);
		AddValue(group, equality.left_value);
		AddValue(group, equality.right_value);
	}
	for (auto &entry : classes) {
		for (auto &relation : entry.second.values) {
			auto &members = relation.second;
			std::sort(members.begin(), members.end(), [&](idx_t a, idx_t b) {
				auto &left = values[a].key_binding;
				auto &right = values[b].key_binding;
				if (left.table_index.IsValid() && right.table_index.IsValid()) {
					return left.column_index < right.column_index;
				}
				if (left.table_index.IsValid() != right.table_index.IsValid()) {
					return left.table_index.IsValid();
				}
				return a < b;
			});
			members.erase(std::unique(members.begin(), members.end()), members.end());
		}
	}
	for (auto &entry : relation_classes) {
		std::sort(entry.second.begin(), entry.second.end());
	}
}

idx_t EqualitySelectivity::Connections::GetGroup(idx_t value) {
	parents.emplace(value, value);
	while (parents.at(value) != value) {
		parents.at(value) = parents.at(parents.at(value));
		value = parents.at(value);
	}
	return value;
}

bool EqualitySelectivity::Connections::Connect(idx_t left, idx_t right) {
	auto left_root = GetGroup(left);
	auto right_root = GetGroup(right);
	if (left_root == right_root) {
		return false;
	}
	parents.at(MaxValue(left_root, right_root)) = MinValue(left_root, right_root);
	return true;
}

void EqualitySelectivity::ConnectTerm(EqualitySelectivityFactor &factor, Connections &connections,
                                      const EqualitySelectivityTerm &term) {
	if (!connections.Connect(term.left_value, term.right_value)) {
		return;
	}
	factor.terms.push_back(term);
	if (!accounted.Connect(term.left_value, term.right_value)) {
		factor.implied.push_back(term);
	}
}

EqualitySelectivityFactor EqualitySelectivity::Connect(JoinRelationSet &pair) {
	EqualitySelectivityFactor result;
	Connections connections;
	// Preserve predicate-local domains before adding inferred coordinates.
	for (auto &term : direct_terms.at(pair)) {
		ConnectTerm(result, connections, term);
	}
	auto left = pair.relations[0];
	auto right = pair.relations[1];
	auto &left_classes = relation_classes.at(left);
	auto &right_classes = relation_classes.at(right);
	auto &smaller = left_classes.size() <= right_classes.size() ? left_classes : right_classes;
	for (auto group_index : smaller) {
		auto &group = classes.at(group_index);
		auto left_entry = group.values.find(left);
		auto right_entry = group.values.find(right);
		if (left_entry == group.values.end() || right_entry == group.values.end()) {
			continue;
		}
		auto &left_values = left_entry->second;
		auto &right_values = right_entry->second;
		// A star preserves every binding connection without constructing a clique.
		for (auto value : left_values) {
			ConnectTerm(result, connections, {value, right_values[0], group.domain, group_index});
		}
		for (idx_t i = 1; i < right_values.size(); i++) {
			ConnectTerm(result, connections, {left_values[0], right_values[i], group.domain, group_index});
		}
	}
	return result;
}

vector<RelationIndex> EqualitySelectivity::GetCommonRelations(const vector<EqualitySelectivityTerm> &terms) const {
	vector<RelationIndex> result;
	if (terms.empty()) {
		return result;
	}
	auto smallest = &classes.at(terms[0].equality_class).values;
	for (auto &term : terms) {
		auto &members = classes.at(term.equality_class).values;
		if (members.size() < smallest->size()) {
			smallest = &members;
		}
	}
	for (auto &entry : *smallest) {
		bool common = true;
		for (auto &term : terms) {
			if (!classes.at(term.equality_class).values.count(entry.first)) {
				common = false;
				break;
			}
		}
		if (common) {
			result.push_back(entry.first);
		}
	}
	std::sort(result.begin(), result.end());
	return result;
}

optional_ptr<const ColumnBinding> EqualitySelectivity::GetColumnBinding(idx_t value) const {
	auto &binding = values.at(value).key_binding;
	return binding.table_index.IsValid() ? &binding : nullptr;
}

} // namespace duckdb
