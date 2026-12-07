#include "duckdb/optimizer/join_order/equality_selectivity.hpp"

#include <algorithm>

namespace duckdb {

void EqualitySelectivity::AddBinding(idx_t group, ColumnBinding binding) {
	auto relation = RelationIndex(binding.table_index.index);
	auto &columns = classes[group].columns[relation];
	if (columns.empty()) {
		relation_classes[relation].push_back(group);
	}
	columns.push_back(binding);
}

EqualitySelectivity::EqualitySelectivity(const vector<EqualitySelectivityInput> &equalities) {
	JoinEqualityGroups available;
	for (auto &input : equalities) {
		auto &equality = input.term;
		available.AddEquality(equality.left, equality.right);
	}
	for (auto &input : equalities) {
		auto equality = input.term;
		auto group = available.GetGroup(equality.left);
		equality.equality_class = group;
		direct_terms[input.relations].push_back(equality);
		auto &entry = classes[group];
		entry.domain = MaxValue(entry.domain, equality.domain);
		AddBinding(group, equality.left);
		AddBinding(group, equality.right);
	}
	for (auto &entry : classes) {
		for (auto &relation : entry.second.columns) {
			auto &columns = relation.second;
			std::sort(columns.begin(), columns.end(),
			          [](const ColumnBinding &a, const ColumnBinding &b) { return a.column_index < b.column_index; });
			columns.erase(std::unique(columns.begin(), columns.end()), columns.end());
		}
	}
	for (auto &entry : relation_classes) {
		std::sort(entry.second.begin(), entry.second.end());
	}
}

bool EqualitySelectivity::ConnectBindings(JoinEqualityGroups &groups, const EqualitySelectivityTerm &term) {
	groups.AddEquality(term.left, term.left);
	groups.AddEquality(term.right, term.right);
	if (groups.GetGroup(term.left) == groups.GetGroup(term.right)) {
		return false;
	}
	groups.AddEquality(term.left, term.right);
	return true;
}

void EqualitySelectivity::ConnectTerm(EqualitySelectivityFactor &factor, JoinEqualityGroups &connections,
                                      const EqualitySelectivityTerm &term) {
	if (!ConnectBindings(connections, term)) {
		return;
	}
	factor.terms.push_back(term);
	if (!ConnectBindings(accounted, term)) {
		factor.implied.push_back(term);
	}
}

EqualitySelectivityFactor EqualitySelectivity::Connect(JoinRelationSet &pair) {
	EqualitySelectivityFactor result;
	JoinEqualityGroups connections;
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
		auto left_entry = group.columns.find(left);
		auto right_entry = group.columns.find(right);
		if (left_entry == group.columns.end() || right_entry == group.columns.end()) {
			continue;
		}
		auto &left_columns = left_entry->second;
		auto &right_columns = right_entry->second;
		// A star preserves every binding connection without constructing a clique.
		for (auto &column : left_columns) {
			ConnectTerm(result, connections, {column, right_columns[0], group.domain, group_index});
		}
		for (idx_t i = 1; i < right_columns.size(); i++) {
			ConnectTerm(result, connections, {left_columns[0], right_columns[i], group.domain, group_index});
		}
	}
	return result;
}

} // namespace duckdb
