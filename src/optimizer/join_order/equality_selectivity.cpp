#include "duckdb/optimizer/join_order/equality_selectivity.hpp"

#include <algorithm>

namespace duckdb {

void EqualitySelectivity::AddBinding(idx_t group, ColumnBinding binding) {
	auto relation = RelationIndex(binding.table_index.index);
	auto &columns = classes[group].columns[relation].bindings;
	if (columns.empty()) {
		relation_classes[relation].push_back(group);
	}
	columns.push_back(binding);
}

EqualitySelectivity::EqualitySelectivity(const vector<EqualitySelectivityTerm> &equalities) {
	for (auto &equality : equalities) {
		available.AddEquality(equality.left, equality.right);
	}
	for (auto &equality : equalities) {
		auto group = available.GetGroup(equality.left);
		auto &entry = classes[group];
		entry.domain = MaxValue(entry.domain, equality.domain);
		AddBinding(group, equality.left);
		AddBinding(group, equality.right);
		auto left = RelationIndex(equality.left.table_index.index);
		auto right = RelationIndex(equality.right.table_index.index);
		if (right < left) {
			std::swap(left, right);
		}
		auto &domains = entry.columns.at(left).direct_domains;
		auto domain = domains.emplace(right, equality.domain).first;
		domain->second = MaxValue(domain->second, equality.domain);
	}
	for (auto &entry : classes) {
		for (auto &relation : entry.second.columns) {
			auto &columns = relation.second.bindings;
			std::sort(columns.begin(), columns.end(), [](const ColumnBinding &a, const ColumnBinding &b) {
				return a.column_index < b.column_index;
			});
			columns.erase(std::unique(columns.begin(), columns.end()), columns.end());
		}
	}
	for (auto &entry : relation_classes) {
		std::sort(entry.second.begin(), entry.second.end());
	}
}

void EqualitySelectivity::ConnectTerm(EqualitySelectivityFactor &factor, const EqualitySelectivityTerm &term) {
	factor.terms.push_back(term);
	accounted.AddEquality(term.left, term.left);
	accounted.AddEquality(term.right, term.right);
	if (accounted.GetGroup(term.left) == accounted.GetGroup(term.right)) {
		factor.implied.push_back(term);
	} else {
		accounted.AddEquality(term.left, term.right);
	}
}

EqualitySelectivityFactor EqualitySelectivity::Connect(RelationIndex left, RelationIndex right) {
	EqualitySelectivityFactor result;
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
		auto &left_columns = left_entry->second.bindings;
		auto &right_columns = right_entry->second.bindings;
		auto &domains = group.columns.at(MinValue(left, right)).direct_domains;
		auto direct = domains.find(MaxValue(left, right));
		// Preserve endpoint-local fallbacks on direct predicates. Only inferred coordinates use the class estimate.
		auto domain = direct == domains.end() ? group.domain : direct->second;
		// A star preserves every binding connection without constructing a clique.
		for (auto &column : left_columns) {
			ConnectTerm(result, {column, right_columns[0], domain, group_index});
		}
		for (idx_t i = 1; i < right_columns.size(); i++) {
			ConnectTerm(result, {left_columns[0], right_columns[i], domain, group_index});
		}
	}
	return result;
}

} // namespace duckdb
