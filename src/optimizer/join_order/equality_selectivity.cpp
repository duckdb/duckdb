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
	}
	for (auto &entry : classes) {
		for (auto &relation : entry.second.columns) {
			auto &columns = relation.second;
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
	idx_t l = 0;
	idx_t r = 0;
	while (l < left_classes.size() && r < right_classes.size()) {
		auto left_group = left_classes[l];
		auto right_group = right_classes[r];
		if (left_group < right_group) {
			l++;
			continue;
		}
		if (right_group < left_group) {
			r++;
			continue;
		}
		auto &group = classes.at(left_group);
		auto &left_columns = group.columns.at(left);
		auto &right_columns = group.columns.at(right);
		// A star preserves every binding connection without constructing a clique.
		for (auto &column : left_columns) {
			ConnectTerm(result, {column, right_columns[0], group.domain, left_group});
		}
		for (idx_t i = 1; i < right_columns.size(); i++) {
			ConnectTerm(result, {left_columns[0], right_columns[i], group.domain, left_group});
		}
		l++;
		r++;
	}
	return result;
}

} // namespace duckdb
