//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/equality_selectivity.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/optimizer/relation_statistics/cardinality_value.hpp"

namespace duckdb {

struct EqualitySelectivityTerm {
	ColumnBinding left;
	ColumnBinding right;
	CardinalityValue domain;
	idx_t equality_class = DConstants::INVALID_INDEX;
};

struct EqualitySelectivityFactor {
	vector<EqualitySelectivityTerm> terms;
	vector<EqualitySelectivityTerm> implied;
};

//! Logical connections available in a requested set, and the connections already estimated.
//! Statistical domain selection remains with CardinalityEstimation.
class EqualitySelectivity {
public:
	explicit EqualitySelectivity(const vector<EqualitySelectivityTerm> &equalities);

public:
	EqualitySelectivityFactor Connect(RelationIndex left, RelationIndex right);

private:
	struct RelationColumns {
		vector<ColumnBinding> bindings;
		unordered_map<RelationIndex, CardinalityValue> direct_domains;
	};

	struct EqualityClass {
		CardinalityValue domain = 1;
		unordered_map<RelationIndex, RelationColumns> columns;
	};

	void AddBinding(idx_t group, ColumnBinding binding);
	void ConnectTerm(EqualitySelectivityFactor &factor, const EqualitySelectivityTerm &term);

private:
	//! The complete logical closure must not be mistaken for selectivity already applied.
	JoinEqualityGroups available;
	JoinEqualityGroups accounted;

	//! Only relations and classes touched by applicable predicates are materialized.
	unordered_map<idx_t, EqualityClass> classes;
	unordered_map<RelationIndex, vector<idx_t>> relation_classes;
};

} // namespace duckdb
