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

struct EqualitySelectivityInput {
	reference<JoinRelationSet> relations;
	EqualitySelectivityTerm term;
};

//! Logical connections available in a requested set, and the connections already estimated.
//! Statistical domain selection remains with CardinalityEstimation.
class EqualitySelectivity {
public:
	explicit EqualitySelectivity(const vector<EqualitySelectivityInput> &equalities);

public:
	EqualitySelectivityFactor Connect(JoinRelationSet &pair);

private:
	struct EqualityClass {
		CardinalityValue domain = 1;
		unordered_map<RelationIndex, vector<ColumnBinding>> columns;
	};

	void AddBinding(idx_t group, ColumnBinding binding);
	static bool ConnectBindings(JoinEqualityGroups &groups, const EqualitySelectivityTerm &term);
	void ConnectTerm(EqualitySelectivityFactor &factor, JoinEqualityGroups &connections,
	                 const EqualitySelectivityTerm &term);

private:
	//! Selectivity already applied; construction's logical closure has a separate lifetime.
	JoinEqualityGroups accounted;

	//! Only relations and classes touched by applicable predicates are materialized.
	unordered_map<idx_t, EqualityClass> classes;
	unordered_map<RelationIndex, vector<idx_t>> relation_classes;
	reference_map_t<JoinRelationSet, vector<EqualitySelectivityTerm>> direct_terms;
};

} // namespace duckdb
