//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/equality_selectivity.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/join_order/join_predicate.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics.hpp"

namespace duckdb {

struct EqualitySelectivityTerm {
	//! Value identities are local to one EqualitySelectivity instance.
	idx_t left_value;
	idx_t right_value;
	CardinalityValue domain;
	idx_t equality_class = DConstants::INVALID_INDEX;
};

struct EqualitySelectivityFactor {
	vector<EqualitySelectivityTerm> terms;
	vector<EqualitySelectivityTerm> implied;
	//! Keep local joint-domain evidence independent of previously connected fallback values.
	CardinalityValue scalar_adjustment = 1;
	//! The portion contributed by coordinates with domain evidence beyond row-count fallbacks.
	CardinalityValue supported_adjustment = 1;
};

struct EqualitySelectivityInput {
	reference<JoinRelationSet> relations;
	reference<JoinPredicate> predicate;
	DistinctCount left_domain;
	DistinctCount right_domain;
};

struct EqualityFallbackSupport {
	vector<RelationIndex> relations;
	column_binding_set_t bindings;
	//! Equality ranks between different bindings of the same input are not interrelation selectivity.
	CardinalityValue intra_relation_domain = 1;
};

//! Logical connections available in a requested set, and the connections already estimated.
//! Statistical domain selection remains with CardinalityEstimation.
class EqualitySelectivity {
public:
	explicit EqualitySelectivity(const vector<EqualitySelectivityInput> &equalities);

public:
	EqualitySelectivityFactor Connect(JoinRelationSet &pair);
	vector<RelationIndex> GetCommonRelations(const vector<EqualitySelectivityTerm> &terms) const;
	optional_ptr<const ColumnBinding> GetColumnBinding(idx_t value) const;
	const vector<EqualityFallbackSupport> &GetFallbackSupports() const;
	optional_idx GetFallbackSupport(idx_t equality_class) const;

private:
	class Connections {
	public:
		bool Connect(idx_t left, idx_t right);
		idx_t GetGroup(idx_t value);

	private:
		unordered_map<idx_t, idx_t> parents;
	};

	struct EqualityValue {
		RelationIndex relation;
		//! Opaque expressions provide accounting identity, never a column/key proof.
		ColumnBinding key_binding;
		CardinalityValue domain;
	};

	struct EqualityClass {
		unordered_map<RelationIndex, vector<idx_t>> values;
	};

	void AddValue(idx_t group, idx_t value);
	void BuildFallbackSupports(const vector<EqualitySelectivityInput> &equalities,
	                           const vector<EqualitySelectivityTerm> &terms);
	void ConnectTerm(EqualitySelectivityFactor &factor, Connections &connections, const EqualitySelectivityTerm &term);

private:
	//! Selectivity already applied; construction's logical closure has a separate lifetime.
	Connections accounted;
	vector<EqualityValue> values;
	vector<CardinalityValue> component_domains;

	//! Fallback coordinates may share inputs with coordinates having other domain evidence.
	vector<EqualityFallbackSupport> fallback_supports;
	unordered_map<idx_t, idx_t> fallback_support_by_class;

	//! Only relations and classes touched by applicable predicates are materialized.
	unordered_map<idx_t, EqualityClass> classes;
	unordered_map<RelationIndex, vector<idx_t>> relation_classes;
	reference_map_t<JoinRelationSet, vector<EqualitySelectivityTerm>> direct_terms;
};

} // namespace duckdb
