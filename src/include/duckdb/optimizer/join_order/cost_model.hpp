//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/cost_model.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/join_order/join_node.hpp"
#include "duckdb/optimizer/join_order/cardinality_estimator.hpp"
#include "duckdb/optimizer/join_order/join_order_source_stats.hpp"

namespace duckdb {

class RelationManager;

struct JoinPlanCost {
	double work;
	double memory_excess;

	bool operator<(const JoinPlanCost &other) const {
		return memory_excess != other.memory_excess ? memory_excess < other.memory_excess : work < other.work;
	}
	bool operator==(const JoinPlanCost &other) const {
		return memory_excess == other.memory_excess && work == other.work;
	}
};

class CostModel {
public:
	explicit CostModel(CardinalityEstimator &cardinality_estimator);

public:
	//! Compute work for the selected operator and its estimated output.
	double ComputeCost(const DPJoinNode &left, const DPJoinNode &right, optional_ptr<JoinOrderOperator> join_operator,
	                   JoinRelationSet &output);
	//! Minimum work for either orientation, excluding work an enclosing filter can avoid.
	double ComputeCostLowerBound(const DPJoinNode &left, const DPJoinNode &right, double output_rows);
	CardinalityEstimator &GetCardinalityEstimator();
	void InitializeScanCosts(ClientContext &context, RelationManager &relations, const JoinPredicateModel &predicates);
	void InitializeLeafScanCost(DPJoinNode &node);
	void UpdateScanCost(DPJoinNode &result, const DPJoinNode &left, const DPJoinNode &right);
	void InitializeRecursiveMemory(ClientContext &context, RelationManager &relations);
	void UpdateBuildMemory(DPJoinNode &result, const DPJoinNode &left, const DPJoinNode &right);
	JoinPlanCost GetCost(const DPJoinNode &node) const;

private:
	double GetBuildSize(const DPJoinNode &node);
	double FilterTargetRows(const DPJoinNode &node, const vector<reference<JoinPredicate>> &predicates) const;
	double ScanBuildSize(const DPJoinNode &node);
	double MaxBuildSourceRows(const DPJoinNode &node) const;
	bool HasFilteringBuild(const DPJoinNode &node) const;

private:
	CardinalityEstimator &cardinality_estimator;
	optional_ptr<RelationManager> recursive_relations;
	reference_map_t<JoinRelationSet, double> row_widths;
	double memory_budget = 0;
	optional_ptr<RelationManager> scan_relations;
	column_binding_map_t<JoinColumnSource> scan_sources;
	unordered_map<TableIndex, double> scan_rows;
	reference_map_t<JoinRelationSet, double> scan_row_widths;
	vector<double> relation_source_rows;
	vector<bool> filtering_relations;
	vector<bool> scan_predicates;
};

} // namespace duckdb
