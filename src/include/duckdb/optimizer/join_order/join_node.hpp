//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/join_node.hpp
//
//
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/optimizer/join_order/join_relation_set.hpp"
#include "duckdb/optimizer/relation_statistics/cardinality_value.hpp"
#include "duckdb/optimizer/recursive_join_planning.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {

class JoinPredicate;
struct JoinOrderOperator;

class DPJoinNode {
public:
	//! Create an intermediate node in the join tree. base_cardinality = estimated_props.cardinality
	DPJoinNode(JoinRelationSet &set, optional_ptr<JoinOrderOperator> join_operator,
	           vector<reference<JoinPredicate>> predicates, bool generated_cross_product, JoinRelationSet &left,
	           JoinRelationSet &right, double cost);
	//! Create a leaf node in the join tree
	//! Leaf work is initialized from its eligible scans.
	explicit DPJoinNode(JoinRelationSet &set);

public:
	//! Represents a node in the join plan
	JoinRelationSet &set;
	//! The original operator occurrence selected for this node, if any.
	optional_ptr<JoinOrderOperator> join_operator;
	//! Independently movable predicates selected for this node.
	vector<reference<JoinPredicate>> predicates;
	bool generated_cross_product;
	bool is_leaf;
	//! left and right plans
	JoinRelationSet &left_set;
	JoinRelationSet &right_set;

	//! The cost of the join node. The cost is stored here so that the cost of
	//! a join node stays in sync with how the join node is constructed. Storing the cost in an unordered_set
	//! in the cost model is error prone. If the plan enumerator join node is updated and not the cost model
	//! the whole Join Order Optimizer can start exhibiting undesired behavior.
	double cost;
	//! Scan work can decrease when an enclosing build supplies a selective runtime filter.
	double scan_cost = 0;
	column_binding_map_t<double> runtime_filter_selectivity;
	//! Candidate output used when composing parent estimates and costs.
	CardinalityValue cardinality {0};
	RecursiveJoinProperties recursive_properties;
	double retained_build_size = 0;
	double peak_build_size = 0;
};

} // namespace duckdb
