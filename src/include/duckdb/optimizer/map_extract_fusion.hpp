//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/map_extract_fusion.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator_visitor.hpp"

namespace duckdb {
class Optimizer;
struct MapExtractFusionState;

//! Rewrites map_extract_value lookups of several constant keys in the same map column
//! into a single __internal_map_extract_values call.
class MapExtractFusion : public LogicalOperatorVisitor {
public:
	explicit MapExtractFusion(Optimizer &optimizer) : optimizer(optimizer) {
	}

public:
	void VisitOperator(LogicalOperator &op) override;

private:
	void Collect(unique_ptr<Expression> &expr, MapExtractFusionState &state, bool conditional);
	void Redirect(unique_ptr<Expression> &expr, MapExtractFusionState &state);
	void Fuse(LogicalOperator &op);

private:
	Optimizer &optimizer;
};

} // namespace duckdb
