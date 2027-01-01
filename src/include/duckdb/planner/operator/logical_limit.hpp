//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_limit.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"

namespace duckdb {
class Binder;

//! LogicalLimit represents a LIMIT clause
class LogicalLimit : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_LIMIT;

public:
	LogicalLimit(BoundLimitNode limit_val, BoundLimitNode offset_val);

	BoundLimitNode limit_val;
	BoundLimitNode offset_val;
	//! SQL offset before row group pruning removed rows from the scan.
	optional_idx unpruned_offset;

public:
	vector<ColumnBinding> GetColumnBindings() override;
	idx_t EstimateCardinality(ClientContext &context) override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	//! Warns that an OFFSET skips rows of an input whose row order is not guaranteed
	static void WarnUnorderedOffset(ClientContext &context);

	//! The total number of rows a constant LIMIT (with a constant or absent OFFSET) needs from its child.
	//! Invalid when the limit or offset is not a constant, or when their sum overflows.
	optional_idx GetTotalRowsNeeded() const;

	//! Applies a constant LIMIT and OFFSET to the rows of every partition instead of to all rows of the child: a
	//! filter on a row number that follows the given order
	static unique_ptr<LogicalOperator> CreatePartitionedLimit(Binder &binder, const BoundLimitNode &limit_val,
	                                                          const BoundLimitNode &offset_val,
	                                                          vector<unique_ptr<Expression>> partitions,
	                                                          vector<BoundOrderByNode> orders,
	                                                          unique_ptr<LogicalOperator> child);

protected:
	void ResolveTypes() override;
};
} // namespace duckdb
