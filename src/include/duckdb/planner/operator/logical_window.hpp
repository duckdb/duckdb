//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_window.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"

namespace duckdb {
class Binder;

//! LogicalAggregate represents an aggregate operation with (optional) GROUP BY
//! operator.
class LogicalWindow : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_WINDOW;

public:
	LogicalWindow(TableIndex window_index, optional_idx partition_limit)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_WINDOW), window_index(window_index),
	      partition_limit(partition_limit) {
	}

	TableIndex window_index;

	//! The maximum number of rows to return per partition
	optional_idx partition_limit;

	//! Whether this row_number() is the delim key decorrelation uses when it cannot use the correlated columns:
	//! their type cannot be a key, the subquery holds a volatile expression, or it is the body of a FOR EACH ROW
	//! trigger. Duplicate elimination and the join condition read the numbers, so both sides must read one
	//! numbering, computed once. Only uniqueness matters: a filter may run first, and the numbers may have gaps.
	bool is_delim_row_number = false;

public:
	vector<ColumnBinding> GetColumnBindings() override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	vector<TableIndex> GetTableIndex() const override;
	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;

	//! Creates a window that numbers the rows of the child
	static unique_ptr<LogicalWindow> CreateRowNumberWindow(Binder &binder, unique_ptr<LogicalOperator> child,
	                                                       TableIndex table_index,
	                                                       vector<unique_ptr<Expression>> partitions = {},
	                                                       vector<BoundOrderByNode> orders = {});

protected:
	void ResolveTypes() override;
};
} // namespace duckdb
