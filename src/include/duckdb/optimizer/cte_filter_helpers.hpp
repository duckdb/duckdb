//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/cte_filter_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/column_binding.hpp"

namespace duckdb {

class LogicalCTERef;
class LogicalFilter;
class LogicalMaterializedCTE;
class LogicalOperator;

//! Consumers borrowed from settled plan regions. Do not rewrite those regions while using this info.
struct CTEFilterInfo {
	struct Consumer {
		LogicalCTERef &ref;
		optional_ptr<LogicalFilter> filter;
	};

	explicit CTEFilterInfo(LogicalMaterializedCTE &cte);

	LogicalMaterializedCTE &cte;
	vector<Consumer> consumers;
	vector<ColumnBinding> producer_bindings;

	//! Validate current, resolved layouts and record the producer bindings in CTE output order.
	bool ValidateProducerBindings();
	//! Collect every CTE's consumers once, for a phase that preserves the plan structure.
	static unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> Collect(LogicalOperator &root);
	static bool ContainsRecursiveCTE(const LogicalOperator &op);

private:
	static void Collect(LogicalOperator &op, optional_ptr<LogicalOperator> parent,
	                    unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> &ctes);
};

} // namespace duckdb
