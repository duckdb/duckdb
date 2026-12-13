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
class LogicalRecursiveCTE;

//! Consumers borrowed from settled plan regions. Do not rewrite those regions while using this info.
struct CTEFilterInfo {
	struct Consumer {
		Consumer(LogicalCTERef &ref, optional_ptr<LogicalOperator> parent);

		LogicalCTERef &ref;
		optional_ptr<LogicalFilter> filter;
	};

	explicit CTEFilterInfo(LogicalMaterializedCTE &cte);

	LogicalMaterializedCTE &cte;
	vector<Consumer> consumers;
	vector<ColumnBinding> producer_bindings;
	unordered_map<TableIndex, idx_t> consumer_indexes;

	//! Validate current layouts and record producer bindings and consumer positions.
	bool ValidateProducerBindings();
	//! Collect every CTE's consumers once, for a phase that preserves the plan structure.
	static unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> Collect(LogicalOperator &root);
	static bool HasExternalCTEReferences(const LogicalOperator &op);
	static bool ContainsRecursiveCTE(const LogicalOperator &op);
	//! Output positions on which filters may restrict the seed before recursion.
	static vector<bool> GetInvariantRecursiveColumns(LogicalRecursiveCTE &cte);

private:
	static void Collect(LogicalOperator &op, optional_ptr<LogicalOperator> parent,
	                    unordered_map<TableIndex, unique_ptr<CTEFilterInfo>> &ctes);
};

} // namespace duckdb
