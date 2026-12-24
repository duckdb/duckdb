//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/cte_write_targets.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/reference_map.hpp"

namespace duckdb {

class LogicalGet;
class LogicalOperator;
class TableCatalogEntry;

//! Tables that can change before a scan in the same statement.
class CTEWriteTargets {
public:
	explicit CTEWriteTargets(const LogicalOperator &root);
	bool CanUseStatistics(const LogicalGet &get) const;

private:
	reference_set_t<TableCatalogEntry> tables;
	bool unknown_target = false;
};

} // namespace duckdb
