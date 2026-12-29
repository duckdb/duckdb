//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/entry_scan_filters.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {
class CatalogEntry;
class ClientContext;
class TableFilter;

//! Filters pushed into a system catalog scan on the entry identity columns (e.g. table_name / table_oid).
class EntryScanFilters {
public:
	EntryScanFilters();
	EntryScanFilters(EntryScanFilters &&) noexcept;
	~EntryScanFilters();

	optional_ptr<const TableFilter> GetName() const {
		return name;
	}
	optional_ptr<const TableFilter> GetOid() const {
		return oid;
	}
	void SetName(optional_ptr<const TableFilter> filter);
	void SetOid(optional_ptr<const TableFilter> filter);

	//! Whether the entry satisfies every filter present; a missing filter accepts everything.
	bool Accepts(ClientContext &context, const CatalogEntry &entry) const;

private:
	struct Evaluator;
	optional_ptr<const TableFilter> name;
	optional_ptr<const TableFilter> oid;
	//! Reuse each executor across all schemas and entry types in this scan.
	mutable unique_ptr<Evaluator> name_evaluator;
	mutable unique_ptr<Evaluator> oid_evaluator;
};

} // namespace duckdb
