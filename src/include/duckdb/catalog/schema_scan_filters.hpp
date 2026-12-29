//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/schema_scan_filters.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/entry_scan_filters.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {
class ClientContext;
class SchemaCatalogEntry;
class TableFilter;
class Value;

//! Filters pushed into a system catalog scan on the schema identity columns (schema_name / schema_oid).
class SchemaScanFilters {
public:
	optional_ptr<const TableFilter> GetSchemaName() const {
		return filters.GetName();
	}
	optional_ptr<const TableFilter> GetSchemaOid() const {
		return filters.GetOid();
	}
	void SetSchemaName(optional_ptr<const TableFilter> filter) {
		filters.SetName(filter);
	}
	void SetSchemaOid(optional_ptr<const TableFilter> filter) {
		filters.SetOid(filter);
	}

	//! Whether the schema satisfies every filter present.
	bool Accepts(ClientContext &context, const SchemaCatalogEntry &schema) const;
	//! Whether a single filter accepts the value; a missing filter accepts everything.
	static bool Satisfies(ClientContext &context, optional_ptr<const TableFilter> filter, const Value &value);

private:
	EntryScanFilters filters;
};

} // namespace duckdb
