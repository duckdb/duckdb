//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/serializer/serialized_table_filters.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {

//! Filters read from a plan, before converting old table column IDs to scan column indexes.
struct SerializedTableFilters {
	map<column_t, unique_ptr<TableFilter>> legacy_column_filters;
	vector<unique_ptr<TableFilter>> legacy_mapped_filters;
	vector<unique_ptr<TableFilter>> filters;

	void Serialize(Serializer &serializer) const;
	static SerializedTableFilters Deserialize(Deserializer &deserializer);
	TableFilterSet TakeFilters();
};

} // namespace duckdb
