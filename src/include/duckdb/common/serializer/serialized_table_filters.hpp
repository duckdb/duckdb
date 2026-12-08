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

//! Wire-only filters. Historical table-column keys must be resolved before installing live scan bindings.
struct SerializedTableFilters {
	map<column_t, unique_ptr<TableFilter>> column_filters;
	vector<unique_ptr<TableFilter>> mapped_filters;

	static SerializedTableFilters Deserialize(Deserializer &deserializer);
	TableFilterSet TakeFilters();
};

} // namespace duckdb
