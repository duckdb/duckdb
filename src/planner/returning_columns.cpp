#include "duckdb/planner/returning_columns.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace duckdb {

idx_t ReturningColumns::ColumnCount(const TableCatalogEntry &table) const {
	return table.GetColumns().PhysicalColumnCount() + generated.size();
}

vector<LogicalType> ReturningColumns::GetTypes(const TableCatalogEntry &table) const {
	auto types = table.GetTypes();
	for (auto id : generated) {
		auto &column = table.GetColumn(LogicalIndex(id));
		D_ASSERT(column.Generated());
		types.push_back(column.Type());
	}
	return types;
}

const vector<column_t> &ReturningColumns::GetGeneratedForSerialization(Serializer &serializer,
                                                                       bool generated_old) const {
	if ((generated_old || !generated.empty()) && !serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		throw SerializationException(
		    "A bound plan returning generated columns requires storage version v2.1.0 or newer");
	}
	return generated;
}

} // namespace duckdb
