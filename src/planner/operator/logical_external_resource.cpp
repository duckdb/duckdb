#include "duckdb/planner/operator/logical_external_resource.hpp"

namespace duckdb {

LogicalExternalResource::LogicalExternalResource(BoundExternalResource data_p, TableIndex table_index)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTERNAL_RESOURCE), data(std::move(data_p)),
      table_index(table_index) {
}

vector<LogicalType> BoundExternalResource::GetResultTypes() {
	return {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)};
}

vector<Identifier> BoundExternalResource::GetResultNames() {
	return {Identifier("status"), Identifier("name"), Identifier("type"), Identifier("handle")};
}

idx_t LogicalExternalResource::EstimateCardinality(ClientContext &context) {
	return 1;
}

vector<ColumnBinding> LogicalExternalResource::GetColumnBindings() {
	return GenerateColumnBindings(table_index, BoundExternalResource::GetResultTypes().size());
}

vector<TableIndex> LogicalExternalResource::GetTableIndex() const {
	return vector<TableIndex> {table_index};
}

void LogicalExternalResource::ResolveTypes() {
	types = BoundExternalResource::GetResultTypes();
}

} // namespace duckdb
