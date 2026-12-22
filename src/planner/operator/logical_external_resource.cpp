#include "duckdb/planner/operator/logical_external_resource.hpp"

namespace duckdb {

LogicalExternalResource::LogicalExternalResource(BoundExternalResource data_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTERNAL_RESOURCE), data(std::move(data_p)) {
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
	return GenerateColumnBindings(TableIndex(0), BoundExternalResource::GetResultTypes().size());
}

void LogicalExternalResource::ResolveTypes() {
	types = BoundExternalResource::GetResultTypes();
}

} // namespace duckdb
