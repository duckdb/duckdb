#include "duckdb/execution/operator/helper/physical_prepare.hpp"
#include "duckdb/main/client_data.hpp"

namespace duckdb {

void PhysicalPrepare::Register(ClientContext &client) const {
	ClientData::Get(client).prepared_statements.Insert(Identifier(name.ToStdString()), prepared);
}

SourceResultType PhysicalPrepare::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	Register(context.client);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
