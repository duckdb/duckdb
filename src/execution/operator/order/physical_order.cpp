#include "duckdb/execution/operator/order/physical_order.hpp"

namespace duckdb {

PhysicalOrder::PhysicalOrder(PhysicalPlan &physical_plan, ClientContext &context, vector<LogicalType> types,
                             PhysicalOperator &child, vector<BoundOrderByNode> orders, vector<idx_t> projections_p,
                             idx_t estimated_cardinality, bool is_index_sort_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::ORDER_BY, std::move(types), estimated_cardinality),
      orders(std::move(orders)), projections(std::move(projections_p)), is_index_sort(is_index_sort_p),
      sort(make_uniq<Sort>(context, this->orders, child.types, this->projections, is_index_sort)) {
	children.push_back(child);
}

PhysicalOrder::PhysicalOrder(PhysicalPlan &physical_plan, vector<LogicalType> types, vector<BoundOrderByNode> orders,
                             vector<idx_t> projections_p, idx_t estimated_cardinality, bool is_index_sort_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::ORDER_BY, std::move(types), estimated_cardinality),
      orders(std::move(orders)), projections(std::move(projections_p)), is_index_sort(is_index_sort_p) {
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
unique_ptr<LocalSinkState> PhysicalOrder::GetLocalSinkState(ExecutionContext &context) const {
	D_ASSERT(sort);
	return sort->GetLocalSinkState(context);
}

unique_ptr<GlobalSinkState> PhysicalOrder::GetGlobalSinkState(ClientContext &context) const {
	if (!sort) {
		sort = make_uniq<Sort>(context, orders, children[0].get().types, projections, is_index_sort);
	}
	return sort->GetGlobalSinkState(context);
}

SinkResultType PhysicalOrder::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	D_ASSERT(sort);
	return sort->Sink(context, chunk, input);
}

SinkCombineResultType PhysicalOrder::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	D_ASSERT(sort);
	return sort->Combine(context, input);
}

SinkFinalizeType PhysicalOrder::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                         OperatorSinkFinalizeInput &input) const {
	D_ASSERT(sort);
	return sort->Finalize(context, input);
}

ProgressData PhysicalOrder::GetSinkProgress(ClientContext &context, GlobalSinkState &gstate,
                                            const ProgressData source_progress) const {
	D_ASSERT(sort);
	return sort->GetSinkProgress(context, gstate, source_progress);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
unique_ptr<LocalSourceState> PhysicalOrder::GetLocalSourceState(ExecutionContext &context,
                                                                GlobalSourceState &gstate) const {
	D_ASSERT(sort);
	return sort->GetLocalSourceState(context, gstate);
}

unique_ptr<GlobalSourceState> PhysicalOrder::GetGlobalSourceState(ClientContext &context) const {
	D_ASSERT(sort);
	return sort->GetGlobalSourceState(context, *sink_state);
}

SourceResultType PhysicalOrder::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                OperatorSourceInput &input) const {
	D_ASSERT(sort);
	return sort->GetData(context, chunk, input);
}

OperatorPartitionData PhysicalOrder::GetPartitionData(ExecutionContext &context, DataChunk &chunk,
                                                      GlobalSourceState &gstate, LocalSourceState &lstate,
                                                      const OperatorPartitionInfo &partition_info) const {
	if (partition_info.RequiresPartitionColumns()) {
		throw InternalException("PhysicalOrder::GetPartitionData: partition columns not supported");
	}
	D_ASSERT(sort);
	return sort->GetPartitionData(context, chunk, gstate, lstate, partition_info);
}

ProgressData PhysicalOrder::GetProgress(ClientContext &context, GlobalSourceState &gstate) const {
	D_ASSERT(sort);
	return sort->GetProgress(context, gstate);
}

InsertionOrderPreservingMap<string> PhysicalOrder::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	string orders_info;
	for (idx_t i = 0; i < orders.size(); i++) {
		if (i > 0) {
			orders_info += "\n";
		}
		orders_info += orders[i].expression->ToString() + " ";
		orders_info += orders[i].type == OrderType::DESCENDING ? "DESC" : "ASC";
	}
	result["__order_by__"] = orders_info;
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
