#include "duckdb/execution/aggregate/aggregate_data.hpp"

#include "duckdb/common/row_operations/row_operations.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"

namespace duckdb {

AggregateData::AggregateData(shared_ptr<Allocators> allocators_p) : allocators(std::move(allocators_p)) {
	D_ASSERT(allocators && !allocators->empty());
}

AggregateData::~AggregateData() {
	// Pinning spilled states can fail during OOM teardown; destruction must not throw.
	try {
		Clear();
	} catch (...) { // NOLINT
	}
}

TupleDataCollection &AggregateData::Rows() {
	D_ASSERT(rows);
	return *rows;
}

const TupleDataCollection &AggregateData::Rows() const {
	D_ASSERT(rows);
	return *rows;
}

const AggregateData::Allocators &AggregateData::GetAllocators() const {
	return *allocators;
}

void AggregateData::TakeRows(unique_ptr<TupleDataCollection> rows_p) {
	D_ASSERT(!rows);
	rows = std::move(rows_p);
	retired_chunks = 0;
}

void AggregateData::RetireChunk() {
	D_ASSERT(rows && retired_chunks < rows->ChunkCount());
	retired_chunks++;
}

void AggregateData::Clear() {
	auto data = std::move(rows);
	const auto start = retired_chunks;
	retired_chunks = 0;
	if (!data || !data->GetLayout().HasDestructor() || start == data->ChunkCount()) {
		return;
	}
	auto layout = data->GetLayoutPtr();
	RowOperationsState state(*allocators->front());
	TupleDataChunkIterator iterator(*data, TupleDataPinProperties::DESTROY_AFTER_DONE, start, data->ChunkCount(),
	                                false);
	do {
		RowOperations::DestroyStates(state, *layout, iterator.GetChunkState().row_locations);
	} while (iterator.Next());
}

void AggregateData::ReleaseRows() {
	rows.reset();
	retired_chunks = 0;
}

} // namespace duckdb
