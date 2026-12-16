//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/aggregate_state_spilling.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/partition_selection.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"
#include "duckdb/function/aggregate_state_serialization.hpp"
#include "duckdb/storage/arena_allocator.hpp"

#include <functional>

namespace duckdb {

class ClientContext;

//! The immutable spill metadata of an aggregate layout: its state export layouts and the types
//! of the spillable columnar representation (the group columns and hash, then one column per state)
struct AggregateStateSpillPlan {
	//! Per aggregate: for combine_aggr, the serializer of the aggregate it combines
	vector<AggregateStateSerializer> serializers;
	vector<LogicalType> exported_types;
};

//! Reusable conversion buffers for exporting native partitions of one aggregate layout.
class AggregateStateExporter {
public:
	AggregateStateExporter(ClientContext &context, const AggregateStateSpillPlan &plan, TupleDataCollection &source,
	                       idx_t batch_size);

public:
	//! Append one native partition to its spillable column collection.
	void Export(TupleDataCollection &source, ColumnDataCollection &exported);
	//! Append one native partition, partitioned by hash to target_bits.
	void Export(TupleDataCollection &source, vector<vector<unique_ptr<ColumnDataCollection>>> &bucket, idx_t child_base,
	            idx_t target_bits);

private:
	//! Serialize the source in batches and pass each chunk to append.
	void ExportInternal(TupleDataCollection &source, const std::function<void(DataChunk &)> &append);
	//! Append each partition's rows of the chunk to its collection.
	template <bool FIXED>
	void AppendPartitions(DataChunk &chunk, vector<vector<unique_ptr<ColumnDataCollection>>> &bucket);
	void AppendChunk(ColumnDataCollection &exported, DataChunk &chunk);
	//! Borrowed query context and immutable spill metadata.
	ClientContext &context;
	const AggregateStateSpillPlan &plan;
	//! Maximum rows serialized together within the sink's conversion budget.
	const idx_t batch_size;

	//! Accounted serialization buffers, reused across chunks and partitions.
	ArenaAllocator allocator;
	DataChunk group_chunk;
	DataChunk exported_chunk;
	DataChunk partition_chunk;
	Vector state_addresses;

	//! Reusable scan and append state.
	TupleDataScanState scan_state;
	ColumnDataAppendState append_state;
	PartitionSelectionState partition_state;
};

//! Converts native aggregate states to and from a spillable columnar representation.
class AggregateStateSpilling {
public:
	//! Returns a spill plan if the layout contains arena-backed states that can be serialized
	//! safely, or nullptr if the layout's states cannot or need not be spilled
	static unique_ptr<AggregateStateSpillPlan> TryCreateSpillPlan(const TupleDataLayout &layout);
	//! Imports and combines one chunk of exported states at a time
	static void ImportStates(ClientContext &context, const shared_ptr<TupleDataLayout> &layout,
	                         const AggregateStateSpillPlan &plan, ColumnDataCollection &exported,
	                         ArenaAllocator &allocator, const std::function<void(TupleDataCollection &)> &combine);
};

} // namespace duckdb
