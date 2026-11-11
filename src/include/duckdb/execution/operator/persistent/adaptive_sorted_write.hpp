//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/adaptive_sorted_write.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/physical_operator_states.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"

#include <exception>

namespace duckdb {

class BatchMemoryManager;
class BoundConstraint;
class ColumnDataCollection;
class DuckTableEntry;
class Event;
class PhysicalOperator;
class Pipeline;
class Sort;
class OptimisticDataWriter;

//! Small inputs skip SORTING; any phase can transition to FAILED.
enum class AdaptiveInsertPhase : uint8_t { BUFFERING, SORTING, DRAINING, FINISHED, FAILED };

//! Buffers one insert operation, optionally sorts it, and appends within the caller's transaction.
class AdaptiveSortedWrite {
	friend class AdaptiveSortedWriteDrainTask;
	friend class AdaptiveSortedWriteDrainEvent;

public:
	AdaptiveSortedWrite(ClientContext &context, DuckTableEntry &table, vector<BoundOrderByNode> orders,
	                    const vector<unique_ptr<BoundConstraint>> &bound_constraints);
	//! Called when sorted writes are enabled for this insert. Returns nullptr if the table or its rule is ineligible.
	static unique_ptr<AdaptiveSortedWrite> TryCreate(ClientContext &context, DuckTableEntry &table,
	                                                 const vector<unique_ptr<BoundConstraint>> &bound_constraints);
	~AdaptiveSortedWrite();

	//! Unpartitioned input forms one batch in arrival order.
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, unique_ptr<LocalSinkState> &local_sort,
	                    InterruptState &interrupt_state, idx_t batch_index = 0);
	SinkCombineResultType Combine(ExecutionContext &context, unique_ptr<LocalSinkState> &local_sort,
	                              InterruptState &interrupt_state);
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, const PhysicalOperator &op, ClientContext &context,
	                          InterruptState &interrupt_state);

	idx_t TotalCount() const;

private:
	struct StagedRange {
		idx_t batch_index;
		//! Offset into staging_data.
		idx_t row_start;
		idx_t row_count;
	};
	struct DrainPartition {
		PhysicalIndex collection_index {DConstants::INVALID_INDEX};
		idx_t row_count = 0;
	};

	void InitializeSort(ClientContext &context);
	void SinkToSort(ExecutionContext &context, DataChunk &chunk, unique_ptr<LocalSinkState> &local_sort,
	                InterruptState &interrupt_state);
	void DrainUnsorted(ClientContext &context, unique_ptr<ColumnDataCollection> data,
	                   vector<StagedRange> staging_ranges);
	void RegisterDrainPartition(idx_t partition_index, PhysicalIndex collection_index, idx_t row_count);
	void PrepareParallelDrain(ClientContext &context);
	void FinishParallelDrain(ClientContext &context);
	void MarkFinished();
	void SetFailure(std::exception_ptr exception);
	void CheckFailure() const;

private:
	DuckTableEntry &table;
	vector<LogicalType> input_types;
	const vector<unique_ptr<BoundConstraint>> &bound_constraints;
	vector<BoundOrderByNode> orders;

	mutable mutex lock;
	AdaptiveInsertPhase phase = AdaptiveInsertPhase::BUFFERING;
	idx_t total_count = 0;
	idx_t row_group_size;
	//! Exceeding this budget switches the entire input to the spillable native Sort.
	idx_t staging_limit;
	vector<StagedRange> staging_ranges;
	unique_ptr<ColumnDataCollection> staging_data;
	unique_ptr<Sort> sort;
	unique_ptr<GlobalSinkState> sort_sink;
	unique_ptr<GlobalSourceState> sort_source;
	vector<DrainPartition> drain_partitions;
	unique_ptr<BatchMemoryManager> drain_memory;
	vector<unique_ptr<OptimisticDataWriter>> drain_writers;
	std::exception_ptr failure;
};

} // namespace duckdb
