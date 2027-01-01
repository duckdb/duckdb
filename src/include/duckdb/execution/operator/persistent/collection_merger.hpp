//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/persistent/collection_merger.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/optimistic_data_writer.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

enum class RowGroupBatchType : uint8_t { FLUSHED, NOT_FLUSHED };

class CollectionMerger {
public:
	explicit CollectionMerger(ClientContext &context, DataTable &data_table)
	    : context(context), data_table(data_table), batch_type(RowGroupBatchType::NOT_FLUSHED) {
	}

	//! The transaction context.
	ClientContext &context;
	//! The data table.
	DataTable &data_table;
	//! Indexes to the optimistic row group collection vector of the local table storage for this transaction.
	vector<PhysicalIndex> collection_indexes;
	//! The batch type for merging collections.
	RowGroupBatchType batch_type;

public:
	void AddCollection(const PhysicalIndex collection_index, RowGroupBatchType type) {
		collection_indexes.push_back(collection_index);
		if (type == RowGroupBatchType::FLUSHED) {
			batch_type = RowGroupBatchType::FLUSHED;
			if (collection_indexes.size() > 1) {
				throw InternalException("Cannot merge flushed collections");
			}
		}
	}

	bool Empty() const {
		return collection_indexes.empty();
	}

	bool NeedsFlush() const {
		return !Empty() && (collection_indexes.size() > 1 || batch_type == RowGroupBatchType::NOT_FLUSHED);
	}

	PhysicalIndex Flush(OptimisticDataWriter &writer) {
		if (Empty()) {
			return PhysicalIndex(DConstants::INVALID_INDEX);
		}

		auto result_collection_index = collection_indexes[0];
		auto &optimistic_collection = data_table.GetOptimisticCollection(context, result_collection_index);
		auto &result_collection = *optimistic_collection.collection;

		if (collection_indexes.size() > 1) {
			// Merge all collections into one result collection.
			auto &types = result_collection.GetTypes();
			TableAppendState append_state;
			result_collection.InitializeAppend(append_state);

			DataChunk scan_chunk;
			scan_chunk.Initialize(context, types);

			vector<StorageIndex> column_ids;
			for (idx_t i = 0; i < types.size(); i++) {
				column_ids.emplace_back(i);
			}
			for (idx_t i = 1; i < collection_indexes.size(); i++) {
				auto &collection = data_table.GetOptimisticCollection(context, collection_indexes[i]);
				TableScanState scan_state;
				scan_state.Initialize(column_ids);
				collection.collection->InitializeScan(context, scan_state.local_state, column_ids, nullptr);

				while (true) {
					scan_chunk.Reset();
					scan_state.local_state.Scan(scan_chunk, TableScanType::TABLE_SCAN_ALL_ROWS);
					if (scan_chunk.size() == 0) {
						break;
					}
					auto flushed_row_group_idx = result_collection.Append(scan_chunk, append_state);
					if (flushed_row_group_idx.IsValid()) {
						writer.WriteNewRowGroup(context.GetContext(), optimistic_collection,
						                        flushed_row_group_idx.GetIndex());
					}
				}
				data_table.ResetOptimisticCollection(context, collection_indexes[i]);
			}
			result_collection.FinalizeAppend(DuckTransaction::Get(context, data_table.db), append_state);
			writer.WriteUnflushedRowGroups(context.GetContext(), optimistic_collection);
		} else if (batch_type == RowGroupBatchType::NOT_FLUSHED) {
			writer.WriteUnflushedRowGroups(context.GetContext(), optimistic_collection);
		}

		collection_indexes.clear();
		return result_collection_index;
	}
};

class MergeCollectionsEvent : public BasePipelineEvent {
public:
	MergeCollectionsEvent(Pipeline &pipeline_p, ClientContext &context, const PhysicalOperator &op,
	                      DuckTableEntry &table, vector<unique_ptr<CollectionMerger>> mergers_p)
	    : BasePipelineEvent(pipeline_p), context(context), op(op), table(table), mergers(std::move(mergers_p)),
	      next_flush_idx(0), merged_collections(mergers.size(), PhysicalIndex(DConstants::INVALID_INDEX)) {
	}

public:
	void Schedule() override;

	bool FlushNext(OptimisticDataWriter &writer) {
		auto idx = next_flush_idx.fetch_add(1, std::memory_order_relaxed);
		if (idx >= flush_indexes.size()) {
			return false;
		}
		context.FastInterruptCheck();
		auto merger_idx = flush_indexes[idx];
		merged_collections[merger_idx] = mergers[merger_idx]->Flush(writer);
		return next_flush_idx.load(std::memory_order_relaxed) < flush_indexes.size();
	}

	void FinishEvent() override {
		// merge the compacted collections into the transaction-local storage in order
		auto &data_table = table.GetStorage();
		auto &optimistic_writer = data_table.GetOptimisticWriter(context);
		for (idx_t i = 0; i < mergers.size(); i++) {
			auto &collection = data_table.GetOptimisticCollection(context, merged_collections[i]);
			data_table.LocalMerge(context, table, collection);
			data_table.ResetOptimisticCollection(context, merged_collections[i]);
		}
		for (auto &writer : writers) {
			optimistic_writer.Merge(context.GetContext(), *writer);
		}
		optimistic_writer.FinalFlush(context.GetContext());
	}

private:
	ClientContext &context;
	const PhysicalOperator &op;
	DuckTableEntry &table;
	vector<unique_ptr<CollectionMerger>> mergers;
	vector<idx_t> flush_indexes;
	atomic<idx_t> next_flush_idx;
	vector<unique_ptr<OptimisticDataWriter>> writers;
	vector<PhysicalIndex> merged_collections;
};

class MergeCollectionsTask : public ExecutorTask {
public:
	MergeCollectionsTask(ClientContext &context, shared_ptr<Event> event_p, MergeCollectionsEvent &merge_event,
	                     OptimisticDataWriter &writer, const PhysicalOperator &op)
	    : ExecutorTask(context, std::move(event_p), op), merge_event(merge_event), writer(writer) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		if (merge_event.FlushNext(writer)) {
			return TaskExecutionResult::TASK_NOT_FINISHED;
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "MergeCollectionsTask";
	}

private:
	MergeCollectionsEvent &merge_event;
	OptimisticDataWriter &writer;
};

inline void MergeCollectionsEvent::Schedule() {
	auto &data_table = table.GetStorage();
	for (idx_t i = 0; i < mergers.size(); i++) {
		D_ASSERT(!mergers[i]->Empty());
		if (!mergers[i]->NeedsFlush()) {
			merged_collections[i] = mergers[i]->collection_indexes[0];
			mergers[i]->collection_indexes.clear();
			continue;
		}
		flush_indexes.push_back(i);
	}
	if (flush_indexes.empty()) {
		return;
	}
	auto num_threads = MaxValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(), 1);
	auto task_count = MinValue<idx_t>(flush_indexes.size(), num_threads);
	vector<shared_ptr<Task>> tasks;
	tasks.reserve(task_count);
	writers.reserve(task_count);
	for (idx_t i = 0; i < task_count; i++) {
		writers.push_back(make_uniq<OptimisticDataWriter>(data_table));
		tasks.push_back(make_uniq<MergeCollectionsTask>(context, shared_from_this(), *this, *writers[i], op));
	}
	SetTasks(std::move(tasks));
}

} // namespace duckdb
