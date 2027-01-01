#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/catalog/catalog_entry/duck_index_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/art/art_builder.hpp"
#include "duckdb/execution/index/art/art_merger.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/art_operator.hpp"
#include "duckdb/execution/index/art/iterator.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings/optimizer.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {
namespace {

//----------------------------------------------------------------------------------------------------------------------
// Bind
//----------------------------------------------------------------------------------------------------------------------
class ARTBuildBindData : public IndexBuildBindData {
public:
	bool sorted = false;
};

unique_ptr<IndexBuildBindData> ARTBuildBind(IndexBuildBindInput &input) {
	auto bind_data = make_uniq<ARTBuildBindData>();

	// TODO: Verify that the the ART is applicable for the given columns and types.

	// We used to not sort for VARCHAR and multi-column indexes with the old sort implementation
	// The new sorting implementation handles these cases much better and sorting improves performance now
	bind_data->sorted = true;
	for (auto &expr : input.expressions) {
		// The sort orders VARIANT by its physical layout, which does not match the byte order of the ART keys.
		if (expr->GetReturnType().id() == LogicalTypeId::VARIANT) {
			bind_data->sorted = false;
		}
	}

	return std::move(bind_data);
}

bool ARTBuildSort(IndexBuildSortInput &input) {
	auto &bind_data = input.bind_data->Cast<ARTBuildBindData>();
	return bind_data.sorted;
}

//----------------------------------------------------------------------------------------------------------------------
// Global State
//----------------------------------------------------------------------------------------------------------------------
class ARTBuildGlobalState : public IndexBuildGlobalState {
public:
	unique_ptr<BoundIndex> global_index;
};

unique_ptr<IndexBuildGlobalState> ARTBuildGlobalInit(IndexBuildInitGlobalStateInput &input) {
	auto state = make_uniq<ARTBuildGlobalState>();

	auto &storage = input.table.GetStorage();
	state->global_index = make_uniq<ART>(input.info.GetIndexName(), input.info.constraint_type, input.storage_ids,
	                                     TableIOManager::Get(storage), input.expressions, storage.db);

	return std::move(state);
}

//----------------------------------------------------------------------------------------------------------------------
// Local State
//----------------------------------------------------------------------------------------------------------------------
class ARTBuildLocalState : public IndexBuildLocalState {
public:
	unique_ptr<BoundIndex> local_index;
	ArenaAllocator arena_allocator;

	unsafe_vector<ARTKey> keys;
	unsafe_vector<ARTKey> row_ids;

	explicit ARTBuildLocalState(ClientContext &context) : arena_allocator(Allocator::Get(context)) {};
};

unique_ptr<IndexBuildLocalState> ARTBuildLocalInit(IndexBuildInitLocalStateInput &input) {
	// Create the local sink state and add the local index.
	auto state = make_uniq<ARTBuildLocalState>(input.context);

	auto &storage = input.table.GetStorage();
	state->local_index = make_uniq<ART>(input.info.GetIndexName(), input.info.constraint_type, input.storage_ids,
	                                    TableIOManager::Get(storage), input.expressions, storage.db);

	// Initialize the local sink state.
	state->keys.resize(STANDARD_VECTOR_SIZE);
	state->row_ids.resize(STANDARD_VECTOR_SIZE);

	return std::move(state);
}

//----------------------------------------------------------------------------------------------------------------------
// Sink
//----------------------------------------------------------------------------------------------------------------------
void ARTBuildSinkUnsorted(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	auto &l_state = input.local_state.Cast<ARTBuildLocalState>();
	auto row_count = key_chunk.size();
	auto &art = l_state.local_index->Cast<ART>();

	// Insert each key and its corresponding row ID.
	for (idx_t i = 0; i < row_count; i++) {
		auto status = art.root_ptr.GetGateStatus();
		auto conflict_type =
		    ARTOperator::Insert(l_state.arena_allocator, art, art.root_ptr, l_state.keys[i], 0, l_state.row_ids[i],
		                        status, DeleteIndexInfo(), IndexAppendMode::DEFAULT);
		if (conflict_type == ARTConflictType::CONSTRAINT) {
			throw ConstraintException("Data contains duplicates on indexed column(s)");
		}
	}
}

void ARTBuildSinkSorted(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	auto &l_state = input.local_state.Cast<ARTBuildLocalState>();
	auto &storage = input.table.GetStorage();
	auto &l_index = l_state.local_index;

	// Construct an ART for this chunk.
	auto art = make_uniq<ART>(input.info.GetIndexName(), l_index->GetConstraintType(), l_index->GetColumnIds(),
	                          l_index->table_io_manager, l_index->unbound_expressions, storage.db,
	                          l_index->Cast<ART>().allocators);
	if (art->Build(l_state.keys, l_state.row_ids, key_chunk.size()) != ARTConflictType::NO_CONFLICT) {
		throw ConstraintException("Data contains duplicates on indexed column(s)");
	}

	// Merge the ART into the local ART.
	if (!l_index->MergeIndexes(*art)) {
		throw ConstraintException("Data contains duplicates on indexed column(s)");
	}
}

void ARTBuildSink(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	auto &bind_data = input.bind_data->Cast<ARTBuildBindData>();
	auto &lstate = input.local_state.Cast<ARTBuildLocalState>();

	lstate.arena_allocator.Reset();

	lstate.local_index->Cast<ART>().GenerateKeyVectors(lstate.arena_allocator, key_chunk, row_chunk.data[0],
	                                                   lstate.keys, lstate.row_ids);

	if (bind_data.sorted) {
		return ARTBuildSinkSorted(input, key_chunk, row_chunk);
	}
	return ARTBuildSinkUnsorted(input, key_chunk, row_chunk);
}

//----------------------------------------------------------------------------------------------------------------------
// Combine
//----------------------------------------------------------------------------------------------------------------------
void ARTBuildCombine(IndexBuildCombineInput &input) {
	auto &gstate = input.global_state.Cast<ARTBuildGlobalState>();
	auto &lstate = input.local_state.Cast<ARTBuildLocalState>();

	if (!gstate.global_index->MergeIndexes(*lstate.local_index)) {
		throw ConstraintException("Data contains duplicates on indexed column(s)");
	}
}

//----------------------------------------------------------------------------------------------------------------------
// Finalize
//----------------------------------------------------------------------------------------------------------------------
unique_ptr<BoundIndex> ARTBuildFinalize(IndexBuildFinalizeInput &input) {
	auto &gstate = input.global_state.Cast<ARTBuildGlobalState>();
	return std::move(gstate.global_index);
}

//----------------------------------------------------------------------------------------------------------------------
// Scan
//----------------------------------------------------------------------------------------------------------------------
struct ARTScanState : public IndexScanState {
	ARTScanState(unique_ptr<ARTScanData> scan_data_p, idx_t capacity)
	    : scan_data(std::move(scan_data_p)), row_ids(capacity) {
	}

	unique_ptr<ARTScanData> scan_data;
	RowIdVectorOutput row_ids;
	bool scanned = false;
	//! The position of the next row id to return
	idx_t offset = 0;
};

unique_ptr<IndexScanState> ARTScanInit(IndexScanInitInput &input) {
	auto scan_data = input.index.Cast<ART>().TryInitializeScan(input.scan_keys);
	if (!scan_data) {
		return nullptr;
	}
	const auto scan_percentage = Settings::Get<IndexScanPercentageSetting>(input.context);
	const auto scan_max_count = Settings::Get<IndexScanMaxCountSetting>(input.context);
	const auto rows_from_percentage = LossyNumericCast<idx_t>(double(input.table_rows) * scan_percentage);
	const auto row_limit = MaxValue(scan_max_count, rows_from_percentage);
	input.row_limit = row_limit;
	// one row past the limit shows that the limit is exceeded
	const auto capacity = row_limit == NumericLimits<idx_t>::Maximum() ? row_limit : row_limit + 1;
	return make_uniq<ARTScanState>(std::move(scan_data), capacity);
}

idx_t ARTScan(IndexScanInput &input, Vector &row_ids) {
	auto &state = input.state.Cast<ARTScanState>();
	if (!state.scanned) {
		// a scan that exceeds its capacity has collected more than the row limit
		input.index.Cast<ART>().Scan(*state.scan_data, state.row_ids);
		state.scanned = true;
	}
	auto &rows = state.row_ids.Rows();
	const auto count = MinValue<idx_t>(rows.size() - state.offset, STANDARD_VECTOR_SIZE);
	auto writer = FlatVector::Writer<row_t>(row_ids, count);
	for (idx_t i = 0; i < count; i++) {
		writer.WriteValue(rows[state.offset + i]);
	}
	state.offset += count;
	return count;
}

//----------------------------------------------------------------------------------------------------------------------
// Parallel Collection Build
//----------------------------------------------------------------------------------------------------------------------
[[noreturn]] void ThrowDuplicateKeyError() {
	throw ConstraintException("PRIMARY KEY or UNIQUE constraint violation: duplicate key");
}

int32_t CompareARTKey(const ARTKey &a, const ARTKey &b) {
	D_ASSERT(!a.Empty() && !b.Empty());
	const auto min_len = MinValue(a.len, b.len);
	const auto cmp = memcmp(a.data, b.data, min_len);
	if (cmp != 0) {
		return cmp < 0 ? -1 : 1;
	}
	return a.len < b.len ? -1 : (a.len > b.len ? 1 : 0);
}

struct ARTBuildCollectionState {
	ARTBuildCollectionState(ClientContext &context_p, DuckTransaction &transaction_p, RowGroupCollection &collection_p,
	                        const vector<column_t> &column_ids_p)
	    : context(context_p), transaction(transaction_p), collection(collection_p), column_ids(column_ids_p) {
		const auto &table_types = collection.GetTypes();
		scan_ids.reserve(column_ids.size() + 1);
		scan_types.reserve(column_ids.size() + 1);
		for (auto column_id : column_ids) {
			scan_ids.emplace_back(column_id);
			scan_types.push_back(table_types[column_id]);
		}
		scan_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		scan_types.push_back(LogicalType::ROW_TYPE);
		collection.InitializeParallelScan(parallel_state);
	}

	ClientContext &context;
	DuckTransaction &transaction;
	RowGroupCollection &collection;
	const vector<column_t> &column_ids;
	vector<StorageIndex> scan_ids;
	vector<LogicalType> scan_types;
	ParallelCollectionScanState parallel_state;
};

struct ARTBuildCollectionWorker {
	ARTBuildCollectionWorker(ARTBuildCollectionState &state_p, ART &local_art_p)
	    : state(state_p), local_art(local_art_p), arena(Allocator::Get(state_p.context)) {
		scan_state.Initialize(state.scan_ids);
		scan_chunk.Initialize(Allocator::Get(state.context), state.scan_types);
		table_chunk.InitializeEmpty(state.collection.GetTypes());
		local_art.InitializeExpressionChunk(expr_chunk, STANDARD_VECTOR_SIZE);
		keys.resize(STANDARD_VECTOR_SIZE);
		row_ids.resize(STANDARD_VECTOR_SIZE);
	}

	bool ProcessNextAssignment(optional_ptr<TaskExecutor> task_executor) {
		if (task_executor && (task_executor->HasError() || task_executor->IsCancelled())) {
			return false;
		}
		if (!state.collection.NextParallelScan(state.context, state.parallel_state, scan_state.table_state).IsValid()) {
			return false;
		}
		while (true) {
			if (task_executor && (task_executor->HasError() || task_executor->IsCancelled())) {
				return false;
			}
			state.context.FastInterruptCheck();
			scan_chunk.Reset();
			if (!scan_state.table_state.Scan(state.transaction, scan_chunk)) {
				break;
			}
			const auto row_count = scan_chunk.size();
			D_ASSERT(row_count > 0 && row_count <= STANDARD_VECTOR_SIZE);
			for (idx_t i = 0; i < state.column_ids.size(); i++) {
				table_chunk.data[state.column_ids[i]].Reference(scan_chunk.data[i]);
			}
			table_chunk.SetCardinalityUnsafe(row_count);
			expr_chunk.Reset();
			local_art.ExecuteExpressions(table_chunk, expr_chunk);

			arena.Reset();
			local_art.GenerateKeyVectors(arena, expr_chunk, scan_chunk.data.back(), keys, row_ids);
			BuildAndMergeChunk(row_count);
		}
		return true;
	}

	void BuildAndMergeChunk(const idx_t row_count) {
		idx_t valid_count = 0;
		bool is_sorted = true;
		for (idx_t i = 0; i < row_count; i++) {
			if (keys[i].Empty()) {
				continue;
			}
			if (valid_count != i) {
				keys[valid_count] = keys[i];
				row_ids[valid_count] = row_ids[i];
			}
			if (is_sorted && valid_count > 0) {
				const auto cmp = CompareARTKey(keys[valid_count - 1], keys[valid_count]);
				if (cmp > 0) {
					is_sorted = false;
				} else if (cmp == 0 && local_art.IsUnique()) {
					ThrowDuplicateKeyError();
				}
			}
			valid_count++;
		}
		if (valid_count == 0) {
			return;
		}

		if (!is_sorted) {
			for (idx_t i = 0; i < valid_count; i++) {
				const auto status = local_art.root_ptr.GetGateStatus();
				const auto conflict = ARTOperator::Insert(arena, local_art, local_art.root_ptr, keys[i], 0, row_ids[i],
				                                          status, DeleteIndexInfo(), IndexAppendMode::DEFAULT);
				if (conflict != ARTConflictType::NO_CONFLICT) {
					ThrowDuplicateKeyError();
				}
			}
			return;
		}

		NodePtr chunk_root;
		ARTBuilder builder(arena, local_art, keys, row_ids);
		builder.Init(chunk_root, valid_count - 1);
		if (builder.Build() != ARTConflictType::NO_CONFLICT) {
			ThrowDuplicateKeyError();
		}
		if (!local_art.root_ptr.HasMetadata()) {
			local_art.root_ptr = chunk_root;
			return;
		}
		D_ASSERT(local_art.root_ptr.GetGateStatus() == chunk_root.GetGateStatus());
		ARTMerger merger(arena, local_art);
		merger.Init(local_art.root_ptr, chunk_root);
		if (merger.Merge() != ARTConflictType::NO_CONFLICT) {
			ThrowDuplicateKeyError();
		}
	}

	ARTBuildCollectionState &state;
	ART &local_art;
	ArenaAllocator arena;
	TableScanState scan_state;
	DataChunk scan_chunk;
	DataChunk table_chunk;
	DataChunk expr_chunk;
	unsafe_vector<ARTKey> keys;
	unsafe_vector<ARTKey> row_ids;
};

class ARTBuildCollectionTask : public BaseExecutorTask {
public:
	ARTBuildCollectionTask(TaskExecutor &executor_p, ARTBuildCollectionState &state_p, ART &local_art_p)
	    : BaseExecutorTask(executor_p), state(state_p), local_art(local_art_p) {
	}

	TaskExecutionResult ExecuteTaskStep() override {
		// Release scan pins before FinishTask() lets the caller drop the storage lock.
		try {
			if (!worker) {
				worker = make_uniq<ARTBuildCollectionWorker>(state, local_art);
			}
			if (worker->ProcessNextAssignment(executor)) {
				return TaskExecutionResult::TASK_NOT_FINISHED;
			}
		} catch (...) {
			worker.reset();
			throw;
		}
		worker.reset();
		return TaskExecutionResult::TASK_FINISHED;
	}

	void Cancel() override {
		worker.reset();
	}

	string TaskType() const override {
		return "ARTBuildCollectionTask";
	}

private:
	ARTBuildCollectionState &state;
	ART &local_art;
	unique_ptr<ARTBuildCollectionWorker> worker;
};

} // namespace

//----------------------------------------------------------------------------------------------------------------------
// ART::BuildFromCollection
//----------------------------------------------------------------------------------------------------------------------
void ART::BuildFromCollection(ClientContext &context, DuckTransaction &transaction, RowGroupCollection &collection) {
	{
		IndexLock index_lock(*this);
		D_ASSERT(owns_data);
		D_ASSERT(!root_ptr.HasMetadata());
		D_ASSERT(storage_version == db.GetStorageManager().GetStorageVersion());
	}
	const auto total_rows = collection.GetTotalRows();
	if (total_rows == 0) {
		return;
	}

	const auto num_threads = MaxValue<idx_t>(1, TaskScheduler::GetScheduler(context).NumberOfThreads());
	const auto verify_parallelism = ClientConfig::GetConfig(context).verify_parallelism;
	const auto max_assignments = verify_parallelism ? (total_rows + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE
	                                                : collection.GetRowGroupCountWithoutLoading();
	const auto worker_count = MinValue<idx_t>(num_threads, max_assignments);
	if (worker_count == 0) {
		return;
	}

	vector<unique_ptr<ART>> worker_arts;
	worker_arts.reserve(worker_count);
	for (idx_t i = 0; i < worker_count; i++) {
		worker_arts.push_back(
		    make_uniq<ART>(name, GetConstraintType(), column_ids, table_io_manager, unbound_expressions, db));
	}

	{
		ARTBuildCollectionState state(context, transaction, collection, column_ids);
		if (worker_count == 1) {
			ARTBuildCollectionWorker worker(state, *worker_arts[0]);
			while (worker.ProcessNextAssignment(nullptr)) {
			}
		} else {
			TaskExecutor task_executor(context);
			vector<unique_ptr<BaseExecutorTask>> tasks;
			tasks.reserve(worker_count);
			for (idx_t i = 0; i < worker_count; i++) {
				tasks.push_back(make_uniq<ARTBuildCollectionTask>(task_executor, state, *worker_arts[i]));
			}
			task_executor.ScheduleTasks(std::move(tasks));
			task_executor.WorkOnTasks();
		}
	}

	unique_ptr<ART> merged_art;
	for (auto &worker_art : worker_arts) {
		context.FastInterruptCheck();
		if (!worker_art->root_ptr.HasMetadata()) {
			continue;
		}
		if (!merged_art) {
			merged_art = std::move(worker_art);
			continue;
		}
		IndexLock merge_lock(*merged_art);
		if (!merged_art->MergeIndexes(merge_lock, *worker_art)) {
			ThrowDuplicateKeyError();
		}
	}
	if (!merged_art) {
		return;
	}

	IndexLock index_lock(*this);
	D_ASSERT(!root_ptr.HasMetadata());
	if (!MergeIndexes(index_lock, *merged_art)) {
		throw InternalException("Failed to merge into an empty ART");
	}
	if (worker_count > 1) {
		Vacuum(index_lock);
	}
	VerifyInternal();
	VerifyAllocationsInternal();
}

//----------------------------------------------------------------------------------------------------------------------
// ART::GetIndexType
//----------------------------------------------------------------------------------------------------------------------
IndexType ART::GetARTIndexType() {
	IndexType art_index_type;
	art_index_type.name = ART::TYPE_NAME;
	art_index_type.create_instance = ART::Create;
	art_index_type.build_bind = ARTBuildBind;
	art_index_type.build_sort = ARTBuildSort;
	art_index_type.build_global_init = ARTBuildGlobalInit;
	art_index_type.build_local_init = ARTBuildLocalInit;
	art_index_type.build_sink = ARTBuildSink;
	art_index_type.build_combine = ARTBuildCombine;
	art_index_type.build_finalize = ARTBuildFinalize;
	ART::AddFilterStrategies(art_index_type);
	art_index_type.scan_init = ARTScanInit;
	art_index_type.scan = ARTScan;
	return art_index_type;
}

} // namespace duckdb
