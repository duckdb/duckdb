#include "duckdb/storage/sorted/vacuum_sort.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/crypto/md5.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/sorting/sort.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/compression/compression_segment_reader.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/sorted/sort_key.hpp"
#include "duckdb/storage/sorted/sort_observation.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

namespace duckdb {

VacuumSortInput::VacuumSortInput(ClientContext &context_p, const vector<BoundOrderByNode> &orders,
                                 vector<LogicalType> types_p, bool include_row_ids)
    : context(context_p), types(std::move(types_p)) {
	for (idx_t i = 0; i < types.size(); i++) {
		column_ids.emplace_back(i);
	}
	if (include_row_ids) {
		column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		types.push_back(LogicalType::ROW_TYPE);
	}
	sort = make_uniq<Sort>(context, orders, types, vector<idx_t>());
	global_sink = sort->GetGlobalSinkState(context);
}

VacuumSortInput::~VacuumSortInput() = default;

idx_t VacuumSortInput::Count() const {
	return sort->GetSortedCount(*global_sink);
}

void VacuumSortInput::SinkRange(RowGroupCollection &collection, idx_t first_segment, idx_t end_segment) {
	ThreadContext thread(context);
	ExecutionContext execution(context, thread, nullptr);
	auto local_sink = sort->GetLocalSinkState(execution);
	TableScanState scan;
	scan.Initialize(column_ids);
	auto &scan_state = scan.table_state;
	scan_state.row_groups = collection.GetRowGroups();
	DataChunk chunk;
	chunk.Initialize(context, types);
	InterruptState interrupt;
	OperatorSinkInput sink_input {*global_sink, *local_sink, interrupt};
	// The window is expressed in segment indexes; rowids within it may contain gaps.
	for (idx_t i = first_segment; i < end_segment; i++) {
		auto &node = *scan_state.row_groups->GetSegmentByIndex(NumericCast<int64_t>(i));
		auto &group = node.GetNode();
		if (!RowGroupCollection::InitializeScanInRowGroup(context, scan_state, collection, node, 0,
		                                                  node.GetRowStart() + group.count.load())) {
			continue;
		}
		while (true) {
			chunk.Reset();
			group.Scan(scan_state, chunk, TableScanType::TABLE_SCAN_COMMITTED_ROWS);
			if (chunk.size() == 0) {
				break;
			}
			context.InterruptCheck();
			if (sort->Sink(execution, chunk, sink_input) != SinkResultType::NEED_MORE_INPUT) {
				throw InternalException("Vacuum sort stopped accepting input");
			}
		}
	}
	OperatorSinkCombineInput combine_input {*global_sink, *local_sink, interrupt};
	if (sort->Combine(execution, combine_input) != SinkCombineResultType::FINISHED) {
		throw InternalException("Vacuum sort did not combine its input");
	}
}

class VacuumSortSinkTask : public BaseExecutorTask {
public:
	VacuumSortSinkTask(TaskExecutor &executor, VacuumSortInput &input, RowGroupCollection &collection,
	                   idx_t first_segment, idx_t end_segment)
	    : BaseExecutorTask(executor), input(input), collection(collection), first_segment(first_segment),
	      end_segment(end_segment) {
	}

	void ExecuteTask() override {
		input.SinkRange(collection, first_segment, end_segment);
	}
	string TaskType() const override {
		return "VacuumSortSinkTask";
	}

private:
	VacuumSortInput &input;
	RowGroupCollection &collection;
	idx_t first_segment;
	idx_t end_segment;
};

void VacuumSortInput::Prepare(RowGroupCollection &collection) {
	auto segment_count = collection.GetRowGroupCount();
	TaskExecutor executor(context);
	auto task_count = MinValue(segment_count, TaskScheduler::GetScheduler(context).NumberOfThreads());
	for (idx_t i = 0; i < task_count; i++) {
		auto first_segment = segment_count * i / task_count;
		auto end_segment = segment_count * (i + 1) / task_count;
		executor.ScheduleTask(make_uniq<VacuumSortSinkTask>(executor, *this, collection, first_segment, end_segment));
	}
	executor.WorkOnTasks();
	Finalize();
}

void VacuumSortInput::Prepare(RowGroupCollection &collection, idx_t first_segment, idx_t end_segment) {
	SinkRange(collection, first_segment, end_segment);
	Finalize();
}

void VacuumSortInput::Finalize() {
	InterruptState interrupt;
	OperatorSinkFinalizeInput finalize_input {*global_sink, interrupt};
	auto result = sort->Finalize(context, finalize_input);
	if (result == SinkFinalizeType::NO_OUTPUT_POSSIBLE && Count() == 0) {
		finished = true;
		return;
	}
	if (result != SinkFinalizeType::READY) {
		throw InternalException("Vacuum sort did not finalize its input");
	}
	output_thread = make_uniq<ThreadContext>(context);
	ExecutionContext execution(context, *output_thread, nullptr);
	global_source = sort->GetGlobalSourceState(context, *global_sink);
	local_source = sort->GetLocalSourceState(execution, *global_source);
}

bool VacuumSortInput::Scan(DataChunk &chunk) {
	chunk.Reset();
	if (finished) {
		return false;
	}
	ExecutionContext execution(context, *output_thread, nullptr);
	while (true) {
		context.InterruptCheck();
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		InterruptState interrupt {weak_ptr<InterruptDoneSignalState>(signal)};
		OperatorSourceInput source_input {*global_source, *local_source, interrupt};
		auto result = sort->GetData(execution, chunk, source_input);
		if (result == SourceResultType::BLOCKED) {
			signal->Await();
			continue;
		}
		output_count += chunk.size();
		if (result == SourceResultType::FINISHED) {
			if (output_count != Count()) {
				throw InternalException("Vacuum sort output does not match its input count");
			}
			finished = true;
		}
		return chunk.size() != 0;
	}
}

VacuumSortRequest::VacuumSortRequest(DuckTableEntry &table_p, vector<BoundOrderByNode> orders_p)
    : table(table_p), orders(std::move(orders_p)) {
}

VacuumSortRequest::~VacuumSortRequest() {
}

void VacuumSortRequest::Prepare(ClientContext &context) {
	auto &storage = table.GetStorage();
	storage.BindIndexes(context);
	auto &transaction = DuckTransaction::Get(context, table.catalog);
	{
		auto wait_start = SortMaintenanceNow();
		auto admission = transaction.GetTransactionManager().TryLockForSort(transaction);
		wait_us += SortMaintenanceNow() - wait_start;
		if (!admission.owns_lock()) {
			throw TransactionException("Full table sorting requires no other active transactions in this database");
		}
	}
	auto strategy = storage.GetRowGroupCollection()->GetVacuumIndexStrategy(table.catalog.GetAttached());
	if (strategy != VacuumIndexStrategy::NO_INDEXES && strategy != VacuumIndexStrategy::REMAP) {
		throw NotImplementedException("Full table sorting requires native ART row-id remapping; use v2.0 storage "
		                              "and indexes supported by checkpoint vacuum");
	}
	input = make_uniq<VacuumSortInput>(context, orders, table.GetTypes(), strategy == VacuumIndexStrategy::REMAP);
	input->Prepare(*storage.GetRowGroupCollection());
}

bool VacuumSortRequest::Matches(const DataTable &storage) const {
	return RefersToSameObject(table.GetStorage(), storage);
}

bool VacuumSortRequest::Matches(const RowGroupCollection &collection) const {
	return RefersToSameObject(*table.GetStorage().GetRowGroupCollection(), collection);
}

void VacuumSortRequest::RetainVacuumLock(unique_ptr<StorageLockKey> lock) {
	vacuum_lock = std::move(lock);
}

void VacuumSortRequest::ReleaseVacuumLock() {
	vacuum_lock.reset();
}

unique_lock<mutex> VacuumSortRequest::TryAdmitRewrite(ClientContext &context, ClientContext &checkpoint_context) {
	auto &transaction = DuckTransaction::Get(context, table.catalog);
	auto &checkpoint = DuckTransaction::Get(checkpoint_context, table.catalog);
	auto wait_start = SortMaintenanceNow();
	auto guard = transaction.GetTransactionManager().TryLockForSort(transaction, checkpoint);
	wait_us += SortMaintenanceNow() - wait_start;
	rewrite_admitted = guard.owns_lock();
	if (!rewrite_admitted) {
		completed = false;
		input.reset();
	} else if (input->Count() == 0) {
		completed = true;
	}
	return guard;
}

VacuumSortInput &VacuumSortRequest::Input() {
	D_ASSERT(input);
	return *input;
}

void VacuumSortRequest::MarkCompleted() {
	completed = true;
}

static constexpr const char *SORT_CONTENT_PREFIX = "content-v1:";

SortFingerprintState::SortFingerprintState(AttachedDatabase &database_p)
    : database(database_p.shared_from_this()), block_manager(database_p.GetStorageManager().GetBlockManager()),
      options(database_p) {
}

SortFingerprintState::~SortFingerprintState() = default;

bool SortFingerprintState::IsCurrent(const string &fingerprint) {
	return StringUtil::StartsWith(fingerprint, SORT_CONTENT_PREFIX);
}

string SortFingerprintState::HashRange(ClientContext &context, block_id_t block_id, idx_t offset, idx_t length,
                                       MemoryTag tag) {
	if (block_id < 0 || block_id >= MAXIMUM_BLOCK) {
		throw InternalException("Sorted fingerprint requires a persistent data block");
	}
	auto &block = blocks[block_id];
	auto range = make_pair(offset, length);
	auto found = block.ranges.find(range);
	if (found != block.ranges.end()) {
		return found->second;
	}
	context.InterruptCheck();
	if (!block.handle) {
		block.handle = block_manager.RegisterBlock(block_id, tag);
	}
	auto pin = block_manager.GetBufferManager().Pin(context, block.handle);
	CompressionSegmentReader reader(pin.Ptr(), pin.GetFileBuffer().Size(), "sorted fingerprint");
	auto bytes = reader.GetBytes(offset, length);
	MD5Context digest;
	digest.Add(bytes.data(), bytes.size());
	return block.ranges.emplace(range, digest.FinishHex()).first->second;
}

void SortFingerprintState::HashColumn(ClientContext &context, const PersistentColumnData &column,
                                      vector<string> &digests) {
	for (auto &pointer : column.pointers) {
		if (pointer.block_pointer.block_id != INVALID_BLOCK) {
			// Legacy writers know the length in memory but do not persist it.
			auto use_range = options.storage_compatibility.Compare(StorageVersion::V2_0_0) && pointer.byte_size;
			digests.push_back(
			    HashRange(context, pointer.block_pointer.block_id, use_range ? pointer.block_pointer.offset : 0,
			              use_range ? *pointer.byte_size : block_manager.GetBlockSize(), MemoryTag::BASE_TABLE));
		}
		if (pointer.segment_state) {
			for (auto block : pointer.segment_state->blocks) {
				digests.push_back(
				    HashRange(context, block, 0, block_manager.GetBlockSize(), MemoryTag::OVERFLOW_STRINGS));
			}
		}
	}
	for (auto &child : column.child_columns) {
		HashColumn(context, child, digests);
	}
}

string SortFingerprintState::Fingerprint(ClientContext &context, RowGroup &group, row_t row_start,
                                         const vector<column_t> &dependencies) {
	if (&group.GetBlockManager() != &block_manager) {
		throw InternalException("Sorted fingerprint cache cannot be shared between block managers");
	}
	PersistentRowGroupData data;
	data.start = NumericCast<idx_t>(row_start);
	data.count = group.count.load();
	for (auto index : dependencies) {
		auto &column = group.GetRawColumnData(index);
		if (!column.IsPersistent()) {
			return string();
		}
		auto persistent = column.Serialize();
		if (persistent.HasUpdates()) {
			return string();
		}
		data.types.push_back(column.type);
		data.column_data.push_back(std::move(persistent));
	}
	vector<string> digests;
	for (auto &column : data.column_data) {
		HashColumn(context, column, digests);
	}
	MemoryStream stream;
	BinarySerializer serializer(stream, options);
	serializer.Begin();
	serializer.WriteProperty(100, "storage_version", options.storage_compatibility.GetStorageVersionCompatibility());
	serializer.WriteProperty(101, "dependencies", dependencies);
	serializer.WriteProperty(102, "row_group", data);
	serializer.WriteProperty(103, "content", digests);
	serializer.End();
	MD5Context digest;
	digest.Add(stream.GetData(), stream.GetPosition());
	return SORT_CONTENT_PREFIX + digest.FinishHex();
}

vector<SortGroupProgress> CaptureSortProgress(ClientContext &context, DuckTableEntry &table,
                                              const vector<column_t> &dependencies, hugeint_t run_id) {
	vector<SortGroupProgress> result;
	SortFingerprintState fingerprints(table.catalog.GetAttached());
	for (auto &entry : table.GetStorage().GetRowGroupCollection()->GetRowGroups()->SegmentNodes()) {
		auto &group = entry.GetNode();
		auto count = group.count.load();
		if (!count) {
			continue;
		}
		auto start = NumericCast<row_t>(entry.GetRowStart());
		auto fingerprint = fingerprints.Fingerprint(context, group, start, dependencies);
		if (!fingerprint.empty()) {
			result.push_back({run_id, start, count, std::move(fingerprint)});
		}
	}
	return result;
}

void ExecuteFullTableSort(ClientContext &context, DuckTableEntry &table, BoundSortKeys keys) {
	auto start_time = SortMaintenanceNow();
	auto previous_rule = SortMetadata::GetRule(context, table);
	SortTableMetrics metrics;
	metrics.attempt_start = start_time;
	metrics.last_attempt = Timestamp::GetCurrentTimestamp();
	bool checkpoint_completed = false;
	unique_ptr<VacuumSortRequest> request;
	try {
		SortMetadata::VerifyTarget(table);
		if (!context.transaction.IsAutoCommit()) {
			throw TransactionException("Full table sorting requires autocommit; finish the current transaction first");
		}
		request = make_uniq<VacuumSortRequest>(table, std::move(keys.orders));
		auto &manager = DuckTransactionManager::Get(table.catalog.GetAttached());
		manager.Checkpoint(context, *request);
		if (!request->Completed()) {
			throw TransactionException("The requested table was not rewritten by the checkpoint");
		}
		checkpoint_completed = true;
		auto progress = CaptureSortProgress(context, table, keys.dependencies, UUIDv4::GenerateRandomUUID());
		request->ReleaseVacuumLock();
		auto rule = SortMetadata::SetRule(context, table, keys);
		SortMetadata::WriteProgress(context, table, rule, progress);
		metrics.explicit_sorts = 1;
		metrics.rows_rewritten = request->Input().Count();
		metrics.maintenance_us = SortMaintenanceNow() - start_time;
		metrics.art_us = request->ARTTime();
		metrics.wait_us = request->WaitTime();
		metrics.status = "COMPLETED";
		SortObservation::QueueExplicitSort(context, table, previous_rule, rule, metrics);
	} catch (std::exception &ex) {
		auto wait_us = request ? request->WaitTime() : 0;
		request.reset();
		try {
			if (previous_rule) {
				SortTableMetrics failed;
				failed.attempt_start = start_time;
				failed.last_attempt = metrics.last_attempt;
				failed.maintenance_us = SortMaintenanceNow() - start_time;
				failed.wait_us = wait_us;
				failed.status = "ERROR";
				failed.last_error = checkpoint_completed ? "Full sort metadata failed after checkpoint: "
				                                         : "Full sort failed before checkpoint completion: ";
				failed.last_error += ErrorData(ex).RawMessage();
				SortObservation::RecordTable(table, *previous_rule, failed);
			}
		} catch (...) { // NOLINT
		}
		throw;
	}
}

} // namespace duckdb
