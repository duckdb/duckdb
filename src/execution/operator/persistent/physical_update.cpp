#include "duckdb/execution/operator/persistent/physical_update.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/enums/memory_tag.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/row_id_deduplicator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/delete_state.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/update_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "ska_sort.hpp"

namespace duckdb {

PhysicalUpdate::PhysicalUpdate(PhysicalPlan &physical_plan, vector<LogicalType> types, DuckTableEntry &tableref,
                               DataTable &table, vector<PhysicalIndex> columns,
                               vector<unique_ptr<Expression>> expressions,
                               vector<unique_ptr<Expression>> bound_defaults,
                               vector<unique_ptr<BoundConstraint>> bound_constraints, idx_t estimated_cardinality,
                               bool return_chunk, bool capture_old_rows, vector<idx_t> old_row_columns)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::UPDATE, std::move(types), estimated_cardinality),
      tableref(tableref), table(table), columns(std::move(columns)), expressions(std::move(expressions)),
      bound_defaults(std::move(bound_defaults)), bound_constraints(std::move(bound_constraints)),
      return_chunk(return_chunk), capture_old_rows(capture_old_rows), old_row_columns(std::move(old_row_columns)) {
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
struct StagedUpdateRow {
	row_t row_id;
	data_ptr_t row_ptr;

	bool operator<(const StagedUpdateRow &other) const {
		return row_id < other.row_id;
	}
};

struct StagedUpdateRowExtractKey {
	using result_type = uint64_t;
	static constexpr bool requires_next_sort = false;

	StagedUpdateRowExtractKey(uint64_t varying_bits_p, idx_t ska_sort_width_p,
	                          atomic<ClientInterruptState> &interrupt_state_p)
	    : varying_bits(varying_bits_p), ska_sort_width(ska_sort_width_p), interrupt_state(interrupt_state_p) {
	}

	static bool ByteIsConstant(uint64_t varying_bits, idx_t offset) {
		D_ASSERT(offset < sizeof(uint64_t));
		return ((varying_bits >> ((sizeof(uint64_t) - 1 - offset) * 8)) & 0xFF) == 0;
	}

	uint64_t operator()(const StagedUpdateRow &row) const {
		// Flip the sign bit so signed row_t compares in unsigned radix order.
		return static_cast<uint64_t>(row.row_id) ^ (uint64_t(1) << 63);
	}

	bool ByteIsSkippable(idx_t offset) const {
		return ByteIsConstant(varying_bits, offset);
	}

	bool Interrupted() const {
		return interrupt_state.load(std::memory_order_relaxed) == ClientInterruptState::INTERRUPTED;
	}

	uint64_t varying_bits;
	idx_t ska_sort_width;
	atomic<ClientInterruptState> &interrupt_state;
};

static void SortStagedRows(ClientContext &context, StagedUpdateRow *rows, idx_t count, uint64_t varying_bits) {
	if (count <= 1 || varying_bits == 0) {
		return;
	}
	// Trim trailing constant bytes: ska_sort must not skip past byte 7 when requires_next_sort is false.
	idx_t ska_sort_width = sizeof(uint64_t);
	while (ska_sort_width > 0 && StagedUpdateRowExtractKey::ByteIsConstant(varying_bits, ska_sort_width - 1)) {
		ska_sort_width--;
	}
	D_ASSERT(ska_sort_width > 0);
	StagedUpdateRowExtractKey extract_key(varying_bits, ska_sort_width, context.interrupt_state);
	duckdb_ska_sort::ska_sort(rows, rows + count, extract_key);
	context.InterruptCheck();
	D_ASSERT(std::is_sorted(rows, rows + count));
}

struct UpdateStagingState {
	UpdateStagingState(ClientContext &context, shared_ptr<TupleDataLayout> layout_p)
	    : layout(std::move(layout_p)), sorted_row_ids(LogicalType::ROW_TYPE) {
		sorted_updates.Initialize(context, layout->GetTypes());
	}

	StagedUpdateRow *Rows() {
		return reinterpret_cast<StagedUpdateRow *>(rows_data.get());
	}

	idx_t Capacity() const {
		return rows_data.GetSize() / sizeof(StagedUpdateRow);
	}

	idx_t PayloadBytes() const {
		return payload ? payload->GetBlockAllocationSize() : 0;
	}

	idx_t AllocatedBytes() const {
		return PayloadBytes() + rows_data.GetSize();
	}

	static idx_t RowsCapacity(idx_t required) {
		return MaxValue<idx_t>(STANDARD_VECTOR_SIZE, NextPowerOfTwo(required));
	}

	idx_t ProjectedBytes(idx_t additional_rows) const {
		auto needed = count + additional_rows;
		auto rows_bytes = rows_data.GetSize();
		if (needed > Capacity()) {
			// EnsureCapacity holds the old and new allocations simultaneously while copying.
			rows_bytes += RowsCapacity(needed) * sizeof(StagedUpdateRow);
		}
		return PayloadBytes() + rows_bytes;
	}

	void EnsureCapacity(ClientContext &context, idx_t required) {
		if (required <= Capacity()) {
			return;
		}
		auto new_data = BufferAllocator::Get(context).Allocate(RowsCapacity(required) * sizeof(StagedUpdateRow));
		if (count > 0) {
			memcpy(new_data.get(), rows_data.get(), count * sizeof(StagedUpdateRow));
		}
		rows_data = std::move(new_data);
	}

	void EnsurePayload(ClientContext &context) {
		if (payload) {
			return;
		}
		payload = make_uniq<TupleDataCollection>(context, layout, MemoryTag::ORDER_BY);
		payload->InitializeAppend(append_state, TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
	}

	void ResetPayload() {
		append_state.pin_state.Reset();
		append_state.chunk_state.chunk_parts.clear();
		payload.reset();
		count = 0;
		varying_bits = 0;
	}

	shared_ptr<TupleDataLayout> layout;
	unique_ptr<TupleDataCollection> payload;
	TupleDataAppendState append_state;
	AllocatedData rows_data;
	idx_t count = 0;
	row_t first_row_id = 0;
	uint64_t varying_bits = 0;
	DataChunk sorted_updates;
	Vector sorted_row_ids;
};

class UpdateGlobalState : public GlobalSinkState {
public:
	explicit UpdateGlobalState(ClientContext &context, const vector<LogicalType> &return_types,
	                           bool update_is_del_and_insert, const vector<unique_ptr<Expression>> &expressions)
	    : updated_count(0), return_collection(context, return_types) {
		if (update_is_del_and_insert) {
			updated_rows = make_uniq<RowIdDeduplicator>(context, vector<LogicalType> {LogicalType::ROW_TYPE});
			return;
		}
		// in-place updates are staged and applied sorted by row id
		vector<LogicalType> staged_types;
		staged_types.reserve(expressions.size());
		for (auto &expr : expressions) {
			staged_types.push_back(expr->GetReturnType());
		}
		staged_layout = make_shared_ptr<TupleDataLayout>();
		staged_layout->Initialize(std::move(staged_types), TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		// every thread stages at most an equal share of a fraction of the memory limit
		auto max_memory = BufferManager::GetBufferManager(context).GetOperatorMemoryLimit();
		auto threads = MaxValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(), 1);
		staged_memory_budget = MinValue(max_memory / PhysicalUpdate::STAGED_UPDATE_MEMORY_FRACTION / threads,
		                                PhysicalUpdate::STAGED_UPDATE_MAX_MEMORY);
		staged_memory_budget = MaxValue(staged_memory_budget,
		                                MinValue(max_memory / 2 / threads, PhysicalUpdate::STAGED_UPDATE_MIN_MEMORY));
	}

	mutex lock;
	atomic<idx_t> updated_count;
	unique_ptr<RowIdDeduplicator> updated_rows;
	ColumnDataCollection return_collection;
	//! The payload layout of the staged in-place updates (the updated columns only)
	shared_ptr<TupleDataLayout> staged_layout;
	//! The memory a thread stages before it applies its staged updates
	idx_t staged_memory_budget = 0;
};

class UpdateLocalState : public LocalSinkState {
public:
	UpdateLocalState(ClientContext &context, const vector<unique_ptr<Expression>> &expressions,
	                 const vector<unique_ptr<Expression>> &bound_defaults,
	                 const vector<unique_ptr<BoundConstraint>> &bound_constraints)
	    : bound_constraints(bound_constraints) {
		// Only DEFAULT columns are computed into the update chunk, all other columns reference the input.
		vector<LogicalType> update_types;
		update_types.reserve(expressions.size());
		bool has_default = false;
		for (auto &expr : expressions) {
			update_types.push_back(expr->GetReturnType());
			if (expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
				has_default = true;
			}
		}
		if (has_default) {
			vector<bool> initialize;
			initialize.reserve(expressions.size());
			for (auto &expr : expressions) {
				initialize.push_back(expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT);
			}
			update_chunk.Initialize(Allocator::Get(context), update_types, initialize);
			default_executor = make_uniq<ExpressionExecutor>(context, bound_defaults);
		} else {
			update_chunk.InitializeEmpty(update_types);
		}
	}

	DataChunk update_chunk;
	DataChunk mock_chunk;
	DataChunk combined_chunk;
	unique_ptr<ExpressionExecutor> default_executor;
	unique_ptr<TableDeleteState> delete_state;
	unique_ptr<TableUpdateState> update_state;
	const vector<unique_ptr<BoundConstraint>> &bound_constraints;
	//! Lazily initialized staging state for out-of-order in-place updates
	unique_ptr<UpdateStagingState> staging;

	DataChunk &GetMockChunk(DataTable &table) {
		if (mock_chunk.ColumnCount() == 0) {
			mock_chunk.InitializeEmpty(table.GetTypes());
		}
		return mock_chunk;
	}

	TableDeleteState &GetDeleteState(DataTable &table, TableCatalogEntry &tableref, ClientContext &context) {
		if (!delete_state) {
			delete_state = table.InitializeDelete(tableref, context, bound_constraints);
		}
		return *delete_state;
	}

	TableUpdateState &GetUpdateState(DataTable &table, TableCatalogEntry &tableref, ClientContext &context) {
		if (!update_state) {
			update_state = table.InitializeUpdate(tableref, context, bound_constraints);
		}
		return *update_state;
	}
};

// Append one return-chunk row set: the NEW image (already arranged in table order) followed by the OLD image,
// sourced from the captured OLD columns of the input chunk. old_row_columns[c] is the input-chunk index of the
// c-th physical column's captured OLD value. When a selection vector is given (del+insert dedup), it is applied
// to the OLD columns so their cardinality matches the NEW image.
static void AppendReturnRows(ColumnDataCollection &collection, DataChunk &combined, DataChunk &new_image,
                             DataChunk &input, idx_t new_col_count, const vector<idx_t> &old_row_columns, idx_t count,
                             optional_ptr<const SelectionVector> sel) {
	if (combined.ColumnCount() == 0) {
		combined.InitializeEmpty(collection.Types());
		D_ASSERT(combined.ColumnCount() == new_col_count * 2);
	}
	combined.Reset();
	for (idx_t c = 0; c < new_col_count; c++) {
		combined.data[c].Reference(new_image.data[c]);
		auto &old_source = input.data[old_row_columns[c]];
		if (sel) {
			combined.data[new_col_count + c].Slice(old_source, *sel, count);
		} else {
			combined.data[new_col_count + c].Reference(old_source);
		}
	}
	combined.CheckCardinality(count);
	collection.Append(combined);
}

SinkResultType PhysicalUpdate::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &g_state = input.global_state.Cast<UpdateGlobalState>();
	auto &l_state = input.local_state.Cast<UpdateLocalState>();

	chunk.Flatten();
	DataChunk &update_chunk = l_state.update_chunk;
	if (l_state.default_executor) {
		l_state.default_executor->SetChunk(chunk);
		update_chunk.Reset();
	}

	for (idx_t i = 0; i < expressions.size(); i++) {
		// Default expression, set to the default value of the column.
		if (expressions[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			l_state.default_executor->ExecuteExpression(columns[i].index, update_chunk.data[i]);
			continue;
		}

		D_ASSERT(expressions[i]->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &binding = expressions[i]->Cast<BoundReferenceExpression>();
		update_chunk.data[i].Reference(chunk.data[binding.Index()]);
	}
	// This also clears the count that Slice may have set for the previous chunk.
	update_chunk.CheckCardinality(chunk.size());

	auto &row_ids = chunk.data[chunk.ColumnCount() - 1];

	// Regular in-place update.
	if (!update_is_del_and_insert) {
		if (return_chunk) {
			auto &mock_chunk = l_state.GetMockChunk(table);
			// (re)reference all output columns first, then validate + set the cardinality. mock_chunk is not reset
			// here, but with return_chunk the update projects every table column, so all columns are referenced.
			for (idx_t i = 0; i < columns.size(); i++) {
				mock_chunk.data[columns[i].index].Reference(update_chunk.data[i]);
			}
			mock_chunk.CheckCardinality(update_chunk.size());
		}
		StageUpdates(context.client, g_state, l_state, update_chunk, row_ids);

		if (return_chunk) {
			auto &mock_chunk = l_state.GetMockChunk(table);
			lock_guard<mutex> glock(g_state.lock);
			if (capture_old_rows) {
				// In-place update: every input row is affected, so no selection vector is needed.
				AppendReturnRows(g_state.return_collection, l_state.combined_chunk, mock_chunk, chunk,
				                 mock_chunk.ColumnCount(), old_row_columns, update_chunk.size(), nullptr);
			} else {
				g_state.return_collection.Append(mock_chunk);
			}
		}
		g_state.updated_count += chunk.size();
		return SinkResultType::NEED_MORE_INPUT;
	}

	// We update an index or a complex type, so we need to split the UPDATE into DELETE + INSERT.

	// Keep track of the rows that have not yet been deleted in this UPDATE.
	// This is required since we might see the same row_id multiple times, e.g.,
	// during an UPDATE containing joins.
	SelectionVector sel(update_chunk.size());
	lock_guard<mutex> glock(g_state.lock);
	D_ASSERT(g_state.updated_rows);
	auto update_count = g_state.updated_rows->Register(row_ids, update_chunk.size(), sel);

	// The update chunk now contains exactly those rows that we are deleting.
	Vector del_row_ids(Vector::Ref(row_ids));
	if (update_count != update_chunk.size()) {
		// like an in-place update, check every match, also those that are not written
		ConstraintState constraint_state(tableref, bound_constraints);
		table.VerifyUpdateConstraints(constraint_state, context.client, update_chunk, columns);
		update_chunk.Slice(sel, update_count);
		del_row_ids.Slice(row_ids, sel, update_count);
	}

	// the delete fetches the keys of the deleted rows for the delete indexes
	auto &delete_state = l_state.GetDeleteState(table, tableref, context.client);
	if (table.Delete(delete_state, context.client, tableref, del_row_ids, update_count) != update_count) {
		throw TransactionException("Conflict on update!");
	}

	// Arrange the columns in the standard table order, then validate + set the cardinality from the referenced
	// columns. The del+insert path projects every table column (it re-inserts the full row), so all are referenced.
	auto &mock_chunk = l_state.GetMockChunk(table);
	for (idx_t i = 0; i < columns.size(); i++) {
		mock_chunk.data[columns[i].index].Reference(update_chunk.data[i]);
	}
	mock_chunk.CheckCardinality(update_count);

	table.LocalAppend(tableref, context.client, mock_chunk, bound_constraints);
	if (return_chunk) {
		if (capture_old_rows) {
			// Apply the dedup/del+insert selection vector to the OLD columns so they line up with the NEW image.
			AppendReturnRows(g_state.return_collection, l_state.combined_chunk, mock_chunk, chunk,
			                 mock_chunk.ColumnCount(), old_row_columns, update_count, &sel);
		} else {
			g_state.return_collection.Append(mock_chunk);
		}
	}

	g_state.updated_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

unique_ptr<GlobalSinkState> PhysicalUpdate::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<UpdateGlobalState>(context, GetTypes(), update_is_del_and_insert, expressions);
}

unique_ptr<LocalSinkState> PhysicalUpdate::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<UpdateLocalState>(context.client, expressions, bound_defaults, bound_constraints);
}

static bool RowIdsAreSorted(Vector &row_ids, idx_t count) {
	auto ids = row_ids.Values<row_t>();
	for (idx_t i = 1; i < count; i++) {
		if (ids[i].GetValueUnsafe() < ids[i - 1].GetValueUnsafe()) {
			return false;
		}
	}
	return true;
}

void PhysicalUpdate::StageUpdates(ClientContext &context, GlobalSinkState &gstate, LocalSinkState &lstate,
                                  DataChunk &updates, Vector &row_ids) const {
	const auto count = updates.size();
	if (count == 0) {
		return;
	}
	auto &g_state = gstate.Cast<UpdateGlobalState>();
	auto &l_state = lstate.Cast<UpdateLocalState>();
	if ((!l_state.staging || l_state.staging->count == 0) && RowIdsAreSorted(row_ids, count)) {
		// already clustered (e.g. updates driven by a scan of the table) - staging would not help
		auto &update_state = l_state.GetUpdateState(table, tableref, context);
		table.Update(update_state, context, tableref, row_ids, columns, updates);
		return;
	}
	if (!l_state.staging) {
		l_state.staging = make_uniq<UpdateStagingState>(context, g_state.staged_layout);
	}
	auto &staging = *l_state.staging;
	if (staging.count > 0 && staging.ProjectedBytes(count) > g_state.staged_memory_budget) {
		FlushStagedUpdates(context, lstate);
	}
	staging.EnsureCapacity(context, staging.count + count);
	staging.EnsurePayload(context);
	staging.payload->Append(staging.append_state, updates);

	auto ids = row_ids.Values<row_t>();
	auto row_locations = staging.append_state.chunk_state.row_locations.Values<data_ptr_t>();
	auto *rows = staging.Rows() + staging.count;
	if (staging.count == 0) {
		staging.first_row_id = ids[0].GetValue();
		staging.varying_bits = 0;
	}
	const auto first_row_id = staging.first_row_id;
	auto varying_bits = staging.varying_bits;
	for (idx_t i = 0; i < count; i++) {
		const auto id = ids[i].GetValue();
		rows[i] = {id, row_locations[i].GetValue()};
		varying_bits |= static_cast<uint64_t>(id) ^ static_cast<uint64_t>(first_row_id);
	}
	staging.varying_bits = varying_bits;
	staging.count += count;
	D_ASSERT(staging.count == staging.payload->Count());

	if (staging.AllocatedBytes() >= g_state.staged_memory_budget) {
		FlushStagedUpdates(context, lstate);
	}
}

void PhysicalUpdate::FlushStagedUpdates(ClientContext &context, LocalSinkState &lstate) const {
	auto &l_state = lstate.Cast<UpdateLocalState>();
	if (!l_state.staging || l_state.staging->count == 0) {
		return;
	}
	auto &staging = *l_state.staging;
	const auto count = staging.count;
	D_ASSERT(staging.payload);
	D_ASSERT(count == staging.payload->Count());
	staging.payload->FinalizePinState(staging.append_state.pin_state);
	staging.payload->VerifyEverythingPinned();

	// sort by row id, so that every update chunk touches as few vectors of the table as possible
	auto *rows = staging.Rows();
	SortStagedRows(context, rows, count, staging.varying_bits);

	auto &chunk_state = staging.append_state.chunk_state;
	auto &row_locations = chunk_state.row_locations;
	auto &sorted_updates = staging.sorted_updates;
	auto &sorted_row_ids = staging.sorted_row_ids;
	auto &update_state = l_state.GetUpdateState(table, tableref, context);
	for (idx_t offset = 0; offset < count; offset += STANDARD_VECTOR_SIZE) {
		context.InterruptCheck();
		const auto window_count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, count - offset);
		{
			auto row_id_writer = FlatVector::Writer<row_t>(sorted_row_ids, window_count);
			auto loc_writer = FlatVector::Writer<data_ptr_t>(row_locations, window_count);
			for (idx_t i = 0; i < window_count; i++) {
				row_id_writer.WriteValue(rows[offset + i].row_id);
				loc_writer.WriteValue(rows[offset + i].row_ptr);
			}
		}
		sorted_updates.Reset();
		TupleDataCollection::ResetCachedCastVectors(chunk_state, chunk_state.column_ids);
		staging.payload->Gather(row_locations, *FlatVector::IncrementalSelectionVector(), window_count,
		                        chunk_state.column_ids, sorted_updates, *FlatVector::IncrementalSelectionVector(),
		                        chunk_state.cached_cast_vectors);
		sorted_updates.SetChildCardinality(window_count);
		table.Update(update_state, context, tableref, sorted_row_ids, columns, sorted_updates);
	}
	staging.ResetPayload();
}

SinkCombineResultType PhysicalUpdate::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	FlushStagedUpdates(context.client, input.local_state);
	input.local_state.Cast<UpdateLocalState>().staging.reset();
	auto &client_profiler = QueryProfiler::Get(context.client);
	context.thread.profiler.Flush(*this);
	client_profiler.Flush(context.thread.profiler);
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class UpdateSourceState : public GlobalSourceState {
public:
	explicit UpdateSourceState(const PhysicalUpdate &op) : total_rows(1), rows_scanned(0) {
		if (op.return_chunk) {
			D_ASSERT(op.sink_state);
			auto &g = op.sink_state->Cast<UpdateGlobalState>();
			g.return_collection.InitializeScan(scan_state);
			total_rows = g.return_collection.Count();
		}
	}

	ColumnDataScanState scan_state;
	idx_t total_rows;
	atomic<idx_t> rows_scanned;
};

unique_ptr<GlobalSourceState> PhysicalUpdate::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<UpdateSourceState>(*this);
}

ProgressData PhysicalUpdate::GetProgress(ClientContext &context, GlobalSourceState &gstate) const {
	auto &state = gstate.Cast<UpdateSourceState>();
	ProgressData progress;
	progress.total = double(MaxValue<idx_t>(state.total_rows, 1));
	progress.done = state.total_rows == 0 ? 1.0 : double(state.rows_scanned.load(std::memory_order_relaxed));
	return progress;
}

SourceResultType PhysicalUpdate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &state = input.global_state.Cast<UpdateSourceState>();
	auto &g = sink_state->Cast<UpdateGlobalState>();
	if (!return_chunk) {
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(g.updated_count.load())));
		state.rows_scanned.store(1, std::memory_order_relaxed);
		return SourceResultType::FINISHED;
	}

	g.return_collection.Scan(state.scan_state, chunk);
	state.rows_scanned.fetch_add(chunk.size(), std::memory_order_relaxed);

	return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

InsertionOrderPreservingMap<string> PhysicalUpdate::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table"] =
	    tableref.schema.GetQualifiedName(tableref.name).ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	result["Update Mode"] = update_is_del_and_insert ? "Delete + Insert" : "In Place";
	return result;
}

} // namespace duckdb
