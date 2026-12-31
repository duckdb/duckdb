#include "duckdb/execution/operator/persistent/physical_update.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/sorting/sort.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/row_id_deduplicator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/delete_state.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/update_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"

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
class UpdateGlobalState : public GlobalSinkState {
public:
	explicit UpdateGlobalState(ClientContext &context, const vector<LogicalType> &return_types,
	                           bool update_is_del_and_insert, const vector<unique_ptr<Expression>> &expressions)
	    : updated_count(0), return_collection(context, return_types) {
		if (update_is_del_and_insert) {
			updated_rows = make_uniq<RowIdDeduplicator>(context, vector<LogicalType> {LogicalType::ROW_TYPE});
			return;
		}
		// in-place updates are staged (followed by their row ids) and applied sorted by row id
		for (auto &expr : expressions) {
			staged_types.push_back(expr->GetReturnType());
		}
		staged_types.push_back(LogicalType::ROW_TYPE);
		vector<BoundOrderByNode> orders;
		orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
		                    make_uniq<BoundReferenceExpression>(LogicalType::ROW_TYPE, staged_types.size() - 1));
		vector<idx_t> projection_map;
		for (idx_t i = 0; i < staged_types.size(); i++) {
			projection_map.push_back(i);
		}
		staged_sort = make_uniq<Sort>(context, orders, staged_types, std::move(projection_map));
		// every thread stages at most an equal share of a fraction of the memory limit
		auto max_memory = BufferManager::GetBufferManager(context).GetMaxMemory();
		auto threads = MaxValue<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads(), 1);
		staged_memory_budget = MinValue(max_memory / PhysicalUpdate::STAGED_UPDATE_MEMORY_FRACTION / threads,
		                                PhysicalUpdate::STAGED_UPDATE_MAX_MEMORY);
		staged_memory_budget = MaxValue(staged_memory_budget, PhysicalUpdate::STAGED_UPDATE_MIN_MEMORY);
	}

	mutex lock;
	atomic<idx_t> updated_count;
	unique_ptr<RowIdDeduplicator> updated_rows;
	ColumnDataCollection return_collection;
	//! The types of the staged in-place updates: the updated columns followed by the row ids
	vector<LogicalType> staged_types;
	//! Sorts the staged in-place updates of each thread by row id
	unique_ptr<Sort> staged_sort;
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
	//! The sort of the in-place updates this thread staged since its last flush
	unique_ptr<GlobalSinkState> staged_sort_gstate;
	unique_ptr<LocalSinkState> staged_sort_lstate;
	idx_t staged_count = 0;
	//! References the update chunk and its row ids, to sink them into the staged sort
	DataChunk staging_input;
	//! A chunk of the sorted staged updates and the references to its update columns
	DataChunk sorted_chunk;
	DataChunk sorted_updates;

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
			// here: the NEW image is the assigned columns plus the scanned values of the other columns, and without
			// return_columns the update assigns every table column, so all columns are referenced.
			D_ASSERT(return_columns.empty() || return_columns.size() == mock_chunk.ColumnCount());
			for (idx_t c = 0; c < return_columns.size(); c++) {
				if (return_columns[c] != DConstants::INVALID_INDEX) {
					mock_chunk.data[c].Reference(chunk.data[return_columns[c]]);
				}
			}
			for (idx_t i = 0; i < columns.size(); i++) {
				mock_chunk.data[columns[i].index].Reference(update_chunk.data[i]);
			}
			mock_chunk.CheckCardinality(update_chunk.size());
		}
		StageUpdates(context, g_state, l_state, update_chunk, row_ids, input.interrupt_state);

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

void PhysicalUpdate::StageUpdates(ExecutionContext &context, GlobalSinkState &gstate, LocalSinkState &lstate,
                                  DataChunk &updates, Vector &row_ids, InterruptState &interrupt_state) const {
	auto &g_state = gstate.Cast<UpdateGlobalState>();
	auto &l_state = lstate.Cast<UpdateLocalState>();
	if (l_state.staged_count == 0 && RowIdsAreSorted(row_ids, updates.size())) {
		// already clustered (e.g. updates driven by a scan of the table) - staging would not help
		auto &update_state = l_state.GetUpdateState(table, tableref, context.client);
		table.Update(update_state, context.client, tableref, row_ids, columns, updates);
		return;
	}
	auto &sort = *g_state.staged_sort;
	if (!l_state.staged_sort_gstate) {
		l_state.staged_sort_gstate = sort.GetGlobalSinkState(context.client);
		l_state.staged_sort_lstate = sort.GetLocalSinkState(context);
	}
	auto &input = l_state.staging_input;
	if (input.ColumnCount() == 0) {
		input.InitializeEmpty(g_state.staged_types);
	}
	for (idx_t c = 0; c < updates.ColumnCount(); c++) {
		input.data[c].Reference(updates.data[c]);
	}
	input.data.back().Reference(row_ids);
	input.CheckCardinality(updates.size());
	OperatorSinkInput sink_input {*l_state.staged_sort_gstate, *l_state.staged_sort_lstate, interrupt_state};
	sort.Sink(context, input, sink_input);
	l_state.staged_count += updates.size();
	// a completed run leaves the local state, so flush then too: staged runs would otherwise pile up until Combine
	if (sort.GetSortedCount(*l_state.staged_sort_gstate) > 0 ||
	    sort.GetLocalSizeInBytes(*l_state.staged_sort_lstate) >= g_state.staged_memory_budget) {
		FlushStagedUpdates(context, gstate, lstate, interrupt_state);
	}
}

void PhysicalUpdate::FlushStagedUpdates(ExecutionContext &context, GlobalSinkState &gstate, LocalSinkState &lstate,
                                        InterruptState &interrupt_state) const {
	auto &g_state = gstate.Cast<UpdateGlobalState>();
	auto &l_state = lstate.Cast<UpdateLocalState>();
	if (l_state.staged_count == 0) {
		return;
	}
	// sort by row id, so that every update chunk touches as few vectors of the table as possible
	auto &sort = *g_state.staged_sort;
	auto &sort_gstate = *l_state.staged_sort_gstate;
	OperatorSinkCombineInput combine_input {sort_gstate, *l_state.staged_sort_lstate, interrupt_state};
	sort.Combine(context, combine_input);
	OperatorSinkFinalizeInput finalize_input {sort_gstate, interrupt_state};
	sort.Finalize(context.client, finalize_input);
	auto source_gstate = sort.GetGlobalSourceState(context.client, sort_gstate);
	auto source_lstate = sort.GetLocalSourceState(context, *source_gstate);
	OperatorSourceInput source_input {*source_gstate, *source_lstate, interrupt_state};

	auto &sorted_chunk = l_state.sorted_chunk;
	auto &sorted_updates = l_state.sorted_updates;
	if (sorted_chunk.ColumnCount() == 0) {
		sorted_chunk.Initialize(context.client, g_state.staged_types);
		vector<LogicalType> update_types(g_state.staged_types.begin(), g_state.staged_types.end() - 1);
		sorted_updates.InitializeEmpty(update_types);
	}
	auto &update_state = l_state.GetUpdateState(table, tableref, context.client);
	while (true) {
		context.client.InterruptCheck();
		sorted_chunk.Reset();
		auto result = sort.GetData(context, sorted_chunk, source_input);
		if (result == SourceResultType::BLOCKED) {
			throw InternalException("Sorting the staged updates of an UPDATE unexpectedly blocked");
		}
		if (sorted_chunk.size() > 0) {
			for (idx_t c = 0; c < sorted_updates.ColumnCount(); c++) {
				sorted_updates.data[c].Reference(sorted_chunk.data[c]);
			}
			sorted_updates.CheckCardinality(sorted_chunk.size());
			table.Update(update_state, context.client, tableref, sorted_chunk.data.back(), columns, sorted_updates);
		}
		if (result == SourceResultType::FINISHED) {
			break;
		}
	}
	l_state.staged_sort_lstate.reset();
	l_state.staged_sort_gstate.reset();
	l_state.staged_count = 0;
}

SinkCombineResultType PhysicalUpdate::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	FlushStagedUpdates(context, input.global_state, input.local_state, input.interrupt_state);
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
