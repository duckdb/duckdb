#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/catalog/catalog_entry/duck_index_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/art_operator.hpp"
#include "duckdb/execution/index/art/iterator.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings/optimizer.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/append_state.hpp"

namespace duckdb {
namespace {

int32_t CompareARTKeys(const ARTKey &lhs, const ARTKey &rhs) {
	const auto min_len = MinValue(lhs.len, rhs.len);
	if (min_len > 0) {
		const int32_t cmp = memcmp(lhs.data, rhs.data, min_len);
		if (cmp != 0) {
			return cmp;
		}
	}
	if (lhs.len < rhs.len) {
		return -1;
	}
	return lhs.len > rhs.len ? 1 : 0;
}

//----------------------------------------------------------------------------------------------------------------------
// Bind
//----------------------------------------------------------------------------------------------------------------------
enum class ARTBuildMode : uint8_t {
	UNSORTED,           //! Insert keys one-by-one (PhysicalOrder order differs from ART key order)
	GLOBAL_SORT,        //! PhysicalOrder globally sorts input chunks before ARTBuildSink
	DISJOINT_ROW_GROUPS //! Skip PhysicalOrder; verify or sort each chunk in L1 before bulk ART::Build
};

class ARTBuildBindData : public IndexBuildBindData {
public:
	ARTBuildMode mode = ARTBuildMode::UNSORTED;
};

struct RowGroupRange {
	Value min;
	Value max;
	bool max_truncated = false;
};

bool StrictlyBefore(const RowGroupRange &lhs, const RowGroupRange &rhs) {
	if (!lhs.max_truncated) {
		return lhs.max < rhs.min;
	}
	const auto &lhs_max = StringValue::Get(lhs.max);
	const auto &rhs_min = StringValue::Get(rhs.min);
	const auto min_len = MinValue(lhs_max.size(), rhs_min.size());
	// Truncated max represents unknown longer extensions that may overlap rhs.min.
	return min_len > 0 && memcmp(lhs_max.data(), rhs_min.data(), min_len) < 0;
}

bool TryExtractRange(const BaseStatistics &stats, RowGroupRange &range) {
	switch (stats.GetStatsType()) {
	case StatisticsType::NUMERIC_STATS:
		if (!NumericStats::HasMinMax(stats)) {
			return false;
		}
		range.min = NumericStats::Min(stats);
		range.max = NumericStats::Max(stats);
		range.max_truncated = false;
		return true;
	case StatisticsType::STRING_STATS:
		if (!StringStats::HasMinMax(stats)) {
			return false;
		}
		range.min = Value::BLOB_RAW(StringStats::Min(stats));
		range.max = Value::BLOB_RAW(StringStats::Max(stats));
		range.max_truncated = StringStats::GetMaxType(stats) != StringStatsType::EXACT_STATS;
		return !(range.min > range.max);
	default:
		return false;
	}
}

bool IsSupportedDisjointType(const LogicalType &type) {
	const auto stats_type = BaseStatistics::GetStatsType(type);
	if (stats_type == StatisticsType::NUMERIC_STATS) {
		// INTERVAL is unsupported by ART; TIME_TZ stats bits do not match SQL comparison order.
		return type.id() != LogicalTypeId::INTERVAL && type.id() != LogicalTypeId::TIME_TZ;
	}
	if (stats_type == StatisticsType::STRING_STATS) {
		// Only plain uncollated VARCHAR and BLOB match raw byte stats order.
		return type == LogicalType::VARCHAR || type == LogicalType::BLOB;
	}
	return false;
}

bool TryGetLeadingStorageIndex(const IndexBuildBindInput &input, StorageIndex &storage_index) {
	if (input.expressions.empty()) {
		return false;
	}
	const auto &leading = *input.expressions[0];
	if (leading.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	const auto col_offset = leading.Cast<BoundColumnRefExpression>().Binding().column_index.GetIndex();
	if (col_offset >= input.info.column_ids.size()) {
		return false;
	}
	const auto logical_col = LogicalIndex(input.info.column_ids[col_offset]);
	const auto &columns = input.table.GetColumns();
	if (logical_col.index >= columns.LogicalColumnCount() || columns.GetColumn(logical_col).Generated()) {
		return false;
	}
	storage_index = StorageIndex(columns.LogicalToPhysical(logical_col).index);
	return true;
}

bool HasDisjointRowGroups(const IndexBuildBindInput &input) {
	if (input.context.transaction.IsInSharedTransaction()) {
		return false;
	}
	StorageIndex storage_index;
	if (!TryGetLeadingStorageIndex(input, storage_index)) {
		return false;
	}
	if (!IsSupportedDisjointType(input.expressions[0]->GetReturnType())) {
		return false;
	}
	auto &storage = input.table.GetStorage();
	if (storage.GetRowGroupCountWithoutLoading(input.context) < 2) {
		return false;
	}
	const auto partition_stats = storage.GetPartitionStats(input.context);
	if (partition_stats.size() < 2) {
		return false;
	}
	vector<RowGroupRange> ranges;
	ranges.reserve(partition_stats.size());
	bool ascending = true;
	for (const auto &ps : partition_stats) {
		if (ps.count_type == CountType::COUNT_EXACT && ps.count == 0) {
			continue;
		}
		if (!ps.partition_row_group) {
			return false;
		}
		auto col_stats = ps.partition_row_group->GetColumnStatistics(storage_index);
		if (!col_stats) {
			return false;
		}
		if (!col_stats->CanHaveNoNull()) {
			continue;
		}
		RowGroupRange range;
		if (!TryExtractRange(*col_stats, range)) {
			return false;
		}
		if (!ranges.empty()) {
			const auto &prev = ranges.back();
			if (!StrictlyBefore(prev, range)) {
				if (!StrictlyBefore(range, prev)) {
					return false;
				}
				ascending = false;
			}
		}
		ranges.push_back(std::move(range));
	}
	if (ranges.size() < 2) {
		return false;
	}
	if (ascending) {
		return true;
	}
	std::sort(ranges.begin(), ranges.end(),
	          [](const RowGroupRange &lhs, const RowGroupRange &rhs) { return lhs.min < rhs.min; });
	for (idx_t i = 1; i < ranges.size(); i++) {
		if (!StrictlyBefore(ranges[i - 1], ranges[i])) {
			return false;
		}
	}
	return true;
}

unique_ptr<IndexBuildBindData> ARTBuildBind(IndexBuildBindInput &input) {
	auto bind_data = make_uniq<ARTBuildBindData>();

	// TODO: Verify that the the ART is applicable for the given columns and types.

	// We used to not sort for VARCHAR and multi-column indexes with the old sort implementation
	// The new sorting implementation handles these cases much better and sorting improves performance now
	bind_data->mode = ARTBuildMode::GLOBAL_SORT;
	for (auto &expr : input.expressions) {
		// The sort orders VARIANT by its physical layout, which does not match the byte order of the ART keys.
		if (expr->GetReturnType().id() == LogicalTypeId::VARIANT) {
			bind_data->mode = ARTBuildMode::UNSORTED;
			return std::move(bind_data);
		}
	}

	if (HasDisjointRowGroups(input)) {
		bind_data->mode = ARTBuildMode::DISJOINT_ROW_GROUPS;
	}

	return std::move(bind_data);
}

bool ARTBuildSort(IndexBuildSortInput &input) {
	auto &bind_data = input.bind_data->Cast<ARTBuildBindData>();
	return bind_data.mode == ARTBuildMode::GLOBAL_SORT;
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
struct ARTKeyRowPair {
	ARTKey key;
	ARTKey row_id;
};

class ARTBuildLocalState : public IndexBuildLocalState {
public:
	unique_ptr<BoundIndex> local_index;
	ArenaAllocator arena_allocator;

	unsafe_vector<ARTKey> keys;
	unsafe_vector<ARTKey> row_ids;
	unsafe_vector<ARTKeyRowPair> sort_buffer;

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

void OrderChunkKeys(ARTBuildLocalState &lstate, const idx_t row_count) {
	bool ascending = true;
	bool descending = true;
	for (idx_t i = 1; i < row_count; i++) {
		const auto cmp = CompareARTKeys(lstate.keys[i - 1], lstate.keys[i]);
		if (cmp > 0) {
			ascending = false;
			if (!descending) {
				break;
			}
		} else if (cmp < 0) {
			descending = false;
			if (!ascending) {
				break;
			}
		}
	}
	if (ascending) {
		return;
	}
	if (descending) {
		std::reverse(lstate.keys.data(), lstate.keys.data() + row_count);
		std::reverse(lstate.row_ids.data(), lstate.row_ids.data() + row_count);
		return;
	}
	// Locally out-of-order chunk: sort <= STANDARD_VECTOR_SIZE pairs in L1 before bulk ART::Build.
	lstate.sort_buffer.resize(row_count);
	for (idx_t i = 0; i < row_count; i++) {
		lstate.sort_buffer[i] = {lstate.keys[i], lstate.row_ids[i]};
	}
	std::sort(lstate.sort_buffer.begin(), lstate.sort_buffer.end(),
	          [](const ARTKeyRowPair &lhs, const ARTKeyRowPair &rhs) { return CompareARTKeys(lhs.key, rhs.key) < 0; });
	for (idx_t i = 0; i < row_count; i++) {
		lstate.keys[i] = lstate.sort_buffer[i].key;
		lstate.row_ids[i] = lstate.sort_buffer[i].row_id;
	}
}

void ARTBuildSink(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	const auto row_count = key_chunk.size();
	if (row_count == 0) {
		return;
	}
	auto &bind_data = input.bind_data->Cast<ARTBuildBindData>();
	auto &lstate = input.local_state.Cast<ARTBuildLocalState>();

	lstate.arena_allocator.Reset();

	lstate.local_index->Cast<ART>().GenerateKeyVectors(lstate.arena_allocator, key_chunk, row_chunk.data[0],
	                                                   lstate.keys, lstate.row_ids);

	switch (bind_data.mode) {
	case ARTBuildMode::GLOBAL_SORT:
		return ARTBuildSinkSorted(input, key_chunk, row_chunk);
	case ARTBuildMode::DISJOINT_ROW_GROUPS:
		OrderChunkKeys(lstate, row_count);
		return ARTBuildSinkSorted(input, key_chunk, row_chunk);
	case ARTBuildMode::UNSORTED:
		return ARTBuildSinkUnsorted(input, key_chunk, row_chunk);
	}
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

} // namespace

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
