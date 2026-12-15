//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/join/join_filter_pushdown.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/projection_index.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/optimizer/runtime_filter_cast.hpp"
#include "duckdb/planner/column_binding.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

namespace duckdb {
class DataChunk;
class DynamicTableFilterSet;
class LogicalGet;
class JoinHashTable;
class PhysicalOperator;
class PhysicalComparisonJoin;
class BloomFilter;
class Event;
class Pipeline;
struct GlobalUngroupedAggregateState;
struct LocalUngroupedAggregateState;

enum class JoinFilterPushdownMode : uint8_t {
	//! The pushed expression can be reconstructed on top of the raw scan value for BF/PRF runtime filters
	RECONSTRUCT_EXPRESSION,
	//! Only storage-domain filters are safe; BF/PRF reconstruction on raw scan values is not
	STORAGE_ONLY
};

struct JoinFilterPushdownColumn {
	JoinFilterPushdownColumn() = default;
	JoinFilterPushdownColumn(const JoinFilterPushdownColumn &other) = delete;
	JoinFilterPushdownColumn &operator=(const JoinFilterPushdownColumn &other) = delete;
	JoinFilterPushdownColumn(JoinFilterPushdownColumn &&other) = default;
	JoinFilterPushdownColumn &operator=(JoinFilterPushdownColumn &&other) = default;

	//! Clone the owned expression only when changing a column or retaining it in a target.
	JoinFilterPushdownColumn Copy() const {
		JoinFilterPushdownColumn result;
		result.join_filter_idx = join_filter_idx;
		result.probe_column_index = probe_column_index;
		result.storage_type = storage_type;
		result.mode = mode;
		result.input_expression = input_expression ? input_expression->Copy() : nullptr;
		result.value_preserving_input = value_preserving_input;
		return result;
	}

	//! Index into JoinFilterPushdownInfo::join_condition for this pushed column
	idx_t join_filter_idx = DConstants::INVALID_INDEX;
	//! The probe column index to which this filter should be applied
	ColumnBinding probe_column_index;
	//! The type of the value in storage (LogicalGet)
	LogicalType storage_type;
	//! Whether runtime filters can reconstruct the pushed expression, or whether only storage-domain filters are safe
	JoinFilterPushdownMode mode = JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION;
	//! Filter input over BoundReferenceExpression(0) in the existing scan projection's type.
	unique_ptr<Expression> input_expression;
	//! Whether the statistics of the scanned column prove that every cast in input_expression succeeds and returns
	//! its input value on the rows the scan returns
	bool value_preserving_input = false;
};

enum class DeferredRuntimeFilterType : uint8_t { BLOOM_FILTER, PREFIX_RANGE };

enum class JoinFilterBuildMode { IN_MEMORY, EXTERNAL, PERFECT_HASH };

enum class InFilterMode { PRUNING_ONLY, ADAPTIVE_ROW_FILTERING };

struct DeferredColumnFilter {
	shared_ptr<DynamicTableFilterSet> dynamic_filters;
	DeferredRuntimeFilterType type;
	JoinFilterPushdownColumn column;
	ProjectionIndex filter_col_idx;
	idx_t key_idx;
};

struct DeferredCompositeBloomFilter {
	shared_ptr<BloomFilter> bitmap;
	shared_ptr<DynamicTableFilterSet> dynamic_filters;
	unique_ptr<ExpressionFilter> filter;
};

struct JoinFilterGlobalState {
	~JoinFilterGlobalState();

	//! Global Min/Max aggregates for filter pushdown
	unique_ptr<GlobalUngroupedAggregateState> global_aggregate_state;
	vector<DeferredColumnFilter> deferred_column_filters;
	//! A scan predicate awaiting completion of its build-side bitmap.
	optional<DeferredCompositeBloomFilter> deferred_composite_filter;
};

struct JoinFilterLocalState {
	~JoinFilterLocalState();

	//! Local Min/Max aggregates for filter pushdown
	unique_ptr<LocalUngroupedAggregateState> local_aggregate_state;
};

struct JoinFilterPushdownFilter {
	//! The dynamic table filter set where to push filters into
	shared_ptr<DynamicTableFilterSet> dynamic_filters;
	//! The columns for which we should generate filters
	vector<JoinFilterPushdownColumn> columns;
	struct Composite {
		unique_ptr<ExpressionFilter> predicate;
		//! Equality-key ordinals in predicate order. Empty means the stored join hash covers the whole tuple.
		vector<idx_t> projected_keys;
		bool MatchesBuild(const JoinHashTable &ht) const;
		bool UsesJoinHash() const {
			return projected_keys.empty();
		}
	};
	optional<Composite> composite_filter;

	bool IsTupleOnly() const {
		return composite_filter && columns.empty();
	}
	//! Target scan estimate for filter costing when intervening operators reduce the probe cardinality.
	idx_t estimated_scan_cardinality = 0;
};

struct PushdownFilterTarget {
	PushdownFilterTarget(LogicalGet &get, vector<JoinFilterPushdownColumn> columns_p)
	    : get(get), columns(std::move(columns_p)) {
	}

	LogicalGet &get;
	vector<JoinFilterPushdownColumn> columns;
};

struct JoinFilterPushdownUtil {
	static bool PushdownJoinFilterExpression(const Expression &expr, JoinFilterPushdownColumn &filter);
	static bool JoinTypeIsSupported(JoinType join_type);
	//! Shared size guard for collecting probe-filter min/max and constructing the filter at finalization.
	static bool CanBuildProbeFilter(idx_t build_count, idx_t probe_count) {
		// Tiny pointer tables are cheap to probe; larger filters need enough probes to amortize construction.
		static constexpr idx_t MIN_BUILD_COUNT = 1024;
		return build_count >= MIN_BUILD_COUNT && build_count <= probe_count / 2;
	}
};

struct JoinFilterPushdownInfo {
	//! The join condition indexes for which we compute the min/max aggregates
	vector<idx_t> join_condition;
	//! The probes to push the filter into
	vector<JoinFilterPushdownFilter> probe_info;
	//! Min/Max aggregates
	vector<unique_ptr<Expression>> min_max_aggregates;
	//! Whether the build side has a filter -> we might be able to push down a bloom filter into the probe side
	bool build_side_has_filter;

public:
	//! Bound replicated prefix-range build state independently of the radix partitions.
	static constexpr idx_t MAX_PREFIX_RANGE_BUILD_MEMORY = 16ULL * 1024ULL * 1024ULL;
	static idx_t GetMemoryBudget(ClientContext &context);
	static void InitializeBloomFilters(ClientContext &context, const PhysicalComparisonJoin &op, JoinHashTable &ht,
	                                   shared_ptr<BloomFilter> recycled_filter = nullptr);
	//! Complete optional read preparation before publishing filters and finalizing the hash table.
	static void FinalizeRuntimeFilters(Pipeline &pipeline, Event &event, const PhysicalOperator &op, JoinHashTable &ht,
	                                   optional_ptr<JoinFilterGlobalState> gstate, idx_t num_threads);

	unique_ptr<JoinFilterGlobalState> GetGlobalState(ClientContext &context, const PhysicalOperator &op) const;
	unique_ptr<JoinFilterLocalState> GetLocalState(JoinFilterGlobalState &gstate) const;

	void Sink(DataChunk &chunk, JoinFilterLocalState &lstate) const;
	void Combine(JoinFilterGlobalState &gstate, JoinFilterLocalState &lstate) const;
	unique_ptr<DataChunk> Finalize(ClientContext &context, JoinFilterGlobalState &gstate,
	                               const PhysicalComparisonJoin &op, optional_ptr<JoinHashTable> ht = nullptr) const;

	unique_ptr<DataChunk> FinalizeMinMax(JoinFilterGlobalState &gstate) const;
	unique_ptr<DataChunk> FinalizeFilters(ClientContext &context, const PhysicalComparisonJoin &op,
	                                      unique_ptr<DataChunk> final_min_max, optional_ptr<JoinHashTable> ht = nullptr,
	                                      JoinFilterBuildMode mode = JoinFilterBuildMode::IN_MEMORY,
	                                      optional_ptr<JoinFilterGlobalState> gstate = nullptr) const;

private:
	struct FilterFinalizer;

	bool PushInFilter(ClientContext &context, const JoinFilterPushdownFilter &info,
	                  const JoinFilterPushdownColumn &column, JoinHashTable &ht, const PhysicalOperator &op,
	                  idx_t filter_idx, ProjectionIndex filter_col_idx, InFilterMode mode,
	                  optional_ptr<const uhugeint_t> build_key_span) const;

	void DeferRuntimeFilter(DeferredRuntimeFilterType type, const JoinFilterPushdownFilter &info,
	                        const JoinFilterPushdownColumn &column, ProjectionIndex filter_col_idx, idx_t key_idx,
	                        JoinFilterGlobalState &gstate) const;
	bool TryRegisterPrefixRangeFilter(const JoinFilterPushdownFilter &info, JoinHashTable &ht,
	                                  const JoinFilterPushdownColumn &column, ProjectionIndex filter_col_idx,
	                                  idx_t key_idx, const Value &min_val, const Value &max_val, idx_t max_bits,
	                                  JoinFilterGlobalState &gstate) const;

	bool CanUseInFilter(const ClientContext &context, optional_ptr<JoinHashTable> ht, const ExpressionType &cmp) const;
	bool CanUseBloomFilter(const JoinFilterPushdownFilter &info, const ClientContext &context,
	                       const PhysicalComparisonJoin &op, const ExpressionType &cmp,
	                       optional_ptr<JoinHashTable> ht = nullptr) const;
};

} // namespace duckdb
