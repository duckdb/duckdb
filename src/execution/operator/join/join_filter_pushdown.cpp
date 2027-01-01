#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/execution/join_hashtable.hpp"
#include "duckdb/execution/operator/aggregate/ungrouped_aggregate_state.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/main/settings/optimizer.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <new>

namespace duckdb {

struct JoinFilterPushdownConfig {
	//! Building the bloom filter is costly on the build side to make probing faster,
	//! so only use it if there are less build tuples than probing tuples
	static constexpr double BUILD_TO_PROBE_RATIO_THRESHOLD = 1.0;
	//! If we have a build side without a filter, only build the bloom filter if the ratio/size is small enough
	static constexpr double NON_FILTERING_RATIO_THRESHOLD = 0.1;
	static constexpr idx_t NON_FILTERING_BUILD_SIDE_THRESHOLD = 4194304;
	//! Max build/probe ratio at which a multi-key join builds per-key-column filters
	static constexpr double MULTI_KEY_RATIO_THRESHOLD = 0.05;
	//! A join is expected to stay in memory while its estimated build side is below this share of the memory budget
	static constexpr idx_t LIKELY_IN_MEMORY_BUILD_MEMORY_FRACTION = 4;
	static constexpr idx_t MAX_MEMORY_FRACTION = 64;
	//! A build side with more rows than the threshold can still have few distinct values in one of its key columns,
	//! e.g. the partition key of a multi-column join. Counting them requires a scan of the key column, so only build
	//! sides up to this many rows are scanned.
	static constexpr idx_t IN_FILTER_MAX_BUILD_SCAN_COUNT = 65536;
	static constexpr idx_t SMALL_EXACT_PRF_BITS = 1ULL << 26;
};

idx_t JoinFilterPushdownInfo::GetMemoryBudget(ClientContext &context) {
	return BufferManager::GetBufferManager(context).GetMaxMemory() / JoinFilterPushdownConfig::MAX_MEMORY_FRACTION;
}

//! Whether the build side is expected to exceed the memory budget and spill
static bool JoinIsLikelyExternal(ClientContext &context, const PhysicalComparisonJoin &op) {
	if (Settings::Get<DebugForceExternalSetting>(context)) {
		return true;
	}
	idx_t row_width = sizeof(data_ptr_t) + sizeof(hash_t); // per-row pointer table and hash overhead
	for (auto &type : op.children[1].get().GetTypes()) {
		row_width += GetTypeIdSize(type.InternalType());
	}
	const auto build_size = op.children[1].get().estimated_cardinality * row_width;
	const auto memory_budget = BufferManager::GetBufferManager(context).GetMaxMemory();
	return build_size > memory_budget / JoinFilterPushdownConfig::LIKELY_IN_MEMORY_BUILD_MEMORY_FRACTION;
}

static bool IsEqualityComparison(ExpressionType cmp) {
	return cmp == ExpressionType::COMPARE_EQUAL || cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
}

static bool BloomFilterFitsCardinalities(const JoinFilterPushdownInfo &pushdown, const JoinHashTable &ht,
                                         idx_t build_count, idx_t probe_count, bool tuple_only) {
	const auto build_size = static_cast<double>(build_count);
	const auto probe_size = static_cast<double>(probe_count);
	if (build_size > JoinFilterPushdownConfig::BUILD_TO_PROBE_RATIO_THRESHOLD * probe_size) {
		return false;
	}
	if (!pushdown.build_side_has_filter &&
	    build_size > JoinFilterPushdownConfig::NON_FILTERING_RATIO_THRESHOLD * probe_size &&
	    build_count > JoinFilterPushdownConfig::NON_FILTERING_BUILD_SIDE_THRESHOLD) {
		return false;
	}
	// A tuple-only target can reject most rows even when each individual key is common.
	if (!tuple_only && !ht.HasSingleEqualityKey() &&
	    build_size > JoinFilterPushdownConfig::MULTI_KEY_RATIO_THRESHOLD * probe_size) {
		return false;
	}
	return true;
}

//! Whether to accumulate bloom filters during Sink. Only an external join needs that: its finalize only ever
//! materializes some partitions, so a filter built there would be incomplete, while every row passes through
//! Sink. An in-memory join builds its filters during finalize instead, where the actual build count and the
//! competing filter choices are known. The estimate-based checks mirror CanUseBloomFilter, which decides
//! publication once the actual build count is known. Bloom hits cannot reject an ordinary anti probe.
static bool ShouldBuildBloomFilterInSink(ClientContext &context, const PhysicalComparisonJoin &op,
                                         const JoinHashTable &ht) {
	if (op.join_type == JoinType::ANTI || !op.filter_pushdown || op.filter_pushdown->probe_info.empty()) {
		return false;
	}
	// A disjunction arm has a single tuple-only target. Sink sees the stored join hash for every partition,
	// but projected key hashes are only built during in-memory finalize.
	const auto &targets = op.filter_pushdown->probe_info;
	const bool tuple_only = targets.size() == 1 && targets[0].IsTupleOnly();
	const auto &composite = targets[0].composite_filter;
	if (tuple_only && composite && !composite->UsesJoinHash()) {
		return false;
	}
	const auto build_estimate = op.children[1].get().estimated_cardinality;
	auto probe_estimate = op.children[0].get().estimated_cardinality;
	if (tuple_only && op.filter_pushdown->build_side_has_filter) {
		probe_estimate = MaxValue(probe_estimate, targets[0].estimated_scan_cardinality);
	}
	return BloomFilterFitsCardinalities(*op.filter_pushdown, ht, build_estimate, probe_estimate, tuple_only) &&
	       JoinIsLikelyExternal(context, op);
}

JoinFilterGlobalState::~JoinFilterGlobalState() {
}

JoinFilterLocalState::~JoinFilterLocalState() {
}

unique_ptr<JoinFilterGlobalState> JoinFilterPushdownInfo::GetGlobalState(ClientContext &context,
                                                                         const PhysicalOperator &op) const {
	// clear any previously set filters
	// we can have previous filters for this operator in case of e.g. recursive CTEs
	for (auto &info : probe_info) {
		info.dynamic_filters->ClearFilters(op);
	}
	auto result = make_uniq<JoinFilterGlobalState>();
	if (!min_max_aggregates.empty()) {
		result->global_aggregate_state =
		    make_uniq<GlobalUngroupedAggregateState>(BufferAllocator::Get(context), min_max_aggregates);
	}
	return result;
}

unique_ptr<JoinFilterLocalState> JoinFilterPushdownInfo::GetLocalState(JoinFilterGlobalState &gstate) const {
	auto result = make_uniq<JoinFilterLocalState>();
	if (gstate.global_aggregate_state) {
		result->local_aggregate_state = make_uniq<LocalUngroupedAggregateState>(*gstate.global_aggregate_state);
	}
	return result;
}

void JoinFilterPushdownInfo::InitializeBloomFilters(ClientContext &context, const PhysicalComparisonJoin &op,
                                                    JoinHashTable &ht, shared_ptr<BloomFilter> recycled_filter) {
	// a published filter is shared with probe-side scans and immutable, so it cannot be reused
	if (recycled_filter && recycled_filter->IsPublished()) {
		recycled_filter.reset();
	}
	if (!ShouldBuildBloomFilterInSink(context, op, ht)) {
		ht.ClearBuildBloomFilters();
		// an in-memory join builds its filter during finalize, which can still reuse the allocation;
		// an iteration without a filter must not clear a slot that finalize has not consumed yet
		if (recycled_filter) {
			ht.SetRecycledBloomFilter(std::move(recycled_filter));
		}
		return;
	}
	const auto build_estimate = MaxValue<idx_t>(op.children[1].get().estimated_cardinality, 1);
	if (!ht.HasSingleEqualityKey()) {
		// the hash table hashes all keys together, so each pushed key column gets a filter of its own
		vector<idx_t> key_idxs;
		vector<bool> seen(op.conditions.size(), false);
		bool composite = false;
		for (auto &info : op.filter_pushdown->probe_info) {
			composite |= info.composite_filter && info.composite_filter->UsesJoinHash();
			for (auto &column : info.columns) {
				const auto key_idx = op.filter_pushdown->join_condition[column.join_filter_idx];
				if (IsEqualityComparison(op.conditions[key_idx].GetComparisonType()) &&
				    column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION && !seen[key_idx]) {
					seen[key_idx] = true;
					key_idxs.push_back(key_idx);
				}
			}
		}
		ht.InitializeBloomFilters(key_idxs, build_estimate, GetMemoryBudget(context), composite);
		return;
	}
	ht.InitializeSingleKeyBloomFilter(build_estimate, std::move(recycled_filter));
}

void JoinFilterPushdownInfo::Sink(DataChunk &chunk, JoinFilterLocalState &lstate) const {
	// if we are pushing any filters into a probe-side, compute the min/max over the columns that we are pushing
	for (idx_t pushdown_idx = 0; pushdown_idx < join_condition.size(); pushdown_idx++) {
		auto join_condition_idx = join_condition[pushdown_idx];
		for (idx_t i = 0; i < 2; i++) {
			idx_t aggr_idx = pushdown_idx * 2 + i;
			lstate.local_aggregate_state->Sink(chunk, join_condition_idx, aggr_idx, chunk.size());
		}
	}
}

void JoinFilterPushdownInfo::Combine(JoinFilterGlobalState &gstate, JoinFilterLocalState &lstate) const {
	if (gstate.global_aggregate_state) {
		gstate.global_aggregate_state->Combine(*lstate.local_aggregate_state);
	}
}

static idx_t InFilterMaxBuildScanCount(idx_t dynamic_or_filter_threshold) {
	return MaxValue<idx_t>(dynamic_or_filter_threshold, JoinFilterPushdownConfig::IN_FILTER_MAX_BUILD_SCAN_COUNT);
}

bool JoinFilterPushdownInfo::CanUseInFilter(const ClientContext &context, optional_ptr<JoinHashTable> ht,
                                            const ExpressionType &cmp) const {
	auto dynamic_or_filter_threshold = Settings::Get<DynamicOrFilterThresholdSetting>(context);
	if (dynamic_or_filter_threshold <= 1) {
		return false;
	}
	return ht && ht->Count() > 1 && ht->Count() <= InFilterMaxBuildScanCount(dynamic_or_filter_threshold) &&
	       (cmp == ExpressionType::COMPARE_EQUAL || cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM);
}

bool JoinFilterPushdownInfo::CanUseBloomFilter(const JoinFilterPushdownFilter &info, const ClientContext &context,
                                               const PhysicalComparisonJoin &op, const ExpressionType &cmp,
                                               optional_ptr<JoinHashTable> ht) const {
	if (!ht) {
		return false;
	}

	// bf is only supported for equality conditions
	if (cmp != ExpressionType::COMPARE_EQUAL && cmp != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return false;
	}

	auto build_count = ht->Count();
	if (build_count == 0) {
		build_count = ht->GetSinkCollection().Count();
	}
	auto probe_cardinality = op.children[0].get().estimated_cardinality;
	if (build_side_has_filter) {
		probe_cardinality = MaxValue(info.estimated_scan_cardinality, probe_cardinality);
	}
	return BloomFilterFitsCardinalities(*this, *ht, build_count, probe_cardinality, info.IsTupleOnly());
}

struct RuntimeFilterInput {
	unique_ptr<Expression> expression;
	bool preserves_cast_errors;
};

static RuntimeFilterInput CreateRuntimeFilterInputExpression(ClientContext &context,
                                                             const JoinFilterPushdownColumn &column,
                                                             const LogicalType &runtime_type) {
	bool preserves_cast_errors = false;
	auto expression = RuntimeFilterCastUtil::CreateRuntimeFilterInputExpression(context, column, preserves_cast_errors);
	D_ASSERT(expression->GetReturnType() == RuntimeFilterCastUtil::GetRuntimeFilterInputType(column, runtime_type));
	return {std::move(expression), preserves_cast_errors};
}

static unique_ptr<Expression> RetainRuntimeFilterNulls(unique_ptr<Expression> filter_expr,
                                                       unique_ptr<Expression> null_check_input) {
	if (!null_check_input) {
		return filter_expr;
	}
	// Retain NULL join keys and inputs whose original cast can fail.
	auto null_check =
	    ExpressionFilter::CreateNullCheckExpression(std::move(null_check_input), ExpressionType::OPERATOR_IS_NULL);
	return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(null_check),
	                                             std::move(filter_expr));
}

void JoinFilterPushdownInfo::DeferRuntimeFilter(DeferredRuntimeFilterType type, const JoinFilterPushdownFilter &info,
                                                const JoinFilterPushdownColumn &column, ProjectionIndex filter_col_idx,
                                                idx_t key_idx, JoinFilterGlobalState &gstate) const {
	gstate.deferred_column_filters.push_back({info.dynamic_filters, type, column.Copy(), filter_col_idx, key_idx});
}

unique_ptr<DataChunk> JoinFilterPushdownInfo::FinalizeMinMax(JoinFilterGlobalState &gstate) const {
	if (!gstate.global_aggregate_state) {
		return nullptr;
	}
	// finalize the min/max aggregates
	vector<LogicalType> min_max_types;
	for (auto &aggr_expr : min_max_aggregates) {
		min_max_types.push_back(aggr_expr->GetReturnType());
	}
	auto final_min_max = make_uniq<DataChunk>();
	final_min_max->Initialize(Allocator::DefaultAllocator(), min_max_types);

	gstate.global_aggregate_state->Finalize(*final_min_max);
	return final_min_max;
}

static SelectivityOptionalFilterType GetSelectivityOptionalFilterType(DeferredRuntimeFilterType type) {
	switch (type) {
	case DeferredRuntimeFilterType::BLOOM_FILTER:
		return SelectivityOptionalFilterType::BF;
	case DeferredRuntimeFilterType::PREFIX_RANGE:
		return SelectivityOptionalFilterType::PRF;
	default:
		throw InternalException("Unknown deferred runtime filter type");
	}
}

static const char *GetRuntimeFilterReconstructionModeName(JoinFilterPushdownMode mode) {
	switch (mode) {
	case JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION:
		return "RECONSTRUCT_EXPRESSION";
	case JoinFilterPushdownMode::STORAGE_ONLY:
		return "STORAGE_ONLY";
	default:
		throw InternalException("Unknown join filter pushdown mode");
	}
}

static bool TryPublishBloomFilter(const shared_ptr<BloomFilter> &filter) {
	if (!filter || !filter->CanPublish()) {
		return false;
	}
	filter->MarkPublished();
	return true;
}

static unique_ptr<TableFilter> CreateColumnRuntimeFilter(ClientContext &context, JoinHashTable &ht,
                                                         const DeferredColumnFilter &target,
                                                         const BloomFilterReadLocality &locality) {
	const auto key_idx = target.key_idx;
	shared_ptr<BloomFilter> bloom;
	if (target.type == DeferredRuntimeFilterType::BLOOM_FILTER) {
		bloom = ht.GetBloomFilter(key_idx);
		if (!TryPublishBloomFilter(bloom)) {
			return nullptr;
		}
	}
	const auto key_name = ht.conditions[key_idx].GetRHS().ToString();
	const auto &key_type = ht.conditions[key_idx].GetLHS().GetReturnType();
	auto input = CreateRuntimeFilterInputExpression(context, target.column, key_type);
	const auto &input_type = input.expression->GetReturnType();
	const auto filters_null_values = !input.preserves_cast_errors && !ht.NullValuesAreEqual(key_idx);
	const auto filter_type = GetSelectivityOptionalFilterType(target.type);
	float threshold;
	idx_t vectors;
	GetThresholdAndVectorsToCheck(filter_type, threshold, vectors);
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(input.expression));
	unique_ptr<Expression> expression;
	switch (target.type) {
	case DeferredRuntimeFilterType::BLOOM_FILTER:
		expression = make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(BloomFilterScalarFun::GetFunction(input_type)), std::move(children),
		    make_uniq<BloomFilterFunctionData>(std::move(bloom), filters_null_values, key_name, key_type, threshold,
		                                       vectors, locality));
		break;
	case DeferredRuntimeFilterType::PREFIX_RANGE: {
		auto prf = ht.PublishScanPrefixRangeFilter(key_idx);
		if (!prf) {
			return nullptr;
		}
		auto mode = filters_null_values ? PrefixRangeFilterMode::MATCHES : PrefixRangeFilterMode::MATCHES_OR_NULL;
		if (ht.join_type == JoinType::ANTI) {
			mode = PrefixRangeFilterMode::EXACT_MISSES;
		}
		expression = make_uniq<BoundFunctionExpression>(
		    BoundScalarFunction(PrefixRangeScalarFun::GetFunction(input_type)), std::move(children),
		    make_uniq<PrefixRangeFunctionData>(prf, mode, key_name, key_type, threshold, vectors));
		break;
	}
	default:
		throw InternalException("Unknown deferred runtime filter type");
	}
	auto wrapped = CreateSelectivityOptionalFilterExpression(std::move(expression), target.column.storage_type,
	                                                         threshold, vectors);
	return make_uniq<ExpressionFilter>(std::move(wrapped), vector<ProjectionIndex> {target.filter_col_idx});
}

static void PublishAntiPruningFilter(ClientContext &context, const PhysicalOperator &op, JoinHashTable &ht,
                                     vector<AntiPruningTarget> &targets);

static void PublishDeferredRuntimeFilters(ClientContext &context, const PhysicalOperator &op, JoinHashTable &ht,
                                          JoinFilterGlobalState &gstate,
                                          const vector<BloomFilterReadLocality> &localities = {}) {
	for (auto &column : gstate.deferred_column_filters) {
		const auto locality =
		    column.key_idx < localities.size() ? localities[column.key_idx] : BloomFilterReadLocality();
		auto filter = CreateColumnRuntimeFilter(context, ht, column, locality);
		if (!filter) {
			continue;
		}
		column.dynamic_filters->PushFilter(op, std::move(filter));
		const auto &input = column.column;
		DUCKDB_LOG(context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "PublishRuntimeFilter",
		           {{"kind", EnumUtil::ToChars(column.type)},
		            {"storage_type", input.storage_type.ToString()},
		            {"reconstruction_mode", GetRuntimeFilterReconstructionModeName(input.mode)},
		            {"input_expression", input.input_expression ? input.input_expression->ToString() : string()},
		            {"uses_try_cast", to_string(RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(input))}});
	}
	gstate.deferred_column_filters.clear();
	if (!gstate.anti_pruning_targets.empty()) {
		PublishAntiPruningFilter(context, op, ht, gstate.anti_pruning_targets);
		gstate.anti_pruning_targets.clear();
	}
	auto &target = gstate.deferred_composite_filter;
	if (!target) {
		return;
	}
	const auto &bloom = target->bitmap;
	if (TryPublishBloomFilter(bloom)) {
		auto &function = target->filter->expr->Cast<BoundFunctionExpression>();
		D_ASSERT(function.Function().GetName() == BloomFilterScalarFun::NAME && function.GetChildren().size() >= 2);
		function.BindInfoMutable().write().Cast<BloomFilterFunctionData>().filter = bloom;
		target->dynamic_filters->PushFilter(op, std::move(target->filter));
		DUCKDB_LOG(context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "PublishRuntimeFilter",
		           {{"kind", "composite_bloom"}, {"bitmap_bytes", to_string(bloom->GetBitmapSize())}});
	}
	target.reset();
}

static void CreateDynamicMinMaxFilter(const PhysicalComparisonJoin &op, const JoinFilterPushdownFilter &info,
                                      const ProjectionIndex &filter_col_idx, unique_ptr<Expression> filter_expr,
                                      const LogicalType &column_type, bool selectivity_optional) {
	if (!filter_expr) {
		return;
	}
	if (selectivity_optional) {
		info.dynamic_filters->PushFilter(
		    op, filter_col_idx,
		    ExpressionFilter::CreateSelectivityOptionalFilter(std::move(filter_expr), column_type,
		                                                      SelectivityOptionalFilterType::MIN_MAX));
	} else {
		info.dynamic_filters->PushFilter(
		    op, filter_col_idx,
		    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(std::move(filter_expr), column_type)));
	}
}

static unique_ptr<Expression> CreateComparisonExpressionFilter(ExpressionType comparison_type,
                                                               unique_ptr<Expression> input, const Value &constant,
                                                               const LogicalType &comparison_logical_type) {
	auto constant_value = constant.DefaultTryCastAs(comparison_logical_type);
	if (!constant_value) {
		return nullptr;
	}
	return BoundComparisonExpression::Create(comparison_type, std::move(input),
	                                         make_uniq<BoundConstantExpression>(std::move(*constant_value)));
}

static unique_ptr<Expression> CreateComparisonExpressionFilter(ExpressionType comparison_type, const Value &constant,
                                                               const LogicalType &column_type) {
	auto column = make_uniq<BoundReferenceExpression>(column_type, 0ULL);
	return CreateComparisonExpressionFilter(comparison_type, std::move(column), constant, column_type);
}

static unique_ptr<ExpressionFilter> CreateAntiPruningFilter(unique_ptr<Expression> absent, const LogicalType &type) {
	// NULL probe keys survive an equality ANTI join.
	absent = RetainRuntimeFilterNulls(std::move(absent), make_uniq<BoundReferenceExpression>(type, idx_t(0)));
	return make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(std::move(absent), type));
}

static unique_ptr<ExpressionFilter> CreateDenseAntiPruningFilter(const Value &min, const Value &max,
                                                                 const LogicalType &type) {
	auto below = CreateComparisonExpressionFilter(ExpressionType::COMPARE_LESSTHAN, min, type);
	auto above = CreateComparisonExpressionFilter(ExpressionType::COMPARE_GREATERTHAN, max, type);
	return CreateAntiPruningFilter(
	    make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(below), std::move(above)),
	    type);
}

static unique_ptr<Expression> CreateJoinFilterComparisonExpression(
    ClientContext &context, const JoinFilterPushdownColumn &column, ExpressionType comparison_type,
    const Value &constant, const LogicalType &comparison_logical_type, bool reconstruct_expression, bool retain_nulls) {
	if (!reconstruct_expression) {
		D_ASSERT(!retain_nulls);
		return CreateComparisonExpressionFilter(comparison_type, constant, comparison_logical_type);
	}
	auto input = CreateRuntimeFilterInputExpression(context, column, comparison_logical_type);
	auto input_type = input.expression->GetReturnType();
	unique_ptr<Expression> null_check_input;
	if (input.preserves_cast_errors || retain_nulls) {
		null_check_input = input.expression->Copy();
	}
	auto filter_expr =
	    CreateComparisonExpressionFilter(comparison_type, std::move(input.expression), constant, input_type);
	if (!filter_expr) {
		return nullptr;
	}
	return RetainRuntimeFilterNulls(std::move(filter_expr), std::move(null_check_input));
}

static bool CollectInFilterValues(ClientContext &context, TupleDataCollection &collection, column_t column_index,
                                  const LogicalType &filter_input_type, idx_t threshold, bool retain_nulls,
                                  vector<Value> &in_list) {
	const auto total_count = collection.Count();
	if (total_count == 0) {
		return false;
	}
	TupleDataScanState scan_state;
	collection.InitializeScan(scan_state, {column_index}, TupleDataPinProperties::UNPIN_AFTER_DONE);
	DataChunk build_keys;
	collection.InitializeScanChunk(scan_state, build_keys);
	GroupedAggregateHashTable distinct_keys(context, Allocator::Get(context), {filter_input_type});
	DataChunk keys;
	keys.Initialize(context, {filter_input_type});
	Vector addresses(LogicalType::POINTER);
	SelectionVector new_groups(STANDARD_VECTOR_SIZE);
	CastFunctionSet cast_functions;
	auto cast_input = GetCastFunctionInput::Default();
	idx_t scanned_count = 0;
	// Read one chunk at a time so oversized filters can stop early.
	while (collection.Scan(scan_state, build_keys)) {
		keys.Reset();
		const auto count = build_keys.size();
		scanned_count += count;
		auto &build_vector = build_keys.data[0];
		if (build_vector.GetType() == filter_input_type) {
			keys.data[0].Reference(build_vector);
		} else {
			string error;
			if (!VectorOperations::TryCast(cast_functions, cast_input, build_vector, keys.data[0], count, &error)) {
				return false;
			}
		}
		keys.CheckCardinality(count);
		const auto new_count = distinct_keys.FindOrCreateGroups(keys, addresses, new_groups);
		for (idx_t i = 0; i < new_count; i++) {
			auto value = keys.data[0].GetValue(new_groups.get_index(i));
			if (value.IsNull()) {
				if (retain_nulls) {
					continue;
				}
				return false;
			}
			in_list.push_back(std::move(value));
			if (in_list.size() > threshold) {
				return false;
			}
		}
	}
	return scanned_count == total_count;
}

static unique_ptr<ExpressionFilter> CreateSmallAntiPruningFilter(ClientContext &context, JoinHashTable &ht,
                                                                 const LogicalType &type) {
	const auto limit = Settings::Get<DynamicOrFilterThresholdSetting>(context);
	vector<Value> keys;
	if (ht.Count() > limit || !CollectInFilterValues(context, ht.GetDataCollection(), 0, type, limit, true, keys) ||
	    keys.empty()) {
		return nullptr;
	}
	if (keys.size() > 1 && FilterCombiner::IsDenseRange(keys)) {
		return CreateDenseAntiPruningFilter(keys.front(), keys.back(), type);
	}
	if (keys.size() > 2) {
		return nullptr;
	}
	vector<unique_ptr<Expression>> comparisons;
	for (auto &key : keys) {
		comparisons.push_back(CreateComparisonExpressionFilter(ExpressionType::COMPARE_NOTEQUAL, key, type));
	}
	return CreateAntiPruningFilter(
	    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(comparisons)), type);
}

static void PublishAntiPruningFilter(ClientContext &context, const PhysicalOperator &op, JoinHashTable &ht,
                                     vector<AntiPruningTarget> &targets) {
	const auto &type = ht.conditions[0].GetLHS().GetReturnType();
	Value lower, upper;
	auto filter = ht.TryGetDenseKeyRange(lower, upper) ? CreateDenseAntiPruningFilter(lower, upper, type)
	                                                   : CreateSmallAntiPruningFilter(context, ht, type);
	if (!filter) {
		return;
	}
	for (idx_t i = 0; i < targets.size(); i++) {
		auto &target = targets[i];
		if (i + 1 == targets.size()) {
			target.dynamic_filters->PushFilter(op, target.column_index, std::move(filter));
			return;
		}
		target.dynamic_filters->PushFilter(op, target.column_index, filter->Copy());
	}
}

bool JoinFilterPushdownInfo::PushInFilter(ClientContext &context, const JoinFilterPushdownFilter &info,
                                          const JoinFilterPushdownColumn &column, JoinHashTable &ht,
                                          const PhysicalOperator &op, idx_t filter_idx, ProjectionIndex filter_col_idx,
                                          InFilterMode mode, optional_ptr<const uhugeint_t> build_key_span) const {
	// Generate an IN filter by scanning the build-side key column.
	auto build_idx = join_condition[filter_idx];
	const auto &runtime_type = ht.conditions[build_idx].GetLHS().GetReturnType();

	const auto retain_nulls = ht.conditions[build_idx].GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	const auto reconstruct_expression =
	    retain_nulls || RuntimeFilterCastUtil::RequiresRuntimeFilterExpressionReconstruction(column, runtime_type);
	auto filter_input_type = column.storage_type;
	unique_ptr<Expression> filter_input;
	unique_ptr<Expression> null_check_input;
	if (reconstruct_expression) {
		auto input = CreateRuntimeFilterInputExpression(context, column, runtime_type);
		filter_input_type = input.expression->GetReturnType();
		if (input.preserves_cast_errors || retain_nulls) {
			null_check_input = input.expression->Copy();
		}
		filter_input = std::move(input.expression);
	} else {
		filter_input = make_uniq<BoundReferenceExpression>(column.storage_type, static_cast<idx_t>(0));
	}

	auto max_distinct_keys = Settings::Get<DynamicOrFilterThresholdSetting>(context);
	if (build_key_span && runtime_type.IsIntegral() && filter_input_type == runtime_type &&
	    *build_key_span < max_distinct_keys) {
		// Seeing more than max - min distinct integers fills the range, so an IN filter adds nothing.
		max_distinct_keys = build_key_span->lower;
	}
	vector<Value> in_list;
	if (!CollectInFilterValues(context, ht.GetDataCollection(), build_idx, filter_input_type, max_distinct_keys,
	                           retain_nulls, in_list)) {
		return false;
	}

	// An IN filter is only useful when the values are not dense.
	if (in_list.empty() || FilterCombiner::IsDenseRange(in_list)) {
		return false;
	}

	auto in_expr = ExpressionFilter::CreateInExpression(std::move(filter_input), std::move(in_list));
	in_expr = RetainRuntimeFilterNulls(std::move(in_expr), std::move(null_check_input));
	if (mode == InFilterMode::ADAPTIVE_ROW_FILTERING && column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
	    ExpressionFilterExecutor::TryCreate(*in_expr)) {
		auto filter = ExpressionFilter::CreateSelectivityOptionalFilter(std::move(in_expr), column.storage_type,
		                                                                SelectivityOptionalFilterType::IN_FILTER);
		info.dynamic_filters->PushFilter(op, filter_col_idx, std::move(filter));
		return true;
	}
	auto filter = make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(std::move(in_expr), column.storage_type));
	info.dynamic_filters->PushFilter(op, filter_col_idx, std::move(filter));
	return true;
}

static void CreateDynamicMinMaxFilters(const PhysicalComparisonJoin &op, const JoinFilterPushdownFilter &info,
                                       ClientContext &context, const JoinFilterPushdownColumn &column,
                                       ProjectionIndex filter_col_idx, ExpressionType cmp, const Value &min_val,
                                       const Value &max_val, const LogicalType &condition_type,
                                       bool reconstruct_expression, bool selectivity_optional) {
	auto filter_column_type = reconstruct_expression ? column.storage_type : condition_type;
	const auto retain_nulls = cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	switch (cmp) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
		CreateDynamicMinMaxFilter(
		    op, info, filter_col_idx,
		    CreateJoinFilterComparisonExpression(context, column, ExpressionType::COMPARE_GREATERTHANOREQUALTO, min_val,
		                                         condition_type, reconstruct_expression, retain_nulls),
		    filter_column_type, selectivity_optional);
		break;
	}
	default:
		break;
	}
	switch (cmp) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO: {
		CreateDynamicMinMaxFilter(
		    op, info, filter_col_idx,
		    CreateJoinFilterComparisonExpression(context, column, ExpressionType::COMPARE_LESSTHANOREQUALTO, max_val,
		                                         condition_type, reconstruct_expression, retain_nulls),
		    filter_column_type, selectivity_optional);
		break;
	}
	default:
		break;
	}
}

static idx_t BloomFilterBitBudget(idx_t ht_count) {
	return BloomFilter::GetNumberOfSectors(ht_count) * 64;
}

struct JoinFilterPushdownCandidate {
	const JoinFilterPushdownFilter &info;
	const JoinFilterPushdownColumn &column;
	Value min_val;
	Value max_val;
	bool reconstruct_expression;
	bool can_emit_runtime_filter;
};

struct JoinFilterPushdownInfo::FilterFinalizer {
	const JoinFilterPushdownInfo &pushdown;
	ClientContext &context;
	const PhysicalComparisonJoin &op;
	optional_ptr<DataChunk> final_min_max;
	optional_ptr<JoinHashTable> ht;
	optional_ptr<JoinFilterGlobalState> gstate;
	JoinFilterBuildMode mode;

public:
	vector<JoinFilterPushdownCandidate> PrepareCandidates() const;
	//! A zero bit budget disables runtime filters when the per-key share is too small.
	idx_t SetRuntimeFilterBudget(const vector<JoinFilterPushdownCandidate> &candidates);
	void FinalizeCandidate(const JoinFilterPushdownCandidate &candidate, idx_t prefix_range_bit_budget);
	void FinalizeAntiCandidate(const JoinFilterPushdownCandidate &candidate);
	void FinalizeCompositeFilter();
};

vector<JoinFilterPushdownCandidate> JoinFilterPushdownInfo::FilterFinalizer::PrepareCandidates() const {
	vector<JoinFilterPushdownCandidate> candidates;
	// Prepare each destination once before dividing the budget among distinct keys.
	for (auto &info : pushdown.probe_info) {
		D_ASSERT(final_min_max || info.IsTupleOnly());
		for (auto &pushdown_column : info.columns) {
			auto filter_idx = pushdown_column.join_filter_idx;
			D_ASSERT(filter_idx != DConstants::INVALID_INDEX);
			D_ASSERT(filter_idx < pushdown.join_condition.size());
			const auto key_idx = pushdown.join_condition[filter_idx];
			const auto cmp = op.conditions[key_idx].GetComparisonType();
			auto min_idx = filter_idx * 2;
			auto max_idx = min_idx + 1;

			auto min_val_before_cast = final_min_max->data[min_idx].GetValue(0);
			auto max_val_before_cast = final_min_max->data[max_idx].GetValue(0);
			const bool retain_nulls = cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
			if (min_val_before_cast.IsNull() || max_val_before_cast.IsNull()) {
				// All build values for this key are NULL (e.g. RIGHT joins).
				if (!retain_nulls && cmp != ExpressionType::COMPARE_DISTINCT_FROM && op.EmptyResultIfRHSIsEmpty() &&
				    !RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(pushdown_column)) {
					info.dynamic_filters->PushFilter(
					    op, pushdown_column.probe_column_index.column_index,
					    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false))));
				}
				continue;
			}

			auto min_val = min_val_before_cast;
			auto max_val = max_val_before_cast;
			const bool reconstruct_filter_expression =
			    retain_nulls || RuntimeFilterCastUtil::RequiresRuntimeFilterExpressionReconstruction(
			                        pushdown_column, min_val_before_cast.type());

			// Cast to storage type, skip if fails
			if (pushdown_column.storage_type.IsValid() && !reconstruct_filter_expression) {
				auto cast_min = min_val.DefaultTryCastAs(pushdown_column.storage_type);
				auto cast_max = max_val.DefaultTryCastAs(pushdown_column.storage_type);
				if (!cast_min || !cast_max) {
					continue;
				}
				min_val = std::move(*cast_min);
				max_val = std::move(*cast_max);
			}

			if (min_val.IsNull() || max_val.IsNull()) {
				continue;
			}

			auto condition_type = min_val.type();
			auto runtime_filter_input_type =
			    RuntimeFilterCastUtil::GetRuntimeFilterInputType(pushdown_column, condition_type);
			const bool can_emit_runtime_filter =
			    ht && gstate && pushdown_column.mode == JoinFilterPushdownMode::RECONSTRUCT_EXPRESSION &&
			    runtime_filter_input_type == ht->conditions[key_idx].GetLHS().GetReturnType() &&
			    !Value::NotDistinctFrom(min_val, max_val) && pushdown.CanUseBloomFilter(info, context, op, cmp, ht);
			candidates.push_back({info, pushdown_column, std::move(min_val), std::move(max_val),
			                      reconstruct_filter_expression, can_emit_runtime_filter});
		}
	}
	return candidates;
}

idx_t JoinFilterPushdownInfo::FilterFinalizer::SetRuntimeFilterBudget(
    const vector<JoinFilterPushdownCandidate> &candidates) {
	if (!ht || ht->HasSingleEqualityKey()) {
		return NumericLimits<idx_t>::Maximum();
	}

	vector<bool> runtime_filter_keys(op.conditions.size(), false);
	idx_t runtime_filter_count = 0;
	for (auto &candidate : candidates) {
		const auto key_idx = pushdown.join_condition[candidate.column.join_filter_idx];
		if (candidate.can_emit_runtime_filter && !runtime_filter_keys[key_idx]) {
			runtime_filter_keys[key_idx] = true;
			runtime_filter_count++;
		}
	}
	const auto budget_share = MaxValue<idx_t>(runtime_filter_count, 1);
	const auto memory_budget = GetMemoryBudget(context);
	ht->SetBloomFilterBudget(memory_budget / budget_share);
	// Leave room for at least one complete build lane as well as the published bitmaps.
	const auto prefix_range_budget = MinValue(memory_budget, MAX_PREFIX_RANGE_BUILD_MEMORY);
	const auto column_budget = prefix_range_budget / budget_share;
	return column_budget >= 128 ? ((column_budget - 64) / 8) * 64 : 0;
}

void JoinFilterPushdownInfo::FilterFinalizer::FinalizeAntiCandidate(const JoinFilterPushdownCandidate &candidate) {
	const auto &column = candidate.column;
	const auto &key_type = op.conditions[0].GetLHS().GetReturnType();
	if (!column.input_expression || column.input_expression->GetExpressionClass() != ExpressionClass::BOUND_REF ||
	    column.storage_type != key_type || !key_type.IsIntegral()) {
		return;
	}
	const auto column_idx = column.probe_column_index.column_index;
	if (ht->HasExactKeyFilter()) {
		pushdown.DeferRuntimeFilter(DeferredRuntimeFilterType::PREFIX_RANGE, candidate.info, column, column_idx, 0,
		                            *gstate);
		return;
	}
	if (Value::NotDistinctFrom(candidate.min_val, candidate.max_val)) {
		auto absent = CreateComparisonExpressionFilter(ExpressionType::COMPARE_NOTEQUAL, candidate.min_val, key_type);
		candidate.info.dynamic_filters->PushFilter(op, column_idx,
		                                           CreateAntiPruningFilter(std::move(absent), key_type));
		return;
	}
	const bool small_build = ht->Count() <= Settings::Get<DynamicOrFilterThresholdSetting>(context);
	if (small_build ||
	    JoinFilterPushdownUtil::CanBuildProbeFilter(ht->Count(), op.children[0].get().estimated_cardinality)) {
		gstate->anti_pruning_targets.push_back({candidate.info.dynamic_filters, column_idx});
	}
}

void JoinFilterPushdownInfo::FilterFinalizer::FinalizeCandidate(const JoinFilterPushdownCandidate &candidate,
                                                                idx_t prefix_range_bit_budget) {
	auto &info = candidate.info;
	auto &pushdown_column = candidate.column;
	const auto filter_idx = pushdown_column.join_filter_idx;
	const auto key_idx = pushdown.join_condition[filter_idx];
	const auto cmp = op.conditions[key_idx].GetComparisonType();
	auto &filter_col_idx = pushdown_column.probe_column_index.column_index;
	auto &min_val = candidate.min_val;
	auto &max_val = candidate.max_val;
	const auto &condition_type = min_val.type();
	const bool retain_nulls = cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	const auto reconstruct_filter_expression = candidate.reconstruct_expression;
	const auto can_emit_runtime_filters = prefix_range_bit_budget > 0 && candidate.can_emit_runtime_filter;
	if (Value::NotDistinctFrom(min_val, max_val)) {
		// A single build value produces one comparison, including for non-equality joins.
		auto filter_expr = CreateJoinFilterComparisonExpression(context, pushdown_column, cmp, min_val, condition_type,
		                                                        reconstruct_filter_expression, retain_nulls);
		if (filter_expr) {
			info.dynamic_filters->PushFilter(op, filter_col_idx, make_uniq<ExpressionFilter>(std::move(filter_expr)));
		}
		return;
	}
	if (cmp != ExpressionType::COMPARE_EQUAL && !retain_nulls) {
		// Non-equality comparisons need a half-open range.
		CreateDynamicMinMaxFilters(op, info, context, pushdown_column, filter_col_idx, cmp, min_val, max_val,
		                           condition_type, reconstruct_filter_expression, true);
		return;
	}

	auto min_val_before_cast = final_min_max->data[filter_idx * 2].GetValue(0);
	auto max_val_before_cast = final_min_max->data[filter_idx * 2 + 1].GetValue(0);
	uhugeint_t span;
	const auto can_compute_span = PrefixRangeFilter::TryComputeSpan(min_val_before_cast, max_val_before_cast, span);
	const auto can_emit_prf = mode != JoinFilterBuildMode::EXTERNAL && can_emit_runtime_filters &&
	                          PrefixRangeFilter::SupportedType(ht->conditions[key_idx].GetLHS().GetReturnType()) &&
	                          can_compute_span;

	bool registered_prf = false;
	if (can_emit_prf) {
		auto bits = MinValue<idx_t>(JoinFilterPushdownConfig::SMALL_EXACT_PRF_BITS, prefix_range_bit_budget);
		if (span >= bits) {
			auto build_count = ht->Count();
			if (build_count == 0) {
				build_count = ht->GetSinkCollection().Count();
			}
			bits = MinValue(BloomFilterBitBudget(build_count), prefix_range_bit_budget);
		}
		if (ht->PrepareScanPrefixRangeFilter(key_idx, min_val_before_cast, max_val_before_cast, span, bits)) {
			pushdown.DeferRuntimeFilter(DeferredRuntimeFilterType::PREFIX_RANGE, info, pushdown_column, filter_col_idx,
			                            key_idx, *gstate);
			registered_prf = true;
		}
	}
	const auto can_use_bloom = !registered_prf && mode != JoinFilterBuildMode::PERFECT_HASH &&
	                           can_emit_runtime_filters &&
	                           (ht->HasPublishableBloomFilter(key_idx) || mode != JoinFilterBuildMode::EXTERNAL);
	bool pushed_in_filter = false;
	if (pushdown.CanUseInFilter(context, ht, cmp)) {
		// String prefixes can leave false positives that a small IN filter removes.
		const auto prefer_prf =
		    registered_prf && ht->conditions[key_idx].GetLHS().GetReturnType().InternalType() != PhysicalType::VARCHAR;
		const auto mode =
		    prefer_prf || can_use_bloom ? InFilterMode::PRUNING_ONLY : InFilterMode::ADAPTIVE_ROW_FILTERING;
		pushed_in_filter = pushdown.PushInFilter(context, info, pushdown_column, *ht, op, filter_idx, filter_col_idx,
		                                         mode, can_compute_span ? &span : nullptr);
	}
	// Keep multi-key min/max filters for their complementary statistics pruning.
	if (registered_prf && ht->HasSingleEqualityKey()) {
		return;
	}

	if (!pushed_in_filter) {
		CreateDynamicMinMaxFilters(op, info, context, pushdown_column, filter_col_idx, cmp, min_val, max_val,
		                           condition_type, reconstruct_filter_expression, true);
	}
	if (can_use_bloom) {
		if (ht->HasPublishableBloomFilter(key_idx)) {
			// A complete filter was accumulated during Sink (external joins build it there).
			pushdown.DeferRuntimeFilter(DeferredRuntimeFilterType::BLOOM_FILTER, info, pushdown_column, filter_col_idx,
			                            key_idx, *gstate);
		} else if (mode != JoinFilterBuildMode::EXTERNAL) {
			// Build during finalize only when it materializes the whole build side; external finalize does not.
			ht->SetBuildBloomFilter(key_idx);
			pushdown.DeferRuntimeFilter(DeferredRuntimeFilterType::BLOOM_FILTER, info, pushdown_column, filter_col_idx,
			                            key_idx, *gstate);
		}
	}
}

bool JoinFilterPushdownFilter::Composite::MatchesBuild(const JoinHashTable &ht) const {
	const auto &inputs = predicate->expr->Cast<BoundFunctionExpression>().GetChildren();
	if (inputs.size() != (UsesJoinHash() ? ht.equality_types.size() : projected_keys.size())) {
		return false;
	}
	for (idx_t i = 0; i < inputs.size(); i++) {
		const idx_t key = UsesJoinHash() ? i : projected_keys[i];
		if (key >= ht.equality_types.size() || ht.equality_predicate_columns[key] != key ||
		    inputs[i]->GetReturnType() != ht.equality_types[key]) {
			return false;
		}
	}
	return true;
}

void JoinFilterPushdownInfo::FilterFinalizer::FinalizeCompositeFilter() {
	for (auto &info : pushdown.probe_info) {
		if (!info.composite_filter || !info.composite_filter->MatchesBuild(*ht) ||
		    !pushdown.CanUseBloomFilter(info, context, op, ExpressionType::COMPARE_EQUAL, ht)) {
			continue;
		}
		const auto &tuple = *info.composite_filter;
		if (mode == JoinFilterBuildMode::EXTERNAL) {
			// A single external partition cannot build a scan filter. Only reuse a complete bitmap from Sink.
			auto stored = ht->GetJoinHashBloomFilter();
			if (!tuple.UsesJoinHash() || !stored || !stored->CanPublish()) {
				continue;
			}
		}
		const auto budget = GetMemoryBudget(context);
		// Reserve room for prefix-range build lanes before finalize knows how many it will run.
		const auto reserved =
		    ht->ShouldBuildPrefixRangeFilter()
		        ? MaxValue(ht->GetPrefixRangeBuildStateSize(), MinValue(budget, MAX_PREFIX_RANGE_BUILD_MEMORY))
		        : 0;
		auto bitmap = ht->TryInitializeCompositeBloomFilter(tuple.projected_keys, MaxValue<idx_t>(ht->Count(), 1),
		                                                    budget, reserved, BloomFilter::Initialization::DEFERRED);
		if (bitmap) {
			gstate->deferred_composite_filter =
			    DeferredCompositeBloomFilter {std::move(bitmap), info.dynamic_filters, tuple.predicate->Copy()};
		}
		return;
	}
}

void JoinFilterPushdownInfo::FinalizeEmpty(const PhysicalComparisonJoin &op) const {
	if (!op.EmptyResultIfRHSIsEmpty()) {
		return;
	}
	for (auto &info : probe_info) {
		for (auto &column : info.columns) {
			if (!RuntimeFilterCastUtil::RuntimeFilterUsesTryCast(column)) {
				info.dynamic_filters->PushFilter(
				    op, column.probe_column_index.column_index,
				    make_uniq<ExpressionFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false))));
			}
		}
	}
}

unique_ptr<DataChunk> JoinFilterPushdownInfo::FinalizeFilters(ClientContext &context, const PhysicalComparisonJoin &op,
                                                              unique_ptr<DataChunk> final_min_max,
                                                              optional_ptr<JoinHashTable> ht, JoinFilterBuildMode mode,
                                                              optional_ptr<JoinFilterGlobalState> gstate) const {
	if (probe_info.empty()) {
		return final_min_max;
	}

	FilterFinalizer finalizer {*this, context, op, final_min_max.get(), ht, gstate, mode};
	if (op.join_type == JoinType::ANTI) {
		// A build key proves a match only when this equality is the whole join condition.
		if (ht && gstate && mode != JoinFilterBuildMode::EXTERNAL && !op.predicate && op.conditions.size() == 1 &&
		    op.conditions[0].GetComparisonType() == ExpressionType::COMPARE_EQUAL) {
			for (auto &candidate : finalizer.PrepareCandidates()) {
				finalizer.FinalizeAntiCandidate(candidate);
			}
		}
		return final_min_max;
	}
	auto candidates = finalizer.PrepareCandidates();
	const auto prefix_range_bit_budget = finalizer.SetRuntimeFilterBudget(candidates);
	for (auto &candidate : candidates) {
		finalizer.FinalizeCandidate(candidate, prefix_range_bit_budget);
	}
	if (mode != JoinFilterBuildMode::PERFECT_HASH && ht && !ht->HasSingleEqualityKey() && gstate) {
		finalizer.FinalizeCompositeFilter();
	}
	return final_min_max;
}

unique_ptr<DataChunk> JoinFilterPushdownInfo::Finalize(ClientContext &context, JoinFilterGlobalState &gstate,
                                                       const PhysicalComparisonJoin &op,
                                                       optional_ptr<JoinHashTable> ht) const {
	auto final_min_max = FinalizeMinMax(gstate);
	return FinalizeFilters(context, op, std::move(final_min_max), ht, JoinFilterBuildMode::IN_MEMORY, &gstate);
}

enum class HashJoinFilterCopyPhase { PRIMARY, REPLICA };

struct HashJoinFilterCopy {
	HashJoinFilterCopy(idx_t key_idx, shared_ptr<BloomFilter> filter) : key_idx(key_idx), filter(std::move(filter)) {
	}

	idx_t key_idx;
	shared_ptr<BloomFilter> filter;
	HugeAllocation buffer;
	optional_idx replica_group;
	atomic<bool> claimed {false};
};

struct HashJoinFilterCopies {
	explicit HashJoinFilterCopies(idx_t shard_count) : shard_count(shard_count) {
	}

	idx_t shard_count;
	vector<unique_ptr<HashJoinFilterCopy>> filters;
};

class HashJoinFilterCopyTask : public ExecutorTask {
public:
	HashJoinFilterCopyTask(ClientContext &context, const PhysicalOperator &op, shared_ptr<Event> event,
	                       HashJoinFilterCopy &copy, idx_t shard_count, HashJoinFilterCopyPhase phase)
	    : ExecutorTask(context, std::move(event), op), context(context), copy(copy), shard_count(shard_count),
	      phase(phase) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		const auto group = BlockAllocator::GetLocalShardGroup(shard_count);
		const auto force = Settings::Get<DebugForceBloomFilterReplicationSetting>(context);
		if (phase == HashJoinFilterCopyPhase::PRIMARY || ((force || group == copy.replica_group.GetIndex()) &&
		                                                  !copy.claimed.exchange(true, std::memory_order_relaxed))) {
			try {
				auto buffer = BufferAllocator::Get(context).AllocateHuge(copy.filter->GetBitmapSize());
				const auto home = buffer.GetAllocationShard();
				if (force || home.IsValid()) {
					const auto buffer_group =
					    force ? group : BlockAllocator::GetShardGroup(home.GetIndex(), shard_count);
					if (phase == HashJoinFilterCopyPhase::PRIMARY || force ||
					    buffer_group == copy.replica_group.GetIndex()) {
						copy.filter->CopyBuffer(context, buffer);
						if (phase == HashJoinFilterCopyPhase::PRIMARY) {
							copy.replica_group = optional_idx(force ? group : 1 - buffer_group);
						}
						copy.buffer = std::move(buffer);
					}
				}
			} catch (const OutOfMemoryException &) {
				// Optional copies may fail; the completed primary remains readable.
			} catch (const std::bad_alloc &) {
			}
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "HashJoinFilterCopy";
	}

private:
	ClientContext &context;
	HashJoinFilterCopy &copy;
	idx_t shard_count;
	HashJoinFilterCopyPhase phase;
};

class HashJoinFilterCopyEvent : public BasePipelineEvent {
public:
	HashJoinFilterCopyEvent(Pipeline &pipeline, const PhysicalOperator &op, JoinHashTable &ht,
	                        JoinFilterGlobalState &filters, shared_ptr<HashJoinFilterCopies> copies,
	                        HashJoinFilterCopyPhase phase = HashJoinFilterCopyPhase::PRIMARY)
	    : BasePipelineEvent(pipeline), op(op), ht(ht), filters(filters), copies(std::move(copies)), phase(phase) {
	}

	void Schedule() override {
		vector<shared_ptr<Task>> tasks;
		for (auto &copy : copies->filters) {
			if (phase == HashJoinFilterCopyPhase::REPLICA && !copy->replica_group.IsValid()) {
				continue;
			}
			// Bounded opportunities on the other group; never wait for a particular worker.
			const idx_t task_count = phase == HashJoinFilterCopyPhase::PRIMARY ? 1 : 16;
			for (idx_t i = 0; i < task_count; i++) {
				tasks.push_back(make_uniq<HashJoinFilterCopyTask>(pipeline->GetClientContext(), op, shared_from_this(),
				                                                  *copy, copies->shard_count, phase));
			}
		}
		SetTasks(std::move(tasks));
	}

	void FinishEvent() override {
		vector<BloomFilterReadLocality> localities(ht.equality_predicate_columns.size());
		bool replaced_primary = false;
		for (auto &copy : copies->filters) {
			if (!copy->buffer.IsSet()) {
				continue;
			}
			if (phase == HashJoinFilterCopyPhase::PRIMARY) {
				copy->filter->ReplaceBuffer(std::move(copy->buffer));
				replaced_primary = true;
			} else {
				copy->filter->InstallReadCopy(std::move(copy->buffer));
				localities[copy->key_idx] = {copies->shard_count, copy->replica_group};
			}
		}
		if (replaced_primary) {
			// All old primaries have been released before a second buffer can be allocated.
			InsertEvent(make_shared_ptr<HashJoinFilterCopyEvent>(*pipeline, op, ht, filters, copies,
			                                                     HashJoinFilterCopyPhase::REPLICA));
			return;
		}
		PublishDeferredRuntimeFilters(pipeline->GetClientContext(), op, ht, filters, localities);
		ht.MarkFinalized();
	}

private:
	const PhysicalOperator &op;
	JoinHashTable &ht;
	JoinFilterGlobalState &filters;
	shared_ptr<HashJoinFilterCopies> copies;
	HashJoinFilterCopyPhase phase;
};

void JoinFilterPushdownInfo::FinalizeRuntimeFilters(Pipeline &pipeline, Event &event, const PhysicalOperator &op,
                                                    JoinHashTable &ht, optional_ptr<JoinFilterGlobalState> filter_state,
                                                    idx_t num_threads) {
	auto &context = pipeline.GetClientContext();
	ht.SealBloomFilters();
	if (filter_state) {
		auto &gstate = *filter_state;
		const auto shard_count = BlockAllocator::Get(*context.db).GetFallbackShardCount();
		const auto force = Settings::Get<DebugForceBloomFilterReplicationSetting>(context);
		if ((force || (num_threads > 128 && shard_count > 32)) && !gstate.deferred_column_filters.empty()) {
			auto copies = make_shared_ptr<HashJoinFilterCopies>(shard_count);
			vector<bool> considered(ht.equality_predicate_columns.size(), false);
			auto remaining = GetMemoryBudget(context);
			remaining -= MinValue(remaining, ht.GetScanBloomAllocationSize());
			if (!ht.HasSingleEqualityKey() && ht.GetJoinHashBloomFilter() && ht.ShouldBuildPrefixRangeFilter()) {
				remaining -= MinValue(remaining, ht.GetPrefixRangeBuildStateSize());
			}
			for (auto &column : gstate.deferred_column_filters) {
				if (column.type != DeferredRuntimeFilterType::BLOOM_FILTER || considered[column.key_idx]) {
					continue;
				}
				considered[column.key_idx] = true;
				auto filter = ht.GetBloomFilter(column.key_idx);
				if (!filter || filter->IsPublished() || !filter->CanPublish()) {
					continue;
				}
				const auto bytes = filter->GetBitmapSize();
				const auto budget = filter->GetMemoryBudget();
				if ((!force && bytes < (1ULL << 20)) || bytes > (256ULL << 20) || bytes > budget / 2 ||
				    filter->GetAllocationSize() > budget - bytes || bytes > remaining) {
					continue;
				}
				remaining -= bytes;
				copies->filters.push_back(make_uniq<HashJoinFilterCopy>(column.key_idx, std::move(filter)));
			}
			if (!copies->filters.empty()) {
				event.InsertEvent(
				    make_shared_ptr<HashJoinFilterCopyEvent>(pipeline, op, ht, gstate, std::move(copies)));
				return;
			}
		}
		PublishDeferredRuntimeFilters(context, op, ht, gstate);
	}
	ht.MarkFinalized();
}

} // namespace duckdb
