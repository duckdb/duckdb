#include "duckdb/storage/table/scan_state.hpp"

#include "duckdb/execution/adaptive_filter.hpp"
#include "duckdb/execution/scan_filter_executor.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/constant_filter_combiner.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"

#include <algorithm>

namespace duckdb {

TableScanState::TableScanState() : table_state(*this), local_state(*this) {
}

TableScanState::~TableScanState() {
}

void TableScanState::Initialize(vector<StorageIndex> column_ids_p, optional_ptr<ClientContext> context,
                                optional_ptr<TableFilterSet> table_filters, optional_ptr<SampleOptions> table_sampling,
                                idx_t estimated_table_row_count) {
	Initialize(TableScanInput(std::move(column_ids_p), table_filters), context, table_sampling,
	           estimated_table_row_count);
}

void TableScanState::Initialize(TableScanInput input, optional_ptr<ClientContext> context,
                                optional_ptr<SampleOptions> table_sampling, idx_t estimated_table_row_count) {
	filters.Initialize(context, input);
	column_ids = std::move(input.column_ids);
	if (table_sampling) {
		sampling_info.do_system_sample = table_sampling->method == SampleMethod::SYSTEM_SAMPLE;
		if (table_sampling->is_percentage) {
			// Percentage-based system sampling
			sampling_info.is_percentage = true;
			sampling_info.sample_rate = table_sampling->sample_size.GetValue<double>() / 100.0;
		} else {
			// Row-count based system sampling: convert target row count to approximate rate.
			// Prefer the pre-calculated sample_rate from the optimizer if available,
			// otherwise derive from estimated_table_row_count.
			sampling_info.is_percentage = false;
			sampling_info.target_sample_rows = NumericCast<idx_t>(table_sampling->sample_size.GetValue<int64_t>());
			if (table_sampling->sample_rate > 0) {
				sampling_info.sample_rate = table_sampling->sample_rate;
			} else if (estimated_table_row_count > 0) {
				sampling_info.sample_rate = static_cast<double>(sampling_info.target_sample_rows) /
				                            static_cast<double>(estimated_table_row_count);
			} else {
				// No estimate available, use a conservative rate
				sampling_info.sample_rate = 1.0;
			}
			sampling_info.sample_rate = MinValue(1.0, MaxValue(0.0, sampling_info.sample_rate));
			RandomEngine random(table_sampling->seed.IsValid() ? static_cast<int64_t>(table_sampling->seed.GetIndex())
			                                                   : -1);
			sampling_info.sample_phase = random.NextRandom();
		}
		if (table_sampling->seed.IsValid()) {
			table_state.GetRandomEngine().SetSeed(table_sampling->seed.GetIndex());
		}
	}
}

const vector<StorageIndex> &TableScanState::GetColumnIds() {
	// a scan can be initialized without columns - it then only produces the cardinality
	return column_ids;
}

ScanFilterInfo::~ScanFilterInfo() {
}

ScanFilterInfo &TableScanState::GetFilterInfo() {
	return filters;
}

ScanSamplingInfo &TableScanState::GetSamplingInfo() {
	return sampling_info;
}

idx_t TableScanState::RowsScanned() const {
	return table_state.rows_scanned + local_state.rows_scanned;
}

static void PrepareFetchFilter(ScanFilter &filter, const Expression &expr,
                               vector<reference<const Expression>> &bounds) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (const auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			// Only a required conjunct can reject the group on its own.
			auto type = child->GetExpressionType();
			if ((ConstantFilterCombiner::IsLowerBound(type) || ConstantFilterCombiner::IsUpperBound(type)) &&
			    ExpressionFilter::TryGetColumnConstantComparison(child->Cast<BoundFunctionExpression>(), type)) {
				bounds.emplace_back(*child);
			}
			PrepareFetchFilter(filter, *child, bounds);
		}
		return;
	}
	if (!ExpressionFilter::IsRootOptionalExpression(expr)) {
		// Keep a lone required conjunct directly. For several, check the original conjunction.
		filter.row_filter =
		    filter.row_filter ? *ExpressionFilter::GetExpressionFilter(filter.filter, "PrepareFetchFilter").expr : expr;
		return;
	}
	auto child = ExpressionFilter::GetOptionalFilterChild(expr);
	if (!child || child->GetExpressionType() != ExpressionType::COMPARE_IN ||
	    !ExpressionFilter::IsPruningOnlyExpression(expr)) {
		return;
	}
	const auto &in = child->Cast<BoundOperatorExpression>();
	const auto &values = in.GetChildren();
	filter.optional_in_count += values.size() - 1;
	const auto &inputs = expr.Cast<BoundFunctionExpression>().GetChildren();
	if (filter.sorted_in || inputs.size() != 1 || inputs[0]->GetExpressionClass() != ExpressionClass::BOUND_REF ||
	    !values[0]->GetReturnType().IsIntegral() || !ExpressionFilter::IsNativeInFilter(in)) {
		return;
	}
	// FilterCombiner sorts integer IN lists when checking for dense ranges. Other producers may not.
	optional_ptr<const Value> previous;
	for (idx_t i = 1; i < values.size(); i++) {
		const auto &value = values[i]->Cast<BoundConstantExpression>().GetValue();
		if (value.IsNull() || value.type() != values[0]->GetReturnType() || (previous && value < *previous)) {
			return;
		}
		previous = value;
	}
	filter.sorted_in = in;
}

static bool IsExpensiveFetchFilter(const Expression &expr) {
	if (auto child = ExpressionFilter::GetOptionalFilterChild(expr)) {
		return IsExpensiveFetchFilter(*child);
	}
	// Ten IN values or one unpriced function reach this cost. Count the whole conjunction
	// even if one of its children is a cheap dynamic filter.
	constexpr idx_t FETCH_SAMPLING_COST = 1000;
	const bool comparison =
	    BoundComparisonExpression::IsComparison(expr) || expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN;
	const bool conjunction = expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION;
	if (!comparison && ExpressionHeuristics::Cost(expr) >= FETCH_SAMPLING_COST &&
	    (conjunction || !ExpressionFilter::ContainsInternalFunction(expr, DynamicFilterScalarFun::NAME))) {
		return true;
	}
	const bool logical = conjunction || expr.GetExpressionType() == ExpressionType::OPERATOR_NOT;
	bool expensive = !comparison && expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	                 !expr.Cast<BoundFunctionExpression>().Function().HasFilterPruneCallback();
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!expensive && !ExpressionFilter::IsSimpleFilterColumnRef(child) &&
		    child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			expensive = !logical || IsExpensiveFetchFilter(child);
		}
	});
	return expensive;
}

static bool FetchFilterCallsFunction(const Expression &expr) {
	if (ExpressionFilter::GetOptionalFilterChild(expr)) {
		return false;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    !BoundComparisonExpression::IsComparison(expr) && expr.GetExpressionType() != ExpressionType::COMPARE_BETWEEN &&
	    !BoundCastExpression::IsCast(expr)) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!found && child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			found = FetchFilterCallsFunction(child);
		}
	});
	return found;
}

static bool CanMatchSortedIn(const BoundOperatorExpression &in, const BaseStatistics &stats) {
	if (!stats.CanHaveNoNull()) {
		return false;
	}
	if (!NumericStats::HasMinMax(stats)) {
		return true;
	}
	const auto &values = in.GetChildren();
	const auto less = [](const unique_ptr<Expression> &entry, const Value &bound) {
		return entry->Cast<BoundConstantExpression>().GetValue() < bound;
	};
	const auto min = NumericStats::Min(stats);
	if (less(values.back(), min)) {
		return false;
	}
	auto it = values.begin() + 1;
	if (less(*it, min)) {
		it = std::lower_bound(it + 1, values.end(), min, less);
	}
	return (*it)->Cast<BoundConstantExpression>().GetValue() <= NumericStats::Max(stats);
}

FilterPropagateResult ScanFilter::CheckStatistics(optional_ptr<ClientContext> context, const BaseStatistics &stats,
                                                  idx_t candidate_count) const {
	// A binary search can rule out the range before deriving statistics for other conjuncts.
	if (sorted_in && sorted_in->GetChildren()[0]->GetReturnType() == stats.GetType() &&
	    !CanMatchSortedIn(*sorted_in, stats)) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	if (fetch_filter && !fetch_filter->stats.IsActive()) {
		for (const auto &bound : fetch_filter->bounds) {
			const auto result = ExpressionFilter::CheckExpressionStatistics(context, bound.get(), stats);
			if (CanPrune(result)) {
				return result;
			}
		}
	} else if (!UseFetchInFilter(candidate_count)) {
		const auto &expr_filter = ExpressionFilter::GetExpressionFilter(filter, "ScanFilter::CheckStatistics");
		return ExpressionFilter::CheckExpressionStatistics(context, *expr_filter.expr,
		                                                   array_ptr<const BaseStatistics>(stats), candidate_count);
	} else if (row_filter) {
		// Check the required conjuncts without re-evaluating optional filters.
		const auto result = ExpressionFilter::CheckRowStatistics(context, *row_filter, stats);
		if (CanPrune(result)) {
			return result;
		}
	}
	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

ScanFilter::ScanFilter(ClientContext &context, ProjectionIndex index, const vector<StorageIndex> &column_ids,
                       TableFilter &filter)
    : scan_column_index(index), table_column_index(column_ids[index]), filter(filter), always_true(false) {
	filter_state = TableFilterState::Initialize(context, filter);
}

static unique_ptr<Expression> PreparePruningExpression(const Expression &expression) {
	if (!ExpressionFilter::IsPruningOnlyExpression(expression)) {
		return expression.Copy();
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		return ExpandOptionalFilterExpression(expression.Cast<BoundFunctionExpression>());
	}
	auto &conjunction = expression.Cast<BoundConjunctionExpression>();
	vector<unique_ptr<Expression>> children;
	for (const auto &child : conjunction.GetChildren()) {
		children.push_back(PreparePruningExpression(*child));
	}
	return BoundConjunctionExpression::Create(conjunction.GetExpressionType(), std::move(children));
}

ScanFilterPruningState::ScanFilterPruningState(const ExpressionFilter &filter, const vector<StorageIndex> &scan_columns)
    : expression(PreparePruningExpression(*filter.expr)) {
	column_ids.reserve(filter.GetColumnIndexes().size());
	for (const auto &index : filter.GetColumnIndexes()) {
		if (index.GetIndex() >= scan_columns.size()) {
			throw InternalException("Multi-column filter column index out of range");
		}
		column_ids.push_back(scan_columns[index.GetIndex()]);
	}
}

static vector<bool> GetRowFilterPredecessors(const TableFilterSet &filters, const PreparedScanFilters &prepared,
                                             idx_t column_count) {
	// Moving the row predicate can save work only if its inputs are covered and there is another column to filter.
	if (prepared.row_inputs.empty() || prepared.row_inputs.size() >= filters.ColumnFilterCount()) {
		return {};
	}
	for (auto input : prepared.row_inputs) {
		if (!filters.HasFilter(input)) {
			return {};
		}
	}
	if (!filters.CanReorder()) {
		return {};
	}
	// A ready expression can still be expensive to evaluate. Keep cheaper column filters ahead of it.
	vector<bool> referenced(column_count, false);
	for (auto input : prepared.row_inputs) {
		referenced[input] = true;
	}
	const auto row_cost = ExpressionHeuristics::Cost(*prepared.row_expression);
	for (auto &column : filters.ColumnFilters()) {
		if (!referenced[column.GetIndex()] && ExpressionHeuristics::Cost(column.Filter()) < row_cost) {
			referenced[column.GetIndex()] = true;
		}
	}
	return referenced;
}

TableScanInput::TableScanInput(vector<StorageIndex> column_ids_p, optional_ptr<TableFilterSet> filters_p)
    : column_ids(std::move(column_ids_p)), filters(filters_p) {
	if (!filters || !filters->HasMultiColumnFilters()) {
		return;
	}
	auto result = make_shared_ptr<PreparedScanFilters>();
	result->pruning_filters.reserve(filters->GetMultiColumnFilters().size());
	// The unary row-filter prefix runs before mapped row predicates. Pruning a later predicate must not
	// bypass a required predecessor whose evaluation can be observed.
	bool can_prune = true;
	for (const auto &entry : filters->ColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "TableScanInput");
		if (!ExpressionFilter::IsPruningOnlyExpression(*filter.expr) &&
		    (filter.expr->CanThrow() || ExpressionBarrier::Contains(*filter.expr))) {
			can_prune = false;
			break;
		}
	}
	for (const auto &entry : filters->GetMultiColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "TableScanInput");
		const bool pruning_only = ExpressionFilter::IsPruningOnlyExpression(*filter.expr);
		if (!pruning_only && (filter.expr->CanThrow() || ExpressionBarrier::Contains(*filter.expr))) {
			// Earlier predicates can guard this one. Pruning here or later could hide its evaluation.
			can_prune = false;
		}
		// Eligibility is deliberately narrower than the shared statistics evaluator's supported expressions.
		if (can_prune && (pruning_only || ExpressionFilter::CanPropagateExpressionStatistics(*filter.expr))) {
			result->pruning_filters.emplace_back(filter, column_ids);
		}
	}
	auto rows = ScanFilterExpression::Bind(*filters, column_ids.size());
	result->row_expression = std::move(rows.expression);
	result->row_inputs = std::move(rows.inputs);
	result->row_filter_predecessors = GetRowFilterPredecessors(*filters, *result, column_ids.size());
	prepared_filters = std::move(result);
}

void ScanFilterInfo::Initialize(optional_ptr<ClientContext> context, const TableScanInput &input,
                                optional_ptr<const TableFilter> index_filter_p) {
	index_filter = index_filter_p;
	has_fetch_functions = false;
	auto filters = input.filters;
	const auto &column_ids = input.column_ids;
	ReleaseInputs();
	row_context = nullptr;
	prepared_filters = input.prepared_filters;
	adaptive_filter.reset();
	filter_list.clear();
	pruning_filter_states.clear();
	column_has_filter.clear();
	base_column_has_filter.clear();
	always_true_filters = 0;
	if (!filters) {
		return;
	}
	D_ASSERT(filters->HasFilters());
	D_ASSERT(context);
	if (prepared_filters && prepared_filters->row_expression) {
		row_context = context->GetContext();
	}
	if (filters->ColumnFilterCount() > 0) {
		adaptive_filter = make_uniq<AdaptiveFilter>(*filters);
		adaptive_filter->SetLogger(context->GetContext().GetLoggerPtr());
	}
	auto make_fetch_state = [&](const Expression &expr) {
		auto state = make_uniq<FetchFilterState>();
		state->calls_function = FetchFilterCallsFunction(expr);
		has_fetch_functions |= state->calls_function;
		return state;
	};
	filter_list.reserve(filters->ColumnFilterCount());
	for (auto &entry : filters->ColumnFilters()) {
		filter_list.emplace_back(*context, entry.GetIndex(), column_ids, entry.Filter());
		auto &filter = filter_list.back();
		if (!index_filter || &entry.Filter() == index_filter.get()) {
			continue;
		}
		const auto &expr = *ExpressionFilter::GetExpressionFilter(entry.Filter(), "ScanFilterInfo").expr;
		vector<reference<const Expression>> bounds;
		PrepareFetchFilter(filter, expr, bounds);
		// With a sorted IN lookup only the required conjuncts can be expensive.
		if (filter.sorted_in && !filter.row_filter) {
			continue;
		}
		const auto &predicate = filter.sorted_in ? *filter.row_filter : expr;
		if ((!filter.row_filter && filter.optional_in_count > 0) || IsExpensiveFetchFilter(predicate)) {
			filter.fetch_filter = make_fetch_state(predicate);
			filter.fetch_filter->bounds = std::move(bounds);
		}
	}
	if (index_filter && prepared_filters) {
		const auto &pruning_filters = prepared_filters->pruning_filters;
		for (idx_t i = 0; i < pruning_filters.size(); i++) {
			if (IsExpensiveFetchFilter(*pruning_filters[i].expression)) {
				pruning_filter_states.resize(pruning_filters.size());
				pruning_filter_states[i] = make_fetch_state(*pruning_filters[i].expression);
			}
		}
	}
	column_has_filter.reserve(column_ids.size());
	for (auto col_idx : ProjectionIndex::GetIndexes(column_ids.size())) {
		bool has_filter = filters->HasFilter(col_idx);
		column_has_filter.push_back(has_filter);
	}
	base_column_has_filter = column_has_filter;
}

bool ScanFilterInfo::ColumnHasFilters(idx_t column_idx) {
	if (column_idx < column_has_filter.size()) {
		return column_has_filter[column_idx];
	} else {
		return false;
	}
}

bool ScanFilterInfo::HasActiveSingleColumnFilters() const {
	return always_true_filters < filter_list.size();
}

bool ScanFilterInfo::HasMultiColumnRowFilters() const {
	return row_context != nullptr;
}

void ScanFilterInfo::ReleaseInputs() {
	pruning_stats.clear();
	row_executor.reset();
	predicate_input.Destroy();
}

idx_t ScanFilterInfo::RowFilterPosition(const vector<idx_t> &column_order) const {
	const auto &predecessors = prepared_filters->row_filter_predecessors;
	if (predecessors.empty()) {
		return column_order.size();
	}
	if (always_true_filters) {
		// A column filter proved true by the zone map leaves its column unread.
		for (auto input : prepared_filters->row_inputs) {
			if (!column_has_filter[input]) {
				return column_order.size();
			}
		}
	}
	idx_t position = column_order.size();
	while (position > 0) {
		const auto &filter = filter_list[column_order[position - 1]];
		if (predecessors[filter.scan_column_index] && !filter.IsAlwaysTrue()) {
			break;
		}
		position--;
	}
	return position;
}

idx_t ScanFilterInfo::SelectFromColumns(DataChunk &result, idx_t input_count, SelectionVector &rows, idx_t count) {
	if (predicate_input.ColumnCount() == 0) {
		predicate_input.InitializeEmpty(result.GetTypes());
	}
	for (auto i : prepared_filters->row_inputs) {
		auto &input = predicate_input.data[i];
		auto &column = result.data[i];
		if (column.size() > input_count) {
			// A unary filter reads the current column vector, which a concurrent append may have extended.
			input.Slice(column, 0, input_count);
		} else {
			input.Reference(column);
		}
	}
	predicate_input.SetChildCardinality(input_count);
	return SelectRows(predicate_input, rows, count);
}

idx_t ScanFilterInfo::SelectRows(DataChunk &input, SelectionVector &selection, idx_t count) {
	D_ASSERT(HasMultiColumnRowFilters());
	if (!row_executor) {
		row_executor = make_uniq<ScanFilterExecutor>(*row_context, *prepared_filters->row_expression);
	}
	return row_executor->Select(input, selection, count);
}

void ScanFilterInfo::CheckAllFilters() {
	always_true_filters = 0;
	// reset the "column_has_filter" bitmask to the original
	for (idx_t col_idx = 0; col_idx < column_has_filter.size(); col_idx++) {
		column_has_filter[col_idx] = base_column_has_filter[col_idx];
	}
	// set "always_true" in the individual filters to false
	for (auto &filter : filter_list) {
		filter.always_true = false;
	}
}

void ScanFilterInfo::SetFilterAlwaysTrue(idx_t filter_idx) {
	auto &filter = filter_list[filter_idx];
	if (filter.always_true) {
		return;
	}
	filter.always_true = true;
	column_has_filter[filter.scan_column_index] = false;
	always_true_filters++;
}

optional_ptr<AdaptiveFilter> ScanFilterInfo::GetAdaptiveFilter() {
	return adaptive_filter.get();
}

AdaptiveFilterState ScanFilterInfo::BeginFilter() const {
	if (!adaptive_filter || always_true_filters + 1 >= filter_list.size()) {
		return AdaptiveFilterState();
	}
	return adaptive_filter->BeginFilter();
}

void ScanFilterInfo::EndFilter(AdaptiveFilterState state) {
	if (!adaptive_filter || always_true_filters + 1 >= filter_list.size()) {
		return;
	}
	adaptive_filter->EndFilter(state);
}

void ColumnScanState::NextInternal(idx_t count) {
	if (!current) {
		//! There is no column segment
		return;
	}
	offset_in_column += count;
	while (offset_in_column >= current->GetRowStart() + current->GetNode().count) {
		current = segment_tree->GetNextSegment(*current);
		initialized = false;
		segment_checked = false;
		if (!current) {
			break;
		}
	}
	D_ASSERT(!current || (offset_in_column >= current->GetRowStart() &&
	                      offset_in_column < current->GetRowStart() + current->GetNode().count));
}

idx_t ColumnScanState::GetPositionInSegment() const {
	return offset_in_column - (current ? current->GetRowStart() : 0);
}

void ColumnScanState::Next(idx_t count) {
	NextInternal(count);
	for (auto &child_state : child_states) {
		child_state.Next(count);
	}
}

void ColumnScanState::ReleasePins() {
	current = nullptr;
	initialized = false;
	scan_state.reset();
	previous_states.clear();
	for (auto &child_state : child_states) {
		child_state.ReleasePins();
	}
}

const vector<StorageIndex> &CollectionScanState::GetColumnIds() {
	return parent.GetColumnIds();
}

TableFilterSet &GetFilters();

ScanFilterInfo &CollectionScanState::GetFilterInfo() {
	return parent.GetFilterInfo();
}

ScanSamplingInfo &CollectionScanState::GetSamplingInfo() {
	return parent.GetSamplingInfo();
}

TableScanOptions &CollectionScanState::GetOptions() {
	return parent.options;
}

ParallelCollectionScanState::ParallelCollectionScanState()
    : collection(nullptr), current_row_group(nullptr), skipped_rows(0) {
}

void ParallelCollectionScanState::AssignRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group) {
	current_row_group = row_group;
	while (current_row_group && !ShouldScanPartition(*current_row_group)) {
		current_row_group = GetNextRowGroup(*row_groups, *current_row_group).get();
	}
}

optional_ptr<SegmentNode<RowGroup>> ParallelCollectionScanState::GetRootSegment(RowGroupSegmentTree &row_groups) const {
	if (reorderer) {
		return reorderer->GetRootSegment(row_groups);
	}
	return row_groups.GetRootSegment();
}

optional_ptr<SegmentNode<RowGroup>>
ParallelCollectionScanState::GetNextRowGroup(RowGroupSegmentTree &row_groups, SegmentNode<RowGroup> &row_group) const {
	if (reorderer) {
		return reorderer->GetNextRowGroup(row_group);
	}
	return row_groups.GetNextSegment(row_group);
}

CollectionScanState::CollectionScanState(TableScanState &parent_p)
    : vector_index(0), max_row_group_row(0), row_groups(nullptr), max_row(0), batch_index(0),
      valid_sel(STANDARD_VECTOR_SIZE), row_group(nullptr), parent(parent_p) {
}

RandomEngine &CollectionScanState::GetRandomEngine() {
	if (!random) {
		random = make_uniq<RandomEngine>();
	}
	return *random;
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetRowGroup() const {
	return row_group;
}

void CollectionScanState::SetRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group_p) {
	row_group = row_group_p;
	pinned_row_group = row_group ? row_group->ReferenceNode() : nullptr;
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetNextRowGroup(SegmentNode<RowGroup> &row_group) const {
	if (reorderer) {
		return reorderer->GetNextRowGroup(row_group);
	}
	return row_groups->GetNextSegment(row_group);
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetNextRowGroup(SegmentLock &l,
                                                                         SegmentNode<RowGroup> &row_group) const {
	D_ASSERT(!reorderer);
	return row_groups->GetNextSegment(l, row_group);
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetRootSegment() const {
	if (reorderer) {
		return reorderer->GetRootSegment(*row_groups);
	}
	return row_groups->GetRootSegment();
}

bool CollectionScanState::Scan(DuckTransaction &transaction, DataChunk &result) {
	return Scan(ScanOptions(TransactionData(transaction)), result);
}

bool CollectionScanState::Scan(ScanOptions options, DataChunk &result, optional_ptr<SegmentLock> l) {
	while (row_group) {
		pinned_row_group->Scan(options, *this, result);
		if (result.size() > 0) {
			return true;
		}
		if (max_row <= row_group->GetRowStart() + pinned_row_group->count) {
			SetRowGroup(nullptr);
			return false;
		}
		do {
			if (l) {
				SetRowGroup(GetNextRowGroup(*l, *row_group));
			} else {
				SetRowGroup(GetNextRowGroup(*row_group));
			}
			if (row_group) {
				if (row_group->GetRowStart() >= max_row) {
					SetRowGroup(nullptr);
					break;
				}
				bool scan_row_group = row_group->GetNode().InitializeScan(*this, *row_group);
				if (scan_row_group) {
					// scan this row group
					break;
				}
			}
		} while (row_group);
	}
	return false;
}

bool CollectionScanState::Scan(DataChunk &result, TableScanType type, optional_ptr<SegmentLock> l) {
	while (row_group) {
		pinned_row_group->Scan(*this, result, type);
		if (result.size() > 0) {
			return true;
		}
		// move to the next row group
		if (l) {
			SetRowGroup(GetNextRowGroup(*l, *row_group));
		} else {
			SetRowGroup(GetNextRowGroup(*row_group));
		}
		if (row_group) {
			row_group->GetNode().InitializeScan(*this, *row_group);
		}
	}
	return false;
}

bool CollectionScanState::PrepareScanIO(DuckTransaction &transaction, vector<unique_ptr<AsyncTask>> &tasks,
                                        bool register_assignment) {
	if (!row_group) {
		return false;
	}
	auto &current_row_group = *pinned_row_group;
	ScanOptions options {TransactionData(transaction)};
	if (!current_row_group.PrepareScan(options, *this)) {
		// the assignment is exhausted
		D_ASSERT(max_row <= row_group->GetRowStart() + current_row_group.count);
		SetRowGroup(nullptr);
		return false;
	}
	if (prepared_vector.prepare_state == VectorPrepareState::IO_REGISTERED) {
		// I/O for the prepared vector was already registered (e.g. we are resuming after BLOCKED)
		return true;
	}
	prepared_vector.prepare_state = VectorPrepareState::IO_REGISTERED;
	if (register_assignment) {
		tasks = RegisterAssignmentIO();
	} else if (!assignment_io_registered) {
		// read-ahead jobs registered their whole assignment when produced, otherwise collect the vector's I/O
		tasks = current_row_group.CollectScanIOTasks(*this, prepared_vector.max_count);
	}
	return true;
}

vector<unique_ptr<AsyncTask>> CollectionScanState::RegisterAssignmentIO() {
	D_ASSERT(row_group);
	D_ASSERT(!assignment_io_registered);
	assignment_io_registered = true;
	return pinned_row_group->CollectAssignmentIOTasks(*this);
}

void CollectionScanState::InitializeColumnScans() {
	if (column_scans_pending) {
		pinned_row_group->InitializeColumnScans(*this);
	}
}

bool CollectionScanState::InitializeRowGroupScan(SegmentNode<RowGroup> &node, shared_ptr<RowGroup> payload,
                                                 idx_t vector_offset, idx_t end_row) {
	if (!payload->CheckZonemap(Context::TryGetClientContext(context), GetFilterInfo(), node.GetRowStart())) {
		return false;
	}
	D_ASSERT(prepared_vector.prepare_state == VectorPrepareState::NONE);
	prepared_vector.Reset();
	assignment_io_registered = false;
	row_group = node;
	pinned_row_group = std::move(payload);
	vector_index = vector_offset;
	max_row_group_row = end_row;
	if (max_row_group_row == 0) {
		return false;
	}
	D_ASSERT(column_scans.size() == GetColumnIds().size());
	return true;
}

RowGroupScanAssignment CollectionScanState::GetAssignment() const {
	D_ASSERT(row_group);
	D_ASSERT(prepared_vector.prepare_state == VectorPrepareState::NONE);
	D_ASSERT(!assignment_io_registered);
	RowGroupScanAssignment result;
	result.context = context;
	result.row_groups = row_groups;
	result.row_group = row_group;
	result.pinned_row_group = pinned_row_group;
	result.vector_index = vector_index;
	result.max_row_group_row = max_row_group_row;
	return result;
}

idx_t RowGroupScanAssignment::RowCount() const {
	const auto start_row = vector_index * STANDARD_VECTOR_SIZE;
	return max_row_group_row > start_row ? max_row_group_row - start_row : 0;
}

TableScanAssignment::TableScanAssignment(const CollectionScanState &scan_state, TableScanSource source_p)
    : row_group(scan_state.GetAssignment()), source(source_p) {
}

bool CollectionScanState::SetAssignment(const RowGroupScanAssignment &assignment) {
	D_ASSERT(assignment.row_group);
	D_ASSERT(assignment.pinned_row_group);
	ReleasePins();
	if (column_scans.empty()) {
		Initialize(*assignment.context, assignment.pinned_row_group->GetCollection().GetTypes());
	}
	AssignSharedPointer(row_groups, assignment.row_groups);
	auto node = assignment.row_group;
	max_row = node->GetRowStart() + assignment.max_row_group_row;
	if (!InitializeRowGroupScan(*node, assignment.pinned_row_group, assignment.vector_index,
	                            assignment.max_row_group_row)) {
		return false;
	}
	column_scans_pending = true;
	InitializeColumnScans();
	return true;
}

bool CollectionScanState::SupportsAssignmentBlockDiscovery(const vector<StorageIndex> &column_ids,
                                                           const vector<LogicalType> &types) {
	// Assignment discovery currently supports only flat, non-virtual columns.
	for (const auto &column : column_ids) {
		if (IsVirtualColumn(column.GetPrimaryIndex())) {
			return false;
		}
		const auto &type = types[column.GetPrimaryIndex()];
		if (type.IsNested() || type.id() == LogicalTypeId::VARIANT || type.id() == LogicalTypeId::GEOMETRY) {
			return false;
		}
	}
	return true;
}

void CollectionScanState::PrepareAssignmentBlocks(PrefetchState &blocks, vector<unique_ptr<AsyncTask>> &tasks,
                                                  bool prefetch) {
	D_ASSERT(GetRowGroup());
	D_ASSERT(SupportsAssignmentBlockDiscovery(GetColumnIds(), pinned_row_group->GetCollection().GetTypes()));
	InitializeColumnScans();
	pinned_row_group->CollectAssignmentBlocks(*this, blocks);
	if (prefetch) {
		tasks = pinned_row_group->GetBlockManager().buffer_manager.CreatePrefetchTasks(*context, blocks.blocks);
	}
}

optional_idx PrefetchState::GetCachedShard(BlockAllocator &allocator) {
	array<idx_t, 256> weights {};
	if (allocator.GetPoolShardCount() > weights.size()) {
		return optional_idx();
	}
	// Reuse the retained handles to count each allocation once without temporary hash storage.
	std::sort(blocks.begin(), blocks.end(),
	          [](const shared_ptr<BlockHandle> &left, const shared_ptr<BlockHandle> &right) {
		          return left->BlockId() < right->BlockId();
	          });
	block_id_t previous = INVALID_BLOCK;
	optional_idx best;
	idx_t best_weight = 0;
	for (auto &block : blocks) {
		if (block->BlockId() == previous) {
			continue;
		}
		previous = block->BlockId();
		auto &memory = block->GetMemory();
		auto lock = memory.GetLock();
		if (memory.GetState() != BlockState::BLOCK_LOADED) {
			continue;
		}
		auto shard = allocator.GetAllocationShard(memory.GetBuffer(lock)->InternalBuffer());
		if (!shard.IsValid()) {
			continue;
		}
		const auto index = shard.GetIndex();
		D_ASSERT(index < weights.size());
		if (++weights[index] > best_weight) {
			best = index;
			best_weight = weights[index];
		}
	}
	return best;
}

bool TableScanState::StartAssignment(const TableScanAssignment &assignment, bool prefetch_attempted) {
	const auto local = assignment.source == TableScanSource::TRANSACTION_LOCAL;
	auto &inactive = local ? table_state : local_state;
	inactive.ReleasePins();
	auto &active = local ? local_state : table_state;
	if (!active.SetAssignment(assignment.row_group)) {
		return false;
	}
	active.assignment_io_registered = !local && prefetch_attempted;
	return true;
}

void TableScanState::InitializeColumnScans() {
	table_state.InitializeColumnScans();
	local_state.InitializeColumnScans();
}

void CollectionScanState::ReleasePins() {
	SetRowGroup(nullptr);
	prepared_vector.Reset();
	column_scans_pending = false;
	for (auto &column_scan : column_scans) {
		column_scan.ReleasePins();
	}
}

void TableScanState::ReleasePins() {
	filters.ReleaseInputs();
	table_state.ReleasePins();
	local_state.ReleasePins();
}

idx_t CollectionScanState::RemainingAssignmentRows() const {
	const idx_t current_row = vector_index * STANDARD_VECTOR_SIZE;
	return current_row < max_row_group_row ? max_row_group_row - current_row : 0;
}

ProjectedScanColumns::ProjectedScanColumns(ClientContext &context, const vector<LogicalType> &types,
                                           const vector<idx_t> &column_ids_p)
    : column_ids(column_ids_p), returned(types.size(), false) {
	scratch.Initialize(context, types);
	for (auto i : column_ids) {
		returned[i] = true;
	}
	// VerifyScannedValues inspects verified types (including inside nested types) on surviving rows in scan order.
	for (const auto &type : types) {
		if (RowGroup::RequiresScannedValueVerification(type)) {
			needs_full_validation = true;
			break;
		}
	}
}

void CollectionScanState::ProcessPreparedScan(DuckTransaction &transaction, DataChunk &result,
                                              optional_ptr<ProjectedScanColumns> projection) {
	D_ASSERT(row_group);
	D_ASSERT(prepared_vector.prepare_state == VectorPrepareState::IO_REGISTERED);
	ScanOptions options {TransactionData(transaction)};
	pinned_row_group->ProcessPreparedScan(options, *this, result, projection);
}

bool CollectionScanState::RecheckPreparedRowGroup() {
	if (!row_group || prepared_vector.prepare_state == VectorPrepareState::NONE) {
		return true;
	}
	if (pinned_row_group->CheckZonemap(Context::TryGetClientContext(context), GetFilterInfo(),
	                                   row_group->GetRowStart())) {
		return true;
	}
	// the prepared vector was counted as scanned when it was prepared, it is never decoded
	D_ASSERT(rows_scanned >= prepared_vector.visible_count);
	rows_scanned -= prepared_vector.visible_count;
	prepared_vector.Reset();
	SetRowGroup(nullptr);
	return false;
}

PreparedScanVector::PreparedScanVector() : sample_sel(STANDARD_VECTOR_SIZE) {
}

void PreparedScanVector::Reset() {
	prepare_state = VectorPrepareState::NONE;
}

PrefetchState::~PrefetchState() {
}

void PrefetchState::AddBlock(shared_ptr<BlockHandle> block) {
	blocks.push_back(std::move(block));
}

} // namespace duckdb
