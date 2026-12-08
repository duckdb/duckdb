#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/partition_filter_statistics.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_delim_get.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"

#include <cmath>

namespace duckdb {

static idx_t CapMinMaxDistinctCount(uint64_t distinct_count, idx_t base_table_cardinality) {
	if (base_table_cardinality == 0 || distinct_count == 0) {
		return 0;
	}
	auto capped_distinct_count = MinValue<idx_t>(distinct_count, base_table_cardinality);
	return capped_distinct_count == NumericLimits<idx_t>::Maximum() ? 0 : capped_distinct_count;
}

static idx_t GetMinMaxDistinctCount(const BaseStatistics &base_stats, idx_t base_table_cardinality) {
	if (base_table_cardinality == 0) {
		return 0;
	}
	auto distinct_count = RelationStatisticsHelper::NumericStatsDistinctCount(base_stats);
	if (!distinct_count.IsValid()) {
		return 0;
	}
	return CapMinMaxDistinctCount(distinct_count.GetIndex(), base_table_cardinality);
}

static DistinctCount GetDistinctCountFromStats(BaseStatistics &base_stats, idx_t base_table_cardinality) {
	auto distinct_count = base_stats.GetDistinctCount();
	if (distinct_count > 0) {
		return DistinctCount(distinct_count, DistinctCountSource::HLL);
	}
	distinct_count = GetMinMaxDistinctCount(base_stats, base_table_cardinality);
	if (distinct_count > 0) {
		return DistinctCount(distinct_count, DistinctCountSource::MIN_MAX);
	}
	return DistinctCount(0, DistinctCountSource::CARDINALITY);
}

struct FilterEstimate {
	CardinalityValue cardinality;
	bool supported;
	bool proven_empty = false;

	void Combine(const FilterEstimate &other) {
		cardinality = MinValue(cardinality, other.cardinality);
		supported &= other.supported;
		proven_empty |= other.proven_empty;
	}

	CardinalityValue EstimatedRows(CardinalityValue input_cardinality) const {
		if (supported) {
			return cardinality;
		}
		// An unsupported conjunct retains its fallback even when another conjunct has a weaker estimate.
		return MinValue(cardinality,
		                input_cardinality * CardinalityValue(RelationStatisticsHelper::DEFAULT_SELECTIVITY));
	}
};

static CardinalityValue FilterFraction(CardinalityValue cardinality, double fraction) {
	return cardinality * CardinalityValue(MaxValue(0.0, MinValue(fraction, 1.0)));
}

class IntegerRangeEstimate {
public:
	explicit IntegerRangeEstimate(const BaseStatistics &statistics) : statistics(statistics) {
	}

	bool AddBound(ExpressionType comparison, const Value &constant) {
		if (constant.IsNull() || !constant.type().EqualsIncludingCollation(statistics.GetType()) ||
		    statistics.GetStatsType() != StatisticsType::NUMERIC_STATS || !NumericStats::HasMinMax(statistics)) {
			return false;
		}
		switch (constant.type().id()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::UBIGINT:
			break;
		default:
			return false;
		}
		if (!has_bounds) {
			lower = NumericStats::Min(statistics).GetValue<hugeint_t>();
			upper = NumericStats::Max(statistics).GetValue<hugeint_t>();
			if (lower > upper) {
				return false;
			}
			// Widen before endpoint arithmetic: a complete 64-bit interval has 2^64 values.
			count = upper - lower + 1;
			has_bounds = true;
		}
		auto value = constant.GetValue<hugeint_t>();
		switch (comparison) {
		case ExpressionType::COMPARE_LESSTHAN:
			upper = MinValue(upper, value - 1);
			break;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			upper = MinValue(upper, value);
			break;
		case ExpressionType::COMPARE_GREATERTHAN:
			lower = MaxValue(lower, value + 1);
			break;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			lower = MaxValue(lower, value);
			break;
		default:
			throw InternalException("Expected a range comparison");
		}
		return true;
	}

	optional<double> Fraction() const {
		if (!has_bounds) {
			return {};
		}
		auto matching = MaxValue(hugeint_t(0), upper - lower + 1);
		return Hugeint::Cast<double>(matching) / Hugeint::Cast<double>(count);
	}

private:
	const BaseStatistics &statistics;
	hugeint_t lower;
	hugeint_t upper;
	hugeint_t count;
	bool has_bounds = false;
};

static optional_ptr<const RelationColumnStats> FilterColumn(const Expression &expr,
                                                            const RelationColumnStatsLookup &columns,
                                                            const vector<ColumnBinding> &positional_bindings) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &ref = expr.Cast<BoundColumnRefExpression>();
		return ref.Depth() == 0 ? columns.Find(ref.Binding()) : nullptr;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto index = expr.Cast<BoundReferenceExpression>().Index();
		if (index < positional_bindings.size()) {
			return columns.Find(positional_bindings[index]);
		}
	}
	return nullptr;
}

//! Literal alternatives for one direct column; this is local to one filter, not retained statistics.
struct ConstantFilterValues {
public:
	bool Extract(const Expression &expression) {
		vector<reference<const Expression>> pending {expression};
		while (!pending.empty()) {
			auto &expr = pending.back().get();
			pending.pop_back();
			if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
				for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
					pending.emplace_back(*child);
				}
			} else if (expr.GetExpressionType() == ExpressionType::COMPARE_IN &&
			           expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
				auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
				if (children.size() < 2) {
					return false;
				}
				for (idx_t i = 1; i < children.size(); i++) {
					if (!Add(*children[0], *children[i])) {
						return false;
					}
				}
			} else if (BoundComparisonExpression::IsComparison(expr) &&
			           expr.GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
				auto &comparison = expr.Cast<BoundFunctionExpression>();
				auto &left = BoundComparisonExpression::Left(comparison);
				auto &right = BoundComparisonExpression::Right(comparison);
				if (ExpressionFilter::IsSimpleFilterColumnRef(left) ? !Add(left, right) : !Add(right, left)) {
					return false;
				}
			} else {
				return false;
			}
		}
		return column;
	}

	void ExcludeImpossibleValues(optional_ptr<const BaseStatistics> statistics) {
		if (!statistics || !statistics->GetType().EqualsIncludingCollation(column->GetReturnType())) {
			return;
		}
		if (!statistics->CanHaveNoNull()) {
			values.clear();
			return;
		}
		for (auto it = values.begin(); it != values.end();) {
			auto pruning = ExpressionFilter::CheckZonemapAgainstConstants(*statistics, ExpressionType::COMPARE_EQUAL,
			                                                              array_ptr<const Value>(&*it, 1));
			if (pruning == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
			    pruning == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
				it = values.erase(it);
			} else {
				++it;
			}
		}
	}

private:
	bool Add(const Expression &ref, const Expression &constant) {
		if (!ExpressionFilter::IsSimpleFilterColumnRef(ref) ||
		    constant.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
		    (ref.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		     ref.Cast<BoundColumnRefExpression>().Depth() != 0) ||
		    (column && !column->Equals(ref))) {
			return false;
		}
		auto &value = constant.Cast<BoundConstantExpression>().GetValue();
		if (!ref.GetReturnType().EqualsIncludingCollation(value.type()) ||
		    (value.type().id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(value.type()).empty())) {
			return false;
		}
		column = ref;
		if (!value.IsNull()) {
			values.insert(value);
		}
		return true;
	}

public:
	optional_ptr<const Expression> column;
	value_set_t values;
};

static FilterEstimate EstimateConstantFilterRows(CardinalityValue cardinality, const Expression &expression,
                                                 const RelationColumnStatsLookup &columns,
                                                 const vector<ColumnBinding> &positional_bindings,
                                                 optional_ptr<const BaseStatistics> scan_statistics) {
	ConstantFilterValues filter;
	if (!filter.Extract(expression)) {
		return {cardinality, false};
	}
	auto column = FilterColumn(*filter.column, columns, positional_bindings);
	if (!column) {
		return {cardinality, false};
	}
	filter.ExcludeImpossibleValues(scan_statistics ? scan_statistics : column->value_bounds.get());
	if (filter.values.empty()) {
		return {0, true, true};
	}
	if (!column->total_domain.CanEstimateCoverage()) {
		return {cardinality, false};
	}
	auto domain = MinValue(cardinality, column->current_domain.distinct_count);
	if (domain == 0) {
		return {cardinality, false};
	}
	auto fraction = MinValue(CardinalityValue(1), CardinalityValue(filter.values.size()) / domain);
	// Distinct counts do not describe literal frequencies; retain the existing fallback for selective lists.
	return {
	    MaxValue(cardinality * fraction, FilterFraction(cardinality, RelationStatisticsHelper::DEFAULT_SELECTIVITY)),
	    true};
}

static FilterEstimate EstimateNullCheckRows(CardinalityValue cardinality, const BoundOperatorExpression &expr,
                                            const RelationColumnStatsLookup &columns,
                                            const vector<ColumnBinding> &positional_bindings) {
	auto &children = expr.GetChildren();
	if (children.size() != 1 || !FilterColumn(*children[0], columns, positional_bindings)) {
		return {cardinality, false};
	}
	const auto selectivity = RelationStatisticsHelper::DEFAULT_SELECTIVITY;
	return {FilterFraction(cardinality, expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ? selectivity
	                                                                                                 : 1 - selectivity),
	        true};
}

static FilterEstimate EstimateEqualityRows(CardinalityValue cardinality, ExpressionType type,
                                           const RelationColumnStats &column, bool can_have_null) {
	const auto selectivity = RelationStatisticsHelper::DEFAULT_SELECTIVITY;
	bool equal = type == ExpressionType::COMPARE_EQUAL || type == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	if (cardinality == 0) {
		return {0, true};
	}
	if (!column.total_domain.CanEstimateCoverage()) {
		return {FilterFraction(cardinality, equal ? selectivity : 1 - selectivity), true};
	}
	auto domain = MinValue(cardinality, column.current_domain.distinct_count);
	if (domain == 0) {
		return {cardinality, false};
	}
	CardinalityValue null_rows(0);
	if (can_have_null &&
	    (type == ExpressionType::COMPARE_DISTINCT_FROM || type == ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
		null_rows = cardinality * CardinalityValue(selectivity);
	}
	auto fraction = MinValue(CardinalityValue(1), CardinalityValue(1) / domain);
	auto rows = (cardinality - null_rows) * (equal ? fraction : CardinalityValue(1) - fraction);
	if (type == ExpressionType::COMPARE_DISTINCT_FROM) {
		rows += null_rows;
	}
	// Retain the existing equality-filter ceiling independently of fractional join estimates.
	// Do not inflate a fractional input or materialize a scaled estimate outside double's range.
	if (equal && rows > 1) {
		auto value = rows.GetDouble();
		if (std::isfinite(value)) {
			auto rounded = std::ceil(value);
			if (rounded > value) {
				rows = MinValue(cardinality, CardinalityValue(rounded));
			}
		}
	}
	return {rows, true};
}

static FilterEstimate EstimateComparisonRows(CardinalityValue cardinality, const BoundFunctionExpression &comparison,
                                             const RelationColumnStatsLookup &columns,
                                             const vector<ColumnBinding> &positional_bindings,
                                             FilterPropagateResult pruning, optional_ptr<IntegerRangeEstimate> range,
                                             bool can_have_null) {
	const auto selectivity = RelationStatisticsHelper::DEFAULT_SELECTIVITY;
	auto &children = comparison.GetChildren();
	auto type = comparison.GetExpressionType();
	auto column = FilterColumn(*children[0], columns, positional_bindings);
	optional_ptr<const Expression> value = *children[1];
	if (!column) {
		column = FilterColumn(*children[1], columns, positional_bindings);
		value = *children[0];
		type = FlipComparisonExpression(type);
	}
	if (!column || (value->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT &&
	                value->GetExpressionClass() != ExpressionClass::BOUND_PARAMETER)) {
		return {cardinality, false};
	}
	if (value->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	    value->Cast<BoundConstantExpression>().GetValue().IsNull()) {
		if (type == ExpressionType::COMPARE_NOT_DISTINCT_FROM || type == ExpressionType::COMPARE_DISTINCT_FROM) {
			return {FilterFraction(cardinality,
			                       type == ExpressionType::COMPARE_NOT_DISTINCT_FROM ? selectivity : 1 - selectivity),
			        true};
		}
		return {0, true, true};
	}
	if (pruning == FilterPropagateResult::FILTER_TRUE_OR_NULL && type != ExpressionType::COMPARE_DISTINCT_FROM &&
	    type != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return {FilterFraction(cardinality, 1 - selectivity), true};
	}
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_DISTINCT_FROM:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return EstimateEqualityRows(cardinality, type, *column, can_have_null);
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		if (range && value->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		    range->AddBound(type, value->Cast<BoundConstantExpression>().GetValue())) {
			return {cardinality, true};
		}
		return {FilterFraction(cardinality, selectivity), true};
	default:
		return {cardinality, false};
	}
}

static FilterEstimate EstimateFilterRows(CardinalityValue cardinality, const Expression &expr,
                                         const RelationColumnStatsLookup &columns,
                                         const vector<ColumnBinding> &positional_bindings,
                                         optional_ptr<ClientContext> context = nullptr,
                                         optional_ptr<const BaseStatistics> scan_statistics = nullptr,
                                         optional_ptr<IntegerRangeEstimate> range = nullptr) {
	if (ExpressionFilter::IsRootOptionalExpression(expr)) {
		return {cardinality, true};
	}
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		FilterEstimate result {cardinality, true};
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			result.Combine(
			    EstimateFilterRows(cardinality, *child, columns, positional_bindings, context, scan_statistics, range));
		}
		return result;
	}
	auto pruning = FilterPropagateResult::NO_PRUNING_POSSIBLE;
	if (scan_statistics && !expr.HasParameter()) {
		pruning = ExpressionFilter::CheckRowStatistics(context, expr, *scan_statistics);
		if (pruning == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			return {cardinality, true};
		}
		if (pruning == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		    pruning == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
			return {0, true, true};
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT && expr.GetReturnType() == LogicalType::BOOLEAN) {
		auto &value = expr.Cast<BoundConstantExpression>().GetValue();
		auto empty = value.IsNull() || !BooleanValue::Get(value);
		return {empty ? CardinalityValue(0) : cardinality, true, empty};
	}
	// Preserve the existing scan-specific non-null NOT LIKE estimate.
	if (scan_statistics && expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    expr.Cast<BoundFunctionExpression>().Function().GetName() == "!~~" && !scan_statistics->CanHaveNull()) {
		return {FilterFraction(cardinality, 1 - RelationStatisticsHelper::DEFAULT_SELECTIVITY), true};
	}
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
	    expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) {
		return EstimateNullCheckRows(cardinality, expr.Cast<BoundOperatorExpression>(), columns, positional_bindings);
	}
	if (BoundComparisonExpression::IsComparison(expr)) {
		return EstimateComparisonRows(cardinality, expr.Cast<BoundFunctionExpression>(), columns, positional_bindings,
		                              pruning, range, !scan_statistics || scan_statistics->CanHaveNull());
	}
	if (expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
	    expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
		return EstimateConstantFilterRows(cardinality, expr, columns, positional_bindings, scan_statistics);
	}
	return {cardinality, false};
}

static void ApplyFilterEstimate(RelationStats &stats, const FilterEstimate &estimate) {
	if (estimate.proven_empty) {
		stats.max_cardinality = optional_idx(0);
	}
	RelationStatisticsHelper::ApplyCardinality(stats, estimate.EstimatedRows(stats.cardinality));
}

//! Whether a non-optional table filter can remove rows that the scan statistics do not already exclude.
static bool HasRowFilteringTableFilters(LogicalGet &get, ClientContext &context,
                                        const vector<BaseStatistics> &scan_statistics) {
	bool result = false;
	get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> columns) {
		if (result || ExpressionFilter::IsOptionalFilter(entry)) {
			return;
		}
		auto &filter = ExpressionFilter::GetExpressionFilter(entry, "HasRowFilteringTableFilters");
		if (columns.size() == 1 && filter.CheckStatistics(context, scan_statistics[columns[0].GetIndex()]) ==
		                               FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			return;
		}
		result = true;
	});
	return result;
}

static void ApplyFilterDomainCap(RelationColumnStats &column, optional_idx cap) {
	if (!cap.IsValid()) {
		return;
	}
	column.current_domain =
	    DistinctCount(MinValue(column.current_domain.distinct_count, CardinalityValue(cap.GetIndex())),
	                  DistinctCountSource::CARDINALITY);
	column.semi_anti_join_domain_evidence.TightenDomainBound(cap.GetIndex());
}

static void ApplyDirectFilterDomain(RelationStats &stats, const Expression &expression,
                                    optional<ColumnBinding> scan_binding,
                                    optional_ptr<const BaseStatistics> scan_statistics) {
	// Collect literals once, rather than once per output column.
	ConstantFilterValues filter;
	if ((expression.GetExpressionType() == ExpressionType::COMPARE_IN ||
	     expression.GetExpressionType() == ExpressionType::CONJUNCTION_OR) &&
	    filter.Extract(expression)) {
		if (!scan_binding && filter.column->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return;
		}
		auto binding = scan_binding ? *scan_binding : filter.column->Cast<BoundColumnRefExpression>().Binding();
		auto index = stats.FindColumn(binding);
		if (index.IsValid()) {
			auto &column = stats.columns[index.GetIndex()];
			filter.ExcludeImpossibleValues(scan_statistics ? scan_statistics : column.value_bounds.get());
			ApplyFilterDomainCap(column, optional_idx(filter.values.size()));
		}
		return;
	}
	// A conservative bound admits more expressions than a finite row estimate, including bounded conjunctions.
	for (auto &column : stats.columns) {
		if (scan_binding && column.binding != *scan_binding) {
			continue;
		}
		auto bound = column.semi_anti_join_domain_evidence.GetDomainBound();
		ApplyFilterDomainCap(column, RelationStatisticsHelper::EstimateDirectFilterDomain(
		                                 expression, scan_binding ? optional<ColumnBinding>() : column.binding,
		                                 bound.IsValid() ? bound.GetIndex() : NumericLimits<idx_t>::Maximum()));
	}
}

static void ApplyDirectFilterDomains(RelationStats &stats, const Expression &expression,
                                     optional<ColumnBinding> scan_binding = {},
                                     optional_ptr<const BaseStatistics> scan_statistics = nullptr) {
	if (expression.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
		ApplyDirectFilterDomain(stats, expression, scan_binding, scan_statistics);
		return;
	}
	vector<reference<const Expression>> pending {expression};
	while (!pending.empty()) {
		auto &expr = pending.back().get();
		pending.pop_back();
		if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
				pending.emplace_back(*child);
			}
		} else {
			ApplyDirectFilterDomain(stats, expr, scan_binding, scan_statistics);
		}
	}
}

//===--------------------------------------------------------------------===//
// Zonemap bound
//===--------------------------------------------------------------------===//
//! An upper bound on the rows that a scan of a DuckDB table returns: the rows of the row groups whose zonemaps
//! can satisfy every table filter of the scan. A row group that cannot be skipped counts whole.
//! Returns an invalid index if the bound is not below the estimate that the scan already has.
static optional_idx ZonemapFilterBound(LogicalGet &get, ClientContext &context, CardinalityValue estimate) {
	//! The work per plan is limited to the row groups of a table of this many row groups (2 billion rows at the
	//! default row group size). A larger table keeps its estimate: checking only some of its row groups would not
	//! give a bound, as the row groups that are not checked can hold all of the matching rows
	static constexpr idx_t ZONEMAP_MAX_ROW_GROUPS = 16384;

	auto table = get.GetTable();
	if (!table || !table->IsDuckTable() || !get.function.get_partition_stats) {
		return optional_idx();
	}
	vector<PartitionFilterStatistics> filters;
	get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> columns) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(entry, "ZonemapFilterBound");
		if (!ExpressionFilter::IsOptionalFilter(filter) && !filter.expr->HasParameter()) {
			filters.emplace_back(*filter.expr, get, columns);
		}
	});
	if (filters.empty()) {
		return optional_idx();
	}
	// the limit is checked before any row group is loaded or collected, and covers the row groups of the table
	// and the ones that the transaction has added
	auto &storage = table->Cast<DuckTableEntry>().GetStorage();
	if (storage.GetRowGroupCountWithoutLoading(context) > ZONEMAP_MAX_ROW_GROUPS) {
		return optional_idx();
	}

	GetPartitionStatsInput input(get.function, get.bind_data.get());
	auto partitions = get.function.get_partition_stats(context, input);
	if (partitions.empty() || partitions.size() > ZONEMAP_MAX_ROW_GROUPS) {
		return optional_idx();
	}
	// the rows of the row groups that no filter skips
	idx_t matching_rows = 0;
	for (auto &partition : partitions) {
		bool skipped = false;
		for (auto &filter : filters) {
			if (!partition.partition_row_group) {
				break;
			}
			auto pruning = filter.CheckRows(context, *partition.partition_row_group,
			                                PartitionFilterStatistics::MinMaxPolicy::ALLOW_BOUNDS);
			if (pruning == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
			    pruning == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
				skipped = true;
				break;
			}
		}
		if (skipped) {
			continue;
		}
		if (!TryAddOperator::Operation(matching_rows, partition.count, matching_rows)) {
			return {};
		}
		if (matching_rows >= estimate) {
			// the bound only grows from here on: it cannot improve on the estimate, so the remaining row groups
			// need not be read
			return optional_idx();
		}
	}
	return optional_idx(matching_rows);
}

unique_ptr<BaseStatistics> RelationStatisticsHelper::GetColumnStatistics(LogicalGet &get, ClientContext &context,
                                                                         const ColumnIndex &column_id) {
	if (!get.bind_data || (!get.function.statistics && !get.function.statistics_extended)) {
		return nullptr;
	}
	if (get.function.statistics_extended) {
		TableFunctionGetStatisticsInput input(get.bind_data.get(), column_id);
		return get.function.statistics_extended(context, input);
	}
	return get.function.statistics(context, get.bind_data.get(), column_id.GetPrimaryIndex());
}

RelationStats RelationStatisticsHelper::ExtractGetStats(LogicalGet &get, ClientContext &context) {
	return ExtractGetStats(get, context, get.EstimateSourceStatistics(context));
}

RelationStats RelationStatisticsHelper::ExtractGetStats(LogicalGet &get, ClientContext &context,
                                                        idx_t base_table_cardinality) {
	return ExtractGetStats(get, context, NodeStatistics(base_table_cardinality));
}

RelationStats RelationStatisticsHelper::ExtractGetStats(LogicalGet &get, ClientContext &context,
                                                        const NodeStatistics &source_stats) {
	D_ASSERT(source_stats.has_estimated_cardinality);
	get.estimated_rows_before_mapped_filters = optional_idx();
	if (get.table_filters.HasFilters()) {
		get.table_filters.Verify(get);
	}
	auto base_table_cardinality = source_stats.estimated_cardinality;
	RelationStats result;
	result.cardinality = base_table_cardinality;
	if (source_stats.has_max_cardinality) {
		result.max_cardinality = optional_idx(source_stats.max_cardinality);
	}
	result.row_retention = result.IsEmpty() ? 0 : 1;
	result.table_name = get.GetTable() ? get.GetTable()->name : Identifier(get.GetName());

	// Include hidden filter columns, and acquire each scanned column's provider statistics once.
	vector<BaseStatistics> scan_statistics;
	for (idx_t i = 0; i < MaxValue<idx_t>(1, get.GetColumnIds().size()); i++) {
		ColumnBinding binding(get.table_index, ProjectionIndex(i));
		ColumnIndex fallback_column(get.GetAnyColumn());
		auto column_id = get.GetColumnIds().empty() ? fallback_column : get.GetColumnIndex(binding);
		auto column_statistics = GetColumnStatistics(get, context, column_id);
		auto total_domain = column_statistics ? GetDistinctCountFromStats(*column_statistics, base_table_cardinality)
		                                      : DistinctCount(0, DistinctCountSource::CARDINALITY);
		if (total_domain.distinct_count == 0) {
			total_domain = DistinctCount(base_table_cardinality, DistinctCountSource::CARDINALITY);
		}
		result.columns.emplace_back(binding, total_domain,
		                            Identifier(get.GetName() + "." + get.GetColumnName(column_id)));
		if (column_statistics && column_statistics->GetType().EqualsIncludingCollation(get.GetColumnType(column_id))) {
			scan_statistics.push_back(std::move(*column_statistics));
			// kept so a projection above the scan can bound keys derived from this column
			result.columns.back().base_stats = make_shared_ptr<BaseStatistics>(scan_statistics.back().Copy());
		} else {
			scan_statistics.push_back(BaseStatistics::CreateUnknown(get.GetColumnType(column_id)));
		}
	}
	RelationColumnStatsLookup columns(result);
	FilterEstimate estimate {base_table_cardinality, true};
	bool can_skip_evaluation = true;
	get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex>) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(entry, "ExtractGetStats");
		if (!ExpressionFilter::IsPruningOnlyExpression(*filter.expr)) {
			can_skip_evaluation &= !filter.expr->CanThrow();
		}
	});
	for (auto &entry : get.table_filters.ColumnFilters()) {
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "ExtractGetStats");
		vector<ColumnBinding> bindings {ColumnBinding(get.table_index, entry.GetIndex())};
		D_ASSERT(filter.GetColumnIndexes().size() <= 1);
		auto &statistics = scan_statistics[entry.GetIndex().GetIndex()];
		IntegerRangeEstimate range(statistics);
		estimate.Combine(
		    EstimateFilterRows(base_table_cardinality, *filter.expr, columns, bindings, context, statistics, range));
		auto fraction = range.Fraction();
		if (fraction) {
			// Intersect same-column bounds before applying the default-selectivity floor.
			auto range_cardinality =
			    *fraction == 0 ? CardinalityValue(0)
			                   : FilterFraction(base_table_cardinality, MaxValue(DEFAULT_SELECTIVITY, *fraction));
			estimate.Combine({range_cardinality, true, *fraction == 0});
		}
	}
	auto apply_unary_domains = [&] {
		for (auto &entry : get.table_filters.ColumnFilters()) {
			if (ExpressionFilter::IsOptionalFilter(entry.Filter())) {
				continue;
			}
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "ExtractGetStats");
			ApplyDirectFilterDomains(result, *filter.expr, ColumnBinding(get.table_index, entry.GetIndex()),
			                         scan_statistics[entry.GetIndex().GetIndex()]);
		}
	};
	bool estimating_mapped_filters = false;
	for (const auto &entry : get.table_filters.GetMultiColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "ExtractGetStats");
		if (ExpressionFilter::IsOptionalFilter(filter)) {
			continue;
		}
		if (!estimating_mapped_filters) {
			// Mapped row filters run after the unary filters. Use the same input estimate a residual filter would see.
			estimate.proven_empty &= can_skip_evaluation;
			ApplyFilterEstimate(result, estimate);
			apply_unary_domains();
			get.estimated_rows_before_mapped_filters = result.GetCardinalityForPlan();
			estimate = {result.cardinality, true};
			estimating_mapped_filters = true;
		}
		vector<ColumnBinding> bindings;
		vector<optional_ptr<const BaseStatistics>> input_stats;
		for (auto column : filter.GetColumnIndexes()) {
			bindings.emplace_back(get.table_index, column);
			input_stats.push_back(scan_statistics[column.GetIndex()]);
		}
		auto truth = filter.expr->CanThrow() ? FilterPropagateResult::NO_PRUNING_POSSIBLE
		                                     : ExpressionFilter::CheckRowStatistics(context, *filter.expr, input_stats);
		if (truth == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
			continue;
		}
		if (truth == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		    truth == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
			estimate.Combine({0, true, true});
		} else {
			estimate.Combine(EstimateFilterRows(result.cardinality, *filter.expr, columns, bindings));
		}
	}
	if (get.table_filters.HasFilters()) {
		auto current_estimate = estimate.EstimatedRows(result.cardinality);
		// a sampled selectivity replaces the estimate of the table filters, unless no filter can remove rows
		if (!current_estimate.IsZero() && HasRowFilteringTableFilters(get, context, scan_statistics)) {
			auto sample_counts = SampleFilterPassCounts(context, get, {});
			if (sample_counts.evaluated_count > 0) {
				auto prior = (current_estimate / CardinalityValue(base_table_cardinality)).GetDouble();
				auto selectivity =
				    SampledSelectivity(sample_counts.passing_count, sample_counts.evaluated_count, prior);
				current_estimate = FilterFraction(base_table_cardinality, selectivity);
				estimate = {current_estimate, true};
			}
		}
		// the scan skips the row groups whose zonemaps cannot satisfy the filters: their rows bound the estimate
		// an estimate of at most one row cannot be improved
		if (can_skip_evaluation && current_estimate > 1) {
			auto zonemap_bound = ZonemapFilterBound(get, context, current_estimate);
			if (zonemap_bound.IsValid()) {
				estimate.Combine({zonemap_bound.GetIndex(), true, zonemap_bound.GetIndex() == 0});
			}
		}
	}
	estimate.proven_empty &= can_skip_evaluation;
	ApplyFilterEstimate(result, estimate);
	if (!estimating_mapped_filters) {
		apply_unary_domains();
	}
	for (const auto &entry : get.table_filters.GetMultiColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "ExtractGetStats");
		if (ExpressionFilter::IsOptionalFilter(filter)) {
			continue;
		}
		auto expression = filter.ToExpression(
		    get, array_ptr<const ProjectionIndex>(filter.GetColumnIndexes().data(), filter.GetColumnIndexes().size()));
		ApplyDirectFilterDomains(result, *expression);
	}
	vector<RelationColumnStats> output_columns;
	for (auto binding : get.GetColumnBindings()) {
		if (binding.table_index == get.table_index) {
			auto &column = result.columns[binding.column_index.GetIndex()];
			if (!column.value_bounds) {
				column.value_bounds =
				    make_shared_ptr<BaseStatistics>(std::move(scan_statistics[binding.column_index.GetIndex()]));
			}
			output_columns.push_back(column);
		}
	}
	result.columns = std::move(output_columns);
	result.stats_initialized = true;
	D_ASSERT(base_table_cardinality == 0 || base_table_cardinality >= result.cardinality);
	return result;
}

optional<RelationStats> RelationStatisticsHelper::ExtractFilterStats(LogicalFilter &filter,
                                                                     const RelationStats &child_stats) {
	return ExtractFilterStats(filter, child_stats, filter.expressions);
}

optional<RelationStats>
RelationStatisticsHelper::ExtractFilterStats(LogicalFilter &filter, const RelationStats &child_stats,
                                             const vector<unique_ptr<Expression>> &expressions) {
	return ExtractFilterStats(child_stats, expressions, filter.children[0]->GetColumnBindings(),
	                          filter.GetColumnBindings());
}

optional<RelationStats> RelationStatisticsHelper::ExtractFilterStats(const RelationStats &child_stats,
                                                                     const vector<unique_ptr<Expression>> &expressions,
                                                                     const vector<ColumnBinding> &input_bindings,
                                                                     const vector<ColumnBinding> &output_bindings) {
	auto conditioned = ConditionFilterStats(child_stats, expressions, input_bindings);
	return ProjectOutputStats(conditioned, output_bindings);
}

static const Expression &GetFilterExpression(const unique_ptr<Expression> &expression) {
	return *expression;
}

static const Expression &GetFilterExpression(reference<const Expression> expression) {
	return expression.get();
}

template <class T>
static RelationStats ConditionFilterStatsInternal(const RelationStats &child_stats, const vector<T> &expressions,
                                                  const vector<ColumnBinding> &bindings) {
	auto result = child_stats;
	RelationColumnStatsLookup columns(child_stats);
	FilterEstimate estimate {child_stats.cardinality, true};
	for (auto &expression : expressions) {
		estimate.Combine(
		    EstimateFilterRows(child_stats.cardinality, GetFilterExpression(expression), columns, bindings));
	}
	ApplyFilterEstimate(result, estimate);
	for (auto &expression : expressions) {
		ApplyDirectFilterDomains(result, GetFilterExpression(expression));
	}
	return result;
}

void RelationStatisticsHelper::ApplySampledFilterSelectivity(ClientContext &context, LogicalFilter &filter,
                                                             const RelationStats &child_stats, RelationStats &result) {
	if (child_stats.cardinality.IsZero() || result.cardinality.IsZero()) {
		return;
	}
	auto prior = (result.cardinality / child_stats.cardinality).GetDouble();
	auto selectivity = SampleFilterSelectivity(context, filter, prior);
	if (selectivity) {
		ApplyCardinality(result, FilterFraction(child_stats.cardinality, *selectivity));
	}
}

RelationStats RelationStatisticsHelper::ConditionFilterStats(const RelationStats &child_stats,
                                                             const vector<unique_ptr<Expression>> &expressions,
                                                             const vector<ColumnBinding> &bindings) {
	return ConditionFilterStatsInternal(child_stats, expressions, bindings);
}

RelationStats RelationStatisticsHelper::ConditionFilterStats(const RelationStats &child_stats,
                                                             const vector<reference<const Expression>> &expressions,
                                                             const vector<ColumnBinding> &bindings) {
	return ConditionFilterStatsInternal(child_stats, expressions, bindings);
}

RelationStats RelationStatisticsHelper::ExtractDelimGetStats(LogicalDelimGet &delim_get, ClientContext &context) {
	RelationStats result;
	result.table_name = Identifier(delim_get.GetName());
	result.cardinality = delim_get.EstimateCardinality(context);
	result.stats_initialized = true;
	for (auto &binding : delim_get.GetColumnBindings()) {
		result.columns.emplace_back(binding, DistinctCount(1, DistinctCountSource::CARDINALITY),
		                            Identifier(StringUtil::Format("column%llu", binding.column_index.GetIndex())));
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(delim_get.GetColumnBindings());
	return result;
}

RelationStats RelationStatisticsHelper::ExtractDummyScanStats(LogicalDummyScan &dummy_scan, ClientContext &context) {
	RelationStats result;
	result.cardinality = dummy_scan.EstimateCardinality(context);
	result.max_cardinality = optional_idx(1);
	result.table_name = "dummy scan";
	result.stats_initialized = true;
	for (auto &binding : dummy_scan.GetColumnBindings()) {
		result.columns.emplace_back(binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
		                            Identifier("dummy_scan_column"));
	}
	result.Verify(dummy_scan.GetColumnBindings());
	return result;
}

RelationStats RelationStatisticsHelper::ExtractExpressionGetStats(LogicalExpressionGet &expression_get,
                                                                  ClientContext &context) {
	RelationStats result;
	result.cardinality = expression_get.EstimateCardinality(context);
	if (expression_get.children.size() == 1 &&
	    expression_get.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
		result.max_cardinality = optional_idx(expression_get.expressions.size());
	}
	result.table_name = "expression_get";
	result.stats_initialized = true;
	for (auto &binding : expression_get.GetColumnBindings()) {
		result.columns.emplace_back(binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
		                            Identifier("expression_get_column"));
		if (expression_get.children.size() == 1 &&
		    expression_get.children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
			result.columns.back().semi_anti_join_domain_evidence.TightenDomainBound(expression_get.expressions.size());
		}
	}
	result.Verify(expression_get.GetColumnBindings());
	return result;
}

RelationStats RelationStatisticsHelper::ExtractColumnDataGetStats(LogicalColumnDataGet &column_data_get,
                                                                  ClientContext &) {
	RelationStats result;
	result.cardinality = column_data_get.collection->Count();
	// Borrowed or shared collections can be populated after planning.
	if (column_data_get.collection.get_owned_unique()) {
		result.max_cardinality = optional_idx(column_data_get.collection->Count());
	}
	result.table_name = Identifier(column_data_get.GetName());
	result.stats_initialized = true;
	for (auto &binding : column_data_get.GetColumnBindings()) {
		result.columns.emplace_back(binding, DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
		                            Identifier("column_data"));
		if (column_data_get.collection.get_owned_unique()) {
			result.columns.back().semi_anti_join_domain_evidence.TightenDomainBound(
			    column_data_get.collection->Count());
		}
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(column_data_get.GetColumnBindings());
	return result;
}

} // namespace duckdb
