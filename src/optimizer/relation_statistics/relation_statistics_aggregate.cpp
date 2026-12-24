#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/list.hpp"
#include "duckdb/planner/operator/list.hpp"
#include "duckdb/storage/statistics/list_stats.hpp"

namespace duckdb {

static optional_ptr<const RelationColumnStats> GetSelectedValueStats(const Expression &expression,
                                                                     const RelationColumnStatsLookup &child_columns) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
		return nullptr;
	}
	const auto &aggregate = expression.Cast<BoundAggregateExpression>();
	if (aggregate.StateExportMode() != AggregateStateExportMode::NONE || aggregate.GetChildren().size() != 1 ||
	    !IsFirstLastOrAnyValue(aggregate.Function())) {
		return nullptr;
	}
	// The selected value has a known domain only for a direct, type-preserving column reference.
	const auto &argument = *aggregate.GetChildren()[0];
	if (argument.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    !argument.GetReturnType().EqualsIncludingCollation(aggregate.GetReturnType())) {
		return nullptr;
	}
	return child_columns.Find(argument.Cast<BoundColumnRefExpression>().Binding());
}

//! The groups of a set. The count of a key that merges values is only an upper bound, so it counts only next to other
//! keys that merge values
static CardinalityValue EstimateSetCardinality(const LogicalAggregate &aggregate, const vector<ExpressionDomain> &keys,
                                               const vector<idx_t> &group_indexes, const RelationStats &input_stats,
                                               const column_binding_map_t<idx_t> &positions,
                                               RelationStatsExtractor &extractor) {
	auto input_cardinality = input_stats.cardinality;
	bool has_column_group = false;
	bool has_computed_key = false;
	bool keeps_values = false;
	for (auto group_idx : group_indexes) {
		const auto &group = *aggregate.groups[group_idx];
		auto is_column = group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
		has_column_group = has_column_group || is_column;
		has_computed_key = has_computed_key || !is_column;
		keeps_values = keeps_values || (!group.IsFoldable() && keys[group_idx].keeps_input_values);
	}
	vector<DistinctCount> counts;
	counts.reserve(group_indexes.size());
	// keys that keep the values of one column vary together, so the column counts once, with the tightest count (plain
	// keys of a set read distinct columns)
	vector<pair<ColumnBinding, idx_t>> column_counts;
	// the input columns of the counted keys, whose group estimate also sees columns a join makes equal
	vector<idx_t> counted_columns;
	// the input columns of every key, a cap when each non-constant key has one
	vector<idx_t> key_columns;
	bool every_key_has_column = has_computed_key;
	for (idx_t i = 0; has_computed_key && i < group_indexes.size(); i++) {
		auto group_idx = group_indexes[i];
		auto &key = keys[group_idx];
		if (aggregate.groups[group_idx]->IsFoldable()) {
			continue;
		}
		auto position = key.input_column ? positions.find(key.input_column->binding) : positions.end();
		if (position == positions.end()) {
			every_key_has_column = false;
			break;
		}
		if (std::find(key_columns.begin(), key_columns.end(), position->second) == key_columns.end()) {
			key_columns.push_back(position->second);
		}
	}
	bool missing_known_domain = false;
	for (auto group_idx : group_indexes) {
		auto &key = keys[group_idx];
		if (!key.has_known_domain || (keeps_values && !key.keeps_input_values)) {
			missing_known_domain = true;
			continue;
		}
		auto count = key.group_count;
		if (count.distinct_count.IsZero()) {
			count.distinct_count = CardinalityValue(1);
		}
		if (key.input_column && has_computed_key) {
			auto position = positions.find(key.input_column->binding);
			if (position != positions.end() &&
			    std::find(counted_columns.begin(), counted_columns.end(), position->second) == counted_columns.end()) {
				counted_columns.push_back(position->second);
			}
		}
		if (key.input_column && key.keeps_input_values && has_computed_key) {
			auto &source = key.input_column->binding;
			auto entry =
			    std::find_if(column_counts.begin(), column_counts.end(),
			                 [&](const pair<ColumnBinding, idx_t> &counted) { return counted.first == source; });
			if (entry != column_counts.end()) {
				auto &counted = counts[entry->second];
				if (count.distinct_count < counted.distinct_count) {
					counted = count;
				}
				continue;
			}
			column_counts.emplace_back(source, counts.size());
		}
		counts.push_back(count);
	}
	auto estimate = RelationStatisticsHelper::EstimateDistinctCardinality(counts, input_cardinality);
	// the counted keys read every key's columns, so one group estimate serves both caps below
	auto counted_every_column =
	    counted_columns.size() == key_columns.size() &&
	    std::all_of(key_columns.begin(), key_columns.end(), [&](idx_t column) {
		    return std::find(counted_columns.begin(), counted_columns.end(), column) != counted_columns.end();
	    });
	optional<CardinalityValue> counted_cap;
	// computed keys cannot produce more groups than the input columns they are computed from
	if (has_computed_key && !counted_columns.empty() && aggregate.children.size() == 1) {
		counted_cap = RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], input_stats,
		                                                                 std::move(counted_columns), extractor);
		estimate = MinValue(estimate, *counted_cap);
	}
	// without a count or a plain key, the half-input fallback is the floor
	if (missing_known_domain && !has_column_group) {
		estimate = MaxValue(estimate, input_cardinality / 2);
	}
	// keys that all merge values keep it as their upper bound, as each one does alone
	if (!keeps_values) {
		estimate = MinValue(estimate, MaxValue(input_cardinality / 2, CardinalityValue(1)));
	}
	// and no key produces more groups than the input columns it is computed from
	if (has_computed_key && every_key_has_column && !key_columns.empty() && aggregate.children.size() == 1) {
		auto cap = counted_cap && counted_every_column
		               ? *counted_cap
		               : RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], input_stats,
		                                                                    std::move(key_columns), extractor);
		estimate = MinValue(estimate, cap);
	}
	return estimate;
}

static optional<RelationStats> ExtractAggregationStatsInternal(LogicalAggregate &aggregate,
                                                               const RelationStats &child_stats,
                                                               RelationStatsExtractor &extractor) {
	RelationColumnStatsLookup child_columns(child_stats);
	RelationProperties properties(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, extractor.GetContext(),
	                              &extractor.GetCTEScope());
	auto bindings = aggregate.GetColumnBindings();
	vector<ExpressionDomain> group_keys;
	group_keys.reserve(aggregate.groups.size());
	bool column_ref_groups = true;
	for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
		auto &group = *aggregate.groups[group_idx];
		auto domain = RelationStatisticsHelper::ExtractGroupKeyDomain(group, child_columns, child_stats.cardinality,
		                                                              extractor.GetContext());
		if (!domain) {
			return {};
		}
		group_keys.push_back(std::move(*domain));
		column_ref_groups = column_ref_groups && group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
	}
	column_binding_map_t<idx_t> positions;
	for (idx_t index = 0; index < child_stats.columns.size(); index++) {
		positions.emplace(child_stats.columns[index].binding, index);
	}
	// groups of the single set
	vector<idx_t> single_set_groups;
	const auto has_multiple_grouping_sets = aggregate.grouping_sets.size() > 1;
	CardinalityValue grouping_sets_cardinality(0);
	vector<idx_t> set_groups;
	// An absent grouping-set list denotes the single set containing all groups.
	if (aggregate.grouping_sets.empty()) {
		for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
			single_set_groups.push_back(group_idx);
		}
	}
	for (auto &grouping_set : aggregate.grouping_sets) {
		column_binding_set_t set_keys;
		for (auto group_idx : grouping_set) {
			auto &group = aggregate.GetGroupExpression(group_idx);
			if (has_multiple_grouping_sets && group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				set_keys.insert(group.Cast<BoundColumnRefExpression>().Binding());
			}
		}
		set_groups.assign(grouping_set.begin(), grouping_set.end());
		if (has_multiple_grouping_sets) {
			// the empty set emits one row
			CardinalityValue set_cardinality(1);
			if (!grouping_set.empty()) {
				if (aggregate.children.size() == 1 && properties.IsDistinctOn(*aggregate.children[0], set_keys)) {
					set_cardinality = child_stats.cardinality;
				} else {
					set_cardinality =
					    EstimateSetCardinality(aggregate, group_keys, set_groups, child_stats, positions, extractor);
				}
			}
			grouping_sets_cardinality += set_cardinality;
		} else {
			single_set_groups = set_groups;
		}
	}

	RelationStats result;
	result.table_name = Identifier(aggregate.GetName());
	result.stats_initialized = true;
	if (aggregate.grouping_sets.empty()) {
		result.max_cardinality = aggregate.groups.empty() ? optional_idx(1) : child_stats.max_cardinality;
	} else {
		result.max_cardinality = optional_idx(0);
		for (auto &grouping_set : aggregate.grouping_sets) {
			result.max_cardinality = RelationStatisticsHelper::AddCardinalityBounds(
			    result.max_cardinality, grouping_set.empty() ? optional_idx(1) : child_stats.max_cardinality);
		}
	}
	auto preserves_group_evidence =
	    aggregate.grouping_sets.empty() ||
	    (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].size() == aggregate.groups.size());
	if (has_multiple_grouping_sets) {
		result.cardinality = grouping_sets_cardinality;
	} else if (preserves_group_evidence && !aggregate.groups.empty() && aggregate.children.size() == 1 &&
	           column_ref_groups) {
		vector<idx_t> groups;
		for (auto &group : aggregate.groups) {
			groups.push_back(positions.at(group->Cast<BoundColumnRefExpression>().Binding()));
		}
		result.cardinality = RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], child_stats,
		                                                                        std::move(groups), extractor);
	} else {
		result.cardinality = aggregate.groups.empty() ? 1
		                                              : EstimateSetCardinality(aggregate, group_keys, single_set_groups,
		                                                                       child_stats, positions, extractor);
	}
	bool has_unique_groups = false;
	if (preserves_group_evidence && !aggregate.groups.empty() && aggregate.children.size() == 1) {
		has_unique_groups = properties.IsDistinctOn(*aggregate.children[0], aggregate.groups);
		if (has_unique_groups) {
			result.cardinality = child_stats.cardinality;
		}
	}
	for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
		const auto &key = group_keys[group_idx];
		DistinctCount distinct_count(result.cardinality, DistinctCountSource::CARDINALITY);
		auto current_domain = distinct_count;
		SemiAntiJoinDomainEvidence semi_anti_join_domain_evidence;
		auto &group = *aggregate.groups[group_idx];
		optional_ptr<const BaseStatistics> list_stats;
		// a constant's single value is no join domain, a key that merges values has its input's count only as a bound,
		// and several grouping sets fill a computed key they leave out with NULL, which its input's domain leaves out
		auto is_column = group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
		if (key.has_known_domain && key.input_column && key.keeps_input_values &&
		    (is_column || preserves_group_evidence)) {
			distinct_count = key.total_domain;
			current_domain = key.current_domain;
		}
		if (preserves_group_evidence) {
			semi_anti_join_domain_evidence = key.semi_anti_join_domain_evidence;
			if (group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			    group.GetReturnType().id() == LogicalTypeId::LIST) {
				auto &child_column = *key.input_column;
				list_stats = child_column.list_stats ? child_column.list_stats.get() : child_column.base_stats.get();
			}
		}
		if (aggregate.groups.size() == 1 && preserves_group_evidence) {
			semi_anti_join_domain_evidence.MarkUnique();
		}
		// a name would render the group as SQL, which can cost more than running the query
		result.columns.emplace_back(bindings[result.columns.size()], distinct_count, current_domain, Identifier(),
		                            semi_anti_join_domain_evidence);
		if (list_stats && list_stats->GetStatsType() == StatisticsType::LIST_STATS) {
			auto stats = ListStats::CreateUnknown(group.GetReturnType());
			// Deduplication can change the total list length.
			ListStats::SetLengthBounds(stats, ListStats::MinListLength(*list_stats),
			                           ListStats::MaxListLength(*list_stats));
			if (!list_stats->CanHaveNull()) {
				stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
			}
			if (!list_stats->CanHaveNoNull()) {
				stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
			}
			result.columns.back().list_stats = make_shared_ptr<BaseStatistics>(std::move(stats));
		}
	}
	for (auto &expression : aggregate.expressions) {
		DistinctCount total_domain(result.cardinality, DistinctCountSource::CARDINALITY);
		DistinctCount current_domain = total_domain;
		bool forwards_input_domain = false;
		if (has_unique_groups && expression->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
			auto &bound_aggregate = expression->Cast<BoundAggregateExpression>();
			auto &agg_children = bound_aggregate.GetChildren();
			if (bound_aggregate.CanForwardSingletonInputDomain() && !bound_aggregate.GetFilter() &&
			    !agg_children.empty() && expression->GetReturnType() == agg_children[0]->GetReturnType() &&
			    agg_children[0]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				auto binding = agg_children[0]->Cast<BoundColumnRefExpression>().Binding();
				auto child_column = child_columns.Find(binding);
				if (child_column) {
					total_domain = child_column->total_domain;
					current_domain = child_column->current_domain;
					forwards_input_domain = true;
				}
			}
		}
		// A selector can bias which values survive. Only the total domain keeps the
		// source confidence; the common cardinality cap below bounds the current domain.
		if (!forwards_input_domain) {
			if (auto source = GetSelectedValueStats(*expression, child_columns)) {
				total_domain = source->total_domain;
				current_domain.distinct_count =
				    MinValue(source->current_domain.distinct_count, total_domain.distinct_count);
			}
		}
		result.columns.emplace_back(bindings[result.columns.size()], total_domain, current_domain, Identifier());
		if (expression->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			continue;
		}
		auto &bound_aggr = expression->Cast<BoundAggregateExpression>();
		auto &aggr_function = bound_aggr.Function();
		if (expression->GetReturnType().id() != LogicalTypeId::LIST || !aggr_function.HasStatisticsCallback() ||
		    !RelationStatisticsHelper::ExpressionTypesResolved(*expression)) {
			continue;
		}
		// invoke the aggregate's statistics callback with the extraction's cardinality estimate
		vector<BaseStatistics> callback_child_stats;
		for (auto &aggr_child : bound_aggr.GetChildren()) {
			optional_ptr<const RelationColumnStats> child_column;
			if (aggr_child->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				child_column = child_columns.Find(aggr_child->Cast<BoundColumnRefExpression>().Binding());
			}
			auto derived_stats =
			    RelationStatisticsHelper::DeriveListStats(*aggr_child, child_columns, extractor.GetContext());
			if (derived_stats) {
				callback_child_stats.push_back(derived_stats->Copy());
			} else {
				auto unknown_stats = BaseStatistics::CreateUnknown(aggr_child->GetReturnType());
				if (child_column && (child_column->total_domain.source == DistinctCountSource::HLL ||
				                     child_column->total_domain.source == DistinctCountSource::EXACT)) {
					// the input domain bounds the distinct list elements
					unknown_stats.SetDistinctCount(child_column->total_domain.distinct_count.GetIndex());
				}
				callback_child_stats.push_back(std::move(unknown_stats));
			}
		}
		auto input_cardinality = child_stats.GetCardinality();
		NodeStatistics node_stats(input_cardinality.GetIndex());
		// a shared copy: a callback that writes its bind data detaches it instead of mutating the plan
		auto callback_bind_data = bound_aggr.BindInfo();
		AggregateStatisticsInput callback_input(callback_bind_data, callback_child_stats, &node_stats);
		auto callback_stats = aggr_function.GetStatisticsCallback()(extractor.GetContext(), bound_aggr, callback_input);
		if (!callback_stats || callback_stats->GetStatsType() != StatisticsType::LIST_STATS) {
			continue;
		}
		auto element_count = ListStats::TotalListLength(*callback_stats);
		if (aggr_function.HasSingleValueIdentity()) {
			// identity aggregates forward one input value: the input total only describes
			// the output when a single row reaches a single group. A point estimate below one
			// does not establish that, so require the structural bound. An aggregate FILTER can
			// reject the row. The callback resets additive statistics, so restore the total
			// from the carried input statistics.
			element_count = optional_idx();
			auto &input_bound = child_stats.max_cardinality;
			if (input_bound.IsValid() && input_bound.GetIndex() <= 1 && !bound_aggr.GetFilter() &&
			    aggregate.grouping_sets.size() <= 1 && !callback_child_stats.empty() &&
			    callback_child_stats[0].GetStatsType() == StatisticsType::LIST_STATS) {
				element_count = ListStats::TotalListLength(callback_child_stats[0]);
			}
		}
		if (element_count.IsValid()) {
			if (aggr_function.HasSingleValueIdentity()) {
				// restored from the single-row input above: no adjustment
			} else {
				// assumed callback contract: the returned total counts one element per input row
				// (list/array_agg), so grouping-set replication and FILTER selectivity apply here
				CardinalityValue total(element_count.GetIndex());
				total *= CardinalityValue(MaxValue<idx_t>(aggregate.grouping_sets.size(), 1));
				if (bound_aggr.GetFilter()) {
					// an aggregate FILTER keeps only part of the input in the lists
					total *= CardinalityValue(RelationStatisticsHelper::DEFAULT_SELECTIVITY);
				}
				element_count = MaxValue<idx_t>(total.GetIndex(), 1);
			}
		}
		if (element_count.IsValid()) {
			auto length_data = ListStats::GetLengthData(*callback_stats);
			length_data.has_total_list_length = true;
			length_data.total_list_length = element_count.GetIndex();
			ListStats::SetLengthData(*callback_stats, length_data);
		} else if (callback_stats->GetStatsType() == StatisticsType::LIST_STATS) {
			// no reliable total for this column: keep the value statistics and length bounds
			ListStats::ResetTotalListLength(*callback_stats);
		}
		result.columns.back().list_stats = shared_ptr<BaseStatistics>(callback_stats.release());
	}
	for (idx_t grouping_idx = 0; grouping_idx < aggregate.grouping_functions.size(); grouping_idx++) {
		auto grouping_count =
		    MinValue(result.cardinality, CardinalityValue(MaxValue<idx_t>(aggregate.grouping_sets.size(), 1)));
		result.columns.emplace_back(bindings[result.columns.size()],
		                            DistinctCount(grouping_count, DistinctCountSource::CARDINALITY),
		                            Identifier("grouping"));
	}
	result.CapCurrentDomainsToCardinality();
	result.Verify(bindings);
	return result;
}

optional<RelationStats> RelationStatisticsHelper::ExtractAggregationStats(LogicalAggregate &aggregate,
                                                                          const RelationStats &child_stats,
                                                                          ClientContext &context) {
	RelationStatsExtractor extractor(context);
	return ExtractAggregationStatsInternal(aggregate, child_stats, extractor);
}

optional<RelationStats> RelationStatisticsHelper::ExtractAggregationStats(LogicalAggregate &aggregate,
                                                                          const RelationStats &child_stats,
                                                                          RelationStatsExtractor &extractor) {
	return ExtractAggregationStatsInternal(aggregate, child_stats, extractor);
}

} // namespace duckdb
