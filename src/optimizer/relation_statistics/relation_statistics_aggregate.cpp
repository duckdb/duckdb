#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/optimizer/distinctness.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/list.hpp"
#include "duckdb/planner/operator/list.hpp"

namespace duckdb {

class GroupingColumnMapper {
public:
	explicit GroupingColumnMapper(LogicalOperator &child) {
		auto child_bindings = child.GetColumnBindings();
		child_indexes.reserve(child_bindings.size());
		for (idx_t i = 0; i < child_bindings.size(); i++) {
			child_indexes.emplace(child_bindings[i], i);
		}
	}

public:
	optional_idx GetChildIndex(LogicalOperator &projection, idx_t index) const {
		if (index >= projection.expressions.size()) {
			return {};
		}
		auto &expr = *projection.expressions[index];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return {};
		}
		auto &column = expr.Cast<BoundColumnRefExpression>();
		if (column.Depth() != 0) {
			return {};
		}
		return GetChildIndex(column.Binding());
	}

	optional_idx GetChildIndex(const ColumnBinding &binding) const {
		auto match = child_indexes.find(binding);
		if (match == child_indexes.end()) {
			return {};
		}
		return match->second;
	}

private:
	column_binding_map_t<idx_t> child_indexes;
};

static bool TryMapProjectionGroups(LogicalOperator &op, vector<idx_t> &groups) {
	GroupingColumnMapper mapper(*op.children[0]);
	vector<idx_t> mapped;
	mapped.reserve(groups.size());
	for (auto index : groups) {
		auto child_index = mapper.GetChildIndex(op, index);
		if (!child_index.IsValid()) {
			return false;
		}
		mapped.push_back(child_index.GetIndex());
	}
	groups = std::move(mapped);
	return true;
}

static optional<CardinalityValue> EstimateUnionGroups(LogicalOperator &input, vector<idx_t> groups,
                                                      CardinalityValue maximum, RelationStatsExtractor &extractor) {
	static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
	vector<pair<reference<LogicalOperator>, vector<idx_t>>> pending;
	unordered_map<TableIndex, reference<LogicalOperator>> local_definitions;
	pending.emplace_back(input, std::move(groups));
	idx_t visited = 0;
	CardinalityValue result(0);
	bool found_union = false;
	while (!pending.empty()) {
		if (visited++ == MAX_VISITED_OPERATORS) {
			// Abandon the whole refinement when shared CTE expansion exceeds the work budget.
			return {};
		}
		auto entry = std::move(pending.back());
		pending.pop_back();
		auto &op = entry.first.get();
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1 &&
		    TryMapProjectionGroups(op, entry.second)) {
			pending.emplace_back(*op.children[0], std::move(entry.second));
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			// An unresolved arm abandons the refinement.
			auto local = local_definitions.find(ref.cte_index);
			auto definition = local == local_definitions.end() ? extractor.GetCTEDefinition(ref) : local->second.get();
			if (!definition || definition->GetColumnBindings().size() != ref.chunk_types.size()) {
				return {};
			}
			pending.emplace_back(*definition, std::move(entry.second));
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			if (op.children.size() != 2) {
				return {};
			}
			local_definitions.emplace(op.Cast<LogicalMaterializedCTE>().table_index, *op.children[0]);
			pending.emplace_back(*op.children[1], std::move(entry.second));
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_UNION) {
			found_union = true;
			for (auto &child : op.children) {
				if (child->GetColumnBindings().size() != op.Cast<LogicalSetOperation>().column_count) {
					return {};
				}
				pending.emplace_back(*child, entry.second);
			}
			continue;
		}
		if (!found_union) {
			return {};
		}
		auto stats = extractor.Extract(op);
		if (!stats) {
			return {};
		}
		auto cardinality = stats->cardinality;
		auto estimate = MinValue(cardinality, CardinalityValue(1));
		for (auto index : entry.second) {
			if (index >= stats->columns.size()) {
				return {};
			}
			auto domain = stats->columns[index].current_domain.distinct_count;
			if (domain.IsZero()) {
				domain = CardinalityValue(1);
			}
			if (estimate > cardinality / domain) {
				estimate = cardinality;
				break;
			}
			estimate *= domain;
		}
		result += MinValue(estimate, maximum - result);
	}
	return result;
}

CardinalityValue RelationStatisticsHelper::EstimateGroupCardinality(LogicalOperator &input,
                                                                    const RelationStats &input_stats,
                                                                    vector<idx_t> groups,
                                                                    RelationStatsExtractor &extractor) {
	vector<DistinctCount> counts;
	for (auto index : groups) {
		auto count = input_stats.columns[index].current_domain;
		if (count.distinct_count.IsZero()) {
			count.distinct_count = CardinalityValue(1);
		}
		counts.push_back(count);
	}
	auto estimate = EstimateDistinctCardinality(counts, input_stats.cardinality);
	auto union_groups = EstimateUnionGroups(input, std::move(groups), input_stats.cardinality, extractor);
	if (union_groups) {
		// Per-arm domain products avoid inventing cross-arm combinations of grouping keys.
		estimate = MinValue(estimate, *union_groups);
	}
	return estimate;
}

struct GroupingAlias {
	idx_t group_index;
	optional_idx mapped_index;
};

static optional_ptr<LogicalOperator> TryMapJoinAliases(LogicalOperator &join, vector<GroupingAlias> &aliases) {
	auto bindings = join.GetColumnBindings();
	for (auto &child : join.children) {
		GroupingColumnMapper mapper(*child);
		vector<GroupingAlias> mapped;
		mapped.reserve(aliases.size());
		for (auto alias : aliases) {
			if (alias.mapped_index.IsValid()) {
				if (alias.mapped_index.GetIndex() >= bindings.size()) {
					return nullptr;
				}
				alias.mapped_index = mapper.GetChildIndex(bindings[alias.mapped_index.GetIndex()]);
				if (!alias.mapped_index.IsValid()) {
					break;
				}
			}
			mapped.push_back(alias);
		}
		if (mapped.size() == aliases.size()) {
			// Stay on one input: separate references to the same CTE are separate row streams.
			aliases = std::move(mapped);
			return child.get();
		}
	}
	return nullptr;
}

static void MergeGroupingAliases(vector<GroupingAlias> &aliases, const RelationStats &input_stats) {
	unordered_map<idx_t, idx_t> factors;
	factors.reserve(aliases.size());
	auto domain = [&](idx_t index) {
		auto count = input_stats.columns[index].current_domain.distinct_count;
		return count.IsZero() ? CardinalityValue(1) : count;
	};
	idx_t distinct_count = 0;
	for (auto &alias : aliases) {
		if (!alias.mapped_index.IsValid()) {
			aliases[distinct_count++] = alias;
			continue;
		}
		auto entry = factors.emplace(alias.mapped_index.GetIndex(), distinct_count);
		if (entry.second) {
			aliases[distinct_count++] = alias;
		} else {
			auto &existing = aliases[entry.first->second].group_index;
			if (domain(existing) > domain(alias.group_index)) {
				existing = alias.group_index;
			}
		}
	}
	aliases.resize(distinct_count);
}

static void DeduplicateGroupingAliases(LogicalOperator &input, const RelationStats &input_stats, vector<idx_t> &groups,
                                       RelationStatsExtractor &extractor) {
	if (groups.size() < 2) {
		return;
	}
	// Keep aliases proved along this row stream, even if traversal stops; retain the filtered input's domains.
	vector<GroupingAlias> aliases;
	aliases.reserve(groups.size());
	for (auto index : groups) {
		aliases.push_back({index, optional_idx(index)});
	}
	MergeGroupingAliases(aliases, input_stats);
	optional_ptr<LogicalOperator> current = input;
	unordered_map<TableIndex, reference<LogicalOperator>> local_definitions;
	static constexpr idx_t MAX_VISITED_OPERATORS = 1024;
	for (idx_t visited = 0; visited < MAX_VISITED_OPERATORS; visited++) {
		auto &op = *current;
		idx_t mapped_count = 0;
		for (auto &alias : aliases) {
			mapped_count += alias.mapped_index.IsValid();
		}
		if (mapped_count < 2) {
			break;
		}
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1) {
			GroupingColumnMapper mapper(*op.children[0]);
			for (auto &alias : aliases) {
				if (alias.mapped_index.IsValid()) {
					alias.mapped_index = mapper.GetChildIndex(op, alias.mapped_index.GetIndex());
				}
			}
			// Unresolved expressions remain independent; keep aliases proved before they became unresolved.
			MergeGroupingAliases(aliases, input_stats);
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto local = local_definitions.find(ref.cte_index);
			auto definition = local == local_definitions.end() ? extractor.GetCTEDefinition(ref) : local->second.get();
			if (definition && definition->GetColumnBindings().size() == ref.chunk_types.size()) {
				current = definition;
				continue;
			}
		}
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
			local_definitions.emplace(op.Cast<LogicalMaterializedCTE>().table_index, *op.children[0]);
			current = *op.children[1];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_FILTER && op.children.size() == 1) {
			auto &filter = op.Cast<LogicalFilter>();
			if (!filter.projection_map.empty()) {
				for (auto &alias : aliases) {
					if (alias.mapped_index.IsValid()) {
						alias.mapped_index = filter.projection_map[alias.mapped_index.GetIndex()].GetIndex();
					}
				}
				MergeGroupingAliases(aliases, input_stats);
			}
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_LIMIT && op.children.size() == 1) {
			current = *op.children[0];
			continue;
		}
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		    op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			auto child = TryMapJoinAliases(op, aliases);
			if (child) {
				MergeGroupingAliases(aliases, input_stats);
				current = child;
				continue;
			}
		}
		break;
	}
	groups.clear();
	for (auto &alias : aliases) {
		groups.push_back(alias.group_index);
	}
}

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

static optional<RelationStats> ExtractAggregationStatsInternal(LogicalAggregate &aggregate,
                                                               const RelationStats &child_stats,
                                                               RelationStatsExtractor &extractor) {
	RelationColumnStatsLookup child_columns(child_stats);
	vector<DistinctCount> cardinality_counts;
	auto add_group = [&](const Expression &group, vector<DistinctCount> &counts) {
		if (group.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return true;
		}
		auto column = child_columns.Find(group.Cast<BoundColumnRefExpression>().Binding());
		if (!column) {
			return false;
		}
		auto count = column->current_domain;
		if (count.distinct_count.IsZero()) {
			count.distinct_count = CardinalityValue(1);
		}
		counts.push_back(count);
		return true;
	};
	// An absent grouping-set list denotes the single set containing all groups.
	if (aggregate.grouping_sets.empty()) {
		for (auto &group : aggregate.groups) {
			if (!add_group(*group, cardinality_counts)) {
				return {};
			}
		}
	}
	for (auto &grouping_set : aggregate.grouping_sets) {
		vector<DistinctCount> set_counts;
		for (auto group_idx : grouping_set) {
			if (!add_group(aggregate.GetGroupExpression(group_idx), set_counts)) {
				return {};
			}
		}
		if (set_counts.size() > cardinality_counts.size()) {
			cardinality_counts = std::move(set_counts);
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
	auto bindings = aggregate.GetColumnBindings();
	auto preserves_group_evidence =
	    aggregate.grouping_sets.empty() ||
	    (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].size() == aggregate.groups.size());
	if (preserves_group_evidence && !aggregate.groups.empty() && aggregate.children.size() == 1 &&
	    cardinality_counts.size() == aggregate.groups.size()) {
		vector<idx_t> groups;
		for (auto &group : aggregate.groups) {
			groups.push_back(child_stats.FindColumn(group->Cast<BoundColumnRefExpression>().Binding()).GetIndex());
		}
		DeduplicateGroupingAliases(*aggregate.children[0], child_stats, groups, extractor);
		result.cardinality = RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], child_stats,
		                                                                        std::move(groups), extractor);
	} else {
		result.cardinality =
		    aggregate.groups.empty()
		        ? 1
		        : RelationStatisticsHelper::EstimateDistinctCardinality(cardinality_counts, child_stats.cardinality);
	}
	bool has_unique_groups = false;
	if (preserves_group_evidence && !aggregate.groups.empty() && aggregate.children.size() == 1) {
		Distinctness distinctness(DistinctnessPropagation::UNARY_OPERATORS_AND_JOINS, extractor.GetContext(),
		                          &extractor.GetCTEScope());
		has_unique_groups = distinctness.IsDistinctOn(*aggregate.children[0], aggregate.groups);
		if (has_unique_groups) {
			result.cardinality = child_stats.cardinality;
		}
	}
	for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
		auto &group = *aggregate.groups[group_idx];
		DistinctCount distinct_count(result.cardinality, DistinctCountSource::CARDINALITY);
		SemiAntiJoinDomainEvidence semi_anti_join_domain_evidence;
		if (group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto child_column = child_columns.Find(group.Cast<BoundColumnRefExpression>().Binding());
			if (!child_column) {
				return {};
			}
			distinct_count = child_column->total_domain;
			if (preserves_group_evidence) {
				semi_anti_join_domain_evidence = child_column->semi_anti_join_domain_evidence;
			}
		}
		auto current_domain = distinct_count;
		if (group.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			current_domain =
			    child_stats.GetColumnStats(group.Cast<BoundColumnRefExpression>().Binding())->current_domain;
		}
		if (aggregate.groups.size() == 1 && preserves_group_evidence) {
			semi_anti_join_domain_evidence.MarkUnique();
		}
		// a name would render the group as SQL, which can cost more than running the query
		result.columns.emplace_back(bindings[result.columns.size()], distinct_count, current_domain, Identifier(),
		                            semi_anti_join_domain_evidence);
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
