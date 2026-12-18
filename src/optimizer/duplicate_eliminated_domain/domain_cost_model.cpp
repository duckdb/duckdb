#include "duckdb/optimizer/duplicate_eliminated_domain/domain_cost_model.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_aggregate.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_restriction.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"

#include <cmath>
#include <limits>

namespace duckdb {

double DomainCostModel::EstimateDomainProductionWork(double key_rows, double distinct_key_rows) {
	return DOMAIN_INPUT_WORK * key_rows + distinct_key_rows + DOMAIN_STARTUP_WORK;
}

DomainCostModel::DomainCostModel(DomainAnalysis &analysis_p, LogicalAggregate &aggregate_p, double key_input_rows_p,
                                 double source_read_write_work_p)
    : analysis(analysis_p), extractor(analysis_p.Statistics()), aggregate(aggregate_p),
      key_input_rows(key_input_rows_p), source_read_write_work(source_read_write_work_p) {
}

double DomainCostModel::ExistenceBaseWork(JoinType type, const RelationStats &base, const RelationStats &domain,
                                          const vector<pair<idx_t, idx_t>> &keys, double filter_work,
                                          double indexed_scan_work) {
	const auto base_rows = base.cardinality.GetDouble();
	const auto filter_cost = base_rows * EstimateRecoveryRowWork(filter_work, 0);
	if (type == JoinType::MARK) {
		return base_rows + filter_cost;
	}
	CardinalityValue fraction(1);
	for (auto &key : keys) {
		auto &probe = domain.columns[key.first];
		auto &build = base.columns[key.second];
		if (probe.total_domain.IsObserved() && build.total_domain.CanEstimateCoverage() &&
		    !build.total_domain.distinct_count.IsZero()) {
			fraction = MinValue(fraction, probe.current_domain.distinct_count / build.total_domain.distinct_count);
		}
	}
	// Both alternatives process the base. Charge separately for losing a selective access path.
	// Unknown membership supplies no scan discount; an index can still avoid the whole input.
	return MaxValue(indexed_scan_work, base_rows * (1.0 - fraction.GetDouble())) + filter_cost;
}

DomainChoice DomainCostModel::ChooseExistence(const RelationStats &outer, const RelationStats &domain,
                                              double expression_work, double added_base_work, double released_work) {
	const auto domain_rows = EstimateRecoveryDomainRows(domain);
	const auto expanded_rows = MaxValue(0.0, outer.cardinality.GetDouble() - domain_rows);
	const auto added = added_base_work + expanded_rows * EstimateRecoveryRowWork(expression_work, 0);
	const auto saved = domain_rows + released_work;
	if (!IsCheaper(added, saved)) {
		return {};
	}
	return {RestrictionAction::REMOVE, RecoveryAction::REMOVE, saved - added};
}

double DomainCostModel::EstimateReleasedWork(const DomainAnalysis &analysis, ReleasedDomainWork released) {
	// Discount producer work relative to the hash-row work removed from the consumer.
	auto production_work = released.production ? analysis.Estimate(*released.production).key_production_work : 0;
	double source_values = 0;
	if (released.source) {
		auto stats = analysis.Stats(*released.source);
		if (stats) {
			source_values = stats->cardinality.GetDouble() * static_cast<double>(stats->columns.size());
		}
	}
	return RELEASED_WORK_SCALE * (production_work + source_values);
}

void DomainCostModel::SetReleasedWork(const ReleasedDomainWork &released) {
	released_work = EstimateReleasedWork(analysis, released);
}

bool DomainCostModel::IsCheaper(double candidate, double original) {
	auto tolerance = COST_TOLERANCE * std::numeric_limits<double>::epsilon() * MaxValue(original, candidate);
	return std::isfinite(original) && std::isfinite(candidate) && original - candidate > tolerance;
}

double DomainCostModel::EstimateAggregateWork(double input_rows, double group_count) const {
	auto aggregate_work_per_row = static_cast<double>(aggregate.expressions.size()) + 1;
	return aggregate_work_per_row * input_rows + (aggregate_work_per_row + 1) * group_count;
}

double DomainCostModel::EstimateSemiJoinWork(double input_rows, double output_rows, double key_rows) {
	return key_rows + input_rows + output_rows;
}

double DomainCostModel::EstimateRecoveryDomainRows(const RelationStats &domain) {
	CardinalityValue distinct_count(0);
	for (auto &column : domain.columns) {
		// Key independence and range-based estimates can hide repeated tuples.
		if (column.total_domain.IsObserved()) {
			distinct_count = MaxValue(distinct_count, column.current_domain.distinct_count);
		}
	}
	return MinValue(distinct_count, domain.cardinality).GetDouble();
}

double DomainCostModel::EstimateRecoveryRowWork(double expression_work, idx_t single_row_joins) {
	// Scalar-expression scores and conditionless row processing are cheaper than hash-table row work.
	return expression_work / EXPRESSION_WORK_PER_HASH_ROW +
	       static_cast<double>(single_row_joins) * SINGLE_ROW_JOIN_WORK;
}

double DomainCostModel::RecoverySavings(double outer_rows, const RelationStats &domain, double expression_work,
                                        idx_t single_row_joins, double released_work) {
	auto domain_rows = EstimateRecoveryDomainRows(domain);
	auto saved_work = EstimateSemiJoinWork(domain_rows, domain_rows, domain_rows) + released_work;
	auto added_work =
	    MaxValue(0.0, outer_rows - domain_rows) * EstimateRecoveryRowWork(expression_work, single_row_joins);
	return std::isfinite(saved_work) && std::isfinite(added_work) ? saved_work - added_work
	                                                              : -std::numeric_limits<double>::infinity();
}

double DomainCostModel::EstimateAggregateWork(LogicalOperator &input_op, const RelationStats &input,
                                              const vector<ColumnBinding> &group_bindings) const {
	vector<idx_t> groups;
	for (auto &binding : group_bindings) {
		auto column = input.FindColumn(binding);
		if (!column.IsValid()) {
			return std::numeric_limits<double>::quiet_NaN();
		}
		groups.push_back(column.GetIndex());
	}
	auto group_count =
	    RelationStatisticsHelper::EstimateGroupCardinality(input_op, input, std::move(groups), extractor);
	return EstimateAggregateWork(input.cardinality.GetDouble(), group_count.GetDouble());
}

static optional<RelationStats> EstimateRestrictionStats(LogicalComparisonJoin &restriction, const RelationStats &input,
                                                        const RelationStats &keys) {
	auto estimate = RelationStatisticsHelper::EstimateSemiAntiJoinCardinality(restriction, input, keys);
	if (!estimate.used_domain_evidence) {
		return {};
	}
	auto restricted = input;
	RelationStatisticsHelper::ApplySemiAntiJoinStats(restriction, input, keys, restricted);
	return restricted;
}

optional<TupleDomainRestrictionEstimate> DomainCostModel::EstimateRestriction(const DomainRestriction &existing,
                                                                              const RelationStats &input,
                                                                              const RelationStats &keys) {
	auto &restriction = *existing.GetJoin();
	if (aggregate.groups.size() == 1) {
		auto restricted = EstimateRestrictionStats(restriction, input, keys);
		if (!restricted) {
			return {};
		}
		auto binding = existing.GetCondition(0).GetLHS().Cast<BoundColumnRefExpression>().Binding();
		auto column = restricted->FindColumn(binding);
		if (!column.IsValid()) {
			return {};
		}
		auto groups = RelationStatisticsHelper::EstimateGroupCardinality(*restriction.children[0], *restricted,
		                                                                 {column.GetIndex()}, extractor);
		return TupleDomainRestrictionEstimate {restricted->cardinality.GetDouble(), groups.GetDouble()};
	}
	return RelationStatisticsHelper::EstimateTupleDomainRestriction(restriction, input, keys, extractor);
}

DomainChoice DomainCostModel::ChooseInsertion(LogicalComparisonJoin &restriction, const RelationStats &keys) {
	auto input = extractor.Extract(*aggregate.children[0]);
	auto groups = extractor.Extract(aggregate);
	if (!input || !groups) {
		return {};
	}
	auto restricted = EstimateRestrictionStats(restriction, *input, keys);
	if (!restricted) {
		return {};
	}
	auto column = restricted->FindColumn(aggregate.groups[0]->Cast<BoundColumnRefExpression>().Binding());
	if (!column.IsValid()) {
		return {};
	}
	// A SEMI restriction preserves aliases and cannot add groups to the original input.
	auto group_count = RelationStatisticsHelper::EstimateGroupCardinality(*aggregate.children[0], *restricted,
	                                                                      {column.GetIndex()}, extractor);
	auto input_rows = input->cardinality.GetDouble();
	auto restricted_rows = restricted->cardinality.GetDouble();
	auto original_groups = groups->cardinality.GetDouble();
	auto restricted_groups = group_count.GetDouble();
	auto distinct_key_rows = keys.cardinality.GetDouble();
	// Cancel unchanged input/caller work and the consumer's identical output.
	auto canonical = EstimateAggregateWork(input_rows, original_groups);
	auto candidate = EstimateAggregateWork(restricted_rows, restricted_groups) +
	                 EstimateSemiJoinWork(input_rows, restricted_rows, distinct_key_rows) +
	                 EstimateDomainProductionWork(key_input_rows, distinct_key_rows) + source_read_write_work;
	return IsCheaper(candidate, canonical)
	           ? DomainChoice {RestrictionAction::INSERT, RecoveryAction::KEEP, canonical - candidate}
	           : DomainChoice();
}

struct DomainCostModel::RestrictionCost {
public:
	explicit RestrictionCost(const RelationStats &input_p) : input(input_p) {
	}

public:
	//! Existing restriction estimates and aggregate key correspondence.
	reference<const RelationStats> input;
	optional<TupleDomainRestrictionEstimate> restricted;
	vector<ColumnBinding> group_bindings;

	//! Baseline work against which all alternatives are compared.
	double input_rows = 0;
	double key_rows = 0;
	double producer_work = 0;
	double original_work = 0;

	//! Best alternative retains its work directly, avoiding cancellation through savings.
	double best_work = 0;
};

optional<DomainCostModel::RestrictionCost> DomainCostModel::CostRestriction(const DomainRestriction &existing) {
	auto &restriction = *existing.GetJoin();
	auto input = extractor.Extract(*restriction.children[0]);
	auto keys = extractor.Extract(*restriction.children[1]);
	if (!input || !keys) {
		return {};
	}
	RestrictionCost cost(*input);
	cost.restricted = EstimateRestriction(existing, *input, *keys);
	cost.input_rows = input->cardinality.GetDouble();
	cost.key_rows = keys->cardinality.GetDouble();
	cost.producer_work = analysis.Estimate(*restriction.children[1]).key_production_work;
	for (idx_t key = 0; key < aggregate.groups.size(); key++) {
		cost.group_bindings.push_back(existing.GetCondition(key).GetLHS().Cast<BoundColumnRefExpression>().Binding());
	}
	cost.original_work = cost.restricted
	                         ? EstimateAggregateWork(cost.restricted->rows, cost.restricted->groups) +
	                               EstimateSemiJoinWork(cost.input_rows, cost.restricted->rows, cost.key_rows) +
	                               cost.producer_work + released_work
	                         : std::numeric_limits<double>::quiet_NaN();
	cost.best_work = cost.original_work;
	return cost;
}

void DomainCostModel::ConsiderRestrictionWork(RestrictionCost &cost, double work, RestrictionAction action,
                                              DomainChoice &choice) {
	if (IsCheaper(work, cost.best_work)) {
		choice = {action, RecoveryAction::KEEP, cost.original_work - work};
		cost.best_work = work;
	}
}

DomainChoice DomainCostModel::ChooseReplacement(const DomainRestriction &existing, RestrictionCost &cost,
                                                LogicalAggregate &domain, const RelationStats &keys,
                                                DomainKeyContainment containment) {
	D_ASSERT(aggregate.groups.size() == 1);
	auto &condition = existing.GetCondition(0);
	LogicalComparisonJoin replacement(JoinType::SEMI);
	replacement.conditions.emplace_back(condition.GetLHS().Copy(), DomainAggregate::GroupKey(domain),
	                                    condition.GetComparisonType());
	auto restricted = EstimateRestrictionStats(replacement, cost.input, keys);
	auto key_rows = keys.cardinality.GetDouble();
	auto producer_work = EstimateDomainProductionWork(key_input_rows, key_rows) + source_read_write_work;
	auto key_work = key_rows + producer_work;
	if (!cost.restricted) {
		// Containment can price key production without making a selectivity assumption.
		auto old_work = cost.key_rows + cost.producer_work;
		return containment == DomainKeyContainment::EXACT && IsCheaper(key_work, old_work)
		           ? DomainChoice {RestrictionAction::REPLACE, RecoveryAction::KEEP, old_work - key_work}
		           : DomainChoice();
	}
	DomainChoice choice;
	if (restricted) {
		ConsiderRestrictionWork(
		    cost,
		    EstimateAggregateWork(*existing.GetJoin()->children[0], *restricted, cost.group_bindings) +
		        EstimateSemiJoinWork(cost.input_rows, restricted->cardinality.GetDouble(), key_rows) + producer_work,
		    RestrictionAction::REPLACE, choice);
	} else if (containment == DomainKeyContainment::EXACT) {
		ConsiderRestrictionWork(cost, cost.original_work - cost.key_rows - cost.producer_work + key_work,
		                        RestrictionAction::REPLACE, choice);
	}
	return choice;
}

void DomainCostModel::ConsiderRemoval(const DomainRestriction &existing, RestrictionCost &cost, DomainChoice &choice) {
	if (cost.restricted && existing.CanRemove()) {
		// Charge NULL filters without taking credit for rows they remove.
		ConsiderRestrictionWork(
		    cost,
		    EstimateAggregateWork(*existing.GetJoin()->children[0], cost.input, cost.group_bindings) +
		        static_cast<double>(existing.NullFilterCount()) * cost.input_rows,
		    RestrictionAction::REMOVE, choice);
	}
}

DomainChoice DomainCostModel::ChooseRestriction(const DomainRestriction &existing) {
	auto cost = CostRestriction(existing);
	DomainChoice choice;
	if (cost) {
		ConsiderRemoval(existing, *cost, choice);
	}
	return choice;
}

DomainChoice DomainCostModel::ChooseRestriction(const DomainRestriction &existing, LogicalAggregate &domain,
                                                const RelationStats &keys, DomainKeyContainment containment) {
	if (containment == DomainKeyContainment::SUPERSET && !existing.CanRemove()) {
		return {};
	}
	auto cost = CostRestriction(existing);
	if (!cost) {
		return {};
	}
	auto choice = ChooseReplacement(existing, *cost, domain, keys, containment);
	ConsiderRemoval(existing, *cost, choice);
	return choice;
}

} // namespace duckdb
