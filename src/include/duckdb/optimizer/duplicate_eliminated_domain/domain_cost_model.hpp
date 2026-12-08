//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_cost_model.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"

namespace duckdb {

class DomainRestriction;
class DomainAnalysis;

enum class RestrictionAction { KEEP, INSERT, REPLACE, REMOVE };
enum class RecoveryAction { KEEP, REMOVE };
enum class DomainKeyContainment { EXACT, SUPERSET };

struct DomainChoice {
public:
	void Consider(const DomainChoice &candidate) {
		if (candidate.savings > savings || (IsKeep() && candidate.savings == savings && !candidate.IsKeep())) {
			*this = candidate;
		}
	}

	bool IsKeep() const {
		return restriction == RestrictionAction::KEEP && recovery == RecoveryAction::KEEP;
	}

public:
	//! Independent restriction/recovery actions and their combined savings.
	RestrictionAction restriction = RestrictionAction::KEEP;
	RecoveryAction recovery = RecoveryAction::KEEP;
	double savings = 0;
};

struct ReleasedDomainWork {
public:
	//! Producers proven to stop when a choice is applied.
	optional_ptr<LogicalOperator> production;
	optional_ptr<LogicalOperator> source;
};

//! Compare alternatives using the same statistics source and domain-production costs.
//! Decisions borrow one published analysis state; application invalidates affected facts.
class DomainCostModel {
public:
	DomainCostModel(DomainAnalysis &analysis, LogicalAggregate &aggregate, double key_input_rows = 0,
	                double source_read_write_work = 0);

public:
	static double EstimateDomainProductionWork(double rows, double distinct_rows);
	DomainChoice ChooseInsertion(LogicalComparisonJoin &restriction, const RelationStats &keys);
	static double ExistenceBaseWork(JoinType type, const RelationStats &base, const RelationStats &domain,
	                                const vector<pair<idx_t, idx_t>> &keys, double filter_work,
	                                double indexed_scan_work);
	static DomainChoice ChooseExistence(const RelationStats &outer, const RelationStats &domain, double expression_work,
	                                    double added_base_work, double released_work);
	//! Compare existing restrictions, optionally with a proven replacement domain.
	DomainChoice ChooseRestriction(const DomainRestriction &existing);
	DomainChoice ChooseRestriction(const DomainRestriction &existing, LogicalAggregate &domain,
	                               const RelationStats &keys, DomainKeyContainment containment);
	//! Price only producers that the caller has proven will stop.
	static double EstimateReleasedWork(const DomainAnalysis &analysis, ReleasedDomainWork released);
	void SetReleasedWork(const ReleasedDomainWork &released);
	static double RecoverySavings(double outer_rows, const RelationStats &domain, double expression_work,
	                              idx_t single_row_joins, double released_work);

private:
	struct RestrictionCost;
	optional<RestrictionCost> CostRestriction(const DomainRestriction &existing);
	DomainChoice ChooseReplacement(const DomainRestriction &existing, RestrictionCost &cost, LogicalAggregate &domain,
	                               const RelationStats &keys, DomainKeyContainment containment);
	void ConsiderRemoval(const DomainRestriction &existing, RestrictionCost &cost, DomainChoice &choice);
	static void ConsiderRestrictionWork(RestrictionCost &cost, double work, RestrictionAction action,
	                                    DomainChoice &choice);
	static bool IsCheaper(double candidate, double original);
	static double EstimateSemiJoinWork(double input_rows, double output_rows, double key_rows);
	static double EstimateRecoveryDomainRows(const RelationStats &domain);
	static double EstimateRecoveryRowWork(double expression_work, idx_t single_row_joins);
	double EstimateAggregateWork(double input_rows, double group_count) const;
	double EstimateAggregateWork(LogicalOperator &input_op, const RelationStats &input,
	                             const vector<ColumnBinding> &group_bindings) const;
	optional<TupleDomainRestrictionEstimate> EstimateRestriction(const DomainRestriction &existing,
	                                                             const RelationStats &input, const RelationStats &keys);

private:
	//! One aggregate consumer borrows current analysis and its estimator caches.
	DomainAnalysis &analysis;
	RelationStatsExtractor &extractor;
	LogicalAggregate &aggregate;

	//! Added producer work and credit for producers that stop.
	double key_input_rows = 0;
	double source_read_write_work = 0;
	double released_work = 0;

	//! Hash-row work calibration shared by all domain choices.
	static constexpr double DOMAIN_INPUT_WORK = 2;
	static constexpr double DOMAIN_STARTUP_WORK = 3;
	static constexpr double RELEASED_WORK_SCALE = 0.3;
	static constexpr double EXPRESSION_WORK_PER_HASH_ROW = 64;
	static constexpr double SINGLE_ROW_JOIN_WORK = 0.3;
	static constexpr double COST_TOLERANCE = 32;
};

} // namespace duckdb
