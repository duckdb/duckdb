//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_restriction.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_cost_model.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

//! A matched input restriction and the projections between it and its aggregate.
//! Borrows the plan for one decision. Removal may destroy the matched join.
class DomainRestriction {
public:
	DomainRestriction(DomainAnalysis &analysis, LogicalAggregate &aggregate, ExpressionType comparison);
	DomainRestriction(DomainAnalysis &analysis, LogicalAggregate &aggregate, const vector<ExpressionType> &comparisons);

public:
	optional_ptr<LogicalComparisonJoin> GetJoin() const {
		return join;
	}

	bool HasSimpleProjections() const;
	bool CanRemove() const;
	bool ContainsDemand(LogicalOperator &demand, const vector<idx_t> &demand_indices) const;
	const JoinCondition &GetCondition(idx_t key) const {
		return join->conditions[conditions[key]];
	}
	bool FiltersNullKey(idx_t key) const {
		return GetCondition(key).GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
		       consumer_comparisons[key] == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	}
	idx_t NullFilterCount() const {
		idx_t count = 0;
		for (idx_t key = 0; key < conditions.size(); key++) {
			count += FiltersNullKey(key);
		}
		return count;
	}
	void Replace(unique_ptr<LogicalAggregate> &domain);
	void Remove();

private:
	optional_ptr<LogicalComparisonJoin> Find(LogicalOperator &input, const vector<reference<const Expression>> &keys);

private:
	//! Matched operators remain borrowed until replacement or removal.
	LogicalAggregate &aggregate;
	DomainAnalysis &analysis;
	optional_ptr<LogicalComparisonJoin> join;
	vector<reference<LogicalProjection>> projections;

	//! Comparison order retains per-key NULL-filter requirements.
	vector<ExpressionType> consumer_comparisons;
	vector<idx_t> conditions;
};

} // namespace duckdb
