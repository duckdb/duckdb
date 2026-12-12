//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_recovery.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/optimizer/duplicate_eliminated_domain/domain_restriction.hpp"

namespace duckdb {

class BindingReplacementGraph;
class Optimizer;

//! A matched recovery borrows one join and its published bindings until Apply splices the plan.
class DomainRecovery {
private:
	DomainRecovery(DomainAnalysis &analysis, LogicalComparisonJoin &outer, LogicalComparisonJoin &domain_join,
	               vector<reference<LogicalOperator>> chain);

public:
	static optional<DomainRecovery> Match(DomainAnalysis &analysis, LogicalComparisonJoin &outer);
	DomainChoice Choose() const;
	void Apply(Optimizer &optimizer, unique_ptr<LogicalOperator> &op, const DomainChoice &choice,
	           BindingReplacementGraph &replacements);

private:
	bool MatchOuterKeys(const vector<ColumnBinding> &source_keys);
	void MatchAggregateRestriction();
	optional<double> RecoverySavings(const ReleasedDomainWork &released) const;
	unique_ptr<LogicalOperator> SpliceJoin(unique_ptr<LogicalOperator> &op, const BindingReplacementGraph &keys);
	void PassOuterColumns(vector<ColumnBinding> bindings, const BindingReplacementGraph &keys);

private:
	struct AggregateRestriction {
	public:
		//! An eligible restriction on the grouped input of the domain LEFT join.
		LogicalAggregate &aggregate;
		DomainRestriction input;
	};

	//! Row-preserving path from the outer join's RHS down to the domain LEFT join.
	DomainAnalysis &analysis;
	LogicalComparisonJoin &outer;
	LogicalComparisonJoin &domain_join;
	vector<reference<LogicalOperator>> chain;

	//! Shared CTE and outer column positions in domain output order.
	TableIndex source;
	vector<idx_t> demand_indices;

	//! A restriction can be removed independently or together with recovery.
	optional<AggregateRestriction> restriction;
};

} // namespace duckdb
