//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_aggregate.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/helper.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class DomainAnalysis;
class Expression;
class LogicalAggregate;
class LogicalOperator;

struct AggregateKeyMatch {
public:
	//! Complete grouping key, in the caller's key order.
	reference<LogicalAggregate> aggregate;
	vector<idx_t> group_indices;
};

struct DomainAggregate {
public:
	static bool HasSimpleGrouping(const LogicalAggregate &aggregate);
	static unique_ptr<Expression> GroupKey(const LogicalAggregate &domain);
	static optional<AggregateKeyMatch> Match(LogicalOperator &op, vector<idx_t> keys, const DomainAnalysis &analysis);
};

} // namespace duckdb
