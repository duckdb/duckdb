//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/cte_definition_scope.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics.hpp"

namespace duckdb {

class ClientContext;
class LogicalCTERef;
class LogicalOperator;
class JoinOrderSourceStats;

//! Cached estimates require unchanged operators and CTE definitions; recreate the extractor after rewriting them.
class RelationStatsExtractor {
public:
	explicit RelationStatsExtractor(ClientContext &context);
	RelationStatsExtractor(ClientContext &context, CTEDefinitionScope::lookup_t cte_lookup);
	RelationStatsExtractor(ClientContext &context, shared_ptr<const JoinOrderSourceStats> source_stats,
	                       CTEDefinitionScope::lookup_t cte_lookup = {});

public:
	ClientContext &GetContext() const {
		return context;
	}

	optional_ptr<const RelationStats> Extract(LogicalOperator &op);
	optional_ptr<LogicalOperator> GetCTEDefinition(const LogicalCTERef &cte_ref) const;
	const CTEDefinitionScope &GetCTEScope() const;
	idx_t ExtractedOperatorCount() const;
	shared_ptr<const JoinOrderSourceStats> GetSourceStats(LogicalOperator &root);

private:
	optional<RelationStats> ExtractInternal(LogicalOperator &op);
	optional<RelationStats> ExtractJoinStats(LogicalOperator &op);
	optional<RelationStats> ExtractCTERef(LogicalCTERef &cte_ref);

private:
	ClientContext &context;
	CTEDefinitionScope cte_scope;
	optional_ptr<const CTEDefinitionScope> local_cte_scope;
	reference_map_t<LogicalOperator, RelationStats> cache;
	reference_set_t<LogicalOperator> active_operators;
	reference_set_t<LogicalOperator> failed_operators;
	idx_t extracted_operator_count = 0;
	shared_ptr<JoinOrderSourceStats> source_stats;
	//! A join-order caller has already captured all sources before rewriting the plan.
	shared_ptr<const JoinOrderSourceStats> inherited_source_stats;
};

} // namespace duckdb
