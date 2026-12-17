//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/cte_definition_scope.hpp"
#include "duckdb/optimizer/relation_properties.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics.hpp"
#include "duckdb/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

class ClientContext;
class LogicalCTERef;
class LogicalOperator;
class JoinOrderSourceStats;

using relation_stats_lookup_t = std::function<optional_ptr<const RelationStats>(LogicalOperator &)>;
using cte_stats_lookup_t = std::function<optional_ptr<const RelationStats>(TableIndex, const LogicalOperator &)>;

//! Cached estimates require unchanged operators and CTE definitions unless invalidated after rewriting them.
class RelationStatsExtractor {
public:
	explicit RelationStatsExtractor(ClientContext &context);
	RelationStatsExtractor(ClientContext &context, CTEDefinitionScope::lookup_t cte_lookup);
	RelationStatsExtractor(ClientContext &context, shared_ptr<const JoinOrderSourceStats> source_stats,
	                       CTEDefinitionScope::lookup_t cte_lookup = {}, cte_stats_lookup_t cte_stats_lookup = {});
	//! Extract reads caller-owned facts and leaves missing entries unknown.
	RelationStatsExtractor(ClientContext &context, relation_stats_lookup_t lookup,
	                       CTEDefinitionScope::lookup_t cte_lookup,
	                       optional_ptr<RelationProperties> properties = nullptr,
	                       CTEDefinitionScope::reference_lookup_t reference_lookup = {});

public:
	ClientContext &GetContext() const {
		return context;
	}

	optional_ptr<const RelationStats> Extract(LogicalOperator &op);
	//! Estimate a join region using this extractor's leaf statistics.
	optional<RelationStats> ExtractJoinStats(LogicalOperator &op);
	optional_ptr<LogicalOperator> GetCTEDefinition(const LogicalCTERef &cte_ref) const;
	const CTEDefinitionScope &GetCTEScope() const;
	//! Operator extraction counts and source capture apply to walking extractors.
	idx_t ExtractedOperatorCount() const;
	shared_ptr<const JoinOrderSourceStats> GetSourceStats(LogicalOperator &root);
	optional_ptr<RelationProperties> GetPublishedProperties() const {
		return lookup ? properties : nullptr;
	}
	//! Refine a grouping estimate using the domains of individual UNION arms.
	optional<CardinalityValue> EstimateUnionGroups(LogicalOperator &input, vector<idx_t> groups);
	//! Statistical tuple cap from one join input, including a possible all-NULL tuple; not a proven maximum.
	optional<CardinalityValue> EstimateGroupingSourceRows(LogicalOperator &input, vector<idx_t> groups);
	//! Distinct count of a complete grouping tuple reached through row-preserving duplication.
	optional<CardinalityValue> EstimatePreservedGroupDomain(LogicalOperator &input, vector<idx_t> groups);
	//! Discard a changed node and call for its affected ancestors before reusing this view.
	void Invalidate(LogicalOperator &op);

private:
	struct GroupHash {
	public:
		uint64_t operator()(const vector<idx_t> &groups) const;
	};

	enum class GroupEstimateState { ACTIVE, COMPLETE };

	struct GroupEstimate {
	public:
		//! Cardinality accumulated across inputs and whether any input supplied UNION evidence.
		optional<CardinalityValue> cardinality;
		bool has_union = false;

		//! Progress in the iterative grouping walk, including pending CTE definitions.
		GroupEstimateState state = GroupEstimateState::ACTIVE;
	};
	using group_input_t = pair<reference<LogicalOperator>, vector<idx_t>>;

private:
	enum class GroupSourceUse { GROUPING_BOUND, COMPLETE_DOMAIN };
	optional<CardinalityValue> EstimateGroupSource(LogicalOperator &input, vector<idx_t> groups, GroupSourceUse use);
	bool CanRefineUnionGroups(LogicalOperator &op);
	bool MapProjectionGroups(LogicalOperator &op, vector<idx_t> &groups);
	optional_idx MapJoinGroups(LogicalOperator &op, vector<idx_t> &groups);
	optional_ptr<LogicalOperator> GetGroupingCTEDefinition(const LogicalCTERef &ref);
	vector<group_input_t> PrepareGroupEstimate(LogicalOperator &op, vector<idx_t> groups, GroupEstimate &estimate);
	optional<RelationStats> ExtractInternal(LogicalOperator &op);
	optional<RelationStats> ExtractCTERef(LogicalCTERef &cte_ref);

private:
	//! Query context and caller-provided lookups for visible CTEs and published statistics.
	ClientContext &context;
	CTEDefinitionScope cte_scope;
	optional_ptr<const CTEDefinitionScope> local_cte_scope;
	relation_stats_lookup_t lookup;
	cte_stats_lookup_t cte_stats_lookup;

	//! Walking extraction caches successful, active and failed operators.
	reference_map_t<LogicalOperator, RelationStats> cache;
	reference_set_t<LogicalOperator> active_operators;
	reference_set_t<LogicalOperator> failed_operators;
	idx_t extracted_operator_count = 0;

	//! Source statistics captured during extraction or inherited from join ordering.
	shared_ptr<JoinOrderSourceStats> source_stats;
	shared_ptr<const JoinOrderSourceStats> inherited_source_stats;

	//! Caller-owned proofs retain their propagation policy and lifetime.
	optional_ptr<RelationProperties> properties;

	//! UNION grouping estimates by operator and key set, and their reusable input mappings.
	reference_map_t<LogicalOperator, unordered_map<vector<idx_t>, GroupEstimate, GroupHash>> group_estimates;
	reference_map_t<LogicalOperator, bool> union_group_inputs;
	ColumnBindingLayoutCache group_input_layouts {ColumnBindingLayout::DuplicatePosition::LAST};
	reference_map_t<LogicalOperator, vector<optional_idx>> projection_groups;
};

} // namespace duckdb
