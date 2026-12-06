//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/duplicate_eliminated_domain/domain_analysis.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_key_lineage.hpp"
#include "duckdb/optimizer/duplicate_eliminated_domain/domain_scan_source.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_extractor.hpp"
#include "duckdb/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

class BaseStatistics;
class LogicalAggregate;
class LogicalCTE;
class LogicalCTERef;
class LogicalGet;
class LogicalMaterializedCTE;
class JoinFilterTargetCache;

enum class DomainSourceRows { DIRECT, COMPLETE, FILTERED };
enum class DomainProduction { INLINE, SHARED };

struct DomainDefinition {
public:
	DomainDefinition(LogicalAggregate &aggregate_p, DomainProduction production_p)
	    : aggregate(aggregate_p), production(production_p) {
	}

public:
	//! Validated duplicate elimination and how this input reads it.
	reference<LogicalAggregate> aggregate;
	DomainProduction production;
};

struct DomainInput {
public:
	bool HasAllSourceRows() const {
		return source_rows != DomainSourceRows::FILTERED;
	}
	bool IsDirectSource() const {
		return source_rows == DomainSourceRows::DIRECT;
	}
	bool IsInlineDomain() const {
		return domain && domain->production == DomainProduction::INLINE;
	}

public:
	//! Row provenance; COMPLETE also permits grouping or computed projections.
	optional_ptr<LogicalCTERef> row_source;
	DomainSourceRows source_rows = DomainSourceRows::COMPLETE;

	//! Reader identity, visibility, and ordering in the current CTE scope.
	optional_ptr<LogicalCTERef> single_reference;
	idx_t reference_count = 0;
	idx_t latest_source = 0;
	bool visible_references = true;
	bool shared_source = false;

	//! Recognized structures reachable through the supported operators.
	optional<DomainDefinition> domain;
	optional_ptr<LogicalAggregate> aggregate;
	optional_ptr<LogicalGet> closed_scan;

	//! Independent permissions for changing evaluation domains and readers.
	bool safe = false;
	bool repeatable = false;
	bool aggregate_can_expand = false;
	bool can_change_readers = false;

	//! A known fixed input population and a proven output cardinality bound.
	optional_idx fixed_rows;
	optional_idx maximum_rows;

	//! Work estimates used by restriction and recovery choices.
	double key_production_work = 0;
	double indexed_scan_work = 0;

	//! Bound repeated join estimation, including work within its physical leaves.
	idx_t estimation_nodes = 1;
	bool join_region = false;

	//! Published output snapshots, shared by estimates and binding lookups.
	shared_ptr<const RelationStats> stats;
	shared_ptr<const ColumnBindingLayout> layout;
};

//! Publishes current-plan facts and coordinates their invalidation.
class DomainAnalysis {
public:
	explicit DomainAnalysis(ClientContext &context);
	~DomainAnalysis();

public:
	//! CTE visibility and reader counts follow the optimizer's traversal.
	void Initialize(LogicalOperator &root);
	void EnterOperator(LogicalOperator &op);
	void EnterChild(LogicalOperator &op, idx_t child_index);
	void LeaveOperator(LogicalOperator &op);
	idx_t ReferenceCount(TableIndex index) const;
	bool ReadsEarlierSources(LogicalOperator &op, TableIndex source) const;
	optional_ptr<LogicalCTE> FindOwner(TableIndex index) const;
	optional_ptr<const LogicalMaterializedCTE> FindMaterializedOwner(TableIndex index) const;
	bool InRecursiveScope() const;

	//! Publish changed nodes bottom-up while reusing unchanged child facts.
	void Summarize(LogicalOperator &op);
	void Refresh(LogicalOperator &op);
	const DomainInput &Get(const LogicalOperator &op) const;
	optional_ptr<const RelationStats> Stats(const LogicalOperator &op) const;
	RelationStatsExtractor &Statistics();

	//! Key identity and containment use published layouts and producer ancestry.
	ColumnBinding ResolveBinding(ColumnBinding binding) const;
	optional<ColumnBinding> KeySource(LogicalOperator &op, idx_t key) const;
	bool ContainsKeys(LogicalOperator &original, const vector<idx_t> &original_keys, LogicalOperator &demand,
	                  const vector<idx_t> &demand_keys) const;
	const vector<ColumnBinding> &Bindings(LogicalOperator &op) const;
	optional_idx BindingIndex(LogicalOperator &op, ColumnBinding binding) const;
	optional_idx ReferenceIndex(const Expression &expression, LogicalOperator &op) const;
	optional_idx ReferenceIndex(const Expression &expression, LogicalOperator &op, const LogicalType &type) const;
	bool IsDistinctOn(LogicalOperator &op, const column_binding_set_t &keys);

	//! Candidate discovery shares memoized answers within this plan.
	DomainScanSource FindScanSource(const LogicalMaterializedCTE &owner, idx_t key);
	bool HasRuntimeFilterTargets(LogicalAggregate &aggregate);

	//! Invalidate changed facts before refreshing affected nodes.
	void Invalidate(LogicalOperator &op);
	void InvalidateProjectionPath(LogicalOperator &root, LogicalOperator &target);

	//! Remove a subtree's cached facts and unregister its CTE readers before destruction.
	void RemoveSubtree(LogicalOperator &op);

private:
	void SummarizeSafety(LogicalOperator &op, DomainInput &result);
	void SummarizeSources(LogicalOperator &op, DomainInput &result);
	void SummarizePassthrough(LogicalOperator &op, DomainInput &result);
	void SummarizeReference(LogicalCTERef &ref, DomainInput &result);
	void SummarizeDomain(LogicalAggregate &aggregate, DomainInput &result);
	void SummarizeStructure(LogicalOperator &op, DomainInput &result);

	bool RegisterOwner(LogicalCTE &cte);

	optional<RelationStats> EstimateStats(LogicalOperator &op, DomainInput &input);

	void CaptureColumns(LogicalOperator &op, DomainInput &result);
	void CaptureKeys(LogicalOperator &op, const DomainInput &input);
	void PublishKeys(LogicalMaterializedCTE &cte);

	void CaptureBounds(LogicalOperator &op, DomainInput &result);
	unique_ptr<BaseStatistics> ExpressionBounds(const Expression &expression) const;

private:
	//! Current operator facts and binding provenance.
	ClientContext &context;
	reference_map_t<const LogicalOperator, DomainInput> inputs;
	column_binding_map_t<ColumnBinding> origins;
	column_binding_map_t<unique_ptr<BaseStatistics>> value_bounds;
	DomainKeyLineage lineage;
	const vector<ColumnBinding> empty_bindings;

	//! Shared estimators and lazy discovery caches use the same invalidation boundary.
	RelationProperties properties;
	RelationStatsExtractor statistics;
	unique_ptr<JoinFilterTargetCache> filter_targets;
	unordered_map<TableIndex, unique_ptr<DomainScanSourceFinder>> scan_sources;

	//! Lexical CTE owners and reader accounting; published ancestry lives in lineage.
	unordered_map<TableIndex, reference<LogicalCTE>> owners;
	unordered_map<TableIndex, idx_t> source_order;
	unordered_map<TableIndex, idx_t> reference_counts;
	reference_set_t<LogicalOperator> registered_references;
	idx_t recursive_depth = 0;
};

} // namespace duckdb
