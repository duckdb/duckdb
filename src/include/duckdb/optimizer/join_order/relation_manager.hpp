//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/join_order/relation_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/cte_definition_scope.hpp"
#include "duckdb/optimizer/recursive_join_planning.hpp"
#include "duckdb/optimizer/join_order/cardinality_estimator.hpp"
#include "duckdb/optimizer/join_order/join_relation_set.hpp"
#include "duckdb/optimizer/join_order/join_order_operator.hpp"
#include "duckdb/optimizer/join_order/join_order_source_stats.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"

namespace duckdb {

class JoinOrderOptimizer;
class FilterInfo;
class RelationStatsExtractor;
class RelationProperties;

struct JoinOrderExtraction {
public:
	//! Extracted region predicates and semantic join occurrences.
	vector<unique_ptr<FilterInfo>> filters;
	vector<unique_ptr<JoinOrderOperator>> join_operators;

	//! Original FILTER expressions owned by reconstruction, including duplicate predicates.
	reference_map_t<Expression, idx_t> extracted_filter_expressions;
	//! Original INNER ON occurrences, including those deduplicated against another occurrence.
	reference_map_t<LogicalOperator, vector<idx_t>> inner_predicate_occurrences;
};

//! Represents a single relation and any metadata accompanying that relation
struct SingleJoinRelation {
public:
	SingleJoinRelation(LogicalOperator &op, optional_ptr<LogicalOperator> parent);
	SingleJoinRelation(LogicalOperator &op, optional_ptr<LogicalOperator> parent, RelationStats stats);

public:
	LogicalOperator &op;
	optional_ptr<LogicalOperator> parent;
	RelationStats stats;
	RecursiveJoinProperties recursive_properties;
};

class RelationManager {
public:
	explicit RelationManager(ClientContext &context);

public:
	//! Collect relations and prepare graph metadata for complete multi-input regions.
	bool ExtractJoinRelations(JoinOrderOptimizer &optimizer, LogicalOperator &input_op,
	                          vector<reference<LogicalOperator>> &filter_operators,
	                          optional_ptr<LogicalOperator> parent = nullptr);

	//! Collect an inner-join region without optimizing or rewriting its leaves.
	bool ExtractJoinRelationsForEstimation(RelationStatsExtractor &extractor, LogicalOperator &op,
	                                       vector<reference<LogicalOperator>> &filter_operators);

	//! for each join filter in the logical plan op, extract the relations that are referred to on
	//! both sides of the join filter, along with the tables & indexes.
	JoinOrderExtraction ExtractEdges(LogicalOperator &op, vector<reference<LogicalOperator>> &filter_operators,
	                                 JoinRelationSetManager &set_manager);

	//! Resolve expression bindings to region inputs.
	bool ExtractBindings(const Expression &expression, unordered_set<RelationIndex> &bindings);
	//! Like ExtractBindings, but returns whether the filter can be moved off its operator
	bool ExtractFilterBindings(const Expression &expression, unordered_set<RelationIndex> &bindings);
	bool TryNormalizeBinding(ColumnBinding binding, ColumnBinding &normalized) const;

	//! Region inputs and statistics.
	idx_t NumRelations();
	bool HasCompleteStats() const;
	bool HasRecursiveRelations() const;
	const SingleJoinRelation &GetRelation(RelationIndex index) const;
	vector<unique_ptr<SingleJoinRelation>> GetRelations();

	const vector<RelationStats> GetRelationStats();
	void PrepareSharedGroupDomains(const JoinPredicateModel &model, optional_ptr<RelationStatsExtractor> extractor);
	void SetSourceStats(shared_ptr<const JoinOrderSourceStats> stats);
	const join_column_sources_t &GetColumnSources() const;
	const shared_group_domains_t &GetSharedGroupDomains() const;
	void PrintRelationStats();

private:
	struct ProjectionMapOwner {
		optional_ptr<LogicalOperator> op;
		idx_t child_index = 0;
	};

	struct PendingRelation {
		LogicalOperator &op;
		optional_ptr<LogicalOperator> parent;
		bool optimize_as_leaf;
		bool has_throwing_predicate;
		optional<ProjectionMapOwner> map_owner;
	};

	static optional<ProjectionMapOwner> GetProjectionMapOwner(LogicalOperator &op, idx_t child_index,
	                                                          const optional<ProjectionMapOwner> &ancestor);
	static void OptimizeChild(JoinOrderOptimizer &optimizer, LogicalOperator &op, idx_t child_index,
	                          optional_ptr<RelationStats> stats, optional<ProjectionMapOwner> map_owner);
	bool ExtractJoinRelation(JoinOrderOptimizer &optimizer, PendingRelation relation,
	                         vector<reference<LogicalOperator>> &filter_operators,
	                         vector<PendingRelation> &pending_relations);
	bool AddRelation(LogicalOperator &op, optional_ptr<LogicalOperator> parent, RelationStats stats);
	bool AddRelationWithChildren(JoinOrderOptimizer &optimizer, LogicalOperator &op, LogicalOperator &input_op,
	                             optional_ptr<LogicalOperator> parent, RelationStats &child_stats,
	                             optional<ProjectionMapOwner> map_owner = nullopt);
	bool RegisterRelation(LogicalOperator &op, optional_ptr<LogicalOperator> parent, RelationStats stats);
	optional<RelationStats> AlignStatsWithRelationRoot(LogicalOperator &op, RelationStats stats);

	void PrepareRelations();
	void PrepareUniqueKeys(SingleJoinRelation &relation, RelationProperties &properties);
	void PrepareRelationBindings(SingleJoinRelation &relation, RelationIndex relation_id);
	void RegisterRelationBindings(LogicalOperator &op, RelationIndex relation_id, const RelationStats &stats);

	optional_ptr<JoinRelationSet> GetJoinRelations(column_binding_set_t &column_bindings,
	                                               JoinRelationSetManager &set_manager);
	void GetColumnBindingsFromExpression(const Expression &expression, column_binding_set_t &column_bindings);
	void GetColumnBindingsFromOperator(LogicalOperator &op, column_binding_set_t &column_bindings);

public:
	//! A mapping of base table index -> index into relations array (relation number)
	unordered_map<TableIndex, RelationIndex> relation_mapping;

private:
	//! Extraction context and inherited proof scope.
	ClientContext &context;
	optional<CTEDefinitionScope> cte_scope;
	//! Borrow the caller's proof policy and scope when extracting published statistics.
	optional_ptr<RelationProperties> published_properties;

	//! Set of all relations considered in the join optimizer
	vector<unique_ptr<SingleJoinRelation>> relations;
	reference_map_t<LogicalOperator, RelationIndex> operator_relations;
	column_binding_map_t<ColumnBinding> normalized_bindings;

	//! Marker dependencies and recursive-region admission.
	unordered_map<TableIndex, unordered_set<RelationIndex>> marker_dependencies;
	unordered_set<TableIndex> active_recursive_ctes;
	bool has_recursive_relations = false;
	bool stats_complete = true;

	//! Scan-domain provenance shared by the region.
	shared_ptr<const JoinOrderSourceStats> source_stats;
	join_column_sources_t column_sources;
	shared_group_domains_t shared_group_domains;
};

} // namespace duckdb
