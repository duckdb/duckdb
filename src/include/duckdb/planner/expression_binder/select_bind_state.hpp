//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/select_bind_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/query_location.hpp"
#include "duckdb/planner/bound_query_node.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/parser/parsed_data/sample_options.hpp"
#include "duckdb/parser/group_by_node.hpp"

namespace duckdb {

//! A volatile aggregate, identified by the call it was written as. Copies of a call, e.g. through an alias, keep its
//! location, while calls that are written separately have different locations.
struct VolatileAggregate {
	QueryLocation location;
	//! The macro call the aggregate was expanded from: calls of one macro share the locations in its body
	hash_t macro_call;
	ProjectionIndex index;
};

//! Bind state during a SelectNode
struct SelectBindState {
	// Mapping of (alias -> index) and a mapping of (Expression -> index) for the SELECT list
	identifier_map_t<idx_t> alias_map;
	parsed_expression_map_t<idx_t> projection_map;
	//! The original unparsed expressions. This is exported after binding, because the binding might change the
	//! expressions (e.g. when a * clause is present)
	vector<unique_ptr<ParsedExpression>> original_expressions;
	vector<unique_ptr<ParsedExpression>> unbound_groups;
	parsed_expression_map_t<ProjectionIndex> group_map;
	//! Searched forms of repeatable groups containing CASE. Exact group keys take precedence.
	parsed_expression_map_t<ProjectionIndex> searched_case_groups;
	identifier_map_t<ProjectionIndex> group_alias_map;
	//! Whether any group is an expression other than a plain column reference
	bool has_compound_groups = false;
	unordered_map<ProjectionIndex, ProjectionIndex> collated_groups;
	//! The select list entries that a GROUP BY term has taken over (select list index -> group index)
	unordered_map<idx_t, ProjectionIndex> used_group_aliases;
	//! The volatile aggregates of this node, these are only shared between copies of the same call
	vector<VolatileAggregate> volatile_aggregates;

public:
	void RegisterCaseGroup(const ParsedExpression &parsed, const Expression &bound, ProjectionIndex index);
	static unique_ptr<ParsedExpression> SearchedCaseGroupKey(const ParsedExpression &expr);

	unique_ptr<ParsedExpression> BindAlias(idx_t index);

	void SetExpressionIsVolatile(idx_t index);
	void SetExpressionHasSubquery(idx_t index);

	bool AliasHasSubquery(idx_t index) const;

	void AddExpandedColumn(idx_t expand_count);
	void AddRegularColumn();
	ProjectionIndex GetFinalIndex(idx_t index) const;

private:
	//! The set of referenced aliases
	unordered_set<idx_t> referenced_aliases;
	//! The set of expressions that is volatile
	unordered_set<idx_t> volatile_expressions;
	//! The set of expressions that contains a subquery
	unordered_set<idx_t> subquery_expressions;
	//! Column indices after expansion of Expanded expressions (e.g. UNNEST(STRUCT) clauses)
	vector<ProjectionIndex> expanded_column_indices;
};

} // namespace duckdb
