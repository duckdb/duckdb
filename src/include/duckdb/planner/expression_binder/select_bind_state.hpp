//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/select_bind_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/planner/bound_query_node.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/parser/expression_map.hpp"
#include "duckdb/parser/parsed_data/sample_options.hpp"
#include "duckdb/parser/group_by_node.hpp"

namespace duckdb {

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

public:
	//! Alias expansion binds a fresh copy of a select entry. Replay its volatile aggregates in
	//! encounter order, keeping separate occurrences within the same entry independent.
	struct AggregateScope {
		AggregateScope(SelectBindState &state, idx_t index) : state(state), index(index), previous(state.active_scope) {
			state.active_scope = this;
		}
		~AggregateScope() {
			state.active_scope = previous;
		}
		AggregateScope(const AggregateScope &) = delete;
		AggregateScope &operator=(const AggregateScope &) = delete;

		SelectBindState &state;
		idx_t index;
		idx_t position = 0;
		AggregateScope *previous;
	};

	ProjectionIndex BindVolatileAggregate(vector<unique_ptr<Expression>> &aggregates, unique_ptr<Expression> aggregate);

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
	AggregateScope *active_scope = nullptr;
	unordered_map<idx_t, vector<ProjectionIndex>> volatile_aggregates;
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
