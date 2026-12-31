//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/relation_properties.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/optimizer/cte_definition_scope.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/subquery/column_binding_layout.hpp"

namespace duckdb {

class BoundFunctionExpression;
class ClientContext;
class Expression;
class LogicalAggregate;
class LogicalComparisonJoin;
class LogicalCTERef;
class LogicalGet;
class LogicalOperator;
class LogicalProjection;

struct JoinCondition;

//! One merge in a dependency-ordered sequence, with indices into the original requested columns.
//! Each merge absorbs a live representative; an absorbed index never appears in a later merge.
//! A representative can itself be merged later: {1, 2}, {0, 1} is valid. Consumers that combine
//! numerical evidence must replay this order, rather than sort the merges or flatten representatives.
struct ColumnAlias {
	//! Merge aliases shared by both streams into the first column of each class, in requested column order.
	static vector<ColumnAlias> CommonInColumnOrder(idx_t column_count, const vector<ColumnAlias> &left,
	                                               const vector<ColumnAlias> &right);

	idx_t representative;
	idx_t alias;
};

//! The operators that unique sets are forwarded through
enum class DistinctnessPropagation : uint8_t {
	//! Filters, limits, orderings, windows and projections
	UNARY_OPERATORS,
	//! Additionally samples, the left side of SEMI / ANTI / MARK / SINGLE joins, a side of an INNER join (the
	//! left side of a LEFT join) whose other side is itself distinct on its equality keys, and the query of a
	//! materialized CTE (the output of the CTE operator is the output of the query that reads the CTE)
	UNARY_OPERATORS_AND_JOINS
};

//! Structural keys and aliases within an operator's output row stream. Statistics never establish a proof.
//! Unique sets have at most one row per value of a set of columns, where NULLs
//! count as one value (like for DISTINCT and GROUP BY). This is the one place where unique sets are inferred.
//! Sources include groups of a single grouping set, PRIMARY KEY / UNIQUE NOT NULL constraints of a scanned table,
//! and declared keys of childless table functions. Keys pass through operators that never duplicate rows (see
//! DistinctnessPropagation). Statistics (distinct counts) are estimates and are never used.
//! The unique sets of an operator are computed once and cached by the identity of the operator, so that a
//! bottom-up pass over a plan stays linear. After changing scanned columns, groups, projections or joins, discard
//! the affected cached nodes and their ancestors with Invalidate before reusing the instance. Changing a resolved
//! CTE definition also invalidates cached proofs for its references and their ancestors.
class RelationProperties {
public:
	//! The maximum number of unique sets that a join forwards
	static constexpr idx_t MAX_UNIQUE_SETS = 32;

public:
	//! A context allows cast proofs that account for registered overrides.
	//! Supplying a CTE scope enables proofs through non-recursive CTE references.
	explicit RelationProperties(DistinctnessPropagation propagation, optional_ptr<ClientContext> context = nullptr,
	                            optional_ptr<const CTEDefinitionScope> cte_scope = nullptr)
	    : propagation(propagation), context(context), cte_scope(cte_scope) {
	}

public:
	//! Whether the output of the operator has at most one row per value of the keys
	bool IsDistinctOn(LogicalOperator &op, const column_binding_set_t &keys);
	//! Checks expression keys, including aliases and built-in injective casts.
	bool IsDistinctOn(LogicalOperator &op, const vector<unique_ptr<Expression>> &keys);
	//! The sets of columns the output of the operator is distinct on (cached)
	const vector<column_binding_set_t> &GetUniqueSets(LogicalOperator &op);
	//! Proven alias merges in dependency order (see ColumnAlias).
	//! Includes direct, value-identical columns equated by INNER joins and aliases shared by all UNION ALL arms.
	//! Work is batched and independent of key inference; separate CTE references remain separate row streams.
	vector<ColumnAlias> GetColumnAliases(LogicalOperator &op, const vector<idx_t> &columns);
	//! Indices refer to the requested expressions. Only direct column references can participate in a merge.
	vector<ColumnAlias> GetDirectColumnAliases(LogicalOperator &op, const vector<unique_ptr<Expression>> &expressions);
	//! Discard a changed node before refreshing it; callers must also discard all affected cached ancestors.
	void Invalidate(LogicalOperator &op);
	//! Each comparison operand belongs to its corresponding input, as in a normalized comparison join.
	//! Whether each row of the other input matches at most one row of this input.
	bool HasAtMostOneMatch(LogicalOperator &input, const vector<JoinCondition> &conditions, idx_t input_index);
	//! Whether a successful cast maps distinct values to distinct values (a built-in, non-TRY cast that is integral or
	//! invertible for equality)
	static bool CastKeepsValuesApart(const BoundFunctionExpression &cast, ClientContext &context);

private:
	bool IsDistinctOnProjectedKeys(LogicalOperator &op, column_binding_set_t keys);
	vector<column_binding_set_t> ComputeUniqueSets(LogicalOperator &op);
	static vector<column_binding_set_t> ComputeScanUniqueSets(LogicalGet &get);
	static vector<column_binding_set_t> ComputeAggregateUniqueSets(LogicalAggregate &aggr);
	vector<column_binding_set_t> ComputeProjectionUniqueSets(LogicalProjection &projection);
	vector<column_binding_set_t> ComputeCTEUniqueSets(LogicalCTERef &cte_ref);
	static vector<column_binding_set_t> RemapUniqueSets(const vector<column_binding_set_t> &sets,
	                                                    const column_binding_map_t<ColumnBinding> &bindings);
	vector<column_binding_set_t> ComputeJoinUniqueSets(LogicalComparisonJoin &join);

private:
	const DistinctnessPropagation propagation;
	const optional_ptr<ClientContext> context;
	optional_ptr<const CTEDefinitionScope> cte_scope;
	reference_map_t<LogicalOperator, vector<column_binding_set_t>> unique_sets;
	ColumnBindingLayoutCache layouts {ColumnBindingLayout::DuplicatePosition::FIRST};
};

} // namespace duckdb
