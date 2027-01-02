//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/in_clause_rewriter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/in_clause.hpp"
#include "duckdb/parser/expression_map.hpp"

namespace duckdb {
class ClientContext;
class Optimizer;

//! The long constant INs in the conditions of one operator, each use of which becomes a join
struct LongInClauses {
	expression_set_t distinct_lists;
	idx_t use_count = 0;

	//! Predicate factoring repeats each list at most once, so more than two uses per list are repeats in the query
	bool WithinLimit() const {
		return distinct_lists.size() <= MAX_LONG_IN_CLAUSE_REWRITES && use_count <= 2 * MAX_LONG_IN_CLAUSE_REWRITES;
	}
};

class InClauseRewriter : public LogicalOperatorVisitor {
public:
	explicit InClauseRewriter(ClientContext &context, Optimizer &optimizer) : context(context), optimizer(optimizer) {
	}

	ClientContext &context;
	Optimizer &optimizer;
	optional_ptr<LogicalOperator> current_op;
	unique_ptr<LogicalOperator> root;

public:
	//! True if this tree contains a constant IN with at least min_children that VisitExpression may rewrite.
	static bool HasRewritableInClause(const Expression &expr, idx_t min_children = IN_CLAUSE_REWRITE_THRESHOLD);
	//! Collects the long constant INs in this tree that VisitExpression may rewrite
	static void CollectLongInClauses(const Expression &expr, LongInClauses &long_lists);
	unique_ptr<LogicalOperator> Rewrite(unique_ptr<LogicalOperator> op);
	//! Rewrites large constant INs to mark joins, except where a join could change errors or volatile results
	void VisitExpression(unique_ptr<Expression> *expression) override;
	unique_ptr<Expression> VisitReplace(BoundOperatorExpression &expr, unique_ptr<Expression> *expr_ptr) override;

private:
	//! Moves the first count conditions into a filter on root, so a later join only probes rows that pass them
	void MoveConditionsBelowJoin(vector<unique_ptr<Expression>> &conditions, idx_t count);

private:
	//! True while visiting a filter with a rewritable IN condition that cannot throw and is not volatile
	bool safe_in_condition = false;
	//! False while visiting an operator with too many long lists
	bool rewrite_later_arms = true;
	//! True while visiting a later arm of a conjunction, CASE or COALESCE, where only long lists are rewritten
	bool in_later_arm = false;
};

} // namespace duckdb
