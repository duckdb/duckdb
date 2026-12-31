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

namespace duckdb {
class ClientContext;
class Optimizer;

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
};

} // namespace duckdb
