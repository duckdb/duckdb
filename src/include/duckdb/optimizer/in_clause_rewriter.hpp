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
	//! True if this tree contains a large constant IN that VisitExpression may rewrite.
	static bool HasRewritableInClause(const Expression &expr);
	unique_ptr<LogicalOperator> Rewrite(unique_ptr<LogicalOperator> op);
	//! Rewrites large constant IN to a mark join. Skips TRY / HAS_ERROR. Later AND/OR/CASE/COALESCE
	//! arms are rewritten only when they cannot throw, are not volatile and probe only columns.
	void VisitExpression(unique_ptr<Expression> *expression) override;
	unique_ptr<Expression> VisitReplace(BoundOperatorExpression &expr, unique_ptr<Expression> *expr_ptr) override;

private:
	//! True if a join may compute this probe before the other conditions of the current filter
	bool CanProbeEveryRow(const Expression &probe) const;

private:
	//! True while visiting a filter with a rewritable IN condition that cannot throw and is not volatile
	bool safe_in_condition = false;
	//! True while visiting the first condition of the current filter
	bool first_condition = false;
};

} // namespace duckdb
