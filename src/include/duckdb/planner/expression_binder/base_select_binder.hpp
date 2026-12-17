//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/base_select_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/expression_map.hpp"
#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {
class BoundColumnRefExpression;
class WindowExpression;
struct TableBinding;

class BoundSelectNode;

//! The BaseSelectBinder is the base binder of the SELECT, HAVING and QUALIFY binders. It can bind aggregates and window
//! functions.
class BaseSelectBinder : public ExpressionBinder {
	friend class ColumnQualifier;

public:
	BaseSelectBinder(Binder &binder, ClientContext &context, BoundSelectNode &node);

	bool BoundAggregates() {
		return bound_aggregate;
	}
	void ResetBindings() {
		this->bound_aggregate = false;
		this->bound_columns.clear();
	}

	static bool IsFunctionallyDependent(const unique_ptr<Expression> &expr, const vector<reference<Expression>> &deps);

	//! Binds a select list entry whose expression was moved into the GROUP BY clause (GroupBinder::ReplaceSelectRef).
	//! The entry is a reference to that group
	unique_ptr<Expression> BindGroupReference(const ParsedExpression &expr, ProjectionIndex group_index,
	                                          optional_ptr<LogicalType> result_type);

protected:
	BindResult BindExpression(const ParsedExpression &expr, idx_t depth, bool root_expression = false) override;

	BindResult BindAggregate(const FunctionExpression &expr, AggregateFunctionCatalogEntry &function,
	                         idx_t depth) override;

	//! Select a source column after the group keys have been shown to determine it.
	unique_ptr<Expression> BindDependentColumn(TableBinding &source, column_t input, idx_t depth);
	unique_ptr<Expression> BindAggregateReference(unique_ptr<Expression> aggregate, const Identifier &alias,
	                                              idx_t depth);

	BindResult BindGroupingFunction(const OperatorExpression &op, idx_t depth) override;

	//! Binds a WINDOW expression and returns the result.
	virtual BindResult BindWindowExpression(const WindowExpression &expr, idx_t depth);
	virtual BindResult BindColumnRef(const ParsedExpression &expr, idx_t depth, bool root_expression);

	//! Rewrites a qualified COUNT or supplies its already-bound row-presence argument
	unique_ptr<ParsedExpression> TryRewriteQualifiedCountStar(const ParsedExpression &expr,
	                                                          unique_ptr<Expression> &presence);
	//! The row-presence column of a NULL-extended join input, created on its first use
	ColumnBinding BindRowPresenceColumn(LogicalOperator &input);
	//! The row-presence marker of the input aggregated over the groups of the node
	unique_ptr<Expression> BindGroupedRowPresence(LogicalOperator &input);

	ProjectionIndex TryBindGroup(const ParsedExpression &expr);
	unique_ptr<Expression> TryBindGroupKey(const Expression &part, const ColumnRefExpression &colref, idx_t depth);
	unique_ptr<Expression> TryBindGeneratedGroup(const ColumnRefExpression &colref, idx_t depth);
	ProjectionIndex FindGroup(const ParsedExpression &expr);
	bool MatchesGroup(const ParsedExpression &expr) override;
	bool MatchesGroupWithoutSubquery(const ParsedExpression &expr) override;
	bool HasCompoundGroups() override;
	unique_ptr<Expression> TryBindCasePredicate(const ParsedExpression &predicate, idx_t depth) override;
	bool ClaimsAlias(const ColumnRefExpression &colref) override;
	BindResult BindGroup(const ParsedExpression &expr, idx_t depth, ProjectionIndex group_index);

protected:
	bool inside_window = false;
	bool inside_aggregate = false;
	bool bound_aggregate = false;
	bool inside_aggregate_filter = false;
	//! The group that the root expression refers to, if it is a select list entry that was moved into the GROUP BY
	ProjectionIndex root_group;

	BoundSelectNode &node;
};

} // namespace duckdb
