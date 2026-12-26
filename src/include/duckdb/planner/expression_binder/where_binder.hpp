//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/where_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {

class ColumnAliasBinder;

//! The WHERE binder is responsible for binding an expression within the WHERE clause of a SQL statement
class WhereBinder : public ExpressionBinder {
public:
	WhereBinder(Binder &binder, ClientContext &context, optional_ptr<ColumnAliasBinder> column_alias_binder = nullptr);

protected:
	BindResult BindExpression(const ParsedExpression &expr, idx_t depth, bool root_expression = false) override;

	string UnsupportedAggregateMessage() override;

	bool TryResolveAliasReference(const ColumnRefExpression &colref, idx_t depth, bool root_expression,
	                              BindResult &result) override;
	bool TryResolveSpeculativeAlias(const ColumnRefExpression &colref, idx_t depth, optional_idx &alias_index,
	                                optional_ptr<const ParsedExpression> &alias_expr,
	                                LogicalType &bound_type) const override;

private:
	optional_ptr<ColumnAliasBinder> column_alias_binder;

public:
	bool ClaimsAlias(const ColumnRefExpression &colref) override;
};

} // namespace duckdb
