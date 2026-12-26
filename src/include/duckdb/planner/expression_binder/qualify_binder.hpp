//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder/qualify_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/expression_binder/base_select_binder.hpp"
#include "duckdb/planner/expression_binder/column_alias_binder.hpp"

namespace duckdb {
struct SelectBindState;

//! The QUALIFY binder is responsible for binding an expression within the QUALIFY clause of a SQL statement
class QualifyBinder : public BaseSelectBinder {
public:
	QualifyBinder(Binder &binder, ClientContext &context, BoundSelectNode &node);

protected:
	BindResult BindColumnRef(const ParsedExpression &expr, idx_t depth, bool root_expression) override;

private:
	ColumnAliasBinder column_alias_binder;

public:
	bool ClaimsAlias(const ColumnRefExpression &colref) override;
	bool TryResolveSpeculativeAlias(const ColumnRefExpression &colref, idx_t depth, optional_idx &alias_index,
	                                optional_ptr<const ParsedExpression> &alias_expr,
	                                optional_ptr<const Expression> &bound_expr) const override;
	bool PreferEnclosingColumnOverAlias() const override {
		return true;
	}
};

} // namespace duckdb
