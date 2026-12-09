#include "duckdb/parser/expression/positional_reference_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindPositionalReference(unique_ptr<ParsedExpression> &expr, idx_t depth,
                                                     bool root_expression) {
	auto &ref = expr->Cast<PositionalReferenceExpression>();
	// Resolve the position against this binder, which owns the positions. The reference can reach this point from an
	// inner scope through alias expansion, e.g. "SELECT #2 AS x FROM t WHERE (SELECT x)" copies "#2" into the
	// subquery; it then binds here at depth > 0 and must be resolved as a correlated reference to the outer position.
	auto mode = binder.GetBindingMode();
	const bool extract_names = mode == BindingMode::EXTRACT_NAMES || mode == BindingMode::EXTRACT_QUALIFIED_NAMES;
	auto column = binder.bind_context.PositionToColumn(ref, extract_names);
	if (!column) {
		return BindResult(make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL)));
	}
	expr = std::move(column);
	return BindExpression(expr, depth, root_expression);
}

} // namespace duckdb
