//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_expression_iterator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/tokens.hpp"

#include <functional>

namespace duckdb {

class ParsedExpressionIterator {
public:
	//! Children evaluated in the enclosing query. A quantified list operand belongs to its own UNNEST subquery.
	static ConstChildrenView ChildrenInScope(const ParsedExpression &expr);
	static ChildrenView ChildrenInScopeMutable(ParsedExpression &expr);

	static void EnumerateChildren(const ParsedExpression &expression,
	                              const std::function<void(const ParsedExpression &child)> &callback);
	static void EnumerateChildren(ParsedExpression &expr, const std::function<void(ParsedExpression &child)> &callback);
	static void EnumerateChildren(ParsedExpression &expr,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &callback);

	//! Visit expressions in this query node, including table expressions, without entering child queries.
	static void EnumerateExpressionsInScope(QueryNode &node,
	                                        const std::function<void(unique_ptr<ParsedExpression> &)> &callback);

	static void EnumerateTableRefChildren(TableRef &ref,
	                                      const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
	                                      const std::function<void(TableRef &ref)> &ref_callback = DefaultRefCallback);
	static void
	EnumerateQueryNodeChildren(QueryNode &node,
	                           const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
	                           const std::function<void(TableRef &ref)> &ref_callback = DefaultRefCallback);
	//! The same, also calling back for every query node
	static void
	EnumerateQueryNodeChildren(QueryNode &node,
	                           const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
	                           const std::function<void(TableRef &ref)> &ref_callback,
	                           const std::function<void(QueryNode &node)> &node_callback);

	//! Also visit expressions in structural clauses and table-reference inputs of a stored query.
	static void
	EnumerateAllQueryNodeChildren(QueryNode &node,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback);
	//! The same, also calling back for every table reference and query node
	static void
	EnumerateAllQueryNodeChildren(QueryNode &node,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
	                              const std::function<void(TableRef &ref)> &ref_callback,
	                              const std::function<void(QueryNode &node)> &node_callback);

	//! Visit SELECT projections whose inferred names can be used by an enclosing query.
	static void EnumerateNamedSelects(QueryNode &node,
	                                  const std::function<void(SelectNode &, idx_t aliased_columns)> &callback,
	                                  bool output_names_used = true);
	static void EnumerateNamedSelects(ParsedExpression &expr,
	                                  const std::function<void(SelectNode &, idx_t aliased_columns)> &callback);

	//! Visit a query node and every query node nested in it: the children of set operations, CTEs, table
	//! references and subquery expressions
	static void EnumerateQueryNodes(QueryNode &node, const std::function<void(QueryNode &node)> &callback);
	//! Visit every query node of the subqueries of an expression
	static void EnumerateQueryNodes(const ParsedExpression &expression,
	                                const std::function<void(QueryNode &node)> &callback);

	static void
	EnumerateQueryNodeModifiers(QueryNode &node,
	                            const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback);

	static void VisitExpressionClass(const ParsedExpression &expr, ExpressionClass expr_class,
	                                 const std::function<void(const ParsedExpression &child)> &callback);
	static void VisitExpressionClassMutable(ParsedExpression &expr, ExpressionClass expr_class,
	                                        const std::function<void(ParsedExpression &child)> &callback);

	template <class T>
	static void VisitExpressionMutable(ParsedExpression &expr, const std::function<void(T &child)> &callback) {
		VisitExpressionClassMutable(expr, T::TYPE, [&](ParsedExpression &child) { callback(child.Cast<T>()); });
	}
	template <class T>
	static void VisitExpression(const ParsedExpression &expr, const std::function<void(const T &child)> &callback) {
		VisitExpressionClass(expr, T::TYPE, [&](const ParsedExpression &child) { callback(child.Cast<T>()); });
	}

private:
	static void DefaultRefCallback(TableRef &ref) {};    // NOP
	static void DefaultNodeCallback(QueryNode &node) {}; // NOP
};

} // namespace duckdb
