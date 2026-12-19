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
	static void EnumerateChildren(const ParsedExpression &expression,
	                              const std::function<void(const ParsedExpression &child)> &callback);
	static void EnumerateChildren(ParsedExpression &expr, const std::function<void(ParsedExpression &child)> &callback);
	static void EnumerateChildren(ParsedExpression &expr,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &callback);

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
	//! If include_table_function_calls is false, visit the children of each table function call directly.
	//! If supplied, select_callback replaces expr_callback for select-list items and multi-aggregate PIVOT suffixes.
	static void
	EnumerateAllQueryNodeChildren(QueryNode &node,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
	                              bool include_table_function_calls = true,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &select_callback = {},
	                              bool order_ctes_by_name = false);

	//! The same, also calling back for every table reference and query node
	static void
	EnumerateAllQueryNodeChildren(QueryNode &node,
	                              const std::function<void(unique_ptr<ParsedExpression> &child)> &expr_callback,
	                              const std::function<void(TableRef &ref)> &ref_callback,
	                              const std::function<void(QueryNode &node)> &node_callback);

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
