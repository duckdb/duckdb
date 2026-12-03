//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/sql_render_scope.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

//! Propagate the selected rendering mode to nested AST nodes.
class SQLRenderScope {
public:
	explicit SQLRenderScope(bool render_sql);
	~SQLRenderScope();

	SQLRenderScope(const SQLRenderScope &) = delete;
	SQLRenderScope &operator=(const SQLRenderScope &) = delete;

private:
	const bool previous;
};

} // namespace duckdb
