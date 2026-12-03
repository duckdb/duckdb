#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/sql_render_scope.hpp"

namespace duckdb {

static bool &RenderingSQL() {
	static thread_local bool rendering_sql = false;
	return rendering_sql;
}

SQLRenderScope::SQLRenderScope(bool render_sql) : previous(RenderingSQL()) {
	RenderingSQL() = render_sql;
}

SQLRenderScope::~SQLRenderScope() {
	RenderingSQL() = previous;
}

SelectStatement::SelectStatement(const SelectStatement &other) : SQLStatement(other), node(other.node->Copy()) {
}

unique_ptr<SQLStatement> SelectStatement::Copy() const {
	return unique_ptr<SelectStatement>(new SelectStatement(*this));
}

bool SelectStatement::Equals(const SQLStatement &other_p) const {
	if (type != other_p.type) {
		return false;
	}
	auto &other = other_p.Cast<SelectStatement>();
	return node->Equals(other.node.get());
}

string SelectStatement::ToString() const {
	return node->ToString();
}

string SelectStatement::ToSQL() const {
	SQLRenderScope scope(true);
	return ToString();
}

bool SelectStatement::IsRenderingSQL() {
	return RenderingSQL();
}

} // namespace duckdb
