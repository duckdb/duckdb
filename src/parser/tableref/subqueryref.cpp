#include "duckdb/parser/tableref/subqueryref.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/parser/query_node/select_node.hpp"

namespace duckdb {

string SubqueryRef::ToString() const {
	return ToString(false);
}

string SubqueryRef::ToString(bool first_from_item) const {
	if (lateral == SubqueryLateralType::FROM_CLAUSE_WRAPPER && subquery->node->type == QueryNodeType::SELECT_NODE) {
		// print the parenthesized FROM item this wrapper was created for, so that it re-parses to the same wrapper
		auto &node = subquery->node->Cast<SelectNode>();
		if (node.from_table && !node.where_clause && node.modifiers.empty()) {
			return BaseToString("(" + node.from_table->ToString() + ")", column_name_alias);
		}
	}
	// an unrecorded subquery may have been written with LATERAL, which is a no-op if it is not correlated
	bool print_lateral = lateral == SubqueryLateralType::EXPLICIT ||
	                     (lateral == SubqueryLateralType::UNRECORDED && !sample && !first_from_item);
	string result = string(print_lateral ? "LATERAL " : "") + "(" + subquery->ToString() + ")";
	return BaseToString(result, column_name_alias);
}

SubqueryRef::SubqueryRef() : TableRef(TableReferenceType::SUBQUERY) {
}

SubqueryRef::SubqueryRef(unique_ptr<SelectStatement> subquery_p, Identifier alias_p)
    : TableRef(TableReferenceType::SUBQUERY), subquery(std::move(subquery_p)) {
	this->alias = std::move(alias_p);
}

bool SubqueryRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<SubqueryRef>();
	return lateral == other.lateral && subquery->Equals(*other.subquery);
}

unique_ptr<TableRef> SubqueryRef::Copy() {
	auto copy = make_uniq<SubqueryRef>(unique_ptr_cast<SQLStatement, SelectStatement>(subquery->Copy()), alias);
	copy->column_name_alias = column_name_alias;
	copy->lateral = lateral;
	CopyProperties(*copy);
	return std::move(copy);
}

} // namespace duckdb
