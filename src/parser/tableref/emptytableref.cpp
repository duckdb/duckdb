#include "duckdb/parser/tableref/emptytableref.hpp"

namespace duckdb {

static constexpr const char *QUANTIFIED_COMPARISON_ALIAS = "__duckdb_quantified_list";

unique_ptr<EmptyTableRef> EmptyTableRef::ForQuantifiedComparison() {
	auto result = make_uniq<EmptyTableRef>();
	// An absent FROM has no SQL alias, so its serialized alias can retain the generated origin.
	result->alias = QUANTIFIED_COMPARISON_ALIAS;
	return result;
}

bool EmptyTableRef::IsQuantifiedComparison(const TableRef &ref) {
	return ref.type == TableReferenceType::EMPTY_FROM && ref.alias == QUANTIFIED_COMPARISON_ALIAS;
}

string EmptyTableRef::ToString() const {
	return "";
}

bool EmptyTableRef::Equals(const TableRef &other) const {
	return TableRef::Equals(other);
}

unique_ptr<TableRef> EmptyTableRef::Copy() {
	auto copy = make_uniq<EmptyTableRef>();
	CopyProperties(*copy);
	return std::move(copy);
}

} // namespace duckdb
