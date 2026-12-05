//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//
//! The SelectStatement of the view
#include "duckdb/function/table_macro_function.hpp"

#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"

namespace duckdb {

TableMacroFunction::TableMacroFunction(unique_ptr<QueryNode> query_node)
    : MacroFunction(MacroType::TABLE_MACRO), query_node(std::move(query_node)) {
}

TableMacroFunction::TableMacroFunction(void) : MacroFunction(MacroType::TABLE_MACRO) {
}

unique_ptr<MacroFunction> TableMacroFunction::Copy() const {
	auto result = make_uniq<TableMacroFunction>();
	result->query_node = query_node->Copy();
	this->CopyProperties(*result);
	return std::move(result);
}

string TableMacroFunction::ToSQL() const {
	return MacroFunction::ToSQL() + StringUtil::Format("TABLE (%s)", query_node->ToString());
}

bool TableMacroFunction::UseLegacySerialization() const {
	return query_node && SelectNode::HasListQuantifier(*query_node);
}

void TableMacroFunction::LegacySerialize(Serializer &serializer) const {
	unique_ptr<QueryNode> legacy_query;
	if (serializer.GetOptions().storage_compatibility.GetStorageVersionCompatibility() == StorageVersion::V2_0_0) {
		// v2.0 derives the projection name after substituting the macro arguments.
		legacy_query = query_node->Copy();
		SelectNode::LowerListQuantifiersForLegacyNames(*legacy_query);
	}
	MacroFunction::Serialize(serializer);
	serializer.WritePropertyWithDefault<unique_ptr<QueryNode>>(200, "query_node",
	                                                           legacy_query ? legacy_query : query_node);
}

} // namespace duckdb
