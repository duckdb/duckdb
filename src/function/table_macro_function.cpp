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
#include "duckdb/parser/expression/columnref_expression.hpp"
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
	if (!query_node) {
		return false;
	}
	identifier_set_t parameter_names;
	for (auto &parameter : parameters) {
		parameter_names.insert(parameter->Cast<ColumnRefExpression>().GetColumnName());
	}
	for (auto &parameter : default_parameters) {
		parameter_names.insert(parameter.first);
	}
	return SelectNode::NeedsQuantifiedMacroNames(*query_node, parameter_names);
}

void TableMacroFunction::LegacySerialize(Serializer &serializer) const {
	// Older readers derive projection names after substituting the macro arguments.
	auto legacy_query = query_node->Copy();
	SelectNode::LowerListQuantifiersForLegacyNames(*legacy_query);
	MacroFunction::Serialize(serializer);
	serializer.WritePropertyWithDefault<unique_ptr<QueryNode>>(200, "query_node", legacy_query);
}

} // namespace duckdb
