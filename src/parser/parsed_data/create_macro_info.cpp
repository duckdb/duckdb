#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/parser/parsed_data/quantified_catalog.hpp"

namespace duckdb {

namespace {

bool HasMacroBody(const MacroFunction &macro, CatalogType type) {
	if (type == CatalogType::MACRO_ENTRY) {
		return macro.type == MacroType::SCALAR_MACRO && macro.Cast<ScalarMacroFunction>().expression;
	}
	return macro.type == MacroType::TABLE_MACRO && macro.Cast<TableMacroFunction>().query_node;
}

bool SameMacroDefinition(const MacroFunction &left, const MacroFunction &right) {
	if (left.type != right.type || left.types != right.types || left.return_type != right.return_type ||
	    !ParsedExpression::ListEquals(left.parameters, right.parameters) ||
	    left.default_parameters.size() != right.default_parameters.size()) {
		return false;
	}
	for (auto &parameter : left.default_parameters) {
		auto match = right.default_parameters.find(parameter.first);
		if (match == right.default_parameters.end() || !parameter.second->Equals(*match->second)) {
			return false;
		}
	}
	if (left.type == MacroType::SCALAR_MACRO) {
		return ParsedExpression::Equals(left.Cast<ScalarMacroFunction>().expression,
		                                right.Cast<ScalarMacroFunction>().expression);
	}
	return left.Cast<TableMacroFunction>().query_node->Equals(right.Cast<TableMacroFunction>().query_node.get());
}

} // namespace

InsertionOrderPreservingMap<string> CreateMacroInfo::TagsForSerialization(Serializer &serializer) const {
	if (serializer.GetOptions().storage_compatibility.CanPersistListQuantifier()) {
		return tags;
	}
	vector<optional_ptr<const MacroFunction>> deferred_macros;
	for (auto &macro : macros) {
		if (macro->UseLegacySerialization()) {
			deferred_macros.emplace_back(*macro);
		}
	}
	if (deferred_macros.empty()) {
		return tags;
	}
	// Older readers keep the historical body for these overloads. Current readers recover the typed definition.
	return WithQuantifiedDefinition(
	    serializer, [&](Serializer &payload) { payload.WriteProperty(104, "macros", deferred_macros); });
}

void CreateMacroInfo::RestoreQuantifiedCatalogDefinition(Deserializer &deserializer) {
	ReadQuantifiedDefinition(deserializer, [&](Deserializer &payload, const SerializationOptions &portable) {
		auto stored_macros = payload.ReadProperty<vector<unique_ptr<MacroFunction>>>(104, "macros");
		vector<unique_ptr<MacroFunction>> lowered;
		for (auto &macro : stored_macros) {
			if (!macro || !HasMacroBody(*macro, type)) {
				throw SerializationException("Quantified catalog definition contains an invalid macro");
			}
			lowered.push_back(LowerCatalogDefinition(*macro, portable));
		}
		// Match current overloads by AST because older writers may reorder unordered fields.
		for (auto &macro : macros) {
			if (!macro || !HasMacroBody(*macro, type)) {
				continue;
			}
			for (idx_t i = 0; i < lowered.size(); i++) {
				if (!stored_macros[i] || !SameMacroDefinition(*macro, *lowered[i])) {
					continue;
				}
				macro = std::move(stored_macros[i]);
				break;
			}
		}
	});
}

CreateMacroInfo::CreateMacroInfo(CatalogType type) : CreateFunctionInfo(type, Identifier::InvalidSchema()) {
}

CreateMacroInfo::CreateMacroInfo(CatalogType type, unique_ptr<MacroFunction> function,
                                 vector<unique_ptr<MacroFunction>> extra_functions)
    : CreateFunctionInfo(type, Identifier::InvalidSchema()) {
	macros.push_back(std::move(function));
	for (auto &macro : extra_functions) {
		macros.push_back(std::move(macro));
	}
}

string CreateMacroInfo::ToString() const {
	auto prefix = GetCreatePrefix("MACRO");
	prefix += QualifiedNameToString() + " ";
	string definitions;
	for (auto &function : macros) {
		if (!definitions.empty()) {
			definitions += ", ";
		}
		definitions += function->ToSQL();
	}
	return prefix + definitions + ";";
}

unique_ptr<CreateInfo> CreateMacroInfo::Copy() const {
	auto result = make_uniq<CreateMacroInfo>(type);
	for (auto &macro : macros) {
		result->macros.push_back(macro->Copy());
	}
	result->SetFunctionName(GetFunctionName());
	CopyFunctionProperties(*result);
	return std::move(result);
}

vector<unique_ptr<MacroFunction>> CreateMacroInfo::GetAllButFirstFunction() const {
	vector<unique_ptr<MacroFunction>> result;
	for (idx_t i = 1; i < macros.size(); i++) {
		result.push_back(macros[i]->Copy());
	}
	return result;
}

} // namespace duckdb
