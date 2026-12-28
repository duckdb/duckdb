#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/common/exception/binder_exception.hpp"

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parsed_data/alter_scalar_function_info.hpp"
#include "duckdb/catalog/catalog.hpp"

namespace duckdb {

constexpr const char *ScalarFunctionCatalogEntry::Name;

ScalarFunctionCatalogEntry::ScalarFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                       CreateScalarFunctionInfo &info)
    : FunctionEntry(CatalogType::SCALAR_FUNCTION_ENTRY, catalog, schema, info), functions(info.functions) {
	// member calls look a language up in system.main only, whichever API created the entry
	if (functions.IsLanguage() &&
	    (!catalog.IsSystemCatalog() || schema.GetSchemaPath() != vector<Identifier> {Identifier::DefaultSchema()})) {
		throw InvalidInputException("Function language %s must be registered in the main schema of the system catalog, "
		                            "where calls of its members look it up",
		                            name);
	}
	for (auto &function : functions.functions) {
		function = FinalizeFunction(*function);
	}
}

shared_ptr<const ScalarFunction> ScalarFunctionCatalogEntry::FinalizeFunction(ScalarFunction function) const {
	auto result = make_shared_ptr<ScalarFunction>(std::move(function));
	result->SetQualifiedName(schema.GetQualifiedName(name));
	return result;
}

unique_ptr<CatalogEntry> ScalarFunctionCatalogEntry::AlterEntry(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type != AlterType::ALTER_SCALAR_FUNCTION) {
		throw InternalException("Attempting to alter ScalarFunctionCatalogEntry with unsupported alter type");
	}
	auto &function_info = info.Cast<AlterScalarFunctionInfo>();
	if (function_info.alter_scalar_function_type != AlterScalarFunctionType::ADD_FUNCTION_OVERLOADS) {
		throw InternalException(
		    "Attempting to alter ScalarFunctionCatalogEntry with unsupported alter scalar function type");
	}
	auto &add_overloads = function_info.Cast<AddScalarFunctionOverloadInfo>();

	ScalarFunctionSet new_set = functions;
	if (!new_set.MergeFunctionSet(add_overloads.new_overloads->functions, true)) {
		throw BinderException("Failed to add new function overloads to function %s: function overload already exists",
		                      name);
	}
	new_set.MergeLanguageDeclaration(functions, add_overloads.new_overloads->functions);
	CreateScalarFunctionInfo new_info(std::move(new_set));
	new_info.extension_name =
	    MergedExtensionName(*this, add_overloads.new_overloads->functions, add_overloads.new_overloads->extension_name);
	new_info.internal = internal;
	new_info.descriptions = descriptions;
	new_info.descriptions.insert(new_info.descriptions.end(), add_overloads.new_overloads->descriptions.begin(),
	                             add_overloads.new_overloads->descriptions.end());
	return make_uniq<ScalarFunctionCatalogEntry>(catalog, schema, new_info);
}

Identifier ScalarFunctionCatalogEntry::MergedExtensionName(const ScalarFunctionCatalogEntry &existing,
                                                           const ScalarFunctionSet &incoming,
                                                           const Identifier &incoming_extension_name) {
	if (incoming.IsLanguage() && !existing.functions.IsLanguage()) {
		return incoming_extension_name;
	}
	return existing.extension_name;
}

} // namespace duckdb
