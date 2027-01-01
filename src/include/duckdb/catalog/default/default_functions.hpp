//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include <functional>

namespace duckdb {
class SchemaCatalogEntry;

struct DefaultMacro {
	const char *schema;
	const char *name;
	const char *macro_definition; // e.g. "(param1, param2) AS expr" or "(x, sep := ',') AS expr"
};

class DefaultFunctionGenerator : public DefaultGenerator {
public:
	DefaultFunctionGenerator(Catalog &catalog, SchemaCatalogEntry &schema);

	SchemaCatalogEntry &schema;

	DUCKDB_API static unique_ptr<CreateMacroInfo> CreateInternalMacroInfo(const DefaultMacro &default_macro);
	//! Whether the built-in macro list defines a macro of this name in this schema
	static bool IsDefaultMacro(const Identifier &schema, const Identifier &name);
	//! The built-in macro of this name in this schema, or nullptr when there is none
	static unique_ptr<CreateMacroInfo> GetDefaultMacroInfo(const Identifier &schema, const Identifier &name);

public:
	unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction transaction, const Identifier &entry_name) override;
	unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override;
	vector<Identifier> GetDefaultEntries() override;
	vector<Identifier> GetDefaultEntriesWithoutContext() override {
		return extension_names;
	}
	bool LockDuringCreate() const override {
		// Creating these entries does not access the catalog.
		return true;
	}

	//! Only one static extension list can be installed in this generator.
	void RegisterExtensionFunctions(vector<Identifier> names,
	                                std::function<unique_ptr<CatalogEntry>(const Identifier &)> create_entry);
	void ClearExtensionFunctions();

private:
	vector<Identifier> extension_names;
	std::function<unique_ptr<CatalogEntry>(const Identifier &)> create_extension_entry;
};

} // namespace duckdb
