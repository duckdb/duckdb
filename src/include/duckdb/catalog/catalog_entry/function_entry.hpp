//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/function_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/standard_entry.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"

namespace duckdb {

//! A function in the catalog
class FunctionEntry : public StandardEntry {
public:
	FunctionEntry(CatalogType type, Catalog &catalog, SchemaCatalogEntry &schema, CreateFunctionInfo &info)
	    : StandardEntry(type, schema, catalog, info.GetFunctionName()) {
		descriptions = std::move(info.descriptions);
		alias_of = std::move(info.alias_of);
		this->dependencies = info.dependencies;
		this->internal = info.internal;
		this->extension_name = info.extension_name;
	}

	Identifier alias_of;
	vector<FunctionDescription> descriptions;

	//! Whether this is the function with the given name or an alias of it (an alias is a separate catalog entry)
	bool IsFunctionOrAlias(const string &function_name) const {
		return name == function_name || alias_of == function_name;
	}
};
} // namespace duckdb
