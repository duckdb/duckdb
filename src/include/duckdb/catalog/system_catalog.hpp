//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/system_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/catalog/system_catalog_set.hpp"

namespace duckdb {

//! The system catalog holds the built-in and extension functions, types and views.
//! Its schemas and their entries are not transactional: changes are visible to everyone right away.
//! It is a DuckCatalog so that the (transactional) secret storage can still keep its entries in it.
class SystemCatalog : public DuckCatalog {
public:
	explicit SystemCatalog(AttachedDatabase &db);
	~SystemCatalog() override;

public:
	void Initialize(bool load_builtin) override;

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;
	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	bool InMemory() override;
	string GetDBPath() override;
	bool IsEncrypted() const override;
	string GetEncryptionCipher() const override;

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;
	void Verify() override;

private:
	SystemCatalogSet schemas;
};

} // namespace duckdb
