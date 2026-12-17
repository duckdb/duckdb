//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/system_schema_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/system_catalog_set.hpp"

namespace duckdb {

//! A schema of the system catalog. It holds built-in and extension functions, types and views, non-transactionally.
class SystemSchemaEntry : public SchemaCatalogEntry {
public:
	SystemSchemaEntry(Catalog &catalog, CreateSchemaInfo &info,
	                  optional_ptr<SchemaCatalogEntry> parent_schema = nullptr);

public:
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table) override;
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
	optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
	                                               CreateTableFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction,
	                                              CreateCopyFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
	                                                CreatePragmaFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCoordinateSystem(CatalogTransaction transaction,
	                                                  CreateCoordinateSystemInfo &info) override;
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;
	//! Create the function, or add its overloads to the scalar function by its name. An overload that exists already
	//! makes it a conflict that info.on_conflict resolves.
	optional_ptr<CatalogEntry> CreateOrMergeFunction(CatalogTransaction transaction, CreateFunctionInfo &info);
	//! Create a nested schema inside this schema
	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info);
	void Alter(CatalogTransaction transaction, AlterInfo &info) override;
	using SchemaCatalogEntry::Scan;
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void Scan(CatalogTransaction transaction, CatalogType type,
	          const std::function<void(CatalogEntry &)> &callback) override;
	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	//! Refused unless info.allow_drop_internal is set. Such a drop is immediate and a rollback does not undo it.
	void DropEntry(ClientContext &context, DropInfo &info) override;
	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;
	CatalogSet::EntryLookup LookupEntryDetailed(CatalogTransaction transaction,
	                                            const EntryLookupInfo &lookup_info) override;
	SimilarCatalogEntry GetSimilarEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;

	unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;

	void Verify(Catalog &catalog) override;

	//! Replace the generator of default entries of the given type, e.g. to provide extension coordinate systems.
	//! The entries of the previous generator are created first, so they remain available.
	DUCKDB_API void SetDefaultGenerator(CatalogType type, unique_ptr<DefaultGenerator> defaults);

private:
	//! Get the set for the specified type, or nullptr if the system catalog cannot hold entries of this type
	optional_ptr<SystemCatalogSet> TryGetCatalogSet(CatalogType type);
	SystemCatalogSet &GetCatalogSet(CatalogType type);
	optional_ptr<CatalogEntry> AddEntry(CatalogTransaction transaction, unique_ptr<StandardEntry> entry,
	                                    OnCreateConflict on_conflict);

private:
	//! The nested schemas
	SystemCatalogSet schemas;
	//! The views (the system catalog holds no tables)
	SystemCatalogSet views;
	//! The table functions and table macros
	SystemCatalogSet table_functions;
	SystemCatalogSet copy_functions;
	SystemCatalogSet pragma_functions;
	//! The scalar, aggregate and window functions and the scalar macros
	SystemCatalogSet functions;
	SystemCatalogSet types;
	SystemCatalogSet coordinate_systems;
};

} // namespace duckdb
