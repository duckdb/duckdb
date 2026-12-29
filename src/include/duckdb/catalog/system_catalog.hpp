//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/system_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/system_catalog_set.hpp"

namespace duckdb {

//! The system catalog holds the built-in and extension functions, types and views.
//! Its schemas and their entries are not transactional. Changes are visible to everyone right away.
class SystemCatalog : public Catalog {
public:
	explicit SystemCatalog(AttachedDatabase &db);
	~SystemCatalog() override;

public:
	void Initialize(bool load_builtin) override;
	string GetCatalogType() override {
		return "duckdb";
	}
	bool SupportsNestedSchemas() const override {
		return true;
	}
	//! Entries of the system catalog are not transactional. Lookups do not start a transaction in the system database.
	CatalogTransaction GetCatalogTransaction(ClientContext &context) override;
	//! The version of the system database, which changes when databases are attached or detached
	optional_idx GetCatalogVersion(ClientContext &context) override;

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;
	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;

	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	bool InMemory() override;
	string GetDBPath() override;

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;
	void Verify() override;

private:
	SystemCatalogSet schemas;
};

} // namespace duckdb
