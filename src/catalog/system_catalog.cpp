#include "duckdb/catalog/system_catalog.hpp"

#include "duckdb/catalog/catalog_entry/system_schema_entry.hpp"
#include "duckdb/catalog/default/default_schemas.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/function_list.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/transaction/system_transaction_manager.hpp"
#include "duckdb/transaction/transaction.hpp"

namespace duckdb {

SystemCatalog::SystemCatalog(AttachedDatabase &db)
    : Catalog(db), schemas(*this, make_uniq<DefaultSchemaGenerator>(*this)) {
}

SystemCatalog::~SystemCatalog() {
}

void SystemCatalog::Initialize(bool load_builtin) {
	auto transaction = CatalogTransaction::GetSystemTransaction(GetDatabase());

	CreateSchemaInfo info;
	info.SetQualifiedName(QualifiedName({Identifier::DefaultSchema()}, Identifier()));
	info.internal = true;
	info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	CreateSchema(transaction, info);

	if (load_builtin) {
		BuiltinFunctions builtin(transaction, *this);
		builtin.Initialize();

		FunctionList::RegisterFunctions(*this, transaction);
	}

	Verify();
}

CatalogTransaction SystemCatalog::GetCatalogTransaction(ClientContext &context) {
	auto transaction = CatalogTransaction::GetSystemTransaction(GetDatabase());
	transaction.context = &context;
	return transaction;
}

optional_idx SystemCatalog::GetCatalogVersion(ClientContext &context) {
	auto &transaction = Transaction::Get(context, *this);
	return SystemTransactionManager::Get(db).GetCatalogVersion(transaction);
}

optional_ptr<CatalogEntry> SystemCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	D_ASSERT(info.SchemaName().IsSet());
	if (!info.internal) {
		throw CatalogException("Cannot create schema %s in the system catalog", info.SchemaName());
	}
	if (!info.ParentSchemas().empty()) {
		EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, info.GetQualifiedName().Parent().Parent());
		auto parent =
		    LookupSchemaPath(transaction, lookup, OnEntryNotFound::THROW_EXCEPTION, [&](const EntryLookupInfo &root) {
			    auto entry = schemas.GetEntry(transaction, root.GetEntryIdentifier());
			    if (!entry) {
				    throw CatalogException("%s is not a catalog or schema", root.GetEntryIdentifier());
			    }
			    return entry;
		    });
		return parent->Cast<SystemSchemaEntry>().CreateSchema(transaction, info);
	}
	auto entry = make_uniq<SystemSchemaEntry>(*this, info);
	auto result = entry.get();
	if (schemas.CreateEntry(transaction, std::move(entry))) {
		return result;
	}
	if (info.ShouldReplaceOnConflict()) {
		throw CatalogException("Cannot drop entry %s because it is an internal system entry", info.SchemaName());
	}
	return nullptr;
}

void SystemCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, info.GetQualifiedName());
	auto schema = LookupSchema(GetCatalogTransaction(context), lookup, info.if_not_found);
	if (!schema) {
		return;
	}
	throw CatalogException("Cannot drop entry %s because it is an internal system entry", schema->name);
}

void SystemCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	auto transaction = GetCatalogTransaction(context);
	schemas.Scan(transaction, [&](CatalogEntry &entry) {
		auto &schema = entry.Cast<SchemaCatalogEntry>();
		schema.ScanSchemaTree(transaction, callback);
	});
}

optional_ptr<SchemaCatalogEntry> SystemCatalog::LookupSchema(CatalogTransaction transaction,
                                                             const EntryLookupInfo &schema_lookup,
                                                             OnEntryNotFound if_not_found) {
	return LookupSchemaPath(transaction, schema_lookup, if_not_found, [&](const EntryLookupInfo &lookup) {
		return schemas.GetEntry(transaction, lookup.GetEntryIdentifier());
	});
}

PhysicalOperator &SystemCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                   LogicalCreateTable &op, PhysicalOperator &plan) {
	throw CatalogException("Cannot create a table in the system catalog");
}

PhysicalOperator &SystemCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                            optional_ptr<PhysicalOperator> plan) {
	throw CatalogException("Cannot insert into the system catalog");
}

PhysicalOperator &SystemCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                            PhysicalOperator &plan) {
	throw CatalogException("Cannot delete from the system catalog");
}

PhysicalOperator &SystemCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                            PhysicalOperator &plan) {
	throw CatalogException("Cannot update the system catalog");
}

DatabaseSize SystemCatalog::GetDatabaseSize(ClientContext &context) {
	throw InternalException("The system catalog does not have storage");
}

bool SystemCatalog::InMemory() {
	return true;
}

string SystemCatalog::GetDBPath() {
	return string();
}

void SystemCatalog::Verify() {
#ifdef DEBUG
	Catalog::Verify();
	schemas.Verify(*this);
#endif
}

} // namespace duckdb
