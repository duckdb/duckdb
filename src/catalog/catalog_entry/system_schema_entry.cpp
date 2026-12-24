#include "duckdb/catalog/catalog_entry/system_schema_entry.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/coordinate_system_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/pragma_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/default/default_coordinate_systems.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/catalog/default/default_table_functions.hpp"
#include "duckdb/catalog/default/default_types.hpp"
#include "duckdb/catalog/default/default_views.hpp"
#include "duckdb/catalog/similar_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/legacy_case.hpp"

namespace duckdb {

SystemSchemaEntry::SystemSchemaEntry(Catalog &catalog, CreateSchemaInfo &info,
                                     optional_ptr<SchemaCatalogEntry> parent_schema_p)
    : SchemaCatalogEntry(catalog, info, parent_schema_p), schemas(catalog),
      views(catalog, make_uniq<DefaultViewGenerator>(catalog, *this)),
      table_functions(catalog, make_uniq<DefaultTableFunctionGenerator>(catalog, *this)), copy_functions(catalog),
      pragma_functions(catalog), functions(catalog, make_uniq<DefaultFunctionGenerator>(catalog, *this)),
      types(catalog, make_uniq<DefaultTypeGenerator>(catalog, *this)),
      coordinate_systems(catalog, make_uniq<DefaultCoordinateSystemGenerator>(catalog, *this)) {
	D_ASSERT(catalog.IsSystemCatalog());
}

unique_ptr<CatalogEntry> SystemSchemaEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateSchemaInfo>();
	return make_uniq<SystemSchemaEntry>(catalog, cast_info, parent_schema);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	auto entry = make_uniq<SystemSchemaEntry>(catalog, info, *this);
	auto result = entry.get();
	if (!schemas.CreateEntry(transaction, std::move(entry))) {
		if (info.ShouldReplaceOnConflict()) {
			throw CatalogException("Cannot drop entry %s because it is an internal system entry", info.SchemaName());
		}
		return nullptr;
	}
	return result;
}

optional_ptr<SystemCatalogSet> SystemSchemaEntry::TryGetCatalogSet(CatalogType type) {
	switch (type) {
	case CatalogType::VIEW_ENTRY:
	case CatalogType::TABLE_ENTRY:
		return views;
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return table_functions;
	case CatalogType::COPY_FUNCTION_ENTRY:
		return copy_functions;
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
		return pragma_functions;
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		return functions;
	case CatalogType::COORDINATE_SYSTEM_ENTRY:
		return coordinate_systems;
	case CatalogType::TYPE_ENTRY:
		return types;
	case CatalogType::SCHEMA_ENTRY:
		return schemas;
	case CatalogType::INDEX_ENTRY:
	case CatalogType::SEQUENCE_ENTRY:
		// the system catalog holds no indexes or sequences
		return nullptr;
	default:
		throw InternalException({{"catalog_type", CatalogTypeToString(type)}}, "Unsupported catalog type in schema");
	}
}

SystemCatalogSet &SystemSchemaEntry::GetCatalogSet(CatalogType type) {
	auto set = TryGetCatalogSet(type);
	if (!set) {
		throw CatalogException("Cannot create a %s in the system catalog", CatalogTypeToString(type));
	}
	return *set;
}

optional_ptr<CatalogEntry> SystemSchemaEntry::AddEntry(CatalogTransaction transaction, unique_ptr<StandardEntry> entry,
                                                       OnCreateConflict on_conflict) {
	auto entry_name = entry->name;
	auto entry_type = entry->type;
	auto &set = GetCatalogSet(entry_type);
	return set.CreateOrReplaceEntry(
	    transaction, entry_name, [&](optional_ptr<CatalogEntry> existing) -> unique_ptr<CatalogEntry> {
		    if (!existing) {
			    return std::move(entry);
		    }
		    switch (on_conflict) {
		    case OnCreateConflict::REPLACE_ON_CONFLICT:
			    if (existing->type != entry_type) {
				    throw CatalogException("Existing object %s is of type %s, trying to replace with type %s",
				                           entry_name, CatalogTypeToString(existing->type),
				                           CatalogTypeToString(entry_type));
			    }
			    return std::move(entry);
		    case OnCreateConflict::ERROR_ON_CONFLICT:
			    throw CatalogException::EntryAlreadyExists(existing->type, entry_name);
		    default:
			    return nullptr;
		    }
	    });
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
	throw CatalogException("Cannot create a table in the system catalog");
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                          TableCatalogEntry &table) {
	throw CatalogException("Cannot create an index in the system catalog");
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) {
	throw CatalogException("Cannot create a sequence in the system catalog");
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) {
	if (info.on_conflict == OnCreateConflict::ALTER_ON_CONFLICT) {
		// an existing function gets the new overloads added to it
		return GetCatalogSet(info.type).CreateOrAlterEntry(
		    transaction, info.GetFunctionName(),
		    [&]() -> unique_ptr<CatalogEntry> { return CreateFunctionEntry(catalog, *this, info); },
		    [&]() { return info.GetAlterInfo(); });
	}
	return AddEntry(transaction, CreateFunctionEntry(catalog, *this, info), info.on_conflict);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateOrMergeFunction(CatalogTransaction transaction,
                                                                    CreateFunctionInfo &info) {
	auto &set = GetCatalogSet(info.type);
	return set.CreateOrReplaceEntry(
	    transaction, info.GetFunctionName(), [&](optional_ptr<CatalogEntry> existing) -> unique_ptr<CatalogEntry> {
		    if (!existing) {
			    return CreateFunctionEntry(catalog, *this, info);
		    }
		    if (existing->type == CatalogType::SCALAR_FUNCTION_ENTRY &&
		        info.type == CatalogType::SCALAR_FUNCTION_ENTRY) {
			    auto &new_info = info.Cast<CreateScalarFunctionInfo>();
			    auto merged = new_info.functions;
			    if (merged.MergeFunctionSet(existing->Cast<ScalarFunctionCatalogEntry>().functions)) {
				    new_info.functions = std::move(merged);
				    return CreateFunctionEntry(catalog, *this, info);
			    }
		    }
		    switch (info.on_conflict) {
		    case OnCreateConflict::REPLACE_ON_CONFLICT:
			    if (existing->type != info.type) {
				    throw CatalogException("Existing object %s is of type %s, trying to replace with type %s",
				                           info.GetFunctionName(), CatalogTypeToString(existing->type),
				                           CatalogTypeToString(info.type));
			    }
			    return CreateFunctionEntry(catalog, *this, info);
		    case OnCreateConflict::IGNORE_ON_CONFLICT:
			    return nullptr;
		    default:
			    throw CatalogException::EntryAlreadyExists(existing->type, info.GetFunctionName());
		    }
	    });
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	LegacyCase::Normalize(catalog, info);
	auto view = make_uniq<ViewCatalogEntry>(catalog, *this, info);
	return AddEntry(transaction, std::move(view), info.on_conflict);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	auto type_entry = make_uniq<TypeCatalogEntry>(catalog, *this, info);
	return AddEntry(transaction, std::move(type_entry), info.on_conflict);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateCoordinateSystem(CatalogTransaction transaction,
                                                                     CreateCoordinateSystemInfo &info) {
	auto coordinate_system = make_uniq<CoordinateSystemCatalogEntry>(catalog, *this, info);
	coordinate_system->internal = info.internal;
	return AddEntry(transaction, std::move(coordinate_system), info.on_conflict);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                  CreateTableFunctionInfo &info) {
	auto table_function = make_uniq<TableFunctionCatalogEntry>(catalog, *this, info);
	table_function->internal = info.internal;
	return AddEntry(transaction, std::move(table_function), info.on_conflict);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                                 CreateCopyFunctionInfo &info) {
	auto copy_function = make_uniq<CopyFunctionCatalogEntry>(catalog, *this, info);
	copy_function->internal = info.internal;
	return AddEntry(transaction, std::move(copy_function), info.on_conflict);
}

optional_ptr<CatalogEntry> SystemSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                   CreatePragmaFunctionInfo &info) {
	auto pragma_function = make_uniq<PragmaFunctionCatalogEntry>(catalog, *this, info);
	pragma_function->internal = info.internal;
	return AddEntry(transaction, std::move(pragma_function), info.on_conflict);
}

void SystemSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	auto type = info.GetCatalogType();
	if (info.type == AlterType::CHANGE_OWNERSHIP) {
		throw CatalogException("Cannot change the ownership of entries in the system catalog");
	}
	auto &name = info.GetQualifiedName().Name();
	auto set = TryGetCatalogSet(type);
	if (!set || !set->AlterEntry(transaction, name, info)) {
		throw CatalogException::MissingEntry(type, name, string());
	}
}

void SystemSchemaEntry::Scan(ClientContext &context, CatalogType type,
                             const std::function<void(CatalogEntry &)> &callback) {
	Scan(GetCatalogTransaction(context), type, callback);
}

void SystemSchemaEntry::Scan(CatalogTransaction transaction, CatalogType type,
                             const std::function<void(CatalogEntry &)> &callback) {
	auto set = TryGetCatalogSet(type);
	if (set) {
		set->Scan(transaction, callback);
	}
}

void SystemSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	auto set = TryGetCatalogSet(type);
	if (set) {
		set->Scan(callback);
	}
}

void SystemSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	auto &name = info.GetQualifiedName().Name();
	auto set = TryGetCatalogSet(info.type);
	if (!set) {
		throw InternalException("Failed to drop entry %s - entry could not be found", name);
	}
	// Validate and remove under one lock, so a concurrent change cannot slip in between.
	// Running queries keep the retired entry alive. The drop is immediate and a rollback does not undo it.
	auto dropped = set->DropEntry(name, [&](CatalogEntry &existing_entry) {
		if (!info.allow_drop_internal) {
			throw CatalogException("Cannot drop entry %s because it is an internal system entry", existing_entry.name);
		}
		if (existing_entry.type != info.type) {
			throw CatalogException("Existing object %s is of type %s, trying to drop type %s", name,
			                       CatalogTypeToString(existing_entry.type), CatalogTypeToString(info.type));
		}
	});
	if (!dropped && info.if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		// another drop removed the entry after the lookup
		throw CatalogException::MissingEntry(info.type, name, string());
	}
}

optional_ptr<CatalogEntry> SystemSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                          const EntryLookupInfo &lookup_info) {
	return LookupEntryDetailed(transaction, lookup_info).result;
}

CatalogSet::EntryLookup SystemSchemaEntry::LookupEntryDetailed(CatalogTransaction transaction,
                                                               const EntryLookupInfo &lookup_info) {
	auto set = TryGetCatalogSet(lookup_info.GetCatalogType());
	if (!set) {
		return CatalogSet::EntryLookup {nullptr, CatalogSet::EntryLookup::FailureReason::NOT_PRESENT};
	}
	return set->GetEntryDetailed(transaction, lookup_info.GetEntryIdentifier());
}

SimilarCatalogEntry SystemSchemaEntry::GetSimilarEntry(CatalogTransaction transaction,
                                                       const EntryLookupInfo &lookup_info) {
	auto set = TryGetCatalogSet(lookup_info.GetCatalogType());
	if (!set) {
		return SimilarCatalogEntry();
	}
	return set->SimilarEntry(transaction, lookup_info.GetEntryIdentifier());
}

void SystemSchemaEntry::SetDefaultGenerator(CatalogType type, unique_ptr<DefaultGenerator> defaults) {
	GetCatalogSet(type).SetDefaultGenerator(std::move(defaults));
}

void SystemSchemaEntry::Verify(Catalog &catalog) {
	InCatalogEntry::Verify(catalog);

	schemas.Verify(catalog);
	views.Verify(catalog);
	table_functions.Verify(catalog);
	copy_functions.Verify(catalog);
	pragma_functions.Verify(catalog);
	functions.Verify(catalog);
	types.Verify(catalog);
	coordinate_systems.Verify(catalog);
}

} // namespace duckdb
