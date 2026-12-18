#include "duckdb/main/extension/extension_loader.hpp"

#include "duckdb/function/scalar_function.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_data/create_window_function_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/catalog/default/default_table_functions.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/main/extension_install_info.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/execution/index/index_type_set.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/profiler/metrics_manager.hpp"

#include "duckdb/main/extension_callback_manager.hpp"
#include "re2/re2.h"

namespace duckdb {

ExtensionLoader::ExtensionLoader(const ExtensionActiveLoad &load_info)
    : db(load_info.db), extension_info(load_info.info) {
	loader_info.extension_name = load_info.extension_name;
	loader_info.extension_alias = load_info.alias;
}

ExtensionLoader::ExtensionLoader(DatabaseInstance &db, const string &name) : db(db) {
	loader_info.extension_name = Identifier(name);
}

DatabaseInstance &ExtensionLoader::GetDatabaseInstance() const {
	return db;
}

void ExtensionLoader::SetDescription(const string &description) {
	loader_info.extension_description = description;
}

void ExtensionLoader::UseDedicatedSchemaForExtension(const Identifier &extension_schema_name) {
	CreateSchema(extension_schema_name);
	UseDefaultSchema(extension_schema_name);
	AddSchemaToSearchPath(extension_schema_name);
}

void ExtensionLoader::UseDedicatedSchemaForExtension() {
	auto registered_ext_name = GetRegisteredExtensionName();
	UseDedicatedSchemaForExtension(registered_ext_name);
}

void ExtensionLoader::CreateSchema(const Identifier &name) const {
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);

	CreateSchemaInfo info;
	info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), name, info.GetQualifiedName().Name()));
	info.internal = true;
	// TODO; we can give the user more control here
	info.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	system_catalog.CreateSchema(data, info);
}

void ExtensionLoader::UseDefaultSchema(const Identifier &name) {
	if (loader_info.extension_schema != DEFAULT_SCHEMA && name != DEFAULT_SCHEMA &&
	    loader_info.extension_schema != name) {
		throw InvalidInputException("Cannot set extension schema to %s, schema is already set to %s", name,
		                            loader_info.extension_schema);
	}
	if (name == "pg_catalog") {
		throw InvalidInputException("Cannot set default extension schema to %s", name);
	}
	if (name == DEFAULT_SCHEMA) {
		loader_info.extension_schema = Identifier::DefaultSchema();
		return;
	}
	loader_info.extension_schema = name;
}

void ExtensionLoader::AddSchemaToSearchPath(const Identifier &schema_name) const {
	// adds an explicitly set extension schema to the search path
	if (loader_info.extension_schema != schema_name || schema_name == DEFAULT_SCHEMA ||
	    loader_info.extension_schema == DEFAULT_SCHEMA) {
		throw InvalidInputException("Cannot add schema %s to search path, first set the extension schema explicitly "
		                            "with UseDefaultSchema()",
		                            schema_name);
	}

	// check if schema already exists in the system catalog
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto schema = system_catalog.GetSchema(data, schema_name, OnEntryNotFound::RETURN_NULL);
	if (!schema) {
		throw InvalidInputException("Cannot add schema %s to search path: schema does not exist. "
		                            "Call CreateExtensionSchema() first.",
		                            schema_name);
	}

	// TODO: remove extension schema from search path if loading extension failed
	ExtensionCallbackManager::Get(db).AddExtensionSchema(loader_info.extension_schema);
}

void ExtensionLoader::RefreshSearchPath(ClientContext &context) {
	ClientData::Get(context).catalog_search_path->RefreshSetPaths();
}

void ExtensionLoader::FinalizeLoad() {
	// Set extension description, if provided
	if (!loader_info.extension_description.empty() && extension_info) {
		auto info = make_uniq<ExtensionLoadedInfo>();
		info->description = loader_info.extension_description;
		extension_info->load_info = std::move(info);
	}
}

void ExtensionLoader::RegisterFunction(ScalarFunction function) {
	ScalarFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	RegisterFunction(std::move(set));
}

void ExtensionLoader::RegisterFunction(ScalarFunctionSet function) {
	CreateScalarFunctionInfo info(std::move(function));
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema, info.GetQualifiedName().Name()));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	RegisterFunction(std::move(info));
}

void ExtensionLoader::RegisterFunction(CreateScalarFunctionInfo function) {
	D_ASSERT(!function.functions.name.empty());
	function.extension_name = GetRegisteredExtensionName();
	if (function.GetQualifiedName().Schema() == DEFAULT_SCHEMA) {
		function.SetQualifiedName(QualifiedName(function.GetQualifiedName().Catalog(), loader_info.extension_schema,
		                                        function.GetQualifiedName().Name()));
	}
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateFunction(data, function);
}

void ExtensionLoader::RegisterFunction(AggregateFunction function) {
	AggregateFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	RegisterFunction(std::move(set));
}

void ExtensionLoader::RegisterFunction(AggregateFunctionSet function) {
	CreateAggregateFunctionInfo info(std::move(function));
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema, info.GetQualifiedName().Name()));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	RegisterFunction(std::move(info));
}

void ExtensionLoader::RegisterFunction(CreateAggregateFunctionInfo function) {
	D_ASSERT(!function.functions.name.empty());
	if (function.GetQualifiedName().Schema() == DEFAULT_SCHEMA) {
		function.SetQualifiedName(QualifiedName(function.GetQualifiedName().Catalog(), loader_info.extension_schema,
		                                        function.GetQualifiedName().Name()));
	}
	function.extension_name = GetRegisteredExtensionName();
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateFunction(data, function);
}

void ExtensionLoader::RegisterFunction(WindowFunction function) {
	WindowFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	RegisterFunction(std::move(set));
}

void ExtensionLoader::RegisterFunction(WindowFunctionSet function) {
	CreateWindowFunctionInfo info(std::move(function));
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema, info.GetQualifiedName().Name()));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	RegisterFunction(std::move(info));
}

void ExtensionLoader::RegisterFunction(CreateWindowFunctionInfo function) {
	D_ASSERT(!function.functions.name.empty());
	if (function.GetQualifiedName().Schema() == DEFAULT_SCHEMA) {
		function.SetQualifiedName(QualifiedName(function.GetQualifiedName().Catalog(), loader_info.extension_schema,
		                                        function.GetQualifiedName().Name()));
	}
	function.extension_name = GetRegisteredExtensionName();
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateFunction(data, function);
}

void ExtensionLoader::RegisterFunction(CreateSecretFunction function) {
	D_ASSERT(!function.secret_type.empty());
	auto &config = DBConfig::GetConfig(db);
	config.secret_manager->RegisterSecretFunction(std::move(function), OnCreateConflict::ERROR_ON_CONFLICT);
}

void ExtensionLoader::RegisterFunction(TableFunction function) {
	TableFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	RegisterFunction(std::move(set));
}

void ExtensionLoader::RegisterFunction(TableFunctionSet function) {
	D_ASSERT(!function.name.empty());
	CreateTableFunctionInfo info(std::move(function));
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema, info.GetQualifiedName().Name()));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	RegisterFunction(std::move(info));
}

void ExtensionLoader::RegisterFunction(CreateTableFunctionInfo info) {
	D_ASSERT(!info.functions.name.empty());
	info.extension_name = GetRegisteredExtensionName();
	if (info.GetQualifiedName().Schema() == DEFAULT_SCHEMA) {
		info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema,
		                                    info.GetQualifiedName().Name()));
	}
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateFunction(data, info);
}

void ExtensionLoader::RegisterFunction(PragmaFunction function) {
	D_ASSERT(!function.name.empty());
	PragmaFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	RegisterFunction(std::move(set));
}

void ExtensionLoader::RegisterFunction(PragmaFunctionSet function) {
	D_ASSERT(!function.name.empty());
	RegisterFunction(CreatePragmaFunctionInfo(std::move(function)));
}

void ExtensionLoader::RegisterFunction(CreatePragmaFunctionInfo info) {
	D_ASSERT(!info.functions.name.empty());
	info.extension_name = GetRegisteredExtensionName();
	if (info.GetQualifiedName().Schema() == DEFAULT_SCHEMA) {
		info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema,
		                                    info.GetQualifiedName().Name()));
	}
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreatePragmaFunction(data, info);
}

void ExtensionLoader::RegisterFunction(CopyFunction function) {
	CreateCopyFunctionInfo info(std::move(function));
	info.extension_name = GetRegisteredExtensionName();
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema, info.GetQualifiedName().Name()));
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateCopyFunction(data, info);
}

//! The built-in macro a lookup without a client context does not create yet, or nullptr when there is none
static unique_ptr<CreateInfo> GetBuiltInMacroInfo(CatalogType type, const Identifier &schema, const Identifier &name) {
	if (type == CatalogType::MACRO_ENTRY && DefaultFunctionGenerator::IsDefaultMacro(schema, name)) {
		return DefaultFunctionGenerator::GetDefaultMacroInfo(schema, name);
	}
	if (type == CatalogType::TABLE_MACRO_ENTRY) {
		return DefaultTableFunctionGenerator::GetDefaultTableMacroInfo(schema, name);
	}
	return nullptr;
}

void ExtensionLoader::RegisterFunction(CreateMacroInfo &info) {
	info.extension_name = GetRegisteredExtensionName();
	if (info.GetQualifiedName().Schema() == DEFAULT_SCHEMA) {
		info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema,
		                                    info.GetQualifiedName().Name()));
	}
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto &schema = system_catalog.GetSchema(data, info.GetQualifiedName().Schema());
	auto &name = info.GetQualifiedName().Name();
	auto existing = schema.GetEntry(data, info.type, name);
	unique_ptr<CreateInfo> merged_info;
	vector<FunctionDescription> descriptions;
	if (existing && existing->type == info.type) {
		auto &existing_macro = existing->Cast<MacroCatalogEntry>();
		merged_info = existing_macro.GetInfo();
		descriptions = existing_macro.descriptions;
	} else if (!existing) {
		merged_info = GetBuiltInMacroInfo(info.type, schema.name, name);
	}
	if (merged_info) {
		// a macro of this name exists already. The macros of this one become its overloads
		auto &merged = merged_info->Cast<CreateMacroInfo>();
		for (auto &macro : info.macros) {
			// the signature of the overload: its parameters without defaults, an untyped one as ANY
			vector<LogicalType> signature;
			for (idx_t i = 0; i < macro->parameters.size(); i++) {
				const auto untyped = i >= macro->types.size() || macro->types[i].id() == LogicalTypeId::UNKNOWN;
				signature.push_back(untyped ? LogicalType(LogicalTypeId::ANY) : macro->types[i]);
			}
			for (auto &registered : merged.macros) {
				if (registered->MatchesSignature(signature)) {
					throw CatalogException("Macro \"%s\" already has an overload with the same parameter types",
					                       name.GetIdentifierName());
				}
			}
			merged.macros.push_back(std::move(macro));
		}
		merged.descriptions = std::move(descriptions);
		merged.descriptions.insert(merged.descriptions.end(), info.descriptions.begin(), info.descriptions.end());
		merged.extension_name = info.extension_name;
		merged.internal = true;
		merged.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		system_catalog.CreateFunction(data, merged);
		return;
	}
	system_catalog.CreateFunction(data, info);
}

void ExtensionLoader::RegisterCoordinateSystem(CreateCoordinateSystemInfo &info) {
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateCoordinateSystem(data, info);
}

void ExtensionLoader::AddFunctionOverload(ScalarFunction function) {
	auto &scalar_function = GetFunction(function.name);
	scalar_function.functions.AddFunction(scalar_function.FinalizeFunction(std::move(function)));
}

void ExtensionLoader::AddFunctionOverload(ScalarFunctionSet functions) { // NOLINT
	D_ASSERT(!functions.name.empty());
	auto &scalar_function = GetFunction(functions.name);
	for (auto &function : functions.functions) {
		function = scalar_function.FinalizeFunction(*function);
	}
	for (auto &function : functions.functions) {
		scalar_function.functions.AddFunction(std::move(function));
	}
}

void ExtensionLoader::AddFunctionOverload(TableFunctionSet functions) { // NOLINT
	auto &table_function = GetTableFunction(functions.name);
	functions.ApplyToFunctions([&](TableFunction &function) { table_function.FinalizeFunction(function); });
	for (auto &function : functions.functions) {
		table_function.functions.AddFunction(std::move(function));
	}
}

static optional_ptr<CatalogEntry> TryGetEntry(DatabaseInstance &db, const Identifier &name, CatalogType type) {
	D_ASSERT(!name.empty());
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto &schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	return schema.GetEntry(data, type, name);
}

optional_ptr<CatalogEntry> ExtensionLoader::TryGetFunction(const Identifier &name) {
	return TryGetEntry(db, name, CatalogType::SCALAR_FUNCTION_ENTRY);
}

ScalarFunctionCatalogEntry &ExtensionLoader::GetFunction(const Identifier &name) {
	auto catalog_entry = TryGetFunction(name);
	if (!catalog_entry) {
		throw InvalidInputException("Function with name %s not found in ExtensionLoader::GetFunction", name);
	}
	return catalog_entry->Cast<ScalarFunctionCatalogEntry>();
}

optional_ptr<CatalogEntry> ExtensionLoader::TryGetTableFunction(const Identifier &name) {
	return TryGetEntry(db, name, CatalogType::TABLE_FUNCTION_ENTRY);
}

TableFunctionCatalogEntry &ExtensionLoader::GetTableFunction(const Identifier &name) {
	auto catalog_entry = TryGetTableFunction(name);
	if (!catalog_entry) {
		throw InvalidInputException("Function with name %s not found in ExtensionLoader::GetTableFunction", name);
	}
	return catalog_entry->Cast<TableFunctionCatalogEntry>();
}

void ExtensionLoader::RegisterType(string type_name, LogicalType type, bind_logical_type_function_t bind_modifiers) {
	D_ASSERT(!type_name.empty());
	CreateTypeInfo info(std::move(type_name), std::move(type), bind_modifiers);
	RegisterType(info);
}

void ExtensionLoader::RegisterType(string type_name, LogicalType type, TypeConstructorSet constructors) {
	D_ASSERT(!type_name.empty());
	CreateTypeInfo info(std::move(type_name), std::move(type), std::move(constructors));
	RegisterType(info);
}

void ExtensionLoader::RegisterType(CreateTypeInfo &info) {
	info.temporary = true;
	info.internal = true;
	info.extension_name = GetRegisteredExtensionName();
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), loader_info.extension_schema, info.GetQualifiedName().Name()));
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	system_catalog.CreateType(data, info);
}

void ExtensionLoader::RegisterSecretType(SecretType secret_type) {
	auto &config = DBConfig::GetConfig(db);
	config.secret_manager->RegisterSecretType(secret_type);
}

void ExtensionLoader::RegisterLogSink(const string &name, shared_ptr<LogSink> sink) {
	if (LogManager::IsBuiltInLogSinkName(name)) {
		throw InvalidInputException("'%s' is a built-in log sink name", name);
	}
	if (!db.GetLogManager().RegisterLogSink(name, sink, GetRegisteredExtensionName().GetIdentifierName())) {
		throw InvalidInputException("Registered log sink '%s' already exists", name);
	}
}

void ExtensionLoader::RegisterLogType(unique_ptr<LogType> type) {
	type->extension_name = GetRegisteredExtensionName().GetIdentifierName();
	db.GetLogManager().RegisterLogType(std::move(type));
}

void ExtensionLoader::RegisterIndexType(const IndexType &index_type) {
	auto attributed = index_type;
	attributed.extension_name = GetRegisteredExtensionName().GetIdentifierName();
	DBConfig::GetConfig(db).GetIndexTypes().RegisterIndexType(attributed);
}

void ExtensionLoader::RegisterFileSystem(unique_ptr<BaseFileSystem> fs) {
	VirtualFileSystem::Get(db).RegisterSubSystem(std::move(fs), GetRegisteredExtensionName().GetIdentifierName());
}

void ExtensionLoader::RegisterStorageExtension(const string &name, shared_ptr<StorageExtension> storage_extension) {
	DBConfig::GetConfig(db).GetCallbackManager().Register(name, std::move(storage_extension),
	                                                      GetRegisteredExtensionName().GetIdentifierName());
}

void ExtensionLoader::RegisterReplacementScan(ReplacementScan scan) {
	scan.extension_name = GetRegisteredExtensionName().GetIdentifierName();
	DBConfig::GetConfig(db).replacement_scans.push_back(std::move(scan));
}

void ExtensionLoader::RegisterCastFunction(const LogicalType &source, const LogicalType &target,
                                           bind_cast_function_t bind_function, int64_t implicit_cast_cost) {
	auto &config = DBConfig::GetConfig(db);
	auto &casts = config.GetCastFunctions();
	casts.RegisterCastFunction(source, target, bind_function, implicit_cast_cost);
}

void ExtensionLoader::RegisterCastFunction(const LogicalType &source, const LogicalType &target,
                                           bind_cast_function_t bind_function, shared_ptr<BindCastInfo> bind_info,
                                           int64_t implicit_cast_cost) {
	auto &config = DBConfig::GetConfig(db);
	config.GetCastFunctions().RegisterCastFunction(source, target, bind_function, std::move(bind_info),
	                                               implicit_cast_cost);
}

void ExtensionLoader::RegisterCastFunction(const LogicalType &source, const LogicalType &target, BoundCastInfo function,
                                           int64_t implicit_cast_cost) {
	auto &config = DBConfig::GetConfig(db);
	auto &casts = config.GetCastFunctions();
	casts.RegisterCastFunction(source, target, std::move(function), implicit_cast_cost);
}

void ExtensionLoader::RegisterCombineTypesRule(CombineTypesRule rule) {
	DBConfig::GetConfig(db).GetCastFunctions().RegisterCombineTypesRule(rule);
}

void ExtensionLoader::RegisterMetric(MetricInfo info) {
	MetricsManager::Get(db).RegisterMetric(std::move(info));
}

} // namespace duckdb
