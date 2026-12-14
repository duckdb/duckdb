#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/default/default_schemas.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/entry_scan_filters.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/catalog/dependency_list.hpp"
#include "duckdb/catalog/similar_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/original/std/sstream.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_data/create_window_function_info.hpp"
#include "duckdb/planner/legacy_case.hpp"

namespace duckdb {

SchemaCatalogEntry::SchemaCatalogEntry(Catalog &catalog, CreateSchemaInfo &info,
                                       optional_ptr<SchemaCatalogEntry> parent_schema_p)
    : InCatalogEntry(CatalogType::SCHEMA_ENTRY, catalog, info.SchemaName()), parent_schema(parent_schema_p) {
	this->internal = info.internal;
	this->comment = info.comment;
	this->tags = info.tags;
}

unique_ptr<StandardEntry> SchemaCatalogEntry::CreateFunctionEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                                  CreateFunctionInfo &info) {
	unique_ptr<StandardEntry> function;
	switch (info.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		function = make_uniq_base<StandardEntry, ScalarFunctionCatalogEntry>(catalog, schema,
		                                                                     info.Cast<CreateScalarFunctionInfo>());
		break;
	case CatalogType::TABLE_FUNCTION_ENTRY:
		function = make_uniq_base<StandardEntry, TableFunctionCatalogEntry>(catalog, schema,
		                                                                    info.Cast<CreateTableFunctionInfo>());
		break;
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		LegacyCase::Normalize(catalog, info);
		function = MacroCatalogEntry::Create(catalog, schema, info.Cast<CreateMacroInfo>());
		break;
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		D_ASSERT(info.type == CatalogType::AGGREGATE_FUNCTION_ENTRY);
		// create an aggregate function
		function = make_uniq_base<StandardEntry, AggregateFunctionCatalogEntry>(
		    catalog, schema, info.Cast<CreateAggregateFunctionInfo>());
		break;
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		D_ASSERT(info.type == CatalogType::WINDOW_FUNCTION_ENTRY);
		// create a window function
		function = make_uniq_base<StandardEntry, WindowFunctionCatalogEntry>(catalog, schema,
		                                                                     info.Cast<CreateWindowFunctionInfo>());
		break;
	default:
		throw InternalException("Unknown function type \"%s\"", CatalogTypeToString(info.type));
	}
	function->internal = info.internal;
	return function;
}

CatalogTransaction SchemaCatalogEntry::GetCatalogTransaction(ClientContext &context) {
	return catalog.GetCatalogTransaction(context);
}

optional_ptr<CatalogEntry> SchemaCatalogEntry::CreateIndex(ClientContext &context, CreateIndexInfo &info,
                                                           TableCatalogEntry &table) {
	return CreateIndex(GetCatalogTransaction(context), info, table);
}

SimilarCatalogEntry SchemaCatalogEntry::GetSimilarEntry(CatalogTransaction transaction,
                                                        const EntryLookupInfo &lookup_info) {
	SimilarCatalogEntry result;
	Scan(transaction, lookup_info.GetCatalogType(), [&](CatalogEntry &entry) {
		auto entry_score = StringUtil::SimilarityRating(entry.name.GetIdentifierName(), lookup_info.GetEntryName());
		if (entry_score > result.score) {
			result.score = entry_score;
			result.name = Identifier(entry.name.GetIdentifierName());
		}
	});
	return result;
}

optional_ptr<CatalogEntry> SchemaCatalogEntry::GetEntry(CatalogTransaction transaction, CatalogType type,
                                                        const Identifier &name) {
	EntryLookupInfo lookup_info(type, QualifiedName(name));
	return LookupEntry(transaction, lookup_info);
}

//! This should not be used, it's only implemented to not put the burden of implementing it on every derived class of
//! SchemaCatalogEntry
CatalogSet::EntryLookup SchemaCatalogEntry::LookupEntryDetailed(CatalogTransaction transaction,
                                                                const EntryLookupInfo &lookup_info) {
	CatalogSet::EntryLookup result;
	result.result = LookupEntry(transaction, lookup_info);
	if (!result.result) {
		result.reason = CatalogSet::EntryLookup::FailureReason::DELETED;
	} else {
		result.reason = CatalogSet::EntryLookup::FailureReason::SUCCESS;
	}
	return result;
}

vector<Identifier> SchemaCatalogEntry::GetSchemaPath() const {
	vector<Identifier> path;
	optional_ptr<const SchemaCatalogEntry> schema = this;
	while (schema) {
		path.push_back(schema->name);
		schema = schema->GetParentSchema().get();
	}
	std::reverse(path.begin(), path.end());
	return path;
}

QualifiedName SchemaCatalogEntry::GetQualifiedName(const Identifier &entry_name) const {
	return QualifiedName::FromCatalogSchema(catalog.GetName(), GetSchemaPath(), entry_name);
}

string SchemaCatalogEntry::GetSchemaName() const {
	return QualifiedName::FromPath(GetSchemaPath()).ToString();
}

void SchemaCatalogEntry::Scan(CatalogTransaction transaction, CatalogType type,
                              const std::function<void(CatalogEntry &)> &callback) {
	Scan(transaction.GetContext(), type, callback);
}

void SchemaCatalogEntry::Scan(ClientContext &context, SchemaScanInfo &info) {
	Scan(context, info.type, [&](CatalogEntry &entry) {
		if (!info.filter || info.filter->Accepts(context, entry)) {
			info.callback(entry);
		}
	});
}

template <class SCAN>
static void ScanSchemaTreeInternal(SchemaCatalogEntry &root, SCAN scan,
                                   const std::function<void(SchemaCatalogEntry &)> &callback) {
	vector<reference<SchemaCatalogEntry>> pending;
	pending.emplace_back(root);
	while (!pending.empty()) {
		auto &schema = pending.back().get();
		pending.pop_back();
		callback(schema);
		auto child_start = pending.size();
		scan(schema, [&](CatalogEntry &entry) { pending.emplace_back(entry.Cast<SchemaCatalogEntry>()); });
		std::reverse(pending.begin() + NumericCast<int64_t>(child_start), pending.end());
	}
}

void SchemaCatalogEntry::ScanSchemaTree(CatalogTransaction transaction,
                                        const std::function<void(SchemaCatalogEntry &)> &callback) {
	ScanSchemaTreeInternal(
	    *this,
	    [&](SchemaCatalogEntry &schema, const std::function<void(CatalogEntry &)> &visit) {
		    schema.Scan(transaction, CatalogType::SCHEMA_ENTRY, visit);
	    },
	    callback);
}

void SchemaCatalogEntry::ScanSchemaTree(const std::function<void(SchemaCatalogEntry &)> &callback) {
	ScanSchemaTreeInternal(
	    *this,
	    [](SchemaCatalogEntry &schema, const std::function<void(CatalogEntry &)> &visit) {
		    schema.Scan(CatalogType::SCHEMA_ENTRY, visit);
	    },
	    callback);
}

unique_ptr<CreateInfo> SchemaCatalogEntry::GetInfo() const {
	auto result = make_uniq<CreateSchemaInfo>();
	result->SetQualifiedName(GetParentSchema() ? GetQualifiedName(Identifier()) : QualifiedName({name}, Identifier()));
	result->comment = comment;
	result->tags = tags;
	return std::move(result);
}

string SchemaCatalogEntry::ToSQL() const {
	auto create_schema_info = GetInfo();
	create_schema_info->StripCatalogQualification();
	return create_schema_info->ToString();
}

} // namespace duckdb
