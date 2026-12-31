#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/storage_compatibility.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include <algorithm>
#include <sstream>

namespace duckdb {

constexpr const char *TypeCatalogEntry::Name;

TypeCatalogEntry::TypeCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info)
    : StandardEntry(CatalogType::TYPE_ENTRY, schema, catalog, info.GetTypeName()), user_type(info.type),
      constructors(info.constructors), field_comments(info.field_comments_map) {
	if (constructors.functions.empty()) {
		// a type without constructors takes no modifiers and always resolves to its own type
		constructors.AddFunction(TypeConstructor::Identity(name));
	}
	constructors.SetName(name);
	constructors.ApplyToFunctions([&](TypeConstructor &constructor) {
		constructor.SetName(name);
		constructor.SetCatalogName(catalog.GetAttached().GetName());
		constructor.SetSchemaName(schema.name);
	});
	this->temporary = info.temporary;
	this->internal = info.internal;
	this->extension_name = info.extension_name;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
}

unique_ptr<CatalogEntry> TypeCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateTypeInfo>();
	auto result = make_uniq<TypeCatalogEntry>(catalog, schema, cast_info);
	return std::move(result);
}

unique_ptr<CreateInfo> TypeCatalogEntry::GetInfo() const {
	auto result = make_uniq<CreateTypeInfo>();
	result->SetQualifiedName(schema.GetQualifiedName(name));
	result->type = user_type;
	result->extension_name = extension_name;
	result->dependencies = dependencies;
	result->comment = comment;
	result->tags = tags;
	result->constructors = constructors;
	result->field_comments_map = field_comments;
	return std::move(result);
}

unique_ptr<CatalogEntry> TypeCatalogEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	D_ASSERT(!internal);

	if (info.type != AlterType::SET_COLUMN_COMMENT) {
		return CatalogEntry::AlterEntry(context, info);
	}

	auto &comment_info = info.Cast<SetColumnCommentInfo>();

	// Field comments are only serialized (catalog property and WAL alter record) as of v2.1.0,
	// so an older storage version cannot replay them.
	auto &attached = ParentCatalog().GetAttached();
	if (!temporary && attached.HasStorageManager() && !attached.IsTemporary()) {
		auto &storage_manager = attached.GetStorageManager();
		const auto since = StorageCompatibility::FromString("v2.1.0").storage_version;
		if (storage_manager.IsLoaded() && !storage_manager.InMemory() && storage_manager.GetStorageVersion() < since) {
			string msg =
			    "Comments on fields of a STRUCT type are only supported for storage versions v2.1.0 and higher.\n";
			msg += "Use an in-memory database, ATTACH with (STORAGE_VERSION v2.1.0), or a TEMP type";
			throw CatalogException(msg);
		}
	}

	if (user_type.id() != LogicalTypeId::STRUCT) {
		throw CatalogException("Type %s is not a STRUCT type, cannot comment on its fields", name);
	}
	auto &child_types = StructType::GetChildTypes(user_type);
	bool field_exists = false;
	for (const auto &child : child_types) {
		if (child.first == comment_info.column_name) {
			field_exists = true;
			break;
		}
	}
	if (!field_exists) {
		throw CatalogException("Type %s does not have a field with name %s", name, comment_info.column_name);
	}

	auto copied_type = Copy(context);
	auto &copied_type_entry = copied_type->Cast<TypeCatalogEntry>();
	copied_type_entry.field_comments[comment_info.column_name] = comment_info.comment_value;
	return copied_type;
}

Value TypeCatalogEntry::GetFieldComment(const Identifier &field_name) const {
	auto entry = field_comments.find(field_name);
	if (entry != field_comments.end()) {
		return entry->second;
	}
	return Value();
}

string TypeCatalogEntry::ToSQL() const {
	duckdb::stringstream ss;
	ss << "CREATE TYPE ";
	ss << SQLIdentifier(name);
	ss << " AS ";

	// Strip off the potential alias so ToString doesn't just output the alias
	auto user_type_copy = user_type.WithAlias("");
	D_ASSERT(user_type_copy.GetAlias().empty());

	ss << user_type_copy.ToString();
	ss << ";";
	return ss.str();
}

} // namespace duckdb
