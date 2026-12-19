#include "duckdb/parser/parsed_data/create_info.hpp"

#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/blob.hpp"

namespace duckdb {

namespace {

// Older catalog entries preserve tags when they checkpoint views and macros.
const char QUANTIFIED_CATALOG_TAG[] = "\0duckdb.list_quantifier.v1";

string QuantifiedCatalogTag() {
	return string(QUANTIFIED_CATALOG_TAG, sizeof(QUANTIFIED_CATALOG_TAG) - 1);
}

} // namespace

InsertionOrderPreservingMap<string> CreateInfo::TagsForSerialization(Serializer &) const {
	return tags;
}

void CreateInfo::RestoreQuantifiedCatalogDefinition(Deserializer &) {
}

InsertionOrderPreservingMap<string>
CreateInfo::WithQuantifiedDefinition(Serializer &serializer, const std::function<void(Serializer &)> &write) const {
	auto result = tags;
	const auto &target = serializer.GetOptions().storage_compatibility;
	MemoryStream stream;
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::FromIndex(StorageVersion::V2_1_0);
	BinarySerializer payload(stream, options);
	payload.Begin();
	payload.WriteProperty<CatalogType>(100, "type", type);
	payload.WriteProperty<StorageVersion>(101, "target", target.GetStorageVersionCompatibility());
	write(payload);
	payload.End();
	result[QuantifiedCatalogTag()] =
	    Blob::ToBase64(string_t(const_char_ptr_cast(stream.GetData()), NumericCast<uint32_t>(stream.GetPosition())));
	return result;
}

void CreateInfo::ReadQuantifiedDefinition(
    Deserializer &deserializer, const std::function<void(Deserializer &, const SerializationOptions &)> &read) {
	auto entry = tags.find(QuantifiedCatalogTag());
	if (entry == tags.end()) {
		return;
	}
	auto raw_payload = Blob::FromBase64(entry->second);
	MemoryStream stream(data_ptr_cast(raw_payload.data()), raw_payload.size());
	BinaryDeserializer payload(stream);
	// Legacy expressions use the catalog's storage version during deserialization.
	if (auto catalog = deserializer.TryGet<Catalog>()) {
		payload.Set<Catalog &>(*catalog);
	}
	payload.Begin();
	if (payload.ReadProperty<CatalogType>(100, "type") != type) {
		throw SerializationException("Quantified catalog definition has the wrong entry type");
	}
	auto storage_version = payload.ReadProperty<StorageVersion>(101, "target");
	if (storage_version == StorageVersion::INVALID || storage_version >= StorageVersion::V2_1_0) {
		throw SerializationException("Quantified catalog definition has an invalid storage version");
	}
	SerializationOptions portable;
	portable.storage_compatibility = StorageCompatibility::FromIndex(storage_version);
	read(payload, portable);
	payload.End();
	if (stream.GetPosition() != stream.GetCapacity()) {
		throw SerializationException("Quantified catalog definition has trailing data");
	}
	tags.erase(entry);
}

//! PRIMARY KEY, UNIQUE and FOREIGN KEY constraints are backed by indexes
static bool HasIndexConstraint(const CreateTableInfo &info) {
	for (auto &constraint : info.constraints) {
		if (constraint->type != ConstraintType::NOT_NULL && constraint->type != ConstraintType::CHECK) {
			return true;
		}
	}
	return false;
}

DatabaseModificationType CreateInfo::GetModifications() const {
	switch (type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_info = Cast<CreateTableInfo>();
		// FIXME: temporary, until tables with indexes run alongside checkpoints as well
		if (HasIndexConstraint(table_info)) {
			return DatabaseModificationType::CREATE_CATALOG_ENTRY;
		}
		// no checkpoint lock, but like INSERT ... SELECT, CREATE TABLE AS keeps checkpoints from vacuuming meanwhile
		if (table_info.query) {
			return DatabaseModificationType::INSERT_DATA;
		}
		return DatabaseModificationType();
	}
	case CatalogType::INDEX_ENTRY:
		return DatabaseModificationType::CREATE_CATALOG_ENTRY;
	default:
		return DatabaseModificationType();
	}
}

void CreateInfo::CopyProperties(CreateInfo &other) const {
	other.type = type;
	other.SetQualifiedName(GetQualifiedName());
	other.on_conflict = on_conflict;
	other.temporary = temporary;
	other.internal = internal;
	other.extension_name = extension_name;
	other.sql = sql;
	other.dependencies = dependencies;
	other.comment = comment;
	other.tags = tags;
}

unique_ptr<AlterInfo> CreateInfo::GetAlterInfo() const {
	throw NotImplementedException("GetAlterInfo not implemented for this type");
}

void CreateInfo::StripCatalogQualification() {
	qualified_name.StripCatalog();
}

string CreateInfo::QualifiedNameToString() const {
	if (!temporary) {
		return qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	}
	// for temporary entries the catalog is implied, so it is omitted from the rendered name
	auto name = qualified_name;
	name.StripCatalog();
	return name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
}

string CreateInfo::GetCreatePrefix(const string &entry) const {
	string prefix = "CREATE";
	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		prefix += " OR REPLACE";
	}
	if (temporary) {
		prefix += " TEMP";
	}
	prefix += " " + entry + " ";

	if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		prefix += " IF NOT EXISTS ";
	}
	return prefix;
}

} // namespace duckdb
