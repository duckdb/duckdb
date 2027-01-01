//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/alter_macro_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/common/types.hpp"

namespace duckdb {
struct CreateMacroInfo;

enum class AlterMacroType : uint8_t { INVALID = 0, REMOVE_OVERLOAD = 1, ADD_OVERLOADS = 2 };

//===--------------------------------------------------------------------===//
// Alter Macro
//===--------------------------------------------------------------------===//
struct AlterMacroInfo : public AlterInfo {
public:
	AlterMacroInfo(AlterMacroType alter_macro_type, const AlterEntryData &data, CatalogType entry_catalog_type);
	~AlterMacroInfo() override;

	AlterMacroType alter_macro_type;
	//! MACRO_ENTRY or TABLE_MACRO_ENTRY
	CatalogType entry_catalog_type;

public:
	CatalogType GetCatalogType() const override;
	//! DROP MACRO also names a table macro
	vector<CatalogType> GetEntryLookupTypes() const override;
	void SetResolvedEntryType(CatalogType type) override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

protected:
	explicit AlterMacroInfo(AlterMacroType alter_macro_type);
};

//===--------------------------------------------------------------------===//
// RemoveMacroOverloadInfo
//===--------------------------------------------------------------------===//
struct RemoveMacroOverloadInfo : public AlterMacroInfo {
	RemoveMacroOverloadInfo(const AlterEntryData &data, CatalogType entry_catalog_type, vector<LogicalType> signature);
	~RemoveMacroOverloadInfo() override;

	//! The parameter types identifying the overload to remove (ANY names an untyped slot)
	vector<LogicalType> signature;

public:
	unique_ptr<AlterInfo> Copy() const override;
	string ToString() const override;
	vector<reference<LogicalType>> GetTypesToBind() override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<AlterMacroInfo> Deserialize(Deserializer &deserializer);

private:
	RemoveMacroOverloadInfo();
};

//===--------------------------------------------------------------------===//
// AddMacroOverloadsInfo
//===--------------------------------------------------------------------===//
struct AddMacroOverloadsInfo : public AlterMacroInfo {
	AddMacroOverloadsInfo(const AlterEntryData &data, unique_ptr<CreateMacroInfo> new_overloads);
	~AddMacroOverloadsInfo() override;

	//! The macro whose overloads are appended to the existing entry
	unique_ptr<CreateMacroInfo> new_overloads;

public:
	unique_ptr<AlterInfo> Copy() const override;
	string ToString() const override;
};

} // namespace duckdb
