//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/macro_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/catalog/catalog_entry/function_entry.hpp"
#include "duckdb/function/macro_function.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/function/function_set.hpp"

namespace duckdb {

struct RemoveMacroOverloadInfo;
struct AddMacroOverloadInfo;
struct MacroMemberIdentity;

//! A macro function in the catalog
class MacroCatalogEntry : public FunctionEntry {
public:
	MacroCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info);

	static unique_ptr<MacroCatalogEntry> Create(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info);

	//! The macro function
	vector<unique_ptr<MacroFunction>> macros;

public:
	unique_ptr<CreateInfo> GetInfo() const override;

	unique_ptr<CatalogEntry> AlterEntry(CatalogTransaction transaction, AlterInfo &info) override;
	//! A dependent may have bound any member, so any change of the member set invalidates it. Members compare by their
	//! serialized form, so a byte-identical replacement or a sequence of alters restoring the original members does
	//! not invalidate. The form is computed once per member set and shared with the copies that keep the members
	bool InvalidatesDependents(const CatalogEntry &previous) const override;

	//! The index of the member a parameter type list names, invalid when none matches
	optional_idx FindMember(const vector<LogicalType> &signature) const;
	//! Remove the descriptions documenting a member's signature (untyped parameters are documented as ANY)
	static void RemoveMemberDescriptions(vector<FunctionDescription> &descriptions, const MacroFunction &member);
	string ToSQL() const override;

protected:
	//! Share the member set identity with a copy that keeps the members
	void ShareMemberIdentity(MacroCatalogEntry &copy) const;

private:
	unique_ptr<CatalogEntry> RemoveOverload(RemoveMacroOverloadInfo &remove_info);
	unique_ptr<CatalogEntry> AddOverload(AddMacroOverloadInfo &add_info);
	const vector<string> &GetMemberIdentity() const;

	shared_ptr<MacroMemberIdentity> member_identity;
};

} // namespace duckdb
