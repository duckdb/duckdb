//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/system_catalog_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/catalog/similar_catalog_entry.hpp"
#include "duckdb/common/mutex.hpp"
#include <functional>

namespace duckdb {
struct AlterInfo;
class DefaultGenerator;

//! A non-transactional set of catalog entries, used by the system catalog.
//! Changes are visible to everyone as soon as they are made and cannot be rolled back. Entries that are replaced or
//! dropped are kept alive until the set is destroyed, since readers can still hold references to them.
class SystemCatalogSet {
public:
	explicit SystemCatalogSet(Catalog &catalog);
	SystemCatalogSet(Catalog &catalog, unique_ptr<DefaultGenerator> defaults);
	~SystemCatalogSet();

public:
	//! Add an entry, returns false if an entry with this name already exists
	bool CreateEntry(CatalogTransaction transaction, unique_ptr<CatalogEntry> entry);
	//! Alter an entry, returns false if the entry does not exist
	bool AlterEntry(CatalogTransaction transaction, const Identifier &name, AlterInfo &alter_info);
	//! Create the entry that make_entry returns, or alter the existing entry by the name with the alter that
	//! make_alter_info returns. Returns the created entry, or nullptr if altered.
	optional_ptr<CatalogEntry> CreateOrAlterEntry(CatalogTransaction transaction, const Identifier &name,
	                                              const std::function<unique_ptr<CatalogEntry>()> &make_entry,
	                                              const std::function<unique_ptr<AlterInfo>()> &make_alter_info);
	//! Store the entry that make_entry returns for the existing entry by the name (or nullptr), as one write.
	//! Returns the stored entry, or nullptr if make_entry returned nullptr. make_entry(nullptr) runs under the read
	//! lock, so it must not look up entries of this set.
	optional_ptr<CatalogEntry> CreateOrReplaceEntry(
	    CatalogTransaction transaction, const Identifier &name,
	    const std::function<unique_ptr<CatalogEntry>(optional_ptr<CatalogEntry> existing)> &make_entry);

	//! Remove an entry, returns false if it does not exist. The drop takes effect right away and a rollback does not
	//! undo it. The entry is retired, so running queries can keep using it. validate runs under the lock before the
	//! removal and can throw to refuse the drop. It must not look up entries of this set.
	bool DropEntry(const Identifier &name, const std::function<void(CatalogEntry &)> &validate);

	CatalogSet::EntryLookup GetEntryDetailed(CatalogTransaction transaction, const Identifier &name);
	optional_ptr<CatalogEntry> GetEntry(CatalogTransaction transaction, const Identifier &name);
	SimilarCatalogEntry SimilarEntry(CatalogTransaction transaction, const Identifier &name);

	//! Scan all entries, creating the default entries first
	void Scan(CatalogTransaction transaction, const std::function<void(CatalogEntry &)> &callback);
	//! Scan the entries that have been created so far
	void Scan(const std::function<void(CatalogEntry &)> &callback);

	//! Override the default generator - this should not be used after the set has been used
	void SetDefaultGenerator(unique_ptr<DefaultGenerator> defaults);

	void Verify(Catalog &catalog);

private:
	optional_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction transaction, const Identifier &name,
	                                              unique_lock<mutex> &read_lock);
	void CreateDefaultEntries(CatalogTransaction transaction, unique_lock<mutex> &read_lock);
	//! Insert an entry if no entry by its name exists, returns the entry in the set
	CatalogEntry &InsertEntry(unique_ptr<CatalogEntry> entry);
	//! Swap in a new version of an existing entry. The replaced version is retired.
	void SwapEntry(unique_ptr<CatalogEntry> entry);
	//! Check that an entry can be added to the set
	static void CheckNewEntry(CatalogEntry &entry);
	//! The altered version of the entry, or nullptr if the alter changes nothing
	unique_ptr<CatalogEntry> AlteredEntry(CatalogTransaction transaction, CatalogEntry &entry, AlterInfo &alter_info);

private:
	Catalog &catalog;
	//! Serializes writers
	mutex write_lock;
	//! Protects the entries
	mutex read_lock;
	identifier_tree_t<unique_ptr<CatalogEntry>> entries;
	//! Replaced and dropped entries, kept alive because readers can hold references to them
	vector<unique_ptr<CatalogEntry>> retired_entries;
	//! The generator used to generate default internal entries
	unique_ptr<DefaultGenerator> defaults;
};

} // namespace duckdb
