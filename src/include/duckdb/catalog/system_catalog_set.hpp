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
//! Changes are visible to everyone as soon as they are made and cannot be rolled back. Entries that are replaced are
//! kept alive until the set is destroyed, since readers can still hold references to them.
class SystemCatalogSet {
public:
	explicit SystemCatalogSet(Catalog &catalog);
	SystemCatalogSet(Catalog &catalog, unique_ptr<DefaultGenerator> defaults);
	~SystemCatalogSet();

public:
	//! Add an entry, returns false if an entry with this name already exists
	bool CreateEntry(CatalogTransaction transaction, unique_ptr<CatalogEntry> entry);
	//! Replace the entry with the same name (if any) by the given entry
	void ReplaceEntry(CatalogTransaction transaction, unique_ptr<CatalogEntry> entry);
	//! Alter an entry, returns false if the entry does not exist
	bool AlterEntry(CatalogTransaction transaction, const Identifier &name, AlterInfo &alter_info);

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
	//! Swap in a new version of an existing entry; the replaced version is retired
	void SwapEntry(unique_ptr<CatalogEntry> entry);

private:
	Catalog &catalog;
	//! Serializes writers
	mutex write_lock;
	//! Protects the entries
	mutex read_lock;
	identifier_tree_t<unique_ptr<CatalogEntry>> entries;
	//! Replaced entries, kept alive because readers can hold references to them
	vector<unique_ptr<CatalogEntry>> retired_entries;
	//! The generator used to generate default internal entries
	unique_ptr<DefaultGenerator> defaults;
};

} // namespace duckdb
