#include "duckdb/catalog/system_catalog_set.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"

namespace duckdb {

SystemCatalogSet::SystemCatalogSet(Catalog &catalog_p) : SystemCatalogSet(catalog_p, nullptr) {
}

SystemCatalogSet::SystemCatalogSet(Catalog &catalog_p, unique_ptr<DefaultGenerator> defaults_p)
    : catalog(catalog_p), defaults(std::move(defaults_p)) {
	D_ASSERT(catalog.IsSystemCatalog());
}

SystemCatalogSet::~SystemCatalogSet() {
}

CatalogEntry &SystemCatalogSet::InsertEntry(unique_ptr<CatalogEntry> entry) {
	auto existing = entries.find(entry->name);
	if (existing != entries.end()) {
		return *existing->second;
	}
	// entries are visible to everyone right away
	entry->timestamp = 0;
	auto &result = *entry;
	auto name = entry->name;
	entries.insert(make_pair(std::move(name), std::move(entry)));
	return result;
}

void SystemCatalogSet::SwapEntry(unique_ptr<CatalogEntry> entry) {
	auto existing = entries.find(entry->name);
	D_ASSERT(existing != entries.end());
	entry->timestamp = 0;
	retired_entries.push_back(std::move(existing->second));
	existing->second = std::move(entry);
}

void SystemCatalogSet::CheckNewEntry(CatalogEntry &entry) {
	if (entry.name.empty()) {
		throw CatalogException("Empty %s name not supported", CatalogTypeToString(entry.type));
	}
	if (!entry.internal && !entry.temporary) {
		throw InternalException("Attempting to create non-internal entry %s in system catalog - the system catalog "
		                        "can only contain internal entries",
		                        entry.name);
	}
}

bool SystemCatalogSet::CreateEntry(CatalogTransaction transaction, unique_ptr<CatalogEntry> entry) {
	CheckNewEntry(*entry);
	lock_guard<mutex> write_guard(write_lock);
	unique_lock<mutex> read_guard(read_lock);
	if (entries.find(entry->name) != entries.end()) {
		return false;
	}
	if (CreateDefaultEntry(transaction, entry->name, read_guard)) {
		return false;
	}
	if (entries.find(entry->name) != entries.end()) {
		// A lookup created the default entry while CreateDefaultEntry had the lock released.
		return false;
	}
	InsertEntry(std::move(entry));
	return true;
}

unique_ptr<CatalogEntry> SystemCatalogSet::AlteredEntry(CatalogTransaction transaction, CatalogEntry &entry,
                                                        AlterInfo &alter_info) {
	if (!alter_info.allow_internal && entry.internal) {
		throw CatalogException("Cannot alter entry %s because it is an internal system entry", entry.name);
	}
	unique_ptr<CatalogEntry> value;
	if (alter_info.type == AlterType::SET_COMMENT) {
		value = entry.Copy(transaction.GetContext());
		value->comment = alter_info.Cast<SetCommentInfo>().comment_value;
	} else {
		value = entry.AlterEntry(transaction, alter_info);
		if (!value) {
			// alter failed, but did not result in an error
			return nullptr;
		}
	}
	if (value->name != entry.name) {
		throw CatalogException("Cannot rename %s: entries in the system catalog cannot be renamed", entry.name);
	}
	// an altered entry is the same logical object as before
	value->oid = entry.oid;
	return value;
}

bool SystemCatalogSet::AlterEntry(CatalogTransaction transaction, const Identifier &name, AlterInfo &alter_info) {
	lock_guard<mutex> write_guard(write_lock);
	auto entry = GetEntry(transaction, name);
	if (!entry) {
		return false;
	}
	auto value = AlteredEntry(transaction, *entry, alter_info);
	if (value) {
		lock_guard<mutex> read_guard(read_lock);
		SwapEntry(std::move(value));
	}
	return true;
}

optional_ptr<CatalogEntry>
SystemCatalogSet::CreateOrAlterEntry(CatalogTransaction transaction, const Identifier &name,
                                     const std::function<unique_ptr<CatalogEntry>()> &make_entry,
                                     const std::function<unique_ptr<AlterInfo>()> &make_alter_info) {
	bool altered = false;
	auto result =
	    CreateOrReplaceEntry(transaction, name, [&](optional_ptr<CatalogEntry> existing) -> unique_ptr<CatalogEntry> {
		    if (!existing) {
			    return make_entry();
		    }
		    altered = true;
		    auto alter_info = make_alter_info();
		    return AlteredEntry(transaction, *existing, *alter_info);
	    });
	return altered ? nullptr : result;
}

optional_ptr<CatalogEntry> SystemCatalogSet::CreateOrReplaceEntry(
    CatalogTransaction transaction, const Identifier &name,
    const std::function<unique_ptr<CatalogEntry>(optional_ptr<CatalogEntry> existing)> &make_entry) {
	// The write lock is held from the lookup to the store, so no other writer can change the entry in between.
	lock_guard<mutex> write_guard(write_lock);
	auto existing = GetEntry(transaction, name);
	if (!existing) {
		lock_guard<mutex> read_guard(read_lock);
		auto current = entries.find(name);
		if (current == entries.end()) {
			// Holding the lock keeps lookups from creating a default entry by this name before the store.
			auto value = make_entry(nullptr);
			if (!value) {
				return nullptr;
			}
			CheckNewEntry(*value);
			return InsertEntry(std::move(value));
		}
		// A lookup with a client context created the default entry since. The caller resolves the conflict with it.
		existing = current->second.get();
	}
	auto value = make_entry(existing);
	if (!value) {
		return nullptr;
	}
	if (value->name != existing->name) {
		throw InternalException("Attempting to replace entry %s by entry %s", existing->name, value->name);
	}
	auto &result = *value;
	lock_guard<mutex> read_guard(read_lock);
	SwapEntry(std::move(value));
	return result;
}

bool SystemCatalogSet::DropEntry(const Identifier &name, const std::function<void(CatalogEntry &)> &validate) {
	lock_guard<mutex> write_guard(write_lock);
	lock_guard<mutex> read_guard(read_lock);
	auto existing = entries.find(name);
	if (existing == entries.end()) {
		return false;
	}
	validate(*existing->second);
	retired_entries.push_back(std::move(existing->second));
	entries.erase(existing);
	return true;
}

optional_ptr<CatalogEntry> SystemCatalogSet::CreateDefaultEntry(CatalogTransaction transaction, const Identifier &name,
                                                                unique_lock<mutex> &read_guard) {
	if (!defaults || defaults->created_all_entries) {
		return nullptr;
	}
	// creating a default entry can read other sets (e.g. to bind a view), so we unlock unless the generator asks not to
	auto unlock = !defaults->LockDuringCreate();
	if (unlock) {
		read_guard.unlock();
	}
	auto entry = defaults->CreateDefaultEntry(transaction, name);
	if (unlock) {
		read_guard.lock();
	}
	if (!entry) {
		return nullptr;
	}
	// Another thread might have created the same default entry in the meantime. Use whichever came first.
	return &InsertEntry(std::move(entry));
}

void SystemCatalogSet::CreateDefaultEntries(CatalogTransaction transaction, unique_lock<mutex> &read_guard) {
	if (!defaults || defaults->created_all_entries) {
		return;
	}
	auto unlock = !defaults->LockDuringCreate();
	for (auto &default_entry : defaults->GetDefaultEntries()) {
		if (entries.find(default_entry) != entries.end()) {
			continue;
		}
		if (unlock) {
			read_guard.unlock();
		}
		auto entry = defaults->CreateDefaultEntry(transaction, default_entry);
		if (unlock) {
			read_guard.lock();
		}
		if (!entry) {
			throw InternalException("Failed to create default entry for %s", default_entry);
		}
		InsertEntry(std::move(entry));
	}
	defaults->created_all_entries = true;
}

CatalogSet::EntryLookup SystemCatalogSet::GetEntryDetailed(CatalogTransaction transaction, const Identifier &name) {
	unique_lock<mutex> read_guard(read_lock);
	auto entry = entries.find(name);
	if (entry != entries.end()) {
		return CatalogSet::EntryLookup {entry->second.get(), CatalogSet::EntryLookup::FailureReason::SUCCESS};
	}
	auto default_entry = CreateDefaultEntry(transaction, name, read_guard);
	if (!default_entry) {
		return CatalogSet::EntryLookup {nullptr, CatalogSet::EntryLookup::FailureReason::NOT_PRESENT};
	}
	return CatalogSet::EntryLookup {default_entry, CatalogSet::EntryLookup::FailureReason::SUCCESS};
}

optional_ptr<CatalogEntry> SystemCatalogSet::GetEntry(CatalogTransaction transaction, const Identifier &name) {
	return GetEntryDetailed(transaction, name).result;
}

SimilarCatalogEntry SystemCatalogSet::SimilarEntry(CatalogTransaction transaction, const Identifier &name) {
	// Copy the names under the lock and score them without it.
	// Default entries that have not been created yet are scored without creating them.
	vector<Identifier> candidates;
	{
		lock_guard<mutex> read_guard(read_lock);
		candidates.reserve(entries.size());
		for (auto &kv : entries) {
			candidates.push_back(kv.first);
		}
		if (defaults && !defaults->created_all_entries) {
			for (auto &default_entry : defaults->GetDefaultEntries()) {
				if (entries.find(default_entry) == entries.end()) {
					candidates.push_back(std::move(default_entry));
				}
			}
		}
	}
	return SimilarCatalogEntry::MostSimilar(std::move(candidates), name);
}

void SystemCatalogSet::Scan(CatalogTransaction transaction, const std::function<void(CatalogEntry &)> &callback) {
	unique_lock<mutex> read_guard(read_lock);
	CreateDefaultEntries(transaction, read_guard);
	for (auto &kv : entries) {
		callback(*kv.second);
	}
}

void SystemCatalogSet::Scan(const std::function<void(CatalogEntry &)> &callback) {
	lock_guard<mutex> read_guard(read_lock);
	for (auto &kv : entries) {
		callback(*kv.second);
	}
}

void SystemCatalogSet::SetDefaultGenerator(unique_ptr<DefaultGenerator> defaults_p) {
	lock_guard<mutex> read_guard(read_lock);
	if (defaults && !defaults->created_all_entries) {
		// materialize the current generator's entries, so built-in defaults stay resolvable after the replacement
		auto transaction = CatalogTransaction::GetSystemTransaction(catalog.GetDatabase());
		for (auto &default_entry : defaults->GetDefaultEntries()) {
			if (entries.find(default_entry) != entries.end()) {
				continue;
			}
			auto entry = defaults->CreateDefaultEntry(transaction, default_entry);
			if (!entry) {
				// this generator requires a client context to create its entries
				continue;
			}
			InsertEntry(std::move(entry));
		}
	}
	defaults = std::move(defaults_p);
}

void SystemCatalogSet::Verify(Catalog &catalog_p) {
	D_ASSERT(&catalog_p == &catalog);
	vector<reference<CatalogEntry>> to_verify;
	Scan([&](CatalogEntry &entry) { to_verify.push_back(entry); });
	for (auto &entry : to_verify) {
		entry.get().Verify(catalog_p);
	}
}

} // namespace duckdb
