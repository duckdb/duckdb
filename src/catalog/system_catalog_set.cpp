#include "duckdb/catalog/system_catalog_set.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/default/default_generator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/string_util.hpp"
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

bool SystemCatalogSet::CreateEntry(CatalogTransaction transaction, unique_ptr<CatalogEntry> entry) {
	if (entry->name.empty()) {
		throw CatalogException("Empty %s name not supported", CatalogTypeToString(entry->type));
	}
	if (!entry->internal && !entry->temporary) {
		throw InternalException("Attempting to create non-internal entry %s in system catalog - the system catalog "
		                        "can only contain internal entries",
		                        entry->name);
	}
	lock_guard<mutex> write_guard(write_lock);
	unique_lock<mutex> read_guard(read_lock);
	if (entries.find(entry->name) != entries.end()) {
		return false;
	}
	if (CreateDefaultEntry(transaction, entry->name, read_guard)) {
		return false;
	}
	InsertEntry(std::move(entry));
	return true;
}

void SystemCatalogSet::ReplaceEntry(CatalogTransaction transaction, unique_ptr<CatalogEntry> entry) {
	lock_guard<mutex> write_guard(write_lock);
	unique_lock<mutex> read_guard(read_lock);
	if (entries.find(entry->name) == entries.end()) {
		InsertEntry(std::move(entry));
		return;
	}
	SwapEntry(std::move(entry));
}

bool SystemCatalogSet::AlterEntry(CatalogTransaction transaction, const Identifier &name, AlterInfo &alter_info) {
	lock_guard<mutex> write_guard(write_lock);
	auto entry = GetEntry(transaction, name);
	if (!entry) {
		return false;
	}
	if (!alter_info.allow_internal && entry->internal) {
		throw CatalogException("Cannot alter entry %s because it is an internal system entry", entry->name);
	}
	unique_ptr<CatalogEntry> value;
	if (alter_info.type == AlterType::SET_COMMENT) {
		value = entry->Copy(transaction.GetContext());
		value->comment = alter_info.Cast<SetCommentInfo>().comment_value;
	} else {
		value = entry->AlterEntry(transaction, alter_info);
		if (!value) {
			// alter failed, but did not result in an error
			return true;
		}
	}
	if (value->name != entry->name) {
		throw CatalogException("Cannot rename %s: entries in the system catalog cannot be renamed", entry->name);
	}
	// an altered entry is the same logical object as before
	value->oid = entry->oid;
	lock_guard<mutex> read_guard(read_lock);
	SwapEntry(std::move(value));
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
	// another thread might have created the same default entry in the meantime: use whichever came first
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
	lock_guard<mutex> read_guard(read_lock);
	// score default entries that have not been created yet without creating them
	set<Identifier, IdentifierCompare> candidates;
	for (auto &kv : entries) {
		candidates.insert(kv.first);
	}
	if (defaults && !defaults->created_all_entries) {
		for (auto &default_entry : defaults->GetDefaultEntries()) {
			candidates.insert(default_entry);
		}
	}
	SimilarCatalogEntry result;
	for (auto &candidate : candidates) {
		auto entry_score = StringUtil::SimilarityRating(candidate.GetIdentifierName(), name.GetIdentifierName());
		if (entry_score > result.score) {
			result.score = entry_score;
			result.name = Identifier(candidate.GetIdentifierName());
		}
	}
	return result;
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
