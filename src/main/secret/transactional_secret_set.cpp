#include "duckdb/main/secret/transactional_secret_set.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

TransactionalSecretSet::TransactionalSecretSet() {
}

TransactionalSecretSet::~TransactionalSecretSet() {
}

TransactionalSecretSet::TransactionView TransactionalSecretSet::GetView(optional_ptr<CatalogTransaction> transaction) {
	if (!transaction || !transaction->transaction || !transaction->HasContext()) {
		// the system transaction sees the latest committed secrets
		return TransactionView {DConstants::INVALID_INDEX, current_version};
	}
	auto &meta_transaction = MetaTransaction::Get(transaction->GetContext());
	auto transaction_id = meta_transaction.global_transaction_id;
	auto entry = active_transactions.find(transaction_id);
	if (entry != active_transactions.end()) {
		return TransactionView {transaction_id, entry->second};
	}
	if (!meta_transaction.RegisterSecretSet(shared_from_this())) {
		// the transaction already committed or rolled back: it sees the latest committed secrets
		return TransactionView {DConstants::INVALID_INDEX, current_version};
	}
	active_transactions.emplace(transaction_id, current_version);
	return TransactionView {transaction_id, current_version};
}

optional_ptr<TransactionalSecretSet::SecretVersion>
TransactionalSecretSet::GetVisibleVersion(vector<SecretVersion> &versions, const TransactionView &view) {
	for (idx_t i = versions.size(); i > 0; i--) {
		auto &version = versions[i - 1];
		if (!version.committed) {
			if (version.owner == view.transaction_id) {
				return &version;
			}
			continue;
		}
		if (version.version <= view.snapshot) {
			return &version;
		}
	}
	return nullptr;
}

unique_ptr<SecretEntry> TransactionalSecretSet::GetSecret(optional_ptr<CatalogTransaction> transaction,
                                                          const Identifier &name) {
	lock_guard<mutex> guard(lock);
	auto view = GetView(transaction);
	auto entry = secrets.find(name);
	if (entry == secrets.end()) {
		return nullptr;
	}
	auto version = GetVisibleVersion(entry->second, view);
	if (!version || !version->secret) {
		return nullptr;
	}
	return make_uniq<SecretEntry>(*version->secret);
}

void TransactionalSecretSet::Scan(optional_ptr<CatalogTransaction> transaction,
                                  const std::function<void(SecretEntry &)> &callback) {
	vector<SecretEntry> visible_secrets;
	{
		lock_guard<mutex> guard(lock);
		auto view = GetView(transaction);
		for (auto &entry : secrets) {
			auto version = GetVisibleVersion(entry.second, view);
			if (version && version->secret) {
				visible_secrets.emplace_back(*version->secret);
			}
		}
	}
	for (auto &secret : visible_secrets) {
		callback(secret);
	}
}

void TransactionalSecretSet::PutSecret(optional_ptr<CatalogTransaction> transaction, const Identifier &name,
                                       unique_ptr<SecretEntry> secret) {
	lock_guard<mutex> guard(lock);
	auto view = GetView(transaction);
	auto &versions = secrets[name];
	if (!versions.empty()) {
		auto &last = versions.back();
		bool conflict;
		if (!last.committed) {
			conflict = last.owner != view.transaction_id;
		} else {
			conflict = last.version > view.snapshot;
		}
		if (conflict) {
			throw TransactionException("Write-write conflict on secret \"%s\": it was changed by another transaction",
			                           name.GetIdentifierName());
		}
		if (!last.committed) {
			// the transaction changes the secret again
			last.secret = std::move(secret);
			return;
		}
	}
	if (view.transaction_id != DConstants::INVALID_INDEX) {
		versions.push_back(SecretVersion {false, 0, view.transaction_id, std::move(secret)});
		return;
	}
	versions.push_back(SecretVersion {true, ++current_version, DConstants::INVALID_INDEX, std::move(secret)});
	Prune();
}

void TransactionalSecretSet::AddInitialSecret(const Identifier &name, unique_ptr<SecretEntry> secret) {
	lock_guard<mutex> guard(lock);
	auto &versions = secrets[name];
	if (!versions.empty()) {
		return;
	}
	versions.push_back(SecretVersion {true, 0, DConstants::INVALID_INDEX, std::move(secret)});
}

void TransactionalSecretSet::EndTransaction(transaction_t transaction_id, bool commit) {
	lock_guard<mutex> guard(lock);
	active_transactions.erase(transaction_id);
	optional_idx commit_version;
	for (auto &entry : secrets) {
		auto &versions = entry.second;
		if (versions.empty() || versions.back().committed || versions.back().owner != transaction_id) {
			continue;
		}
		if (!commit) {
			versions.pop_back();
			continue;
		}
		if (!commit_version.IsValid()) {
			commit_version = ++current_version;
		}
		auto &version = versions.back();
		version.committed = true;
		version.version = commit_version.GetIndex();
		version.owner = DConstants::INVALID_INDEX;
	}
	Prune();
}

void TransactionalSecretSet::Prune() {
	auto lowest_snapshot = current_version;
	for (auto &entry : active_transactions) {
		lowest_snapshot = MinValue(lowest_snapshot, entry.second);
	}
	for (auto entry = secrets.begin(); entry != secrets.end();) {
		auto &versions = entry->second;
		// the newest version that every transaction sees: the versions before it are no longer visible to anyone
		idx_t oldest_needed = 0;
		for (idx_t i = 0; i < versions.size(); i++) {
			if (versions[i].committed && versions[i].version <= lowest_snapshot) {
				oldest_needed = i;
			}
		}
		versions.erase(versions.begin(), versions.begin() + NumericCast<int64_t>(oldest_needed));
		bool only_dropped = versions.size() == 1 && versions[0].committed && !versions[0].secret &&
		                    versions[0].version <= lowest_snapshot;
		if (versions.empty() || only_dropped) {
			entry = secrets.erase(entry);
		} else {
			++entry;
		}
	}
}

} // namespace duckdb
