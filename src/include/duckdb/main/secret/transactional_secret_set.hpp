//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/secret/transactional_secret_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/enable_shared_from_this_ipp.hpp"

namespace duckdb {

struct CatalogTransaction;
struct SecretEntry;

//! The secrets of a storage shared by all connections. A transaction sees the secrets that were committed when it
//! first accessed the set, plus its own changes, which are published when its MetaTransaction commits. Changes made
//! without a transaction (the system transaction) are published immediately.
class TransactionalSecretSet : public enable_shared_from_this<TransactionalSecretSet> {
public:
	TransactionalSecretSet();
	~TransactionalSecretSet();

public:
	//! The secret with the name that is visible to the transaction, or nullptr
	unique_ptr<SecretEntry> GetSecret(optional_ptr<CatalogTransaction> transaction, const Identifier &name);
	//! Calls the callback for every secret visible to the transaction, in name order
	void Scan(optional_ptr<CatalogTransaction> transaction, const std::function<void(SecretEntry &)> &callback);
	//! Stores the secret, or drops it if the secret is nullptr. Throws if another transaction changed it concurrently.
	void PutSecret(optional_ptr<CatalogTransaction> transaction, const Identifier &name,
	               unique_ptr<SecretEntry> secret);
	//! Adds a secret that existed before any transaction (e.g. loaded from disk), unless the set has a version of it
	void AddInitialSecret(const Identifier &name, unique_ptr<SecretEntry> secret);
	//! Publishes (commit) or discards the changes of the transaction, and releases its snapshot
	void EndTransaction(transaction_t transaction_id, bool commit);

private:
	struct SecretVersion {
		//! Whether the version is committed - only the last version of a secret can be uncommitted
		bool committed;
		//! The commit version, if committed
		idx_t version;
		//! The transaction that wrote the version, if uncommitted
		transaction_t owner;
		//! The secret, or nullptr if the secret was dropped
		unique_ptr<SecretEntry> secret;
	};
	struct TransactionView {
		//! The transaction, or INVALID_INDEX for the system transaction
		transaction_t transaction_id;
		//! The last commit version the transaction sees
		idx_t snapshot;
	};

	TransactionView GetView(optional_ptr<CatalogTransaction> transaction);
	static optional_ptr<SecretVersion> GetVisibleVersion(vector<SecretVersion> &versions, const TransactionView &view);
	//! Removes the versions that no transaction can see anymore
	void Prune();

private:
	mutex lock;
	//! The versions of every secret, oldest first
	identifier_tree_t<vector<SecretVersion>> secrets;
	//! The snapshot of every active transaction that accessed the set
	unordered_map<transaction_t, idx_t> active_transactions;
	//! The last commit version
	idx_t current_version = 0;
};

} // namespace duckdb
