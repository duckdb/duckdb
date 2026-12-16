#include "duckdb/transaction/system_transaction_manager.hpp"

#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/external_resources_manager.hpp"

namespace duckdb {

SystemTransaction::SystemTransaction(TransactionManager &manager, Context &context, idx_t catalog_version)
    : Transaction(manager, context), catalog_version(catalog_version) {
}

SystemTransactionManager::SystemTransactionManager(AttachedDatabase &db)
    : TransactionManager(db), last_committed_version(0), last_uncommitted_version(TRANSACTION_ID_START) {
	D_ASSERT(db.IsSystem());
}

SystemTransactionManager::~SystemTransactionManager() {
}

SystemTransactionManager &SystemTransactionManager::Get(AttachedDatabase &db) {
	auto &transaction_manager = TransactionManager::Get(db);
	return transaction_manager.Cast<SystemTransactionManager>();
}

Transaction &SystemTransactionManager::StartTransaction(Context &context, MetaTransaction &) {
	auto transaction = make_uniq<SystemTransaction>(*this, context, last_committed_version.load());
	auto &result = *transaction;
	lock_guard<mutex> guard(transaction_lock);
	active_transactions.emplace(result, std::move(transaction));
	return result;
}

void SystemTransactionManager::RemoveTransaction(Transaction &transaction) {
	lock_guard<mutex> guard(transaction_lock);
	active_transactions.erase(transaction);
}

ErrorData SystemTransactionManager::CommitTransaction(ClientContext &, Transaction &transaction_p) {
	auto &transaction = transaction_p.Cast<SystemTransaction>();
	if (!transaction.attached_databases.empty()) {
		++last_committed_version;
	}
	RemoveTransaction(transaction);
	return ErrorData();
}

void SystemTransactionManager::RollbackTransaction(ClientContext &, Transaction &transaction_p) {
	auto &transaction = transaction_p.Cast<SystemTransaction>();
	vector<unique_ptr<ResourceDeleter>> deleters;
	for (idx_t i = transaction.attached_databases.size(); i > 0; i--) {
		auto &db = transaction.attached_databases[i - 1].get();
		auto &db_manager = DatabaseManager::Get(db.GetDatabase());
		// after this transaction detached it, another connection can have attached a database under the name
		auto attached_db = db_manager.DetachInternal(db.GetName(), db);
		if (!attached_db) {
			continue;
		}
		auto deleter = attached_db->ExtractDeleter();
		if (deleter) {
			deleters.push_back(std::move(deleter));
		}
		// the last release closes it, which may be the MetaTransaction finalizing later
		attached_db->MarkDetached(DatabaseCloseAction::SKIP_CHECKPOINT);
		AttachedDatabase::InvokeCloseIfLastReference(attached_db, DatabaseCloseAction::SKIP_CHECKPOINT);
	}
	RemoveTransaction(transaction);
	// Best-effort: the statement that owned these resources is gone, so a failure can only be logged.
	for (auto &deleter : deleters) {
		deleter->TryDelete();
	}
}

void SystemTransactionManager::Checkpoint(ClientContext &, bool) {
	throw InternalException("The system database cannot be checkpointed");
}

void SystemTransactionManager::PushAttach(Transaction &transaction_p, AttachedDatabase &attached_db) {
	auto &transaction = transaction_p.Cast<SystemTransaction>();
	transaction.catalog_version = ++last_uncommitted_version;
	transaction.attached_databases.push_back(attached_db);
}

idx_t SystemTransactionManager::GetCatalogVersion(Transaction &transaction) {
	return transaction.Cast<SystemTransaction>().catalog_version;
}

} // namespace duckdb
