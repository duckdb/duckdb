#include "duckdb/transaction/meta_transaction.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/transaction/transaction_manager.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/secret/secret_storage.hpp"

namespace duckdb {

MetaTransaction::MetaTransaction(DatabaseInstance &db, shared_ptr<AttachedDatabase> temporary_objects_p,
                                 timestamp_t start_timestamp_p, transaction_t transaction_id_p)
    : start_timestamp(start_timestamp_p), global_transaction_id(transaction_id_p), transaction_validity(db),
      modified_database(nullptr), is_read_only(false), temporary_objects(std::move(temporary_objects_p)),
      finished(false) {
}

MetaTransaction::~MetaTransaction() = default;

MetaTransaction &MetaTransaction::Get(ClientContext &context) {
	return context.transaction.ActiveTransaction();
}

ValidChecker &ValidChecker::Get(MetaTransaction &transaction) {
	return transaction.transaction_validity;
}

Transaction &Transaction::Get(ClientContext &context, AttachedDatabase &db) {
	auto &meta_transaction = MetaTransaction::Get(context);
	return meta_transaction.GetTransaction(context, db);
}

optional_ptr<Transaction> Transaction::TryGet(ClientContext &context, AttachedDatabase &db) {
	auto &meta_transaction = MetaTransaction::Get(context);
	return meta_transaction.TryGetTransaction(db);
}

#ifdef DEBUG
static void VerifyAllTransactionsUnique(AttachedDatabase &db, vector<reference<AttachedDatabase>> &all_transactions) {
	for (auto &tx : all_transactions) {
		if (RefersToSameObject(db, tx.get())) {
			throw InternalException("Database is already present in all_transactions");
		}
	}
}
#endif

optional_ptr<Transaction> MetaTransaction::TryGetTransaction(AttachedDatabase &db) {
	lock_guard<mutex> guard(lock);
	auto entry = transactions.find(db);
	if (entry == transactions.end()) {
		return nullptr;
	} else {
		return &entry->second.transaction;
	}
}

Transaction &MetaTransaction::GetTransaction(ClientContext &context, AttachedDatabase &db) {
	if (ValidChecker::IsInvalidated(db)) {
		throw IOException("%s", ValidChecker::InvalidatedMessage(db));
	}
	lock_guard<mutex> guard(lock);
	auto entry = transactions.find(db);
	if (entry == transactions.end()) {
		auto &new_transaction = db.GetTransactionManager().StartTransaction(context.GetContext(), *this);
#ifdef DEBUG
		VerifyAllTransactionsUnique(db, all_transactions);
#endif
		// Rollback looks every entry of all_transactions up in transactions, so the two must not get out of sync:
		// reserve first, then insert, so that a failing allocation happens before either is modified and the
		// push_back that follows cannot allocate.
		all_transactions.reserve(all_transactions.size() + 1);
		transactions.insert(make_pair(reference<AttachedDatabase>(db), TransactionReference(new_transaction)));
		all_transactions.push_back(db);
		auto shared_db = db.shared_from_this();
		UseDatabase(shared_db);

		return new_transaction;
	} else {
		return entry->second.transaction;
	}
}

void MetaTransaction::RemoveTransaction(AttachedDatabase &db) {
	auto entry = transactions.find(db);
	if (entry == transactions.end()) {
		throw InternalException("MetaTransaction::RemoveTransaction called but meta transaction did not have a "
		                        "transaction for this database");
	}
	transactions.erase(entry);
	for (idx_t i = 0; i < all_transactions.size(); i++) {
		auto &db_entry = all_transactions[i];
		if (RefersToSameObject(db_entry.get(), db)) {
			all_transactions.erase_at(i);
			break;
		}
	}
}

void MetaTransaction::SetReadOnly() {
	lock_guard<mutex> guard(modification_lock);
	if (modified_database) {
		throw InternalException("Cannot set MetaTransaction to read only - modifications have already been made");
	}
	this->is_read_only = true;
}

bool MetaTransaction::IsReadOnly() const {
	return is_read_only;
}

Transaction &Transaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog.GetAttached());
}

static idx_t CommitPass(AttachedDatabase &db) {
	if (db.IsSystem()) {
		return 2;
	}
	return db.IsTemporary() ? 1 : 0;
}

ErrorData MetaTransaction::Commit(ClientContext &context) {
	ErrorData error;
#ifdef DEBUG
	reference_set_t<AttachedDatabase> committed_tx;
#endif
	// Temporary databases commit after the other databases: only a shared transaction can make them conflict with
	// another transaction, so they are the least likely to fail. The system catalog commits after them, so an ATTACH
	// in the same transaction is undone when the temporary objects fail to commit. Nothing is allocated between the
	// commits, so an allocation failure cannot leave the remaining transactions open.
	bool temp_failed = false;
	for (idx_t pass = 0; pass < 3; pass++) {
		// commit transactions in reverse order
		for (idx_t i = all_transactions.size(); i > 0; i--) {
			auto &db = all_transactions[i - 1].get();
			if (CommitPass(db) != pass) {
				continue;
			}
			auto entry = transactions.find(db);
			if (entry == transactions.end()) {
				throw InternalException("Could not find transaction corresponding to database in MetaTransaction");
			}

#ifdef DEBUG
			auto already_committed = committed_tx.insert(db).second == false;
			if (already_committed) {
				throw InternalException("All databases inside all_transactions should be unique, invariant broken!");
			}
#endif

			auto &transaction_manager = db.GetTransactionManager();
			auto &transaction_ref = entry->second;
			if (ValidChecker::IsInvalidated(db)) {
				error.Merge(ErrorData(IOException("%s", ValidChecker::InvalidatedMessage(db))));
				continue;
			}
			if (transaction_ref.state != TransactionState::UNCOMMITTED) {
				continue;
			}
			auto &transaction = transaction_ref.transaction;
			auto committing = !error.HasError();
			try {
				if (committing) {
					// Commit the transaction.
					error = db.ScopeFatalError(transaction_manager.CommitTransaction(context, transaction));
					transaction_ref.state =
					    error.HasError() ? TransactionState::ROLLED_BACK : TransactionState::COMMITTED;
				} else {
					// Rollback due to previous error.
					transaction_manager.RollbackTransaction(context, transaction);
					transaction_ref.state = TransactionState::ROLLED_BACK;
				}
			} catch (std::exception &ex) {
				error.Merge(db.ScopeFatalError(ErrorData(ex)));
				transaction_ref.state = TransactionState::ROLLED_BACK;
			}
			if (committing && db.IsTemporary() && transaction_ref.state != TransactionState::COMMITTED) {
				temp_failed = true;
			}
		}
	}
	// The single-database write rule makes the modified database the only one with writes that can have committed
	// before the temporary objects.
	auto written = ModifiedDatabase();
	if (temp_failed && written) {
		auto entry = transactions.find(*written);
		if (entry != transactions.end() && entry->second.state == TransactionState::COMMITTED) {
			ErrorData partial_error(error.Type(), StringUtil::Format("the changes to database %s were already "
			                                                         "committed, but committing the temporary "
			                                                         "objects failed: %s",
			                                                         written->GetName(), error.RawMessage()));
			for (auto &extra : error.ExtraInfo()) {
				partial_error.SetExtraInfo(extra.first, extra.second);
			}
			return partial_error;
		}
	}
	return error;
}

void MetaTransaction::Rollback(ClientContext &context) {
	// Rollback all transactions in reverse order.
	ErrorData error;
	for (idx_t i = all_transactions.size(); i > 0; i--) {
		auto &db = all_transactions[i - 1].get();
		auto &transaction_manager = db.GetTransactionManager();
		auto entry = transactions.find(db);
		D_ASSERT(entry != transactions.end());
		auto &transaction_ref = entry->second;
		if (ValidChecker::IsInvalidated(db)) {
			error.Merge(ErrorData(IOException("%s", ValidChecker::InvalidatedMessage(db))));
			continue;
		}
		if (transaction_ref.state != TransactionState::UNCOMMITTED) {
			continue;
		}
		try {
			auto &transaction = transaction_ref.transaction;
			transaction_manager.RollbackTransaction(context, transaction);
		} catch (std::exception &ex) {
			error.Merge(db.ScopeFatalError(ErrorData(ex)));
		}
		transaction_ref.state = TransactionState::ROLLED_BACK;
	}
	if (error.HasError()) {
		error.Throw();
	}
}

string MetaTransaction::ShareTransaction() {
	lock_guard<mutex> guard(shared_lock);
	if (share_id.empty()) {
		// the identifier grants access to the transaction, so it must not be predictable
		share_id = UUID::ToString(UUIDv4::GenerateRandomUUID());
	}
	return share_id;
}

string MetaTransaction::GetShareId() {
	lock_guard<mutex> guard(shared_lock);
	return share_id;
}

bool MetaTransaction::Join(bool inherited) {
	lock_guard<mutex> guard(shared_lock);
	if (finished) {
		return false;
	}
	participants++;
	if (inherited) {
		inherited_participants++;
		this->inherited = true;
	}
	return true;
}

MetaTransaction::LeaveResult MetaTransaction::Leave(bool commit, bool inherited) {
	lock_guard<mutex> guard(shared_lock);
	D_ASSERT(participants > 0);
	D_ASSERT(!inherited || inherited_participants > 0);
	if (!commit) {
		rollback_vote = true;
	}
	participants--;
	if (inherited) {
		inherited_participants--;
	}
	LeaveResult result;
	result.last = participants == 0;
	result.orphaned = !inherited && !result.last && participants == inherited_participants;
	if (result.orphaned) {
		// the inheriting connections cannot end the transaction on their own: it is rolled back once they leave
		rollback_vote = true;
	}
	result.commit = !rollback_vote;
	// a transaction that only inheriting connections are in is rolled back
	D_ASSERT(!inherited || !result.last || !result.commit);
	if (result.last) {
		finished = true;
	}
	return result;
}

void MetaTransaction::Finalize(ClientContext &context) {
	// Try to checkpoint any attached databases potentially still held by this transaction.
	for (auto &database : referenced_databases) {
		// If the use count is down to one, then we already detached the database.
		// That means new transactions can no longer obtain a shared pointer to it.
		AttachedDatabase::InvokeCloseIfLastReference(database.second, context);
	}
}

optional_ptr<AttachedDatabase> MetaTransaction::GetReferencedDatabase(const Identifier &name) {
	lock_guard<mutex> guard(referenced_database_lock);
	auto entry = used_databases.find(name);
	if (entry != used_databases.end()) {
		return entry->second.get();
	}
	return nullptr;
}

shared_ptr<AttachedDatabase> MetaTransaction::GetReferencedDatabaseOwning(const Identifier &name) {
	lock_guard<mutex> guard(referenced_database_lock);
	for (auto &entry : referenced_databases) {
		if (entry.first.get().name == name) {
			return entry.second;
		}
	}
	return nullptr;
}

void MetaTransaction::DetachDatabase(AttachedDatabase &database) {
	lock_guard<mutex> guard(referenced_database_lock);
	used_databases.erase(database.GetName());
}

AttachedDatabase &MetaTransaction::UseDatabase(shared_ptr<AttachedDatabase> &database) {
	auto &db_ref = *database;
	lock_guard<mutex> guard(referenced_database_lock);
	auto entry = referenced_databases.find(db_ref);
	if (entry == referenced_databases.end()) {
		auto used_entry = used_databases.emplace(db_ref.GetName(), db_ref);
		if (!used_entry.second) {
			// e.g. a database was detached and another one attached under the same name in this transaction
			throw TransactionException(
			    "Database name %s was already used by a different database in this transaction - commit or roll back "
			    "the transaction before using the name for another database",
			    db_ref.GetName());
		}
		referenced_databases.emplace(reference<AttachedDatabase>(db_ref), database);
	}
	return db_ref;
}

void MetaTransaction::ModifyDatabase(ClientContext &context, AttachedDatabase &db,
                                     DatabaseModificationType modification) {
	lock_guard<mutex> guard(modification_lock);
	// Temporary objects are private to the connection, so a read-only transaction may still write them
	if (IsReadOnly() && !db.IsTemporary()) {
		throw TransactionException("Cannot write to database %s - transaction is launched in read-only mode",
		                           db.GetName());
	}
	auto &transaction = GetTransaction(context, db);
	if (transaction.IsReadOnly()) {
		transaction.SetReadWrite();
	}
	transaction.SetModifications(modification);
	if (db.IsSystem() || db.IsTemporary()) {
		// we can always modify the system and temp databases
		return;
	}
	if (!modified_database) {
		modified_database = &db;
		return;
	}
	if (&db != modified_database.get()) {
		throw TransactionException(
		    "Attempting to write to database %s in a transaction that has already modified database %s - a "
		    "single transaction can only write to a single attached database.",
		    db.GetName(), modified_database->GetName());
	}
}

} // namespace duckdb
