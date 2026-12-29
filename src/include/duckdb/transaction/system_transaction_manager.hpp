//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/system_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

namespace duckdb {

//! A transaction in the system database. The system catalog is not transactional: the transaction only records
//! the databases it attached, so a rollback can detach them again.
class SystemTransaction : public Transaction {
public:
	SystemTransaction(TransactionManager &manager, Context &context, idx_t catalog_version);

	//! The catalog version this transaction sees, or an uncommitted version once it attached a database
	atomic<idx_t> catalog_version;
	//! Guards attached_databases: connections sharing the transaction can attach concurrently
	mutex attach_lock;
	//! The databases attached in this transaction, in attach order
	vector<reference<AttachedDatabase>> attached_databases;
};

//! The transaction manager of the system database: it only undoes the ATTACH statements of a rolled back
//! transaction, and tracks the catalog version that ATTACH changes.
class SystemTransactionManager : public TransactionManager {
public:
	explicit SystemTransactionManager(AttachedDatabase &db);
	~SystemTransactionManager() override;

public:
	static SystemTransactionManager &Get(AttachedDatabase &db);

	Transaction &StartTransaction(Context &context, MetaTransaction &meta_transaction) override;
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	void RollbackTransaction(ClientContext &context, Transaction &transaction) override;
	void Checkpoint(ClientContext &context, bool force = false) override;

	//! Records that the transaction attached the database, which is detached again if it rolls back
	void PushAttach(Transaction &transaction, AttachedDatabase &attached_db);
	idx_t GetCatalogVersion(Transaction &transaction);

private:
	void RemoveTransaction(Transaction &transaction);

private:
	mutex transaction_lock;
	reference_map_t<Transaction, unique_ptr<SystemTransaction>> active_transactions;
	//! The catalog version of the last committed ATTACH
	atomic<idx_t> last_committed_version;
	//! Hands out the catalog versions of uncommitted ATTACH statements
	atomic<idx_t> last_uncommitted_version;
};

} // namespace duckdb
